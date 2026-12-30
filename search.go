// Copyright (C) 2026  Przemysław Malkowski
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License version 3 as
// published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

// Percona Search for MongoDB / mongot: instances, search indexes.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"golang.org/x/sync/errgroup"
)

const (
	// mongot keeps its catalog and state in this database of the cluster. It can
	// be read while mongot is down, unlike $listSearchIndexes.
	searchDB = "__mdb_internal_search"

	// mongod passes these commands on to mongot and waits for the answer without
	// end, maxTimeMS or not. The limit has to be on this side.
	searchListTimeout = 5 * time.Second
	mongotTimeout     = 3 * time.Second

	defaultMongotHealthPort  = 8080
	defaultMongotMetricsPort = 9946
)

// ── mongot instances ──────────────────────────────────────────────────────────

type searchNode struct {
	Host       string `json:"host"`
	MongotHost string `json:"mongotHost"` // as configured in mongod
	TLSMode    string `json:"tlsMode,omitempty"`
	Error      string `json:"error,omitempty"`
	uri        string
	machine    string // name of the machine the node runs on, as it reports it
}

type mongotEndpoint struct {
	Port  int    `json:"port,omitempty"` // 0 when none answered
	Error string `json:"error,omitempty"`
}

type mongotInstance struct {
	Address     string   `json:"address"`
	Version     string   `json:"version,omitempty"`
	Nodes       []string `json:"nodes"`
	nodeURIs    []string
	GRPCError   string         `json:"grpcError,omitempty"`
	Health      string         `json:"health"` // SERVING, NOT_SERVING, or empty when unknown
	HealthPort  mongotEndpoint `json:"healthPort"`
	MetricsPort mongotEndpoint `json:"metricsPort"`
	Metrics     *mongotMetrics `json:"metrics"`
}

// mongotAddress returns where a node's mongot listens as seen from this host,
// and a key that is the same for all nodes using that mongot. "localhost" in a
// mongod's configuration means that mongod's own machine, and nodes on one
// machine can be listed under different names (127.0.0.1, its host name), so
// there the name the server reports for its machine decides.
func mongotAddress(n searchNode) (address, key string) {
	host, port, err := net.SplitHostPort(n.MongotHost)
	if err != nil {
		return n.MongotHost, n.MongotHost
	}
	if !isLoopback(host) {
		return n.MongotHost, strings.ToLower(n.MongotHost)
	}
	if node, _, err := net.SplitHostPort(n.Host); err == nil {
		host = node
	}
	address = net.JoinHostPort(host, port)
	if n.machine == "" || isLoopback(n.machine) {
		return address, strings.ToLower(address)
	}
	return address, strings.ToLower(net.JoinHostPort(n.machine, port))
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback())
}

// groupMongots returns the mongots the nodes use, each once.
func groupMongots(nodes []searchNode) []*mongotInstance {
	byKey := map[string]*mongotInstance{}
	mongots := []*mongotInstance{}
	for _, n := range nodes {
		if n.MongotHost == "" {
			continue
		}
		address, key := mongotAddress(n)
		m := byKey[key]
		if m == nil {
			m = &mongotInstance{Address: address}
			byKey[key] = m
			mongots = append(mongots, m)
		}
		m.Nodes = append(m.Nodes, n.Host)
		m.nodeURIs = append(m.nodeURIs, n.uri)
	}
	sort.Slice(mongots, func(i, j int) bool { return mongots[i].Address < mongots[j].Address })
	return mongots
}

func handleSearchStatus(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uris := r.Form["node"]
	if len(uris) == 0 {
		uris = []string{formURI(r)}
	}
	// Ports set by the user, by mongot address.
	var ports map[string]struct{ Health, Metrics int }
	_ = json.Unmarshal([]byte(r.FormValue("ports")), &ports)

	nodes := make([]searchNode, len(uris))
	var wg sync.WaitGroup
	for i, uri := range uris {
		wg.Add(1)
		go func(n *searchNode, uri string) {
			defer wg.Done()
			n.Host, n.uri = hostFromURI(uri), uri
			p, err := runCmd(uri, "admin", bson.D{{Key: "getParameter", Value: 1},
				{Key: "mongotHost", Value: 1}, {Key: "searchTLSMode", Value: 1}})
			if err != nil {
				// Servers without search support do not know the parameters.
				if !strings.Contains(err.Error(), "no option found") {
					n.Error = err.Error()
				}
				return
			}
			n.MongotHost, _ = p["mongotHost"].(string)
			n.TLSMode, _ = p["searchTLSMode"].(string)
			if n.MongotHost != "" {
				if h, err := runCmd(uri, "admin", bson.D{{Key: "hostInfo", Value: 1}}); err == nil {
					name, _ := toMap(h["system"])["hostname"].(string) // with the port
					if host, _, err := net.SplitHostPort(name); err == nil {
						name = host
					}
					n.machine = name
				}
			}
		}(&nodes[i], uri)
	}
	wg.Wait()

	mongots := groupMongots(nodes)
	perHost := map[string]int{}
	for _, m := range mongots {
		host, _, _ := net.SplitHostPort(m.Address)
		perHost[host]++
	}
	for _, m := range mongots {
		wg.Add(1)
		go func(m *mongotInstance) {
			defer wg.Done()
			host, _, _ := net.SplitHostPort(m.Address)
			set := ports[m.Address]
			m.probe(set.Health, set.Metrics, perHost[host] == 1)
			m.findVersion()
		}(m)
	}
	wg.Wait()
	jsonOK(w, map[string]interface{}{"nodes": nodes, "mongots": mongots})
}

// probe fills in what mongot tells over its gRPC, health and metrics ports.
// mongod knows only the first one. The others are the ports the user has set,
// else the ones from the documentation (if no other mongot on that host could be
// meant), else the two after the gRPC port, which is how mlaunch-go sets it up.
func (m *mongotInstance) probe(healthPort, metricsPort int, alone bool) {
	host, port, err := net.SplitHostPort(m.Address)
	if err != nil {
		m.GRPCError = err.Error()
		return
	}
	grpc, _ := strconv.Atoi(port)
	candidates := func(set, usual, offset int) []int {
		if set > 0 {
			return []int{set}
		}
		if alone {
			return []int{usual, grpc + offset}
		}
		return []int{grpc + offset}
	}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		conn, err := net.DialTimeout("tcp", m.Address, mongotTimeout)
		if err != nil {
			m.GRPCError = err.Error()
			return
		}
		_ = conn.Close()
	}()
	go func() {
		defer wg.Done()
		m.HealthPort = firstPort(host, "/health", candidates(healthPort, defaultMongotHealthPort, 1), func(body io.Reader) bool {
			var h struct{ Status string }
			if json.NewDecoder(body).Decode(&h) != nil || !strings.Contains(h.Status, "SERVING") {
				return false
			}
			m.Health = h.Status
			return true
		})
	}()
	go func() {
		defer wg.Done()
		m.MetricsPort = firstPort(host, "/metrics", candidates(metricsPort, defaultMongotMetricsPort, 2), func(body io.Reader) bool {
			b, err := io.ReadAll(body)
			if err == nil {
				m.Metrics = parseMongotMetrics(string(b))
			}
			return m.Metrics != nil
		})
	}()
	wg.Wait()
}

// mongotVersions holds the versions found, by address. A mongot counts and logs
// the question as a search, so it is asked once per start.
var mongotVersions = struct {
	sync.Mutex
	known map[string]mongotVersion
}{known: map[string]mongotVersion{}}

type mongotVersion struct {
	version string
	started time.Time // of the mongot, zero when unknown
	asked   time.Time
}

func (v mongotVersion) current(started time.Time) bool {
	if v.version != "" && !started.IsZero() && !v.started.IsZero() {
		return started.Sub(v.started).Abs() < 10*time.Second
	}
	return time.Since(v.asked) < 5*time.Minute
}

// findVersion learns the version from a node that uses the mongot. Neither the
// metrics of a mongot nor its buildInfo (always 4.2.0) have it, but the explain
// output of a search does, even if there is no index to search.
func (m *mongotInstance) findVersion() {
	var started time.Time
	if m.Metrics != nil && m.Metrics.UptimeSecs > 0 {
		started = time.Now().Add(-time.Duration(m.Metrics.UptimeSecs * float64(time.Second)))
	}
	mongotVersions.Lock()
	v, ok := mongotVersions.known[m.Address]
	mongotVersions.Unlock()
	// mongod would wait for a mongot that is down.
	up := m.Health == "SERVING" || m.Health == "" && m.Metrics != nil
	if up && (!ok || !v.current(started)) {
		v = mongotVersion{started: started, asked: time.Now()}
		for _, uri := range m.nodeURIs {
			// Every mongod has local.startup_log, and clusterMonitor may read it.
			// A mongos has not: the next node is asked.
			reply, err := runCmdRaw(uri, "local", bson.D{
				{Key: "explain", Value: bson.D{
					{Key: "aggregate", Value: "startup_log"},
					{Key: "pipeline", Value: bson.A{bson.D{{Key: "$search", Value: bson.D{
						{Key: "index", Value: ownAppName}, {Key: "exists", Value: bson.D{{Key: "path", Value: "_id"}}}}}}}},
					{Key: "cursor", Value: bson.D{}}}},
				{Key: "verbosity", Value: "queryPlanner"},
			}, mongotTimeout)
			if v.version, _ = findKey(reply, "mongotVersion").(string); v.version != "" || errors.Is(err, context.DeadlineExceeded) {
				break
			}
		}
		mongotVersions.Lock()
		mongotVersions.known[m.Address] = v
		mongotVersions.Unlock()
	}
	m.Version = v.version
}

// These are requests within the database network: no proxy, no redirects.
var mongotHTTP = &http.Client{
	Timeout:       mongotTimeout,
	Transport:     &http.Transport{DisableKeepAlives: true},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// firstPort requests path on the ports at once and returns the first in order
// whose response is accepted.
func firstPort(host, path string, ports []int, accept func(io.Reader) bool) mongotEndpoint {
	type reply struct {
		body []byte
		err  error
	}
	replies := make([]reply, len(ports))
	var wg sync.WaitGroup
	for i, port := range ports {
		wg.Add(1)
		go func(r *reply, port int) {
			defer wg.Done()
			res, err := mongotHTTP.Get("http://" + net.JoinHostPort(host, strconv.Itoa(port)) + path)
			if err != nil {
				var ue *url.Error
				if errors.As(err, &ue) { // without the URL: the port is shown anyway
					err = ue.Err
					if ue.Timeout() {
						err = errors.New("no answer")
					}
				}
				r.err = err
				return
			}
			defer res.Body.Close()
			r.body, r.err = io.ReadAll(io.LimitReader(res.Body, 64<<20))
		}(&replies[i], port)
	}
	wg.Wait()
	var msgs []string
	for i, r := range replies {
		if r.err == nil && accept(strings.NewReader(string(r.body))) {
			return mongotEndpoint{Port: ports[i]}
		}
		if r.err == nil {
			r.err = errors.New("not a mongot")
		}
		msgs = append(msgs, fmt.Sprintf("port %d: %v", ports[i], r.err))
	}
	return mongotEndpoint{Error: strings.Join(msgs, "; ")}
}

type mongotIndexMetrics struct {
	Docs    float64 `json:"docs"`
	Bytes   float64 `json:"bytes"`
	Memory  float64 `json:"memory"` // mongot's estimate of what its vectors need
	LagMs   float64 `json:"lagMs"`
	Queries float64 `json:"queries"`
	Failed  float64 `json:"failed"`
	Pending string  `json:"pending,omitempty"` // why a build of it has not started, if one waits
}

type mongotCommandMetrics struct {
	Count   float64 `json:"count"`
	Seconds float64 `json:"seconds"`
	Failed  float64 `json:"failed"`
}

type mongotPool struct {
	Heap      bool    `json:"heap"`
	Name      string  `json:"name"`
	Used      float64 `json:"used"`
	Committed float64 `json:"committed"`
}

// mongotMemory is what a mongot tells about its memory. Its indexes are mapped
// files, so they are in the cache of the system and not in the Java heap.
type mongotMemory struct {
	Pools        []*mongotPool `json:"pools"`
	LiveHeap     float64       `json:"liveHeap"` // left after garbage collection
	DirectBytes  float64       `json:"directBytes"`
	DirectCount  float64       `json:"directCount"`
	MappedBytes  float64       `json:"mappedBytes"` // size of the mapped index files, resident or not
	MappedCount  float64       `json:"mappedCount"`
	Resident     *float64      `json:"resident"`  // nil from versions that do not report it, such as 1.70
	PhysTotal    float64       `json:"physTotal"` // the limit of the container, if it has one
	PhysFree     float64       `json:"physFree"`
	SwapTotal    float64       `json:"swapTotal"`
	SwapUsed     float64       `json:"swapUsed"`
	MajorFaults  float64       `json:"majorFaults"`
	MinorFaults  float64       `json:"minorFaults"`
	Mappings     float64       `json:"mappings"`
	OpenFiles    float64       `json:"openFiles"`
	GCPauses     float64       `json:"gcPauses"`
	GCSeconds    float64       `json:"gcSeconds"`
	GCMaxSeconds float64       `json:"gcMaxSeconds"` // longest recent pause
	Allocated    float64       `json:"allocated"`    // in the heap, since start
}

func (m *mongotMemory) pool(area, name string) *mongotPool {
	for _, p := range m.Pools {
		if p.Name == name && p.Heap == (area == "heap") {
			return p
		}
	}
	p := &mongotPool{Heap: area == "heap", Name: name}
	m.Pools = append(m.Pools, p)
	return p
}

// add takes in one metric, if it is about memory.
func (m *mongotMemory) add(name string, label func(string) string, v float64) {
	switch name {
	case "jvm_memory_used_bytes":
		m.pool(label("area"), label("id")).Used = v
	case "jvm_memory_committed_bytes":
		m.pool(label("area"), label("id")).Committed = v
	case "jvm_buffer_memory_used_bytes", "jvm_buffer_count_buffers":
		bytes, count := &m.DirectBytes, &m.DirectCount
		if label("id") != "direct" { // "mapped", "mapped - 'non-volatile memory'"
			bytes, count = &m.MappedBytes, &m.MappedCount
		}
		if name == "jvm_buffer_count_buffers" {
			*count += v
		} else {
			*bytes += v
		}
	case "jvm_gc_live_data_size_bytes":
		m.LiveHeap = v
	case "jvm_gc_memory_allocated_bytes_total":
		m.Allocated = v
	case "jvm_gc_pause_seconds_count": // one line per cause
		m.GCPauses += v
	case "jvm_gc_pause_seconds_sum":
		m.GCSeconds += v
	case "jvm_gc_pause_seconds_max":
		m.GCMaxSeconds = max(m.GCMaxSeconds, v)
	case "system_process_residentMemory_bytes":
		m.Resident = &v
	case "system_process_majorPageFaults_operations":
		m.MajorFaults = v
	case "system_process_minorPageFaults_operations":
		m.MinorFaults = v
	case "system_process_openFileDescriptors_objects":
		m.OpenFiles = v
	case "system_memory_phys_total_bytes":
		m.PhysTotal = v
	case "system_memory_phys_available_bytes":
		m.PhysFree = v
	case "system_memory_virt_swap_total_bytes":
		m.SwapTotal = v
	case "system_memory_virt_swap_inUse_bytes":
		m.SwapUsed = v
	case "system_memory_memoryMappings_objects":
		m.Mappings = v
	}
}

type mongotMetrics struct {
	UptimeSecs   float64                        `json:"uptimeSecs"`
	CPU          float64                        `json:"cpu"` // share of all cores, 0–1
	HeapUsed     float64                        `json:"heapUsed"`
	HeapMax      float64                        `json:"heapMax"`
	DiskFree     float64                        `json:"diskFree"`
	DiskTotal    float64                        `json:"diskTotal"`
	Memory       mongotMemory                   `json:"memory"`
	Search       mongotCommandMetrics           `json:"search"`
	VectorSearch mongotCommandMetrics           `json:"vectorSearch"`
	Indexes      map[string]*mongotIndexMetrics `json:"indexes"` // by index id

	noSync   bool    // it replicates nothing
	building float64 // builds running
	queued   float64 // builds waiting for one of those to end
}

// The disk use in percent at which mongot pauses and resumes. These are the
// defaults: it does not tell what advancedConfigs.diskMonitor in mongot.yml sets.
const (
	pauseBuildsAt    = 85
	resumeBuildsAt   = 80
	pauseIndexingAt  = 90
	resumeIndexingAt = 85
)

// whyPending tells why mongot has not started to build an index, given how many
// attempts failed. mongot reports such an index as PENDING without a reason, so
// this is a conclusion from its metrics. That it paused builds, it only logs.
func (m *mongotMetrics) whyPending(failures float64) string {
	used := 0.0
	if m.DiskTotal > 0 {
		used = (1 - m.DiskFree/m.DiskTotal) * 100
	}
	switch {
	case m.noSync && used > pauseIndexingAt:
		return fmt.Sprintf("All indexing is paused, as the disk is %.1f%% full. By default mongot stops above %d%% and goes on below %d%%.",
			used, pauseIndexingAt, resumeIndexingAt)
	case m.noSync && used > resumeIndexingAt:
		return fmt.Sprintf("mongot replicates nothing. Either it has no server to sync from, or it paused when the disk was more than %d%% full; it then goes on below %d%%, and is at %.1f%%.",
			pauseIndexingAt, resumeIndexingAt, used)
	case m.noSync:
		return "mongot has no server to sync from. It needs a mongod that fits syncSource.replicationReader in mongot.yml and, in a sharded cluster, a mongos."
	case failures > 0 && used > resumeBuildsAt, m.queued == 0 && used > pauseBuildsAt:
		return fmt.Sprintf("Probably paused, as the disk is %.1f%% full. By default mongot starts no builds from %d%% on until it is below %d%%, or is restarted below %d%%.",
			used, pauseBuildsAt, resumeBuildsAt, pauseBuildsAt)
	case m.queued > 0 && m.building > 0:
		return fmt.Sprintf("Waiting for its turn: %.0f running, %.0f queued. By default mongot runs up to 2 builds at once (numConcurrentInitialSyncs in mongot.yml).",
			m.building, m.queued)
	case m.queued > 0:
		return "Queued, but mongot runs no builds. If this lasts, check pauseAllInitialSyncs in mongot.yml."
	case failures > 0:
		return fmt.Sprintf("Failed attempts to build it: %.0f. mongot keeps trying; only its log has the reason.", failures)
	}
	return "mongot has not started to build it. If this lasts longer than a minute, its log may tell why."
}

var (
	metricLine  = regexp.MustCompile(`^(mongot_\w+)(?:\{(.*)\})? (\S+)`)
	metricLabel = regexp.MustCompile(`(\w+)="((?:[^"\\]|\\.)*)"`)
)

// parseMongotMetrics picks the figures shown in the UI out of mongot's
// Prometheus metrics. It returns nil if there are no mongot metrics.
func parseMongotMetrics(text string) *mongotMetrics {
	var m *mongotMetrics
	// A new version of an index is built next to the current one, and either can
	// be the one that waits: these are by generation, not by index.
	waiting, failures := map[string]string{}, map[string]float64{}
	for _, line := range strings.Split(text, "\n") {
		f := metricLine.FindStringSubmatch(line)
		if f == nil {
			continue
		}
		if m == nil {
			m = &mongotMetrics{Indexes: map[string]*mongotIndexMetrics{}}
		}
		v, err := strconv.ParseFloat(f[3], 64)
		if err != nil || v != v {
			continue
		}
		name := strings.TrimPrefix(f[1], "mongot_")
		label := func(key string) string {
			for _, l := range metricLabel.FindAllStringSubmatch(f[2], -1) {
				if l[1] == key {
					return l[2]
				}
			}
			return ""
		}
		m.Memory.add(name, label, v)
		switch name {
		case "process_uptime_seconds":
			m.UptimeSecs = v
		case "process_cpu_usage":
			m.CPU = v
		case "jvm_memory_used_bytes":
			if label("area") == "heap" {
				m.HeapUsed += v
			}
		case "jvm_memory_max_bytes": // -1 where a pool has no limit of its own
			if label("area") == "heap" && v > 0 {
				m.HeapMax += v
			}
		case "system_disk_space_data_path_free_bytes":
			m.DiskFree = v
		case "system_disk_space_data_path_total_bytes":
			m.DiskTotal = v
		case "command_searchCommandTotalLatency_seconds_count":
			m.Search.Count = v
		case "command_searchCommandTotalLatency_seconds_sum":
			m.Search.Seconds = v
		case "command_searchCommandFailure_total":
			m.Search.Failed = v
		case "command_vectorSearchCommandTotalLatency_seconds_count":
			m.VectorSearch.Count = v
		case "command_vectorSearchCommandTotalLatency_seconds_sum":
			m.VectorSearch.Seconds = v
		case "command_vectorSearchCommandFailure_total":
			m.VectorSearch.Failed = v
		case "replication_mongodb_manager": // the other types only stand in for it
			if label("type") != "normal" && v > 0 {
				m.noSync = true
			}
		case "initialsync_queue_queuedSyncs": // generated embeddings have a queue of their own
			if label("replicationType") != "AUTO_EMBEDDING" {
				m.queued += v
			}
		case "initialsync_dispatcher_inProgressSyncs":
			if label("replicationType") != "AUTO_EMBEDDING" {
				m.building += v
			}
		case "index_stats_indexStatusCode": // one line per status, 1 for the current one
			if st := label("status"); v == 1 && (st == "UNKNOWN" || st == "NOT_STARTED") {
				waiting[label("generationId_logString")] = label("indexId_logString")
			}
		case "index_stats_indexing_initialSyncExceptions_total":
			failures[label("generationId_logString")] = v
		case "index_stats_numLuceneDocs", "index_stats_indexSizeBytes", "index_stats_requiredMemoryBytes",
			"index_stats_indexing_replicationLagMs", "index_stats_query_totalQueries_total", "index_stats_query_failedQueries_total":
			id := label("indexId_logString")
			ix := m.Indexes[id]
			if ix == nil {
				ix = &mongotIndexMetrics{}
				m.Indexes[id] = ix
			}
			// While an index is rebuilt it has two generations. Queries go to
			// either, the rest describes the same documents twice.
			switch name {
			case "index_stats_numLuceneDocs":
				ix.Docs = max(ix.Docs, v)
			case "index_stats_indexSizeBytes":
				ix.Bytes += v
			case "index_stats_requiredMemoryBytes":
				ix.Memory += v
			case "index_stats_indexing_replicationLagMs":
				ix.LagMs = max(ix.LagMs, v)
			case "index_stats_query_totalQueries_total":
				ix.Queries += v
			default:
				ix.Failed += v
			}
		}
	}
	for generation, id := range waiting {
		if m.Indexes[id] == nil {
			m.Indexes[id] = &mongotIndexMetrics{}
		}
		m.Indexes[id].Pending = m.whyPending(failures[generation])
	}
	return m
}

// ── Search indexes ────────────────────────────────────────────────────────────

type searchIndexServer struct {
	Server    string `json:"server"` // the id mongot gave itself, not a host name
	Status    string `json:"status"`
	Queryable bool   `json:"queryable"`
	Message   string `json:"message,omitempty"`
}

type searchIndex struct {
	ID         string              `json:"id"`
	DB         string              `json:"db"`
	Collection string              `json:"collection"`
	Name       string              `json:"name"`
	Type       string              `json:"type"`
	Status     string              `json:"status"` // empty when mongot did not tell
	Queryable  bool                `json:"queryable"`
	Definition interface{}         `json:"definition"`
	Servers    []searchIndexServer `json:"servers"`
}

func handleSearchIndexes(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	filter := bson.D{}
	if db, coll := r.FormValue("db"), r.FormValue("collection"); db != "" && coll != "" {
		filter = bson.D{{Key: "definition.database", Value: db}, {Key: "definition.lastObservedCollectionName", Value: coll}}
	}
	catalog, err := findDocs(uri, searchDB, "indexCatalog", filter)
	if err != nil {
		// Not being allowed to read the catalog matters only where there is one.
		p, perr := runCmd(uri, "admin", bson.D{{Key: "getParameter", Value: 1}, {Key: "mongotHost", Value: 1}})
		if host, _ := p["mongotHost"].(string); len(filter) > 0 && host == "" && (perr == nil || strings.Contains(perr.Error(), "no option found")) {
			jsonOK(w, map[string]interface{}{"indexes": []searchIndex{}})
			return
		}
		jsonErr(w, err.Error(), 500)
		return
	}
	heartbeats := []map[string]interface{}{}
	state, _ := findDocs(uri, searchDB, "serverState", bson.D{})
	for _, d := range state {
		s := docToMap(d)
		hb := map[string]interface{}{"server": idString(lookup(d, "_id")), "shutdown": s["shutdown"]}
		if t, ok := lookup(d, "lastHeartbeatTs").(bson.DateTime); ok {
			hb["ageSecs"] = time.Since(t.Time()).Seconds()
		}
		heartbeats = append(heartbeats, hb)
	}

	indexes := make([]*searchIndex, 0, len(catalog))
	byID := map[string]*searchIndex{}
	collections := map[[2]string]bool{}
	for _, d := range catalog {
		doc := docToMap(d)
		def := toMap(doc["definition"])
		ix := &searchIndex{ID: idString(lookup(d, "indexId")), Type: "search", Servers: []searchIndexServer{}}
		ix.Name, _ = def["name"].(string)
		ix.DB, _ = def["database"].(string)
		ix.Collection, _ = def["lastObservedCollectionName"].(string)
		if t, _ := def["type"].(string); t != "" {
			ix.Type = t
		}
		ix.Definition = bsonToOrdered(lookup(d, "customerDefinition"))
		indexes = append(indexes, ix)
		byID[ix.ID] = ix
		collections[[2]string{ix.DB, ix.Collection}] = true
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), searchListTimeout)
	defer cancel()
	var mu sync.Mutex
	var statusErr error
	var g errgroup.Group
	g.SetLimit(8)
	for ns := range collections {
		g.Go(func() error {
			list, err := listSearchIndexes(ctx, c, ns[0], ns[1])
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				statusErr = searchErr(err)
				return nil
			}
			for _, s := range list {
				ix := byID[idString(s["id"])]
				if ix == nil {
					continue // created since the catalog was read
				}
				ix.Status, _ = s["status"].(string)
				ix.Queryable, _ = s["queryable"].(bool)
				for _, d := range toSlice(s["statusDetail"]) {
					d := toMap(d)
					srv := searchIndexServer{Server: idString(d["hostname"])}
					srv.Status, _ = d["status"].(string)
					srv.Queryable, _ = d["queryable"].(bool)
					for _, part := range []string{"mainIndex", "stagedIndex"} {
						if msg, _ := toMap(d[part])["message"].(string); msg != "" {
							srv.Message = msg
						}
					}
					ix.Servers = append(ix.Servers, srv)
				}
			}
			return nil
		})
	}
	_ = g.Wait()

	sort.Slice(indexes, func(i, j int) bool {
		a, b := indexes[i], indexes[j]
		return a.DB+"\x00"+a.Collection+"\x00"+a.Name < b.DB+"\x00"+b.Collection+"\x00"+b.Name
	})
	out := map[string]interface{}{"indexes": indexes, "heartbeats": heartbeats}
	if statusErr != nil {
		out["statusError"] = statusErr.Error()
	}
	jsonOK(w, out)
}

// idString is the same for an id stored as ObjectId and as string: mongot's
// collections have the former, $listSearchIndexes the latter.
func idString(v interface{}) string {
	if id, ok := v.(bson.ObjectID); ok {
		return id.Hex()
	}
	return fmt.Sprint(v)
}

func listSearchIndexes(ctx context.Context, c *mongo.Client, db, collection string) ([]map[string]interface{}, error) {
	cur, err := c.Database(db).Collection(collection).Aggregate(ctx, bson.A{bson.D{{Key: "$listSearchIndexes", Value: bson.D{}}}})
	if err != nil {
		return nil, err
	}
	var docs []bson.D
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]map[string]interface{}, len(docs))
	for i, d := range docs {
		out[i] = docToMap(d)
	}
	return out, nil
}

// searchErr explains the timeout that is all one gets when mongot is down.
func searchErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || mongo.IsTimeout(err) {
		return errors.New("no answer from mongot in time. It may be down; after a restart mongod can need up to a minute to reconnect")
	}
	return err
}

func runSearchCmd(w http.ResponseWriter, r *http.Request, cmd bson.D) {
	db, coll, name := r.FormValue("db"), r.FormValue("collection"), r.FormValue("name")
	if db == "" || coll == "" || name == "" {
		jsonErr(w, "db, collection and name required", 400)
		return
	}
	if _, err := runWriteCmd(formURI(r), db, cmd); err != nil {
		jsonErr(w, searchErr(err).Error(), 500)
		return
	}
	jsonOK(w, map[string]interface{}{"ok": true})
}

func formDefinition(r *http.Request) (bson.D, error) {
	var def bson.D
	if err := bson.UnmarshalExtJSON([]byte(r.FormValue("definition")), false, &def); err != nil {
		return nil, fmt.Errorf("definition: %w", err)
	}
	return def, nil
}

func handleCreateSearchIndex(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	def, err := formDefinition(r)
	if err != nil {
		jsonErr(w, err.Error(), 400)
		return
	}
	kind := r.FormValue("type")
	if kind != "search" && kind != "vectorSearch" {
		jsonErr(w, "type must be search or vectorSearch", 400)
		return
	}
	runSearchCmd(w, r, bson.D{{Key: "createSearchIndexes", Value: r.FormValue("collection")},
		{Key: "indexes", Value: bson.A{bson.D{{Key: "name", Value: r.FormValue("name")}, {Key: "type", Value: kind}, {Key: "definition", Value: def}}}}})
}

func handleUpdateSearchIndex(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	def, err := formDefinition(r)
	if err != nil {
		jsonErr(w, err.Error(), 400)
		return
	}
	runSearchCmd(w, r, bson.D{{Key: "updateSearchIndex", Value: r.FormValue("collection")},
		{Key: "name", Value: r.FormValue("name")}, {Key: "definition", Value: def}})
}

func handleDropSearchIndex(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	runSearchCmd(w, r, bson.D{{Key: "dropSearchIndex", Value: r.FormValue("collection")}, {Key: "name", Value: r.FormValue("name")}})
}
