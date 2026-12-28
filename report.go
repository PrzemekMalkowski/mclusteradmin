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

// The --report mode: asks a cluster for everything the UI can show and writes
// the answers, together with the UI to view them, into one HTML file.

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type reportOptions struct {
	uri          string
	output       string // file name, "" for a generated one, "-" for stdout
	oplogMinutes int    // how much of the oplog to analyze, 0 for none
	zstdLevel    int
}

// reportWorkers is how many requests run at the same time: enough to get done
// soon, too few for a busy cluster to notice.
const reportWorkers = 6

// reportData is what the page finds in the file, see openReport() there.
type reportData struct {
	URI          string                  `json:"uri"` // without credentials
	Target       string                  `json:"target"`
	Version      string                  `json:"version"`
	At           time.Time               `json:"at"`
	DBs          []string                `json:"dbs"`
	Missing      []missingPart           `json:"missing"`
	OplogMinutes int                     `json:"oplogMinutes"`
	Calls        map[string]recordedCall `json:"calls"`
}

// missingPart is something the report should have but could not get. The page
// says so in the views it would be in.
type missingPart struct {
	Part   string `json:"part"`
	Kind   string `json:"kind"` // "shard", "config servers", "instance", "members" or "databases"
	Reason string `json:"reason"`
	Error  string `json:"error"` // what the server or the driver said
}

type recordedCall struct {
	At   int64           `json:"at"` // ms since 1970
	Body json.RawMessage `json:"body"`
}

// recorder sends the requests the pages would send, and keeps the answers.
type recorder struct {
	api     http.Handler
	ask     askLogin // nil if nobody can be asked
	secrets *credentials

	mu      sync.Mutex
	calls   map[string]recordedCall
	down    map[string]string // error by URI, of replica sets and nodes not to be asked again
	missing []missingPart
	errors  int
}

// runReport writes the report and says on stderr what it is doing.
func runReport(api http.Handler, o reportOptions, ask askLogin) error {
	p, ok := splitURI(o.uri)
	if !ok || !strings.HasPrefix(p.scheme, "mongodb") {
		return errors.New("--report needs the connection string of the cluster: mongodb://… in --uri or in the MONGODB_URI environment variable")
	}
	if o.zstdLevel < 1 || o.zstdLevel > 22 {
		return errors.New("--zstd-level must be between 1 and 22")
	}
	if o.oplogMinutes < 0 || o.oplogMinutes > 1440 {
		return errors.New("--oplog-minutes must be between 0 and 1440")
	}
	started := time.Now()
	if o.output == "" {
		host := regexp.MustCompile(`[^\w.-]+`).ReplaceAllString(p.hostList()[0], "_")
		o.output = fmt.Sprintf("mclusteradmin-%s-%s.html", host, started.Format("2006-01-02-1504"))
	}
	dir := filepath.Dir(o.output)
	if o.output != "-" { // find out now, not after minutes of work
		probe, err := os.CreateTemp(dir, ".mca-report-*")
		if err != nil {
			return fmt.Errorf("cannot write to %s: %w", dir, err)
		}
		probe.Close()
		os.Remove(probe.Name())
	}

	rec := &recorder{api: api, ask: ask, secrets: &credentials{}, calls: map[string]recordedCall{}, down: map[string]string{}}
	rec.secrets.addURI(o.uri)
	fmt.Fprintf(os.Stderr, "Connecting to %s\n", p.hosts)
	dbs, err := rec.cluster(o.uri, o.oplogMinutes)
	if err != nil {
		return err
	}
	sort.Slice(rec.missing, func(i, j int) bool { return rec.missing[i].Part < rec.missing[j].Part })
	data := reportData{URI: rec.secrets.cleanText(o.uri), Target: p.hosts, Version: version, At: started,
		DBs: dbs, Missing: rec.missing, OplogMinutes: o.oplogMinutes, Calls: rec.calls}
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	// Everything was cleaned one by one. Rather no report than one with a password.
	if err := rec.secrets.verify(raw); err != nil {
		return fmt.Errorf("the report was not written: %w", err)
	}

	page, err := reportPage(p.hosts, raw, o.zstdLevel)
	if err != nil {
		return err
	}
	if o.output == "-" {
		_, err = os.Stdout.Write(page)
	} else {
		err = writeFileAtomic(o.output, page)
	}
	if err != nil {
		return err
	}
	where := "standard output"
	if o.output != "-" {
		if where, err = filepath.Abs(o.output); err != nil {
			where = o.output
		}
	}
	fmt.Fprintf(os.Stderr, "Report written to %s\n%d answers in %s, %.1f MB.", where, len(rec.calls),
		time.Since(started).Round(time.Second), float64(len(page))/(1<<20))
	fmt.Fprintln(os.Stderr)
	for _, m := range rec.missing {
		fmt.Fprintf(os.Stderr, "Missing: %s: %s\n", m.name(), m.Reason)
	}
	if rec.errors > 0 {
		fmt.Fprintf(os.Stderr, "Failed requests: %d, listed in the report under Missing Parts\n", rec.errors)
	}
	fmt.Fprintln(os.Stderr, "Passwords are left out. Host and user names, queries with their values, and log lines are in it.")
	if rec.secrets.wordsIn(raw) {
		fmt.Fprintln(os.Stderr, "Note: a password used here is short or an ordinary word, and the report has the same text elsewhere, as in a\n"+
			"name. It was removed only where something marks it as a password.")
	}
	return nil
}

func (m missingPart) name() string {
	if m.Kind == "shard" {
		return "shard " + m.Part
	}
	return m.Part
}

// writeFileAtomic leaves no half-written report behind. The file is readable by
// its owner only, given what is in it.
func writeFileAtomic(name string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), ".mca-report-*")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), name)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}

// reportPage is the UI with raw, the JSON of a reportData, in it.
func reportPage(target string, raw []byte, level int) ([]byte, error) {
	packed, err := zstdCompress(raw, level)
	if err != nil {
		return nil, err
	}
	var page bytes.Buffer
	err = renderPage(&page, &embeddedReport{
		Target:     target,
		Data:       template.HTML(base64.StdEncoding.EncodeToString(packed)),
		ConsoleCSS: template.CSS(inlineFonts(string(consoleCSS), extendedLatin.Match(raw))),
	})
	return page.Bytes(), err
}

var (
	fontFace      = regexp.MustCompile(`@font-face\{[^}]*url\(/fonts/([^)]*)\)[^}]*\}`)
	extendedLatin = regexp.MustCompile(`[\x{0100}-\x{02ba}\x{1e00}-\x{1eff}]`)
)

// inlineFonts makes the fonts part of the CSS, those for extended Latin only
// when they are needed.
func inlineFonts(css string, extended bool) string {
	return fontFace.ReplaceAllStringFunc(css, func(rule string) string {
		name := fontFace.FindStringSubmatch(rule)[1]
		if strings.Contains(name, "latin-ext") && !extended {
			return ""
		}
		return strings.Replace(rule, "/fonts/"+name,
			"data:font/woff2;base64,"+base64.StdEncoding.EncodeToString([]byte(mustAsset("templates/fonts/"+name))), 1)
	})
}

// ── recording ─────────────────────────────────────────────────────────────────

// callKey is what an answer is stored under. The page forms the same key, in
// recordedKey(), from URIs that have lost their credentials: only the hosts of
// a URI count, and whether it means that very host ("!") or its replica set.
// Values that stand for "nothing chosen" are left out, as are the mongot ports.
func callKey(path string, form url.Values) string {
	names := make([]string, 0, len(form))
	for name := range form {
		names = append(names, name)
	}
	sort.Strings(names)
	key := []string{path}
	for _, name := range names {
		for _, v := range form[name] {
			if v == "" || v == "0" || name == "ports" {
				continue
			}
			if p, ok := splitURI(v); ok && strings.HasPrefix(p.scheme, "mongodb") {
				v = p.hosts
				if p.option("directConnection") == "true" {
					v += "!"
				}
			}
			key = append(key, name+"="+v)
		}
	}
	return strings.Join(key, "\n")
}

// memResponse is an http.ResponseWriter that keeps the answer.
type memResponse struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (m *memResponse) Header() http.Header         { return m.header }
func (m *memResponse) WriteHeader(code int)        { m.code = code }
func (m *memResponse) Write(b []byte) (int, error) { return m.body.Write(b) }

// explainInput is a second copy of each profiled command, for Explain, which a
// report does not have.
var explainInput = regexp.MustCompile(`,"commandEJSON":"(?:[^"\\]|\\.)*"`)

func (rec *recorder) request(path string, form url.Values) (body []byte) {
	defer func() { // what the HTTP server does for the UI
		if p := recover(); p != nil {
			body = errorBody(fmt.Sprintf("internal error: %v", p))
		}
	}()
	req, err := http.NewRequest("POST", path, strings.NewReader(form.Encode()))
	if err != nil {
		return errorBody(err.Error())
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := &memResponse{header: http.Header{}}
	rec.api.ServeHTTP(w, req)
	if !json.Valid(w.body.Bytes()) {
		return errorBody("no valid answer from " + path)
	}
	return w.body.Bytes()
}

func errorBody(msg string) []byte {
	b, _ := json.Marshal(map[string]string{"error": msg})
	return b
}

// get makes a request, given as names and values, and records the answer. The
// answer goes into reply, if there is one; the error is the one it holds.
func (rec *recorder) get(reply interface{}, path string, params ...string) error {
	form := url.Values{}
	for i := 0; i+1 < len(params); i += 2 {
		form.Add(params[i], params[i+1])
	}
	key := rec.secrets.removeKnown(callKey(path, form)) // a database may be called like the password
	rec.mu.Lock()
	why, down := rec.down[form.Get("uri")]
	rec.mu.Unlock()
	var body []byte
	if down {
		body = errorBody(why)
	} else {
		body = rec.request(path, form)
	}

	body = explainInput.ReplaceAll(body, nil)
	clean, err := rec.secrets.clean(body)
	if err != nil {
		clean = errorBody("left out: " + err.Error())
	}

	var failure struct{ Error string }
	_ = json.Unmarshal(clean, &failure) // an array has no error
	rec.mu.Lock()
	rec.calls[key] = recordedCall{At: time.Now().UnixMilli(), Body: clean}
	if failure.Error != "" && !down && path != "/api/server/getparam" { // routers do not have the parameter
		rec.errors++
	}
	rec.mu.Unlock()
	if failure.Error != "" {
		debugLog("report: %s: %s", strings.ReplaceAll(key, "\n", " "), failure.Error)
		return errors.New(failure.Error)
	}
	if reply == nil {
		return nil
	}
	return json.Unmarshal(body, reply)
}

// lacks notes a missing part, and that its node or replica set is not to be
// asked again: that would take one timeout or one refused login each.
func (rec *recorder) lacks(node string, m missingPart) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if node != "" {
		rec.down[node] = m.Error
	}
	m.Part, m.Error = rec.secrets.removeKnown(m.Part), rec.secrets.cleanText(m.Error)
	rec.missing = append(rec.missing, m)
}

// status returns why the status of a replica set cannot be read, "" if it can.
func (rec *recorder) status(uri, set string) string {
	var sets []struct{ Error string }
	if err := json.Unmarshal(rec.request("/api/rs/status/all", url.Values{"uri": {uri}, "rs_uri": {set}}), &sets); err != nil || len(sets) == 0 {
		return "no valid answer"
	}
	return sets[0].Error
}

// refusal says in plain words why a replica set gives no data.
func refusal(failure string) (reason string, login bool) {
	switch {
	case !isAuthErr(errors.New(failure)):
		return "It could not be reached.", false
	case strings.Contains(strings.ToLower(failure), "not authorized"):
		return "The user has no right to read the status of the replica set there.", true
	}
	return "The login was refused.", true
}

// signIn finds out which replica sets of a sharded cluster can be read. Shards
// have users of their own, so it asks for another login where the given one does
// not do, and puts it into the URI of the node.
func (rec *recorder) signIn(uri string, nodes []NodeInfo) {
	failures := make([]string, len(nodes))
	var wg sync.WaitGroup
	for i, n := range nodes {
		if n.Role != "mongos" {
			wg.Add(1)
			go func() {
				defer wg.Done()
				failures[i] = rec.status(uri, n.URI)
			}()
		}
	}
	wg.Wait()

	var last login
	lastPart := ""
	for i, failure := range failures {
		if failure == "" {
			continue
		}
		n := &nodes[i]
		m := missingPart{Part: n.ID, Kind: "shard"}
		if n.Role == "configsvr" {
			m.Part, m.Kind = "config servers", "config servers"
		}
		reason, login := refusal(failure)
		for login && rec.ask != nil {
			l, ok := rec.ask(m.name(), reason, last, lastPart)
			if !ok {
				break
			}
			p, _ := splitURI(n.URI)
			own := applyShardCredentials(n.URI, map[string]shardCred{n.ID: {username: l.user, password: l.password, hosts: p.hostList()}})
			rec.secrets.addURI(own)
			failure = rec.status(uri, own)
			if reason, login = refusal(failure); !login {
				n.URI, last, lastPart = own, l, m.name()
			}
			if failure == "" {
				break
			}
		}
		if failure == "" {
			fmt.Fprintf(os.Stderr, "  Signed in to %s\n", m.name())
			continue
		}
		if login {
			reason += " No other credentials were given."
		}
		m.Reason, m.Error = reason, failure
		rec.lacks(n.URI, m)
		fmt.Fprintf(os.Stderr, "  Without %s: %s\n", m.name(), reason)
		if login && rec.ask == nil {
			fmt.Fprintln(os.Stderr, "  Run the report in a terminal to be asked for them")
		}
	}
}

// jobs is a list of requests that may run at the same time.
type jobs []func()

func (j *jobs) add(f func()) { *j = append(*j, f) }

func (j jobs) run(what string) {
	fmt.Fprintf(os.Stderr, "%s: %d requests\n", what, len(j))
	next := make(chan func())
	var wg sync.WaitGroup
	for i := 0; i < reportWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for f := range next {
				f()
			}
		}()
	}
	for _, f := range j {
		next <- f
	}
	close(next)
	wg.Wait()
}

func list(name string, values []string) (params []string) {
	for _, v := range values {
		params = append(params, name, v)
	}
	return params
}

// cluster makes the requests of every page, for all that can be chosen on it.
// What it asks for, and in which order lists are sent, follows the pages in
// templates/index.html. It returns the databases the report covers.
func (rec *recorder) cluster(uri string, oplogMinutes int) ([]string, error) {
	var topo struct {
		Type  string
		Nodes []NodeInfo
	}
	if err := rec.get(&topo, "/api/topology", "uri", uri); err != nil {
		return nil, fmt.Errorf("cannot connect: %w", err)
	}
	sharded := topo.Type == "sharded"
	if sharded {
		rec.signIn(uri, topo.Nodes)
	}
	var sets, shards, routers []string
	for _, n := range topo.Nodes {
		switch n.Role {
		case "mongos":
			routers = append(routers, n.URI)
		case "shard":
			shards = append(shards, n.URI)
			sets = append(sets, n.URI)
		case "configsvr":
			sets = append(sets, n.URI)
		}
	}
	routersSeen := routers
	if sharded && len(routers) == 0 {
		routersSeen = []string{uri}
	}

	var members []MemberNode
	_ = rec.get(&members, "/api/rs/members", append([]string{"uri", uri}, list("rs_uri", sets)...)...)
	var mongods []string
	for _, m := range members {
		if m.Role != "arbiter" {
			mongods = append(mongods, m.URI)
		}
	}
	if !sharded && len(members) == 0 {
		mongods = []string{uri}
		if topo.Type == "replicaset" {
			failure := rec.status(uri, uri)
			reason, _ := refusal(failure)
			rec.lacks("", missingPart{Part: "other members", Kind: "members", Reason: reason + " Only the member connected to is in the report.", Error: failure})
		}
	}
	// In the order of the instance selector
	var instances []string
	if sharded && len(routers) == 0 {
		instances = append(instances, uri)
	}
	instances = append(append(instances, mongods...), routers...)
	kind := map[string]string{"sharded": "Sharded cluster", "replicaset": "Replica set", "standalone": "Standalone server"}[topo.Type]
	fmt.Fprintf(os.Stderr, "%s, %d instances\n", kind, len(instances))

	// Every request to a node that is down would wait for the same timeout.
	var wg sync.WaitGroup
	for _, node := range instances {
		wg.Add(1)
		go func(node string) {
			defer wg.Done()
			var ping struct{ Error string }
			_ = json.Unmarshal(rec.request("/api/ping", url.Values{"uri": {node}}), &ping)
			if ping.Error != "" && node != uri {
				reason := "It could not be reached."
				if isAuthErr(errors.New(ping.Error)) {
					reason = "The login was refused."
				}
				rec.lacks(node, missingPart{Part: hostFromURI(node), Kind: "instance", Reason: reason, Error: ping.Error})
				fmt.Fprintf(os.Stderr, "  Without %s: %s\n", hostFromURI(node), reason)
			}
		}(node)
	}
	wg.Wait()

	// The rates of the topology come first, before the report adds load itself.
	var j jobs
	if sharded {
		j.add(func() {
			_ = rec.get(nil, "/api/flow", append([]string{"uri", uri}, list("node", routersSeen)...)...)
		})
	}
	flowSets := sets
	if !sharded {
		flowSets = []string{uri}
	}
	for _, set := range flowSets {
		if topo.Type == "standalone" {
			j.add(func() { _ = rec.get(nil, "/api/flow", "uri", uri, "node", uri) })
			continue
		}
		j.add(func() { _ = rec.get(nil, "/api/rs/config", "uri", set) })
		j.add(func() {
			var status []struct {
				Data struct {
					Members []struct {
						Name     string
						Health   float64
						StateStr string
					}
				}
			}
			_ = rec.get(&status, "/api/rs/status/all", "uri", uri, "rs_uri", set)
			params := []string{"uri", uri}
			for _, st := range status {
				for _, m := range st.Data.Members {
					if m.Health == 1 && m.StateStr != "ARBITER" {
						params = append(params, "node", deriveURI(set, m.Name, "directConnection=true"))
					}
				}
			}
			if len(params) > 2 {
				_ = rec.get(nil, "/api/flow", params...)
			}
		})
	}
	j.run("Topology")

	j = nil
	if topo.Type != "standalone" {
		j.add(func() {
			_ = rec.get(nil, "/api/rs/status/all", append([]string{"uri", uri}, list("rs_uri", sets)...)...)
		})
		j.add(func() {
			var oplogs []struct{ URI, Error string }
			_ = rec.get(&oplogs, "/api/db/oplog-stats", append([]string{"uri", uri}, list("rs_uri", flowSets)...)...)
			for _, o := range oplogs {
				for _, set := range flowSets { // the answer has the URI without its password
					if oplogMinutes > 0 && o.Error == "" && hostFromURI(set) == hostFromURI(o.URI) {
						_ = rec.get(nil, "/api/db/oplog-analyze", "uri", set, "minutes", strconv.Itoa(oplogMinutes), "limit", "25")
					}
				}
			}
		})
	}
	if sharded {
		j.add(func() { _ = rec.get(nil, "/api/sh/status", "uri", uri) })
	}
	j.add(func() {
		_ = rec.get(nil, "/api/search/status", append([]string{"uri", uri}, list("node", instances)...)...)
	})
	j.add(func() { _ = rec.get(nil, "/api/search/indexes", "uri", uri) })
	j.add(func() {
		params := []string{"uri", uri}
		add := func(id, role, node string) {
			params = append(params, "node_id", id, "node_role", role, "node_uri", node)
		}
		for _, m := range members {
			add(m.ID, m.Role, m.URI)
		}
		for _, n := range topo.Nodes {
			if n.Role == "mongos" {
				add(n.ID, n.Role, n.URI)
			}
		}
		if len(params) == 2 {
			add("standalone", "standalone", uri)
		}
		_ = rec.get(nil, "/api/db/security-status", params[2:]...)
	})
	for _, node := range append([]string{uri}, shards...) {
		j.add(func() { _ = rec.get(nil, "/api/user/connection-status", "uri", node) })
	}
	for _, node := range instances {
		for _, path := range []string{"/api/server/status", "/api/server/hostinfo", "/api/server/top-commands",
			"/api/server/memory", "/api/current-op"} {
			j.add(func() { _ = rec.get(nil, path, "uri", node) })
		}
		j.add(func() { _ = rec.get(nil, "/api/server/getparam", "uri", node, "param", "flowControlTargetLagSeconds") })
		j.add(func() { _ = rec.get(nil, "/api/db/log", "uri", node, "kind", "global") })
	}
	for _, node := range mongods {
		j.add(func() { _ = rec.get(nil, "/api/db/wiredtiger", "uri", node) })
	}
	j.run("Instances")

	var found []struct{ Name string }
	if err := rec.get(&found, "/api/db/stats", "uri", uri); err != nil {
		rec.lacks("", missingPart{Part: "databases", Kind: "databases", Reason: "They could not be listed.", Error: err.Error()})
	}
	dbs := []string{}
	j = nil
	var mu sync.Mutex
	var perCollection jobs
	for _, d := range found {
		db := d.Name
		if db == "config" || db == "local" || db == "__mdb_internal_search" {
			continue
		}
		dbs = append(dbs, rec.secrets.removeKnown(db))
		for _, node := range append([]string{uri}, shards...) {
			j.add(func() { _ = rec.get(nil, "/api/user/roles", "uri", node, "db", db) })
			j.add(func() { _ = rec.get(nil, "/api/user/users", "uri", node, "db", db) })
		}
		for _, node := range mongods {
			j.add(func() { _ = rec.get(nil, "/api/db/profiler-level", "uri", node, "db", db) })
			j.add(func() { _ = rec.get(nil, "/api/db/profiler-entries", "uri", node, "db", db, "limit", "100") })
		}
		j.add(func() {
			var colls []struct {
				Name      string
				IsSharded bool
			}
			_ = rec.get(&colls, "/api/db/coll-stats", "uri", uri, "db", db)
			mu.Lock()
			defer mu.Unlock()
			for _, c := range colls {
				perCollection.add(func() { _ = rec.get(nil, "/api/db/indexes", "uri", uri, "db", db, "collection", c.Name) })
				perCollection.add(func() { _ = rec.get(nil, "/api/search/indexes", "uri", uri, "db", db, "collection", c.Name) })
				if c.IsSharded {
					perCollection.add(func() { _ = rec.get(nil, "/api/db/chunk-distribution", "uri", uri, "ns", db+"."+c.Name) })
				}
			}
		})
	}
	j.run(fmt.Sprintf("%d databases", len(dbs)))
	perCollection.run("Collections")
	return dbs, nil
}

// embeddedReport is what the page template needs to become a report.
type embeddedReport struct {
	Target     string
	Data       template.HTML // base64 of the zstd-compressed JSON of reportData
	ConsoleCSS template.CSS  // with its fonts
}
