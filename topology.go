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

// Cluster topology discovery and replica-set member enumeration.

package main

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ── topology (continued) ───────────────────────────────────────────────────────

// NodeInfo describes one addressable group in the cluster.
type NodeInfo struct {
	ID   string `json:"id"`   // human label: "shard01", "configsvr", "mongos-0"
	Role string `json:"role"` // "shard" | "configsvr" | "mongos"
	URI  string `json:"uri"`  // connection URI
}

// probeMongosReachable attempts a connect + ping with a hard deadline.
// It never touches the shared client cache — it is fire-and-forget probing only.
func probeMongosReachable(uri string, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	opts := options.Client().
		ApplyURI(uri).
		SetServerSelectionTimeout(timeout).
		SetConnectTimeout(timeout)
	c, err := mongo.Connect(opts)
	if err != nil {
		return false
	}
	defer func() { _ = c.Disconnect(context.Background()) }()
	return c.Ping(ctx, nil) == nil
}

// discoverMongosIPs runs a $currentOp aggregation on the config-server primary
// to collect the IP addresses of all currently-connected mongos processes.
// This is the fallback when config.mongos contains hostnames that are not
// reachable from the machine running MClusterAdmin.
func discoverMongosIPs(cfgURI string) ([]string, error) {
	c, err := getClient(cfgURI)
	if err != nil {
		return nil, fmt.Errorf("discoverMongosIPs: cannot connect to config server: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// The TaskExecutorPool connections are the internal mongos → configsvr links.
	pipeline := mongo.Pipeline{
		{
			{Key: "$currentOp", Value: bson.D{
				{Key: "allUsers", Value: true},
				{Key: "idleConnections", Value: true},
			}},
		},
		{
			{Key: "$match", Value: bson.D{
				{Key: "clientMetadata.driver.name", Value: bson.Regex{
					Pattern: `^NetworkInterfaceTL-TaskExecutorPool`,
					Options: "",
				}},
			}},
		},
		{
			{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 0},
				{Key: "ip", Value: bson.D{
					{Key: "$arrayElemAt", Value: bson.A{
						bson.D{{Key: "$split", Value: bson.A{"$client", ":"}}},
						0,
					}},
				}},
			}},
		},
		{
			{Key: "$group", Value: bson.D{{Key: "_id", Value: "$ip"}}},
		},
	}

	cursor, err := c.Database("admin").Aggregate(ctx, pipeline)
	if err != nil {
		return nil, fmt.Errorf("discoverMongosIPs: aggregation failed: %w", err)
	}
	defer cursor.Close(ctx)

	var ips []string
	for cursor.Next(ctx) {
		var doc bson.D
		if err2 := cursor.Decode(&doc); err2 != nil {
			continue
		}
		for _, e := range doc {
			if e.Key == "_id" {
				if ip, ok := e.Value.(string); ok && ip != "" {
					ips = append(ips, ip)
				}
			}
		}
	}
	return ips, cursor.Err()
}

// splitRSHost splits the "rsName/host1,host2" notation used by listShards and
// --configdb.
func splitRSHost(s string) (rsName, hosts string) {
	if name, h, ok := strings.Cut(s, "/"); ok {
		return name, h
	}
	return "", s
}

// rsURI builds the URI of a replica set given in "rsName/hosts" notation,
// with the seed's credentials and TLS options.
func rsURI(seed, rsHost string) string {
	rsName, hosts := splitRSHost(rsHost)
	if rsName == "" {
		return deriveURI(seed, hosts)
	}
	return deriveURI(seed, hosts, "replicaSet="+rsName)
}

// discoverTopology inspects a mongos and returns all node groups.
// Returns an error if the URI is not a mongos (so caller knows it's a plain RS).
func discoverTopology(mongosURI string) ([]NodeInfo, error) {
	shRes, err := runCmd(mongosURI, "admin", bson.D{{Key: "listShards", Value: 1}})
	if err != nil {
		return nil, err
	}

	var nodes []NodeInfo
	shardSets := map[string]bool{}

	// 1. Shard replica sets
	for _, s := range toSlice(shRes["shards"]) {
		m := toMap(s)
		if m == nil {
			continue
		}
		id, _ := m["_id"].(string)
		host, _ := m["host"].(string)
		if name, _ := splitRSHost(host); name != "" {
			shardSets[name] = true
		}
		nodes = append(nodes, NodeInfo{ID: id, Role: "shard", URI: rsURI(mongosURI, host)})
	}

	// 2. Config server RS — from getCmdLineOpts --configdb
	cfgHost := ""
	if opts, err2 := runCmd(mongosURI, "admin", bson.D{{Key: "getCmdLineOpts", Value: 1}}); err2 == nil {
		if parsed := toMap(opts["parsed"]); parsed != nil {
			if sharding := toMap(parsed["sharding"]); sharding != nil {
				if cs, _ := sharding["configDB"].(string); cs != "" {
					cfgHost = cs
				}
			}
		}
	}
	// Fallback: admin.system.version shardingVersion doc
	if cfgHost == "" {
		if vDoc, err2 := runCmd(mongosURI, "admin", bson.D{
			{Key: "find", Value: "system.version"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: "shardingVersion"}}},
		}); err2 == nil {
			if cursor := toMap(vDoc["cursor"]); cursor != nil {
				for _, row := range toSlice(cursor["firstBatch"]) {
					if doc := toMap(row); doc != nil {
						if cs, _ := doc["configsvrConnectionString"].(string); cs != "" {
							cfgHost = cs
						}
					}
				}
			}
		}
	}
	cfgURI := ""
	if cfgHost != "" {
		cfgURI = rsURI(mongosURI, cfgHost)
	}
	// MongoDB 8.0+ can run the config servers as a shard ("config shard"); that
	// replica set is already in the list and must not be counted twice.
	if name, _ := splitRSHost(cfgHost); cfgURI != "" && !shardSets[name] {
		nodes = append(nodes, NodeInfo{ID: "configsvr", Role: "configsvr", URI: cfgURI})
	}

	// 3. Mongos instances — from config.mongos collection
	//
	// Some environments advertise hostnames that are not resolvable from the
	// machine running MClusterAdmin (e.g. internal Kubernetes pod names).  We
	// therefore probe each hostname with a 1-second hard timeout and, for any
	// that fail, fall back to IP-address discovery via a $currentOp aggregation
	// executed on the config-server primary.

	type mongosCandidate struct {
		id   string
		host string // "hostname:port" as stored in config.mongos._id
	}
	var candidates []mongosCandidate

	if mRes, err2 := runCmd(mongosURI, "config", bson.D{
		{Key: "find", Value: "mongos"},
		{Key: "limit", Value: 50},
	}); err2 == nil {
		if cursor := toMap(mRes["cursor"]); cursor != nil {
			for i, row := range toSlice(cursor["firstBatch"]) {
				m := toMap(row)
				if m == nil {
					continue
				}
				host, _ := m["_id"].(string)
				candidates = append(candidates, mongosCandidate{
					id:   fmt.Sprintf("mongos-%d", i),
					host: host,
				})
			}
		}
	}

	// Probe all candidate mongos concurrently with a 1-second deadline.
	type probeResult struct {
		candidate mongosCandidate
		reachable bool
	}
	probeResults := make([]probeResult, len(candidates))
	var probeWG sync.WaitGroup
	for i, cand := range candidates {
		probeWG.Add(1)
		go func(i int, cand mongosCandidate) {
			defer probeWG.Done()
			probeURI := deriveURI(mongosURI, cand.host)
			ok := probeMongosReachable(probeURI, 1*time.Second)
			if !ok {
				debugLog("mongos %s unreachable via hostname — will attempt IP fallback", cand.host)
			}
			probeResults[i] = probeResult{candidate: cand, reachable: ok}
		}(i, cand)
	}
	probeWG.Wait()

	// Partition into reachable (add immediately) and failed (need IP fallback).
	var failedCandidates []mongosCandidate
	failedPortSet := map[string]bool{}
	var failedPorts []string

	for _, pr := range probeResults {
		if pr.reachable {
			nodes = append(nodes, NodeInfo{
				ID:   pr.candidate.id,
				Role: "mongos",
				URI:  deriveURI(mongosURI, pr.candidate.host),
			})
		} else {
			failedCandidates = append(failedCandidates, pr.candidate)
			p := extractPort(pr.candidate.host)
			if !failedPortSet[p] {
				failedPortSet[p] = true
				failedPorts = append(failedPorts, p)
			}
		}
	}

	// IP-fallback: if any hostname was unreachable AND we have the config-server
	// URI, ask the config primary which IPs are currently connected as mongos.
	if len(failedCandidates) > 0 && cfgURI != "" {
		fallbackIPs, ipErr := discoverMongosIPs(cfgURI)
		if ipErr != nil {
			debugLog("mongos IP fallback aggregation error: %v", ipErr)
		} else {
			debugLog("mongos IP fallback: discovered %d IP(s): %v", len(fallbackIPs), fallbackIPs)
		}

		// Try every discovered IP with every port of the failed set: several
		// mongos may share one host. Each IP:port that answers stands in for
		// one failed entry with the same port, which keeps the IDs stable.
		type probe struct{ uri, port string }
		var probes []probe
		for _, ip := range fallbackIPs {
			for _, port := range failedPorts {
				probes = append(probes, probe{deriveURI(mongosURI, ip+":"+port), port})
			}
		}
		up := make([]bool, len(probes))
		var wg sync.WaitGroup
		for i, p := range probes {
			wg.Add(1)
			go func(i int, uri string) {
				defer wg.Done()
				up[i] = probeMongosReachable(uri, 1*time.Second)
			}(i, p.uri)
		}
		wg.Wait()

		used := make([]bool, len(failedCandidates))
		for i, p := range probes {
			if !up[i] {
				continue
			}
			for j, cand := range failedCandidates {
				if !used[j] && extractPort(cand.host) == p.port {
					used[j] = true
					debugLog("mongos IP fallback: %s stands in for %s (id=%s)", maskURI(p.uri), cand.host, cand.id)
					nodes = append(nodes, NodeInfo{ID: cand.id, Role: "mongos", URI: p.uri})
					break
				}
			}
		}
	}

	// Pre-connect all RS URIs in background
	for _, n := range nodes {
		if n.Role != "mongos" {
			go func(u string) { _, _ = getClient(u) }(n.URI)
		}
	}
	return nodes, nil
}

func handleTopology(w http.ResponseWriter, r *http.Request) {
	uri := formURI(r)
	hello, err := runCmd(uri, "admin", bson.D{{Key: "hello", Value: 1}})
	if err != nil {
		// Servers older than 4.4.2 only know the legacy name.
		hello, err = runCmd(uri, "admin", bson.D{{Key: "isMaster", Value: 1}})
	}
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	if msg, _ := hello["msg"].(string); msg == "isdbgrid" {
		nodes, err := discoverTopology(uri)
		if err != nil {
			jsonErr(w, "cannot list the shards of this cluster: "+err.Error(), 500)
			return
		}
		jsonOK(w, map[string]interface{}{"type": "sharded", "nodes": nodes, "mongosURI": uri})
		return
	}
	kind := "standalone"
	if set, _ := hello["setName"].(string); set != "" {
		kind = "replicaset"
	}
	jsonOK(w, map[string]interface{}{"type": kind, "nodes": []interface{}{}})
}

// ── Individual RS member enumeration ─────────────────────────────────────────
// Returns a flat list of {id, role, uri} for every individual mongod host
// reachable from the known RS URIs — so the frontend can build a per-host selector.

type MemberNode struct {
	ID   string `json:"id"`
	Role string `json:"role"` // "shard-primary", "shard-secondary", "configsvr-primary", etc.
	URI  string `json:"uri"`  // direct single-host URI: mongodb://host:port
	RS   string `json:"rs"`   // replica set name
}

func handleRsMembers(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	rsURIs := r.Form["rs_uri"]
	if len(rsURIs) == 0 {
		rsURIs = []string{formURI(r)}
	}

	// Parse per-shard credentials from form
	shardCreds := parseShardCredentials(r)

	var mu sync.Mutex
	var members []MemberNode
	var wg sync.WaitGroup

	for _, rsURI := range rsURIs {
		wg.Add(1)
		go func(rsURI string) {
			defer wg.Done()
			// Apply shard-specific credentials if available
			finalURI := applyShardCredentials(rsURI, shardCreds)

			// Get role from topology nodes if possible
			res, err := runCmd(finalURI, "admin", bson.D{{Key: "replSetGetStatus", Value: 1}})
			if err != nil {
				return
			}
			rsName, _ := res["set"].(string)
			for _, m := range toSlice(res["members"]) {
				mm := toMap(m)
				if mm == nil {
					continue
				}
				name, _ := mm["name"].(string)
				stateStr, _ := mm["stateStr"].(string)
				if name == "" {
					continue
				}
				role := strings.ToLower(stateStr) // "primary", "secondary", etc.
				// directConnection=true forces the driver to talk to THIS specific
				// host and not re-route to the primary. Essential for per-member
				// serverStatus (e.g. flow control enabled differs per member).
				directURI := deriveURI(finalURI, name, "directConnection=true")
				mu.Lock()
				members = append(members, MemberNode{
					ID:   rsName + "/" + name,
					Role: role,
					URI:  directURI,
					RS:   rsName,
				})
				mu.Unlock()
			}
		}(rsURI)
	}
	wg.Wait()
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	jsonOK(w, members)
}

// extractPort returns the port number from a "host:port" string.
// Returns "27017" as default if no port is found.
func extractPort(hostport string) string {
	// Strip any leading mongodb:// and credentials
	s := hostport
	if idx := strings.Index(s, "://"); idx >= 0 {
		s = s[idx+3:]
	}
	if atIdx := strings.Index(s, "@"); atIdx >= 0 {
		s = s[atIdx+1:]
	}
	// Strip query string / path
	if slashIdx := strings.Index(s, "/"); slashIdx >= 0 {
		s = s[:slashIdx]
	}
	if colonIdx := strings.LastIndex(s, ":"); colonIdx >= 0 {
		return s[colonIdx+1:]
	}
	return "27017"
}
