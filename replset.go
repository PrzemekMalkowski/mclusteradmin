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

// Replica-set status, configuration and flow control.

package main

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ── RS Status (fan-out, RS nodes only — never mongos) ─────────────────────────

func handleAllRsStatus(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	rsURIs := r.Form["rs_uri"] // only RS URIs sent by frontend
	if len(rsURIs) == 0 {
		// Plain RS mode: use the primary URI directly
		rsURIs = []string{formURI(r)}
	}

	// Parse per-shard credentials from form
	shardCreds := parseShardCredentials(r)

	type rsResult struct {
		ShardID string                 `json:"shardId"`
		URI     string                 `json:"uri"`
		Data    map[string]interface{} `json:"data,omitempty"`
		Error   string                 `json:"error,omitempty"`
		Nodes   map[string]string      `json:"nodes,omitempty"`  // Kubernetes node by member, where the tags tell
		Shared  []sharedNode           `json:"shared,omitempty"` // those that run several members
	}

	var mu sync.Mutex
	var results []rsResult
	var wg sync.WaitGroup
	seen := map[string]bool{}

	for _, u := range rsURIs {
		if seen[u] {
			continue
		}
		seen[u] = true
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			// Apply shard-specific credentials if available
			finalURI := applyShardCredentials(u, shardCreds)

			res, err := runCmd(finalURI, "admin", bson.D{{Key: "replSetGetStatus", Value: 1}})
			rr := rsResult{URI: u}
			if err != nil {
				rr.Error = err.Error()
				rr.ShardID = extractShardID(u)
				// Detect authentication errors
				if isAuthErr(err) {
					debugLog("Auth failed on shard: %s", maskURI(u))
				}
			} else {
				if set, ok := res["set"].(string); ok {
					rr.ShardID = set
				} else {
					rr.ShardID = extractShardID(u)
				}
				trustMembers(res)
				rr.Data = res
				// Only the configuration has the tags of the members.
				if cfg, err := runCmd(finalURI, "admin", bson.D{{Key: "replSetGetConfig", Value: 1}}); err == nil {
					rr.Nodes, rr.Shared = kubernetesNodes(toMap(cfg["config"]))
				}
			}
			mu.Lock()
			results = append(results, rr)
			mu.Unlock()
		}(u)
	}
	wg.Wait()
	sort.Slice(results, func(i, j int) bool { return results[i].ShardID < results[j].ShardID })
	jsonOK(w, results)
}

// nodeTag is the member tag in which Percona Operator for MongoDB keeps the name
// of the Kubernetes node that runs the member.
const nodeTag = "nodeName"

// sharedNode is a Kubernetes node that runs several members of a replica set.
type sharedNode struct {
	Node      string   `json:"node"`
	Members   []string `json:"members"`
	Voters    int      `json:"voters"`    // how many of these members vote
	AllVoters int      `json:"allVoters"` // how many vote in the set
	Critical  bool     `json:"critical"`  // without the node there is no majority, and so no primary
}

// kubernetesNodes tells on which Kubernetes node each member of a replica set
// runs, and which nodes run more than one of them.
func kubernetesNodes(cfg map[string]interface{}) (map[string]string, []sharedNode) {
	nodes := map[string]string{}
	byNode := map[string]*sharedNode{}
	allVoters := 0
	for _, v := range toSlice(cfg["members"]) {
		m := toMap(v)
		votes := 1
		if n, ok := m["votes"]; ok {
			votes = int(toInt64(n))
		}
		allVoters += votes
		host, _ := m["host"].(string)
		node, _ := toMap(m["tags"])[nodeTag].(string)
		if host == "" || node == "" {
			continue
		}
		nodes[host] = node
		if byNode[node] == nil {
			byNode[node] = &sharedNode{Node: node}
		}
		byNode[node].Members = append(byNode[node].Members, host)
		byNode[node].Voters += votes
	}
	var shared []sharedNode
	for _, n := range byNode {
		if len(n.Members) > 1 {
			n.AllVoters = allVoters
			n.Critical = allVoters-n.Voters < allVoters/2+1
			shared = append(shared, *n)
		}
	}
	sort.Slice(shared, func(i, j int) bool { return shared[i].Node < shared[j].Node })
	return nodes, shared
}

// ── RS Config ─────────────────────────────────────────────────────────────────

func handleRsConfig(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	originalUri := uri // Keep original for error reporting

	res, err := runCmd(uri, "admin", bson.D{{Key: "replSetGetConfig", Value: 1}})
	if err != nil {
		// Check if it's an auth error
		if isAuthErr(err) {
			shardID := extractShardID(originalUri)
			jsonErrWithShard(w, err.Error(), shardID, originalUri, 401)
			return
		}
		jsonErr(w, err.Error(), 500)
		return
	}
	if cfg, ok := res["config"]; ok {
		jsonOK(w, cfg)
		return
	}
	jsonOK(w, res)
}

// ── Flow Control — setParameter on individual mongod (not mongos) ─────────────

func handleFlowControl(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	enable := r.FormValue("enable")        // "true" | "false" | ""
	lagStr := r.FormValue("targetLagSecs") // "" or integer string

	// MongoDB 4.2+: enableFlowControl and flowControlTargetLagSeconds are
	// top-level setParameter keys, not nested under "flowControl".
	cmd := bson.D{{Key: "setParameter", Value: 1}}
	if enable != "" {
		cmd = append(cmd, bson.E{Key: "enableFlowControl", Value: enable == "true"})
	}
	if lagStr != "" {
		lag, err := strconv.Atoi(lagStr)
		if err != nil || lag < 1 {
			jsonErr(w, "targetLagSecs must be a positive integer", 400)
			return
		}
		cmd = append(cmd, bson.E{Key: "flowControlTargetLagSeconds", Value: lag})
	}
	if len(cmd) == 1 {
		jsonErr(w, "no parameters specified", 400)
		return
	}
	res, err := runWriteCmd(uri, "admin", cmd)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, res)
}

// ── Patch RS member ───────────────────────────────────────────────────────────

func handlePatchMember(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		jsonErr(w, "POST only", 405)
		return
	}
	uri := formURI(r)
	memberID, err := strconv.ParseInt(strings.TrimSpace(r.FormValue("member_id")), 10, 64)
	if err != nil {
		jsonErr(w, "member_id required", 400)
		return
	}

	// Validate everything up front: a value that silently degrades to 0 would
	// strip a member of its vote or its chance to become primary.
	changes := bson.D{}
	if v := strings.TrimSpace(r.FormValue("priority")); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || !(f >= 0 && f <= 1000) {
			jsonErr(w, "priority must be a number between 0 and 1000", 400)
			return
		}
		changes = append(changes, bson.E{Key: "priority", Value: f})
	}
	if v := strings.TrimSpace(r.FormValue("hidden")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			jsonErr(w, "hidden must be true or false", 400)
			return
		}
		changes = append(changes, bson.E{Key: "hidden", Value: b})
	}
	if v := strings.TrimSpace(r.FormValue("votes")); v != "" {
		if v != "0" && v != "1" {
			jsonErr(w, "votes must be 0 or 1", 400)
			return
		}
		changes = append(changes, bson.E{Key: "votes", Value: int32(v[0] - '0')})
	}
	if v := strings.TrimSpace(r.FormValue("secondaryDelaySecs")); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			jsonErr(w, "secondaryDelaySecs must be a non-negative integer", 400)
			return
		}
		changes = append(changes, bson.E{Key: "secondaryDelaySecs", Value: n})
	}
	if len(changes) == 0 {
		jsonErr(w, "nothing to change", 400)
		return
	}

	cfgResp, err := runCmdRaw(uri, "admin", bson.D{{Key: "replSetGetConfig", Value: 1}}, defaultCmdTimeout)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	// The config is edited in place, as BSON, so that types this tool does not
	// know about (tags, settings, electionId…) go back exactly as they came.
	cfg, _ := lookup(cfgResp, "config").(bson.D)
	members, _ := lookup(cfg, "members").(bson.A)
	found := false
	for i := range members {
		m, _ := members[i].(bson.D)
		if m == nil || toInt64(lookup(m, "_id")) != memberID {
			continue
		}
		for _, ch := range changes {
			// MongoDB 5.0 renamed slaveDelay; older servers reject the new name.
			if ch.Key == "secondaryDelaySecs" && lookup(m, "slaveDelay") != nil {
				ch.Key = "slaveDelay"
			}
			m = setField(m, ch.Key, ch.Value)
		}
		members[i] = m
		found = true
	}
	if !found {
		jsonErr(w, "member not found", 404)
		return
	}
	cfg = setField(cfg, "version", toInt64(lookup(cfg, "version"))+1)
	if _, err := runWriteCmd(uri, "admin", bson.D{{Key: "replSetReconfig", Value: cfg}}); err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, map[string]string{"ok": "1", "message": fmt.Sprintf("Member %d reconfigured", memberID)})
}
