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

// Security posture report.

package main

import (
	"net/http"
	"sort"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ── Security Status ───────────────────────────────────────────────────────────
// Per-node authentication posture (is access control enabled?) plus
// authentication-mechanism usage counters from serverStatus. Works for
// standalone, replica set, and sharded topologies: the frontend passes the set
// of nodes to inspect via node_uri[]/node_id[]/node_role[]; if none are given
// we fall back to the single connection URI (standalone).

type SecMechStat struct {
	Mechanism         string `json:"mechanism"`
	AuthReceived      int64  `json:"authReceived"`
	AuthSuccessful    int64  `json:"authSuccessful"`
	SpecReceived      int64  `json:"specReceived"`
	SpecSuccessful    int64  `json:"specSuccessful"`
	ClusterReceived   int64  `json:"clusterReceived"`
	ClusterSuccessful int64  `json:"clusterSuccessful"`
}

type SecNode struct {
	ID              string        `json:"id"`
	Role            string        `json:"role"`
	Host            string        `json:"host"`
	AuthEnabled     bool          `json:"authEnabled"`
	Authorization   string        `json:"authorization"`
	KeyFile         bool          `json:"keyFile"`
	ClusterAuthMode string        `json:"clusterAuthMode"`
	TLSMode         string        `json:"tlsMode"`
	Detected        string        `json:"detected"`
	Version         string        `json:"version"`
	Mechanisms      []SecMechStat `json:"mechanisms"`
	Error           string        `json:"error,omitempty"`
}

func handleSecurityStatus(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	shardCreds := parseShardCredentials(r)

	ids := r.Form["node_id"]
	roles := r.Form["node_role"]
	uris := r.Form["node_uri"]

	type target struct{ id, role, uri string }
	var targets []target
	for i, u := range uris {
		if strings.TrimSpace(u) == "" {
			continue
		}
		t := target{uri: u}
		if i < len(ids) {
			t.id = ids[i]
		}
		if i < len(roles) {
			t.role = roles[i]
		}
		targets = append(targets, t)
	}
	// Standalone / fallback: no node list supplied → inspect the connection URI.
	if len(targets) == 0 {
		if u := formURI(r); u != "" {
			targets = append(targets, target{id: "standalone", role: "standalone", uri: u})
		}
	}
	if len(targets) == 0 {
		jsonErr(w, "uri required", 400)
		return
	}

	var mu sync.Mutex
	var nodes []SecNode
	var wg sync.WaitGroup

	for _, t := range targets {
		wg.Add(1)
		go func(t target) {
			defer wg.Done()
			finalURI := applyShardCredentials(t.uri, shardCreds)
			node := SecNode{
				ID: t.id, Role: t.role, Host: hostFromURI(t.uri),
				Authorization: "<not set>", Mechanisms: []SecMechStat{},
			}
			if node.ID == "" {
				node.ID = node.Host
			}

			// ── Authentication posture via getCmdLineOpts ──
			opts, err := runCmd(finalURI, "admin", bson.D{{Key: "getCmdLineOpts", Value: 1}})
			if err != nil {
				if isAuthErr(err) {
					// The command itself is gated → access control IS enabled.
					node.AuthEnabled = true
					node.Authorization = "enabled (inferred)"
					node.Detected = "command blocked — authentication required"
				} else {
					node.Error = err.Error()
					mu.Lock()
					nodes = append(nodes, node)
					mu.Unlock()
					return
				}
			} else {
				hasAuthFlag := false
				for _, a := range toSlice(opts["argv"]) {
					if s, _ := a.(string); s == "--auth" {
						hasAuthFlag = true
					}
				}
				if parsed := toMap(opts["parsed"]); parsed != nil {
					if sec := toMap(parsed["security"]); sec != nil {
						if az, ok := sec["authorization"].(string); ok && az != "" {
							node.Authorization = az
							if strings.EqualFold(az, "enabled") {
								node.AuthEnabled = true
								node.Detected = "security.authorization = enabled"
							}
						}
						if kf, ok := sec["keyFile"].(string); ok && kf != "" {
							node.KeyFile = true
							if !node.AuthEnabled {
								node.AuthEnabled = true
								node.Detected = "security.keyFile set (internal auth)"
							}
						}
						if cam, ok := sec["clusterAuthMode"].(string); ok {
							node.ClusterAuthMode = cam
							// Like keyFile, x.509 internal auth implies --auth.
							if strings.Contains(strings.ToLower(cam), "x509") && !node.AuthEnabled {
								node.AuthEnabled = true
								node.Detected = "security.clusterAuthMode = " + cam + " (internal auth)"
							}
						}
						if t, _ := sec["transitionToAuth"].(bool); t {
							node.AuthEnabled = false
							node.Authorization = "transitionToAuth"
							node.Detected = "transitionToAuth is on — unauthenticated connections are still accepted"
						}
					}
					// TLS / SSL mode (bonus security context)
					if net := toMap(parsed["net"]); net != nil {
						if tls := toMap(net["tls"]); tls != nil {
							if m, ok := tls["mode"].(string); ok {
								node.TLSMode = m
							}
						}
						if node.TLSMode == "" {
							if ssl := toMap(net["ssl"]); ssl != nil {
								if m, ok := ssl["mode"].(string); ok {
									node.TLSMode = m
								}
							}
						}
					}
				}
				if !node.AuthEnabled && hasAuthFlag && node.Detected == "" {
					node.AuthEnabled = true
					node.Detected = "--auth command-line flag"
				}
				if !node.AuthEnabled && node.Detected == "" {
					node.Detected = "no access control configured"
				}
			}

			// ── Mechanism usage + version via serverStatus ──
			if ss, err2 := runCmd(finalURI, "admin", bson.D{{Key: "serverStatus", Value: 1}}); err2 == nil {
				if v, ok := ss["version"].(string); ok {
					node.Version = v
				}
				if sec := toMap(ss["security"]); sec != nil {
					if auth := toMap(sec["authentication"]); auth != nil {
						if mechs := toMap(auth["mechanisms"]); mechs != nil {
							names := make([]string, 0, len(mechs))
							for name := range mechs {
								names = append(names, name)
							}
							sort.Strings(names)
							for _, name := range names {
								md := toMap(mechs[name])
								if md == nil {
									continue
								}
								ms := SecMechStat{Mechanism: name}
								if a := toMap(md["authenticate"]); a != nil {
									ms.AuthReceived = toInt64(a["received"])
									ms.AuthSuccessful = toInt64(a["successful"])
								}
								if sp := toMap(md["speculativeAuthenticate"]); sp != nil {
									ms.SpecReceived = toInt64(sp["received"])
									ms.SpecSuccessful = toInt64(sp["successful"])
								}
								if cl := toMap(md["clusterAuthenticate"]); cl != nil {
									ms.ClusterReceived = toInt64(cl["received"])
									ms.ClusterSuccessful = toInt64(cl["successful"])
								}
								node.Mechanisms = append(node.Mechanisms, ms)
							}
						}
					}
				}
			}

			mu.Lock()
			nodes = append(nodes, node)
			mu.Unlock()
		}(t)
	}
	wg.Wait()
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	jsonOK(w, map[string]interface{}{"nodes": nodes})
}
