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

// Current operations and killOp.

package main

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ── Current ops ───────────────────────────────────────────────────────────────

func handleCurrentOp(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pipeline := bson.A{
		bson.D{{Key: "$currentOp", Value: bson.D{
			{Key: "allUsers", Value: true},
			{Key: "idleConnections", Value: true},
			{Key: "idleCursors", Value: true},
			{Key: "idleSessions", Value: true},
			{Key: "localOps", Value: true},
		}}},
	}
	cursor, err := c.Database("admin").Aggregate(ctx, pipeline)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	defer cursor.Close(ctx)
	var rawOps []bson.D
	if err := cursor.All(ctx, &rawOps); err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ops := make([]interface{}, len(rawOps))
	for i, op := range rawOps {
		ops[i] = bsonToOrdered(op)
	}
	jsonOK(w, map[string]interface{}{"inprog": ops, "ok": 1})
}

// ── Kill Op ───────────────────────────────────────────────────────────────────

// handleKillOp kills one or more operations.
//
// Single kill:  POST /api/kill-op  uri=... opid=<number>
// Batch kill:   POST /api/kill-op  uri=... batch=true  [filter params below]
//
//	op=<find|command|...>   — optional op type filter
//	ns=<db.coll>            — optional namespace filter
//	min_secs=<N>            — only kill if running >= N seconds (default 0)
//	app=<appName>           — optional app name filter
//	dry_run=true            — only return the matching operations
//
// Returns { killed: N, errors: [...] }
func handleKillOp(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// ── Single kill ──────────────────────────────────────────────────────────
	if r.FormValue("batch") != "true" {
		opidStr := strings.TrimSpace(r.FormValue("opid"))
		if opidStr == "" {
			jsonErr(w, "opid required", 400)
			return
		}
		var opid interface{}
		// mongos opids look like "shard01:1234". A shard name may start with a
		// digit, so the whole string has to parse as a number.
		if n, e := strconv.ParseInt(opidStr, 10, 64); e == nil {
			opid = n
		} else {
			opid = opidStr // string opid for mongos
		}
		err = c.Database("admin").RunCommand(ctx, bson.D{{Key: "killOp", Value: 1}, {Key: "op", Value: opid}}).Err()
		if err != nil {
			jsonErr(w, err.Error(), 500)
			return
		}
		jsonOK(w, map[string]interface{}{"killed": 1, "opid": opidStr})
		return
	}

	// ── Batch kill ───────────────────────────────────────────────────────────
	// First fetch current ops
	pipeline := bson.A{
		bson.D{{Key: "$currentOp", Value: bson.D{
			{Key: "allUsers", Value: true},
			{Key: "idleConnections", Value: false},
			{Key: "localOps", Value: true},
		}}},
	}
	cur, err := c.Database("admin").Aggregate(ctx, pipeline)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	defer cur.Close(ctx)

	var rawOps []bson.D
	if err := cur.All(ctx, &rawOps); err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	// Parse filter params
	filterOp := strings.TrimSpace(r.FormValue("op"))
	filterNs := strings.TrimSpace(r.FormValue("ns"))
	filterApp := strings.TrimSpace(r.FormValue("app"))
	minSecsStr := strings.TrimSpace(r.FormValue("min_secs"))
	minSecs := int64(0)
	if minSecsStr != "" {
		n, err := strconv.ParseInt(minSecsStr, 10, 64)
		if err != nil || n < 0 {
			// Falling back to 0 here would kill far more than was asked for.
			jsonErr(w, "min_secs must be a non-negative integer", 400)
			return
		}
		minSecs = n
	}

	debugLog("handleKillOp batch: op=%q ns=%q app=%q min_secs=%d", filterOp, filterNs, filterApp, minSecs)

	dryRun := r.FormValue("dry_run") == "true"
	matched := []map[string]interface{}{}
	killed := 0
	errors := []string{}

	for _, rawOp := range rawOps {
		op := docToMap(rawOp)
		if isInternalOp(op) {
			continue
		}

		// Apply filters
		opType, _ := op["op"].(string)
		ns, _ := op["ns"].(string)
		appName, _ := op["appName"].(string)
		if appName == "" {
			appName, _ = toMap(toMap(op["clientMetadata"])["application"])["name"].(string)
		}
		secs := toInt64(op["secs_running"])

		if filterOp != "" && !strings.EqualFold(opType, filterOp) {
			continue
		}
		if filterNs != "" && !strings.Contains(ns, filterNs) {
			continue
		}
		if filterApp != "" && !strings.Contains(appName, filterApp) {
			continue
		}
		if secs < minSecs {
			continue
		}

		// Get opid
		var opid interface{}
		switch v := op["opid"].(type) {
		case int32:
			opid = int64(v)
		case int64:
			opid = v
		case float64:
			opid = int64(v)
		case string:
			opid = v
		default:
			continue
		}

		if dryRun {
			matched = append(matched, map[string]interface{}{
				"opid": opid, "op": opType, "ns": ns, "secs_running": secs, "appName": appName,
			})
			continue
		}

		debugLog("handleKillOp: killing op %v (type=%s ns=%s secs=%d)", opid, opType, ns, secs)

		killErr := c.Database("admin").RunCommand(ctx,
			bson.D{{Key: "killOp", Value: 1}, {Key: "op", Value: opid}},
		).Err()
		if killErr != nil {
			errors = append(errors, fmt.Sprintf("opid %v: %s", opid, killErr.Error()))
		} else {
			killed++
		}
	}

	if dryRun {
		jsonOK(w, map[string]interface{}{"matched": matched})
		return
	}
	jsonOK(w, map[string]interface{}{"killed": killed, "errors": errors})
}

// isInternalOp reports whether an operation belongs to the server itself or to
// this tool. Batch kill must leave those alone: with loose filters it would
// otherwise interrupt replication, the balancer and its own $currentOp.
func isInternalOp(op map[string]interface{}) bool {
	if active, ok := op["active"].(bool); ok && !active {
		return true
	}
	// Background threads have no client; replication and mongos/shard traffic
	// comes from NetworkInterfaceTL drivers or runs as __system.
	_, hasClient := op["client"]
	_, viaMongos := op["client_s"]
	if !hasClient && !viaMongos {
		return true
	}
	if driver, _ := toMap(toMap(op["clientMetadata"])["driver"])["name"].(string); strings.HasPrefix(driver, "NetworkInterface") && !viaMongos {
		return true
	}
	for _, u := range toSlice(op["effectiveUsers"]) {
		if name, _ := toMap(u)["user"].(string); name == "__system" {
			return true
		}
	}
	if ns, _ := op["ns"].(string); ns == "local.oplog.rs" {
		return true
	}
	cmd := toMap(op["command"])
	if cmd["hello"] != nil || cmd["isMaster"] != nil || cmd["ismaster"] != nil || cmd["currentOp"] != nil {
		return true
	}
	if stages := toSlice(cmd["pipeline"]); len(stages) > 0 && toMap(stages[0])["$currentOp"] != nil {
		return true
	}
	return false
}
