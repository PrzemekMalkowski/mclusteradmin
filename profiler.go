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

// Slow-query profiler and explain.

package main

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ── Slow Query Profiler ───────────────────────────────────────────────────────

func handleGetProfilingLevel(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	if dbName == "" {
		jsonErr(w, "db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var res bson.D
	err = c.Database(dbName).RunCommand(ctx, bson.D{{Key: "profile", Value: -1}}).Decode(&res)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, bsonToAny(res))
}

func handleSetProfilingLevel(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	level, err := strconv.Atoi(strings.TrimSpace(r.FormValue("level")))
	if err != nil || level < 0 || level > 2 {
		jsonErr(w, "level must be 0, 1 or 2", 400)
		return
	}
	slowMs := formInt(r, "slowMs", 100)
	sampleRateStr := strings.TrimSpace(r.FormValue("sampleRate"))
	filterJSON := strings.TrimSpace(r.FormValue("filter"))
	if dbName == "" {
		jsonErr(w, "db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// db.runCommand({profile: level, slowms: …, sampleRate: …, filter: …})
	// slowms is always sent so its current UI value sticks. sampleRate and
	// filter are sent only when the client opts in — that keeps existing
	// server-side values intact when the user is only tweaking level/slowms.
	cmd := bson.D{
		{Key: "profile", Value: level},
		{Key: "slowms", Value: slowMs},
	}

	if sampleRateStr != "" {
		sr, perr := strconv.ParseFloat(sampleRateStr, 64)
		if perr != nil || !(sr >= 0 && sr <= 1) {
			jsonErr(w, "sampleRate must be between 0 and 1", 400)
			return
		}
		cmd = append(cmd, bson.E{Key: "sampleRate", Value: sr})
	}

	// filter accepts either a query document (JSON object) or the literal
	// string "unset" which removes the stored filter — see
	// https://www.mongodb.com/docs/v7.0/reference/method/db.setProfilingLevel/
	if filterJSON != "" {
		if filterJSON == "unset" || filterJSON == "\"unset\"" {
			cmd = append(cmd, bson.E{Key: "filter", Value: "unset"})
		} else {
			// Extended JSON, so that {"$date": …} and friends work too.
			var fdoc bson.D
			if jerr := bson.UnmarshalExtJSON([]byte(filterJSON), false, &fdoc); jerr != nil {
				jsonErr(w, "invalid filter JSON: "+jerr.Error(), 400)
				return
			}
			cmd = append(cmd, bson.E{Key: "filter", Value: fdoc})
		}
	}

	var res bson.D
	err = c.Database(dbName).RunCommand(ctx, cmd).Decode(&res)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, bsonToAny(res))
}

func handleProfilerEntries(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	ns := strings.TrimSpace(r.FormValue("ns"))
	op := strings.TrimSpace(r.FormValue("op"))
	cmdType := strings.TrimSpace(r.FormValue("cmdType"))
	planSummary := strings.TrimSpace(r.FormValue("planSummary"))
	impUser := strings.TrimSpace(r.FormValue("user"))
	minMs := formInt(r, "minMs", 0)
	minDocsExamined := formInt(r, "minDocsExamined", 0)
	minCpuMs := formInt(r, "minCpuMs", 0)
	limit := formInt(r, "limit", 100)
	if limit < 1 { // for MongoDB, 0 means "no limit"
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	filter := bson.D{}
	var ors bson.A // independent $or groups, combined with $and
	if minMs > 0 {
		filter = append(filter, bson.E{Key: "millis", Value: bson.D{{Key: "$gte", Value: minMs}}})
	}
	if minDocsExamined > 0 {
		filter = append(filter, bson.E{Key: "docsExamined", Value: bson.D{{Key: "$gte", Value: minDocsExamined}}})
	}
	if minCpuMs > 0 {
		// cpuNanos is stored in nanoseconds; convert the UI's ms input.
		filter = append(filter, bson.E{Key: "cpuNanos", Value: bson.D{{Key: "$gte", Value: minCpuMs * 1_000_000}}})
	}
	if ns != "" {
		filter = append(filter, bson.E{Key: "ns", Value: bson.D{{Key: "$regex", Value: regexp.QuoteMeta(ns)}}})
	}
	if op != "" {
		filter = append(filter, bson.E{Key: "op", Value: op})
	}
	if planSummary != "" {
		// Anchor at start so "IXSCAN" matches `IXSCAN { age: 1 }` etc.
		filter = append(filter, bson.E{Key: "planSummary", Value: bson.D{
			{Key: "$regex", Value: "^" + regexp.QuoteMeta(planSummary)},
			{Key: "$options", Value: "i"},
		}})
	}
	if impUser != "" {
		// The user behind a profiled op may live in several places depending
		// on MongoDB version and sharded vs. plain RS:
		//   - command.$audit.$impersonatedUser.user — mongos forwarded with impersonation
		//   - effectiveUsers[].user — modern (5.0+) auth representation on the entry itself
		//   - user — older single-string form
		// Use a regex-contains match so the input is forgiving (case-insensitive).
		userRx := bson.D{
			{Key: "$regex", Value: regexp.QuoteMeta(impUser)},
			{Key: "$options", Value: "i"},
		}
		ors = append(ors, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "command.$audit.$impersonatedUser.user", Value: userRx}},
			bson.D{{Key: "effectiveUsers.user", Value: userRx}},
			bson.D{{Key: "user", Value: userRx}},
		}}})
	}
	if cmdType != "" {
		// Map a user-friendly command name to legacy `op` values plus the
		// modern `command.<name>` first-key form, OR'd together. Profile
		// entries for sharded clusters almost always use op="command" with
		// the actual command name as the first key of `command`.
		ct := strings.ToLower(cmdType)
		var clauses bson.A
		add := func(d bson.D) { clauses = append(clauses, d) }
		exists := func(key string) bson.D {
			return bson.D{{Key: key, Value: bson.D{{Key: "$exists", Value: true}}}}
		}
		switch ct {
		case "find":
			add(bson.D{{Key: "op", Value: "query"}})
			add(exists("command.find"))
		case "aggregate":
			add(exists("command.aggregate"))
		case "count":
			add(exists("command.count"))
		case "distinct":
			add(exists("command.distinct"))
		case "findandmodify":
			add(exists("command.findAndModify"))
			add(exists("command.findandmodify"))
		case "update":
			add(bson.D{{Key: "op", Value: "update"}})
			add(exists("command.update"))
		case "delete", "remove":
			add(bson.D{{Key: "op", Value: "remove"}})
			add(exists("command.delete"))
		case "insert":
			add(bson.D{{Key: "op", Value: "insert"}})
			add(exists("command.insert"))
		case "getmore":
			add(bson.D{{Key: "op", Value: "getmore"}})
			add(exists("command.getMore"))
		}
		if len(clauses) > 0 {
			ors = append(ors, bson.D{{Key: "$or", Value: clauses}})
		}
	}
	if len(ors) > 0 {
		filter = append(filter, bson.E{Key: "$and", Value: ors})
	}

	cur, err := c.Database(dbName).Collection("system.profile").Find(ctx, filter,
		options.Find().
			SetSort(bson.D{{Key: "millis", Value: -1}}).
			SetLimit(limit),
	)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	defer cur.Close(ctx)

	var rawDocs []bson.D
	if err := cur.All(ctx, &rawDocs); err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	entries := make([]interface{}, len(rawDocs))
	for i, d := range rawDocs {
		entry := bsonToOrdered(d).(orderedDoc)
		// The display form above flattens BSON types (dates become strings,
		// …). Explain needs the exact command, so it travels alongside as
		// canonical extended JSON.
		if cmd, ok := lookup(d, "command").(bson.D); ok {
			if ej, err := bson.MarshalExtJSON(cmd, true, false); err == nil {
				entry = append(entry, bson.E{Key: "commandEJSON", Value: string(ej)})
			}
		}
		entries[i] = entry
	}
	jsonOK(w, entries)
}

// formInt reads an integer form value, falling back to def.
func formInt(r *http.Request, name string, def int64) int64 {
	if n, err := strconv.ParseInt(strings.TrimSpace(r.FormValue(name)), 10, 64); err == nil {
		return n
	}
	return def
}

// ── Explain ───────────────────────────────────────────────────────────────────

// explainableOps lists the commands explain accepts, in order of preference.
var explainableOps = []string{
	"find", "aggregate", "count", "distinct",
	"findAndModify", "delete", "update", "mapReduce",
}

// explainStrip lists session / cluster / routing / API metadata added by the
// driver, or by mongos when forwarding to a shard. The server rejects (or
// mis-routes) it when wrapped in explain. writeConcern is meaningless for
// explain (it never writes) and rejected by aggregate.
var explainStrip = map[string]bool{
	"lsid": true, "$clusterTime": true, "$db": true, "$audit": true,
	"$readPreference": true, "$client": true, "$configServerState": true,
	"$queryOptions": true, "$configTime": true, "$topologyTime": true,
	"txnNumber": true, "autocommit": true, "startTransaction": true,
	"signature": true, "apiVersion": true, "apiStrict": true,
	"apiDeprecationErrors": true, "needsMerge": true, "fromMongos": true,
	"mayBypassWriteBlocking": true, "useBypassDocumentValidation": true,
	"shardVersion": true, "databaseVersion": true,
	"requestGossipRoutingCache": true, "maxTimeMSOpOnly": true,
	"writeConcern": true, "clientOperationKey": true,
	"$readOnce": true, "readOnce": true,
	"originalQueryShapeHash": true, "fromRouter": true, "ifrFlags": true,
	"needsSortedMerge": true, "runtimeConstants": true, "stmtId": true,
	"coordinator": true, "transactionRuntimeContext": true,
	"$_isClusterQueryWithoutShardKeyCmd":               true,
	"$_allowShardKeyUpdatesWithoutFullShardKeyInQuery": true,
}

// unknownFieldErr matches the server's complaint about a field it does not
// accept, which may be prefixed with the name of the command.
var unknownFieldErr = regexp.MustCompile(`BSON field '(?:[\w$]+\.)?([\w$]+)' is an unknown field`)

// withoutUnknownField drops the option the server has just called unknown. New
// server versions keep adding internal fields to what mongos sends to the
// shards; the client never sent those, so the plan does not depend on them.
func withoutUnknownField(cmd bson.D, err error) (bson.D, bool) {
	m := unknownFieldErr.FindStringSubmatch(err.Error())
	if m == nil || len(cmd) == 0 || m[1] == cmd[0].Key {
		return cmd, false
	}
	out := withoutKeys(cmd, map[string]bool{m[1]: true})
	return out, len(out) < len(cmd)
}

// reservedLetVars are system variables mongos ferries to the shards inside
// `let`. Setting them explicitly fails with "Attempt to set internal constant".
var reservedLetVars = map[string]bool{
	"NOW": true, "CLUSTER_TIME": true, "JS_SCOPE": true, "IS_MR": true,
	"USER_ROLES": true, "ROOT": true, "CURRENT": true, "REMOVE": true,
	"DESCEND": true, "PRUNE": true, "KEEP": true, "SEARCH_META": true,
}

func withoutKeys(d bson.D, drop map[string]bool) bson.D {
	out := bson.D{}
	for _, e := range d {
		if !drop[e.Key] {
			out = append(out, e)
		}
	}
	return out
}

// handleExplain runs explain for a command captured by the profiler. The
// command arrives as extended JSON and stays a bson.D throughout: sort and
// index-key order, dates, ObjectIDs and number types all change the plan (or
// the result) when lost.
func handleExplain(w http.ResponseWriter, r *http.Request) {
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	verbosity := strings.TrimSpace(r.FormValue("verbosity"))

	if dbName == "" {
		jsonErr(w, "db required", 400)
		return
	}
	switch verbosity {
	case "":
		verbosity = "executionStats"
	case "queryPlanner", "executionStats", "allPlansExecution":
	default:
		jsonErr(w, "verbosity must be queryPlanner, executionStats, or allPlansExecution", 400)
		return
	}

	var cmd bson.D
	if raw := strings.TrimSpace(r.FormValue("command")); raw != "" {
		if err := bson.UnmarshalExtJSON([]byte(raw), false, &cmd); err != nil {
			jsonErr(w, "invalid command JSON: "+err.Error(), 400)
			return
		}
	}
	if len(cmd) == 0 {
		jsonErr(w, "command is empty — nothing to explain", 400)
		return
	}

	inner, err := explainableCommand(cmd, strings.ToLower(strings.TrimSpace(r.FormValue("op"))), strings.TrimSpace(r.FormValue("ns")))
	if err != nil {
		jsonErr(w, err.Error(), 400)
		return
	}
	// executionStats runs the query to completion; a slow one needs more than
	// the default command timeout.
	var res bson.D
	for retry := true; retry; {
		res, err = runCmdRaw(uri, dbName, bson.D{
			{Key: "explain", Value: inner},
			{Key: "verbosity", Value: verbosity},
		}, 2*time.Minute)
		retry = false
		if err != nil {
			inner, retry = withoutUnknownField(inner, err)
		}
	}
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, bsonToOrdered(res))
}

// explainableCommand turns the `command` document of a profile entry into one
// that can be wrapped in explain. op and ns are the entry's own fields, needed
// for entries that do not hold a complete command.
func explainableCommand(cmd bson.D, op, ns string) (bson.D, error) {
	if lookup(cmd, "$truncated") != nil {
		return nil, errors.New("the profiler truncated this command (it exceeds 50 KB), so it cannot be explained")
	}
	cmd = withoutKeys(cmd, explainStrip)
	if let, ok := lookup(cmd, "let").(bson.D); ok {
		if let = withoutKeys(let, reservedLetVars); len(let) > 0 {
			cmd = setField(cmd, "let", let)
		} else {
			cmd = withoutKeys(cmd, map[string]bool{"let": true})
		}
	}
	// For a sorted find on a sharded collection, mongos asks the shards for the
	// sort key too, and rejects that projection from anyone else.
	if proj, ok := lookup(cmd, "projection").(bson.D); ok && lookup(proj, "$sortKey") != nil {
		if proj = withoutKeys(proj, map[string]bool{"$sortKey": true}); len(proj) > 0 {
			cmd = setField(cmd, "projection", proj)
		} else {
			cmd = withoutKeys(cmd, map[string]bool{"projection": true})
		}
	}

	primary := ""
find:
	for _, name := range explainableOps {
		for _, e := range cmd {
			// Write entries hold {q, u, multi}; a "count" or "update" key deep
			// in user data can never be top-level there.
			if strings.EqualFold(e.Key, name) {
				primary = e.Key
				break find
			}
		}
	}

	if primary == "" {
		_, coll, _ := strings.Cut(ns, ".")
		if coll == "" {
			return nil, errors.New("cannot reconstruct the command: the entry has no collection name")
		}
		switch op {
		case "update":
			return bson.D{{Key: "update", Value: coll}, {Key: "updates", Value: bson.A{cmd}}}, nil
		case "remove":
			if lookup(cmd, "limit") == nil {
				cmd = append(cmd, bson.E{Key: "limit", Value: int32(0)})
			}
			return bson.D{{Key: "delete", Value: coll}, {Key: "deletes", Value: bson.A{cmd}}}, nil
		case "query":
			return legacyFind(cmd, coll), nil
		}
		return nil, errors.New("this command cannot be explained (only find, aggregate, count, distinct, findAndModify, update, delete and mapReduce can)")
	}

	// A pipeline starting with $mergeCursors is the merging half of a sharded
	// aggregate: it refers to cursors that no longer exist.
	if strings.EqualFold(primary, "aggregate") {
		if stages, ok := lookup(cmd, "pipeline").(bson.A); ok && len(stages) > 0 {
			if first, ok := stages[0].(bson.D); ok && lookup(first, "$mergeCursors") != nil {
				return nil, errors.New("this entry is the merge phase of a sharded aggregate: its pipeline reads from cursors that no longer exist. Explain the original query through mongos instead, e.g. db.collection.explain('executionStats').aggregate([...])")
			}
		}
	}

	// The command name must come first; the other fields keep their order.
	return append(bson.D{{Key: primary, Value: lookup(cmd, primary)}},
		withoutKeys(cmd, map[string]bool{primary: true})...), nil
}

// legacyFind rebuilds a find command from a pre-3.2 style op="query" entry: a
// bare filter, or one wrapped as {$query, $orderby}.
func legacyFind(doc bson.D, coll string) bson.D {
	filter, sort := bson.D{}, bson.D{}
	for _, e := range doc {
		sub, isDoc := e.Value.(bson.D)
		switch strings.ToLower(e.Key) {
		case "$query", "filter":
			if isDoc {
				filter = append(filter, sub...)
				continue
			}
		case "$orderby", "sort":
			if isDoc {
				sort = append(sort, sub...)
				continue
			}
		}
		filter = append(filter, e)
	}
	find := bson.D{{Key: "find", Value: coll}, {Key: "filter", Value: filter}}
	if len(sort) > 0 {
		find = append(find, bson.E{Key: "sort", Value: sort})
	}
	return find
}
