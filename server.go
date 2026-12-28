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

// serverStatus, hostInfo, getParameter, WiredTiger, logs and ping.

package main

import (
	"net/http"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ── getParameter helper ───────────────────────────────────────────────────────

func handleGetParameter(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	param := r.FormValue("param")
	if param == "" {
		jsonErr(w, "param required", 400)
		return
	}
	res, err := runCmd(uri, "admin", bson.D{
		{Key: "getParameter", Value: 1},
		{Key: param, Value: 1},
	})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, res)
}

// ── Server status ─────────────────────────────────────────────────────────────

func handleServerStatus(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	res, err := runCmd(formURI(r), "admin", bson.D{{Key: "serverStatus", Value: 1}})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, res)
}

// heavySections lists the serverStatus sections that are expensive or bulky and
// safe to suppress. Any section not in this list is either always present (host,
// uptime …) or light enough that leaving it in causes no harm.
var heavySections = []string{
	"wiredTiger",
	"repl",
	"tcmalloc",
	"locks",
	"metrics",
	"logicalSessionRecordCache",
	"storageEngine",
	"transactions",
	"twoPhaseCommitCoordinator",
	"sharding",
	"catalogStats",
	"indexBuilds",
	"mirroredReads",
	"flowControl",
	"electionMetrics",
	"opLatencies",
	"trafficRecording",
	"queryAnalyzers",
	"changeStreamPreImages",
	"querySettings",
}

// slimServerStatus builds a serverStatus command without the heavy sections,
// except for those in want.
func slimServerStatus(want map[string]bool) bson.D {
	cmd := bson.D{{Key: "serverStatus", Value: 1}}
	for _, sec := range heavySections {
		if !want[sec] {
			cmd = append(cmd, bson.E{Key: sec, Value: 0})
		}
	}
	return cmd
}

// handleServerMetrics is a lightweight alternative to handleServerStatus for
// high-frequency polling (e.g. the live traffic monitor).  The caller passes a
// comma-separated `sections` query/form value listing only the serverStatus
// top-level sections it actually needs (e.g. "opcounters,connections,network").
// Every other heavy section is explicitly suppressed in the command so the
// server skips computing and serialising it.  A full serverStatus on a busy
// replica set can exceed 500 KB; a targeted fetch of two or three sections
// typically comes back in under 3 KB.
//
// Sections that are always lightweight and returned unconditionally by MongoDB
// regardless of suppression flags (host, version, pid, uptime, localTime,
// process, asserts) are kept as-is; we only suppress the genuinely expensive
// ones.
func handleServerMetrics(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()

	// Parse the requested sections (comma-separated)
	raw := strings.TrimSpace(r.FormValue("sections"))
	want := map[string]bool{}
	for _, s := range strings.Split(raw, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			want[s] = true
		}
	}

	res, err := runCmd(formURI(r), "admin", slimServerStatus(want))
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	// Return only the requested sections plus the always-present lightweight
	// fields so callers don't have to deal with unexpected keys.
	alwaysKeep := map[string]bool{
		"host": true, "version": true, "process": true,
		"pid": true, "uptime": true, "uptimeMillis": true,
		"localTime": true, "ok": true,
	}
	if len(want) > 0 {
		filtered := map[string]interface{}{}
		for k, v := range res {
			if want[k] || alwaysKeep[k] {
				filtered[k] = v
			}
		}
		jsonOK(w, filtered)
		return
	}
	jsonOK(w, res)
}

func handleHostInfo(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)

	// Fetch hostInfo and serverStatus in parallel for memory data
	type result struct {
		hi  map[string]interface{}
		ss  map[string]interface{}
		err error
	}
	hiCh := make(chan result, 1)
	ssCh := make(chan result, 1)

	go func() {
		res, err := runCmd(uri, "admin", bson.D{{Key: "hostInfo", Value: 1}})
		hiCh <- result{hi: res, err: err}
	}()
	go func() {
		res, err := runCmd(uri, "admin", bson.D{{Key: "serverStatus", Value: 1}})
		ssCh <- result{ss: res, err: err}
	}()
	hiRes := <-hiCh
	ssRes := <-ssCh

	if hiRes.err != nil {
		jsonErr(w, hiRes.err.Error(), 500)
		return
	}

	system := toMap(hiRes.hi["system"])
	osMap := toMap(hiRes.hi["os"])
	extra := toMap(hiRes.hi["extra"])

	out := map[string]interface{}{}
	if system != nil {
		out["hostname"] = system["hostname"]
		out["cpuAddrSize"] = system["cpuAddrSize"]
		out["memSizeMB"] = system["memSizeMB"]
		out["numCores"] = system["numCores"]
		out["cpuArch"] = system["cpuArch"]
		out["numaEnabled"] = system["numaEnabled"]
	}
	if osMap != nil {
		out["osType"] = osMap["type"]
		out["osName"] = osMap["name"]
		out["osVersion"] = osMap["version"]
	}
	if extra != nil {
		// cpuString may live in extra or extra.extra depending on OS/version
		cpuStr := extra["cpuString"]
		if cpuStr == nil {
			if inner := toMap(extra["extra"]); inner != nil {
				cpuStr = inner["cpuString"]
			}
		}
		out["cpuString"] = cpuStr
		out["cpuFeatures"] = extra["cpuFeatures"]
		out["maxOpenFiles"] = extra["maxOpenFiles"]
		// numPages × pageSize = total physical memory from OS perspective
		out["numPages"] = extra["numPages"]
		out["pageSize"] = extra["pageSize"]
		// Free memory: available directly on some platforms
		if extra["freeRamMB"] != nil {
			out["freeRamMB"] = extra["freeRamMB"]
		}
		if extra["availableMB"] != nil {
			out["freeRamMB"] = extra["availableMB"]
		}
	}

	// Add serverStatus.mem for resident/virtual and extra_info for Linux heap
	if ssRes.err == nil {
		if mem := toMap(ssRes.ss["mem"]); mem != nil {
			out["residentMB"] = mem["resident"]
			out["virtualMB"] = mem["virtual"]
		}
		// extra_info on Linux has heap_usage_bytes
		if ei := toMap(ssRes.ss["extra_info"]); ei != nil {
			out["heapUsageBytes"] = ei["heap_usage_bytes"]
		}
	}

	jsonOK(w, out)
}

type CmdMetric struct {
	Name   string `json:"Name"`
	Total  int64  `json:"Total"`
	Failed int64  `json:"Failed"`
}

func handleTopCommands(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	res, err := runCmd(formURI(r), "admin", bson.D{{Key: "serverStatus", Value: 1}})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	metrics, _ := res["metrics"].(map[string]interface{})
	cmdsRaw, _ := metrics["commands"].(map[string]interface{})
	var list []CmdMetric
	for name, v := range cmdsRaw {
		if name == "<UNKNOWN>" {
			continue
		}
		m := toMap(v)
		if m == nil {
			continue
		}
		total := toInt64(m["total"])
		if total == 0 {
			continue
		}
		list = append(list, CmdMetric{Name: name, Total: total, Failed: toInt64(m["failed"])})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Total > list[j].Total })
	if len(list) > 25 {
		list = list[:25]
	}
	jsonOK(w, list)
}

// ── Log Viewer ────────────────────────────────────────────────────────────────

func handleGetLog(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	kind := r.FormValue("kind")
	if kind == "" {
		kind = "global"
	}

	res, err := runCmd(uri, "admin", bson.D{{Key: "getLog", Value: kind}})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, res)
}

// ── WiredTiger Stats ──────────────────────────────────────────────────────────

func handleWiredTiger(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)

	res, err := runCmd(uri, "admin", bson.D{{Key: "serverStatus", Value: 1}})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	out := map[string]interface{}{}
	if wt := toMap(res["wiredTiger"]); wt != nil {
		out["wiredTiger"] = wt
	}
	// Since 7.x the read/write tickets live in serverStatus.queues.execution.
	if q := toMap(res["queues"]); q != nil {
		out["queues"] = q
	}
	if tc := toMap(res["tcmalloc"]); tc != nil {
		out["tcmalloc"] = tc
	}
	if mem := toMap(res["mem"]); mem != nil {
		out["mem"] = mem
	}
	if extra := toMap(res["extra_info"]); extra != nil {
		out["extra_info"] = extra
	}
	if ver, ok := res["version"]; ok {
		out["version"] = ver
	}
	if host, ok := res["host"]; ok {
		out["host"] = host
	}
	if proc, ok := res["process"]; ok {
		out["process"] = proc
	}
	jsonOK(w, out)
}

// ── Ping ──────────────────────────────────────────────────────────────────────

func handlePing(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	// rawFormURI: ping is the auth modal's credential tester — the URI's own
	// credentials must be dialed verbatim, never replaced by stored ones.
	uri := rawFormURI(r)
	if uri == "" {
		jsonErr(w, "uri required", 400)
		return
	}
	_, err := getClient(uri)
	start := time.Now()
	if err == nil { // the client may be an old one, of a server that is gone
		_, err = runCmdRaw(uri, "admin", bson.D{{Key: "ping", Value: 1}}, 7*time.Second)
	}
	ms := time.Since(start).Milliseconds()
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, map[string]interface{}{"ok": true, "ms": ms})
}
