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

// Memory summary from serverStatus, and tcmalloc heap profiling (MongoDB 8.0+).

package main

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const heapSamplingParam = "heapProfilingSampleIntervalBytes"

type heapStack struct {
	ID          string   `json:"id"`
	ActiveBytes int64    `json:"activeBytes"`
	Subsystem   string   `json:"subsystem"`
	Area        string   `json:"area"`
	Frames      []string `json:"frames"` // leaf first; empty when unknown
}

func handleServerMemory(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)

	var ss, host, param map[string]interface{}
	var ssErr, paramErr error
	var wg sync.WaitGroup
	for _, f := range []func(){
		func() {
			ss, ssErr = runCmd(uri, "admin", bson.D{{Key: "serverStatus", Value: 1}, {Key: "locks", Value: 0}, {Key: "repl", Value: 0}})
		},
		func() { host, _ = runCmd(uri, "admin", bson.D{{Key: "hostInfo", Value: 1}}) },
		func() {
			param, paramErr = runCmd(uri, "admin", bson.D{{Key: "getParameter", Value: 1}, {Key: heapSamplingParam, Value: 1}})
		},
	} {
		wg.Add(1)
		go func(f func()) { defer wg.Done(); f() }(f)
	}
	wg.Wait()
	if ssErr != nil {
		jsonErr(w, ssErr.Error(), 500)
		return
	}

	out := map[string]interface{}{}
	for _, k := range []string{"host", "version", "process", "uptime", "mem", "extra_info", "tcmalloc", "connections"} {
		if v, ok := ss[k]; ok {
			out[k] = v
		}
	}
	if wt := toMap(ss["wiredTiger"]); wt != nil {
		out["cache"] = wt["cache"]
	}
	if sys := toMap(host["system"]); sys != nil {
		out["memSizeMB"], out["memLimitMB"] = sys["memSizeMB"], sys["memLimitMB"]
	}
	// These decide whether tcmalloc can use per-CPU caches.
	if x := toMap(host["extra"]); x != nil {
		out["kernel"], out["glibcRseq"], out["glibcRseqOff"] = x["kernelVersion"], x["glibc_rseq_present"], x["glibc_pthread_rseq_disabled"]
	}
	// Memory other components report about themselves; names differ by version.
	metrics := toMap(ss["metrics"])
	query := toMap(metrics["query"])
	planCache := query["planCacheTotalSizeEstimateBytes"]
	if v := toMap(query["planCache"])["totalSizeEstimateBytes"]; v != nil {
		planCache = v
	}
	queryStats, buffer := toMap(metrics["queryStats"]), toMap(toMap(metrics["repl"])["buffer"])
	bufBytes := buffer["sizeBytes"]
	if w, a := toMap(buffer["write"]), toMap(buffer["apply"]); w != nil || a != nil {
		bufBytes = toInt64(w["sizeBytes"]) + toInt64(a["sizeBytes"])
	}
	parts := map[string]interface{}{}
	for name, v := range map[string]interface{}{
		"Plan cache":         planCache,
		"Query statistics":   queryStats["queryStatsStoreSizeEstimateBytes"],
		"Replication buffer": bufBytes,
		"Index bulk builder": toMap(ss["indexBulkBuilder"])["memUsage"],
	} {
		if v != nil {
			parts[name] = v
		}
	}
	out["components"] = parts

	sampling := map[string]interface{}{"supported": majorVersion(ss["version"]) >= 8}
	if paramErr != nil {
		sampling["error"] = paramErr.Error()
	} else {
		sampling["interval"] = toInt64(param[heapSamplingParam])
	}
	out["sampling"] = sampling

	if hp := toMap(ss["heapProfile"]); hp != nil {
		profile := map[string]interface{}{"stats": hp["stats"]}
		stacks, err := heapStacks(uri, ss, toMap(hp["stacks"]))
		if err != nil {
			profile["stacksError"] = err.Error()
		}
		profile["stacks"] = stacks
		out["heapProfile"] = profile
	}
	jsonOK(w, out)
}

func majorVersion(v interface{}) int {
	s, _ := v.(string)
	major, _, _ := strings.Cut(s, ".")
	n, _ := strconv.Atoi(major)
	return n
}

// ── Stack names ───────────────────────────────────────────────────────────────

// serverStatus reports live bytes per stack number only. mongod writes the
// frames of a stack to its log, once, when the stack is first reported, and
// they soon leave the 1024 lines getLog returns: hence this cache.
type stackNames struct {
	mu      sync.Mutex
	started time.Time // a restarted mongod numbers its stacks anew
	frames  map[string][]string
	missing map[string]bool // not in the log when looked up, so gone for good
}

var (
	stackNamesMu    sync.Mutex
	stackNamesCache = map[string]*stackNames{}
)

func heapStacks(uri string, ss, active map[string]interface{}) ([]heapStack, error) {
	host, _ := ss["host"].(string)
	started := time.Now().Add(-time.Duration(toInt64(ss["uptimeMillis"])) * time.Millisecond)

	stackNamesMu.Lock()
	names := stackNamesCache[host]
	if names == nil || names.started.Sub(started).Abs() > 10*time.Second {
		names = &stackNames{started: started, frames: map[string][]string{}, missing: map[string]bool{}}
		stackNamesCache[host] = names
	}
	stackNamesMu.Unlock()
	names.mu.Lock()
	defer names.mu.Unlock()

	var err error
	for id := range active {
		if names.frames[id] == nil && !names.missing[id] {
			var log map[string]interface{}
			if log, err = runCmd(uri, "admin", bson.D{{Key: "getLog", Value: "global"}}); err == nil {
				for id, frames := range parseHeapStacks(toSlice(log["log"])) {
					names.frames[id] = frames
				}
				for id := range active {
					names.missing[id] = names.frames[id] == nil
				}
			}
			break
		}
	}

	out := make([]heapStack, 0, len(active))
	for id, v := range active {
		s := heapStack{ID: id, ActiveBytes: toInt64(toMap(v)["activeBytes"]), Frames: names.frames[id], Subsystem: "Unknown"}
		if len(s.Frames) > 0 {
			s.Subsystem, s.Area = classifyStack(s.Frames)
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ActiveBytes != out[j].ActiveBytes {
			return out[i].ActiveBytes > out[j].ActiveBytes
		}
		return out[i].ID < out[j].ID
	})
	return out, err
}

// parseHeapStacks collects the "heapProfile stack" messages from log lines, as
// frames (leaf first) by the name serverStatus uses for the stack.
func parseHeapStacks(lines []interface{}) map[string][]string {
	out := map[string][]string{}
	for _, l := range lines {
		s, _ := l.(string)
		if !strings.Contains(s, "heapProfile stack") {
			continue
		}
		var e struct {
			Msg  string `json:"msg"`
			Attr struct {
				StackNum int               `json:"stackNum"`
				StackObj map[string]string `json:"stackObj"`
			} `json:"attr"`
		}
		if json.Unmarshal([]byte(s), &e) != nil || e.Msg != "heapProfile stack" {
			continue
		}
		var frames []string
		for i := 0; ; i++ {
			f, ok := e.Attr.StackObj[strconv.Itoa(i)]
			if !ok {
				break
			}
			frames = append(frames, f)
		}
		out["stack"+strconv.Itoa(e.Attr.StackNum)] = frames
	}
	return out
}

// ── Switching sampling on and off ─────────────────────────────────────────────

func handleHeapProfiling(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	interval, err := strconv.ParseInt(strings.TrimSpace(r.FormValue("interval")), 10, 64)
	if err != nil || (interval != 0 && (interval < 10000 || interval > 1<<30)) {
		jsonErr(w, "interval must be 0 (off) or between 10000 bytes and 1 GiB", 400)
		return
	}
	res, err := runWriteCmd(formURI(r), "admin", bson.D{{Key: "setParameter", Value: 1}, {Key: heapSamplingParam, Value: interval}})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, map[string]interface{}{"ok": true, "was": res["was"], "interval": interval})
}
