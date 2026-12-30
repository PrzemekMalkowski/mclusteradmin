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

package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

func TestDeriveURI(t *testing.T) {
	for _, c := range []struct{ name, seed, hosts, opt, want string }{
		{"plain", "mongodb://a:1", "b:2", "", "mongodb://b:2"},
		{"credentials and defaultauthdb", "mongodb://u:p%40x@a:1/app", "b:2", "replicaSet=rs1",
			"mongodb://u:p%40x@b:2/?replicaSet=rs1&authSource=app"},
		{"TLS options carried over", "mongodb://u:p@a:1/?authSource=admin&tls=true&tlsCAFile=/ca.pem&replicaSet=old", "b:2", "",
			"mongodb://u:p@b:2/?authSource=admin&tls=true&tlsCAFile=/ca.pem"},
		{"srv implies TLS", "mongodb+srv://u:p@cluster.example.net", "b:2", "", "mongodb://u:p@b:2/?tls=true"},
	} {
		var opts []string
		if c.opt != "" {
			opts = append(opts, c.opt)
		}
		if got := deriveURI(c.seed, c.hosts, opts...); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, got, c.want)
		}
	}
}

// Whatever connection string the driver takes, the password must not end up
// among the hosts, which are shown and written to files.
func TestSplitURIAsDriver(t *testing.T) {
	odd := []string{"", "?", "/", "@", ":", "#", "&", "=", "%25", "%3F", " ", "\"", "'", "\\", "<", "+", ",", "[", "é", "://", "?x=", "/a", "a/b?c", "??", "@?", "?@"}
	accepted := 0
	for _, a := range odd {
		for _, b := range odd {
			for _, tail := range []string{"/", "", "/?appName=x", "/db?appName=a@b", "?appName=x", ",h2:2/?replicaSet=r"} {
				uri := "mongodb://root:Zq" + a + "Zq" + b + "Zq@h1:1" + tail
				cs, err := connstring.Parse(uri)
				if err != nil || cs.Hosts[0] != "h1:1" { // or it takes a part of the password for the host
					continue
				}
				accepted++
				p, _ := splitURI(uri)
				if p.hosts != strings.Join(cs.Hosts, ",") || !strings.HasPrefix(p.userinfo, "root:Zq") {
					t.Errorf("%s: hosts %q, the driver has %q", uri, p.hosts, cs.Hosts)
				}
				var c credentials
				c.addURI(uri)
				in, _ := json.Marshal([]string{"x " + uri + " y", cs.Password})
				got, err := c.clean(in)
				if err != nil || strings.Contains(strings.ReplaceAll(string(got), cs.Password, "Zq"), "Zq") && telling(cs.Password) || c.verify(got) != nil {
					t.Errorf("%s leaves %s, %v", uri, got, err)
				}
			}
		}
	}
	if accepted < 100 {
		t.Errorf("only %d connection strings were compared", accepted)
	}
}

func TestMaskURI(t *testing.T) {
	if got, want := maskURI("mongodb://u:s3cret@a:1/?tls=true"), "mongodb://u:***@a:1/?tls=true"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestApplyShardCredentials(t *testing.T) {
	creds := map[string]shardCred{"sh1": {username: "dba", password: "p/w:1", hosts: []string{"h1:27018", "h2:27018"}}}
	for _, c := range []struct{ name, uri, want string }{
		{"by replica set", "mongodb://u:p@x:1/?replicaSet=sh1&authSource=app&tls=true", "mongodb://dba:p%2Fw%3A1@x:1/?replicaSet=sh1&tls=true"},
		{"by member host", "mongodb://u:p@h2:27018", "mongodb://dba:p%2Fw%3A1@h2:27018"},
		// "sh1" must not match "sh10", nor h1:2701 match h1:27018.
		{"similar replica set name", "mongodb://u:p@x:1/?replicaSet=sh10", "mongodb://u:p@x:1/?replicaSet=sh10"},
		{"similar host", "mongodb://u:p@h1:2701", "mongodb://u:p@h1:2701"},
	} {
		if got := applyShardCredentials(c.uri, creds); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, got, c.want)
		}
	}
}

func TestKubernetesNodes(t *testing.T) {
	// "a" is a member on node a, "a0" one without a vote, "-" one without the tag.
	for _, c := range []struct{ members, want string }{
		{"a b c", ""},
		{"a a a", "a: 3 of 3 critical"},
		{"a a b", "a: 2 of 3 critical"},
		{"a a b c d", "a: 2 of 5"},
		{"a a b b c", "a: 2 of 5, b: 2 of 5"},
		{"a a a b c", "a: 3 of 5 critical"},
		{"a a0 b c", "a: 1 of 3"},
		{"a a0", "a: 1 of 1 critical"},
		{"a a b b", "a: 2 of 4 critical, b: 2 of 4 critical"},
		{"a - -", ""},
		{"- - -", ""},
		{"a", ""},
	} {
		var members []interface{}
		tagged := 0
		for i, s := range strings.Fields(c.members) {
			m := map[string]interface{}{"host": fmt.Sprintf("h%d:27017", i), "votes": int32(1), "tags": map[string]interface{}{}}
			if s != "-" {
				m["tags"] = map[string]interface{}{"nodeName": s[:1], "podName": "p"}
				tagged++
			}
			if strings.HasSuffix(s, "0") {
				m["votes"] = int32(0)
			}
			members = append(members, m)
		}
		nodes, shared := kubernetesNodes(map[string]interface{}{"members": members})
		var got []string
		for _, n := range shared {
			s := fmt.Sprintf("%s: %d of %d", n.Node, n.Voters, n.AllVoters)
			if n.Critical {
				s += " critical"
			}
			got = append(got, s)
		}
		if s := strings.Join(got, ", "); s != c.want || len(nodes) != tagged {
			t.Errorf("%s: got %q and %d nodes, want %q and %d", c.members, s, len(nodes), c.want, tagged)
		}
	}
	if nodes, shared := kubernetesNodes(nil); len(nodes)+len(shared) != 0 {
		t.Errorf("without a configuration: %v %v", nodes, shared)
	}
}

func TestNameMongos(t *testing.T) {
	pods := []mongosCandidate{{id: "mongos-0", host: "shop-mongos-0:27017"}, {id: "mongos-1", host: "shop-mongos-1:27017"}}
	at := func(address, name string) mongosAddress {
		return mongosAddress{uri: "mongodb://" + address, port: extractPort(address), name: name}
	}
	for _, c := range []struct {
		what       string
		candidates []mongosCandidate
		found      []mongosAddress
		want       string
	}{
		{"named, whatever the order of the addresses", pods,
			[]mongosAddress{at("10.0.0.1:27017", "shop-mongos-1:27017"), at("10.0.0.2:27017", "shop-mongos-0:27017")},
			"shop-mongos-0=10.0.0.2:27017 shop-mongos-1=10.0.0.1:27017"},
		{"no names told", pods, []mongosAddress{at("10.0.0.1:27017", ""), at("10.0.0.2:27017", "")},
			"mongos-0=10.0.0.1:27017 mongos-1=10.0.0.2:27017"},
		{"one name told, which the other must not take", pods, []mongosAddress{at("10.0.0.1:27017", ""), at("10.0.0.2:27017", "shop-mongos-0:27017")},
			"shop-mongos-0=10.0.0.2:27017 mongos-1=10.0.0.1:27017"},
		{"a name that config.mongos does not have", pods[:1], []mongosAddress{at("10.0.0.1:27017", "other:27017")}, "mongos-0=10.0.0.1:27017"},
		{"an entry of a mongos that is gone", pods, []mongosAddress{at("10.0.0.1:27017", "shop-mongos-1:27017")}, "shop-mongos-1=10.0.0.1:27017"},
		{"one that was reached by hostname is not listed again", []mongosCandidate{{id: "mongos-0", host: "a:27017", up: true}, {id: "mongos-1", host: "b:27017"}},
			[]mongosAddress{at("10.0.0.1:27017", "a:27017"), at("10.0.0.2:27017", "b:27017")}, "b=10.0.0.2:27017"},
		{"two on one host", []mongosCandidate{{id: "mongos-0", host: "a:27017"}, {id: "mongos-1", host: "a:27018"}},
			[]mongosAddress{at("10.0.0.1:27018", "a:27018"), at("10.0.0.1:27017", "a:27017")}, "a:27017=10.0.0.1:27017 a:27018=10.0.0.1:27018"},
		{"no names, by port", []mongosCandidate{{id: "mongos-0", host: "a:27017"}, {id: "mongos-1", host: "b:27018"}},
			[]mongosAddress{at("10.0.0.1:27018", "")}, "mongos-1=10.0.0.1:27018"},
	} {
		var got []string
		for _, n := range nameMongos(c.candidates, c.found) {
			got = append(got, n.ID+"="+strings.TrimPrefix(n.URI, "mongodb://"))
		}
		if s := strings.Join(got, " "); s != c.want {
			t.Errorf("%s: got %s, want %s", c.what, s, c.want)
		}
	}
}

func TestExplainableCommand(t *testing.T) {
	for _, c := range []struct{ name, op, cmd, want string }{
		{"command name first, sort order and types kept, session fields dropped", "query",
			`{"lsid":{"id":1},"find":"c","filter":{"at":{"$date":"2026-01-01T00:00:00Z"}},"sort":{"z":1,"a":-1},"$db":"d"}`,
			`{"find":"c","filter":{"at":{"$date":"2026-01-01T00:00:00Z"}},"sort":{"z":1,"a":-1}}`},
		{"find forwarded by an 8.3 mongos", "query",
			`{"find":"comments","filter":{"post_id":"6b2a"},"limit":10,"singleBatch":false,"originalQueryShapeHash":"1F05","readConcern":{"level":"local","provenance":"implicitDefault"},"clientOperationKey":1,"shardVersion":{"t":1},"$configTime":1,"$topologyTime":1,"mayBypassWriteBlocking":true,"$db":"d"}`,
			`{"find":"comments","filter":{"post_id":"6b2a"},"limit":10,"singleBatch":false,"readConcern":{"level":"local","provenance":"implicitDefault"}}`},
		{"sort key added by mongos", "query", `{"find":"c","projection":{"$sortKey":{"$meta":"sortKey"}},"sort":{"a":1}}`, `{"find":"c","sort":{"a":1}}`},
		{"sort key next to a projection", "query", `{"find":"c","projection":{"a":1,"$sortKey":{"$meta":"sortKey"}}}`, `{"find":"c","projection":{"a":1}}`},
		{"profiled update entry", "update", `{"q":{"a":1},"u":{"$set":{"b":2}},"multi":true}`,
			`{"update":"c","updates":[{"q":{"a":1},"u":{"$set":{"b":2}},"multi":true}]}`},
		{"profiled delete entry", "remove", `{"q":{"a":1},"limit":1}`, `{"delete":"c","deletes":[{"q":{"a":1},"limit":1}]}`},
		{"not explainable", "command", `{"collStats":"c"}`, ""},
		{"truncated by the profiler", "query", `{"$truncated":"{ find: ..."}`, ""},
		{"merge phase", "command", `{"aggregate":"c","pipeline":[{"$mergeCursors":{}}]}`, ""},
	} {
		var cmd bson.D
		if err := bson.UnmarshalExtJSON([]byte(c.cmd), false, &cmd); err != nil {
			t.Fatal(err)
		}
		got, err := explainableCommand(cmd, c.op, "d.c")
		if c.want == "" {
			if err == nil {
				t.Errorf("%s: expected an error, got %v", c.name, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		js, err := bson.MarshalExtJSON(got, false, false)
		if err != nil {
			t.Fatal(err)
		}
		if string(js) != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, js, c.want)
		}
	}
}

func TestOrderedJSON(t *testing.T) {
	js, err := json.Marshal(bsonToOrdered(bson.D{{Key: "zeta", Value: int32(1)}, {Key: "alpha", Value: bson.D{{Key: "y", Value: "a\"b"}, {Key: "b", Value: nil}}}}))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"zeta":1,"alpha":{"y":"a\"b","b":null}}`; string(js) != want {
		t.Errorf("got %s, want %s", js, want)
	}
	if got, want := formatKeyPattern(bson.D{{Key: "zeta", Value: int32(1)}, {Key: "k", Value: "hashed"}}), "zeta: 1, k: hashed"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestHeapStacks(t *testing.T) {
	line := `{"msg":"heapProfile stack","attr":{"stackNum":27,"stackObj":{"0":"tcmalloc::tcmalloc_internal::alloc_small_sampled_hooks_or_perthread<>()","1":"__libc_calloc","2":"__wt_calloc","3":"__wt_page_alloc","4":"__page_read","10":"x","5":"mongo::CollectionScan::doWork()"}}}`
	got := parseHeapStacks([]interface{}{"plain text", line, `{"msg":"other"}`})["stack27"]
	if len(got) != 6 || got[3] != "__wt_page_alloc" || got[5] != "mongo::CollectionScan::doWork()" {
		t.Errorf("frames: %q", got)
	}
	for _, c := range []struct {
		subsystem, area string
		frames          []string
	}{
		{"WiredTiger", "cache: pages", got},
		{"WiredTiger", "eviction & reconciliation", []string{"operator new", "__wt_memdup", "__rec_split_write", "__wt_reconcile", "__evict_page"}},
		{"Query", "sort & group spill", []string{"operator new", "std::vector<>::_M_realloc_insert<>()", "mongo::SortExecutor<>::add()", "mongo::SortStage::doWork()"}},
		{"Network", "", []string{"mongo::mongoMalloc()", "mongo::SharedBuffer::allocate()", "mongo::Message::Message()", "mongo::transport::SessionWorkflow::Impl::_doOneIteration()"}},
		{"Other", "", []string{"0x7f3311b2473b"}},
	} {
		if s, a := classifyStack(c.frames); s != c.subsystem || a != c.area {
			t.Errorf("%v: got %s / %s, want %s / %s", c.frames, s, a, c.subsystem, c.area)
		}
	}
}

func TestExportCompress(t *testing.T) {
	data := strings.Repeat(`{"name":"żółć","n":1}`, 5000)
	for level, code := range map[string]int{"1": 200, "11": 200, "0": 400, "x": 400} {
		w := httptest.NewRecorder()
		handleExportCompress(w, httptest.NewRequest("POST", "/api/export/compress?level="+level, strings.NewReader(data)))
		if w.Code != code {
			t.Errorf("level %s: status %d, want %d", level, w.Code, code)
		}
		if code != 200 {
			continue
		}
		dec, _ := zstd.NewReader(nil)
		got, err := dec.DecodeAll(w.Body.Bytes(), nil)
		dec.Close()
		if err != nil || string(got) != data {
			t.Errorf("level %s: data changed (%v)", level, err)
		}
	}
}

func TestGroupMongots(t *testing.T) {
	for _, c := range []struct {
		name  string
		nodes []searchNode
		want  string
	}{
		{"one machine under two names", []searchNode{
			{Host: "127.0.0.1:28408", MongotHost: "127.0.0.1:28422", machine: "d1"},
			{Host: "127.0.0.1:28412", MongotHost: "127.0.0.1:28425", machine: "d1"},
			{Host: "d1:28421", MongotHost: "127.0.0.1:28422", machine: "d1"},
			{Host: "127.0.0.1:28420", machine: "d1"},
		}, "127.0.0.1:28422 [127.0.0.1:28408 d1:28421], 127.0.0.1:28425 [127.0.0.1:28412]"},
		{"a mongot next to each member", []searchNode{
			{Host: "db1:27017", MongotHost: "localhost:27028", machine: "db1"},
			{Host: "db2:27017", MongotHost: "localhost:27028", machine: "db2"},
		}, "db1:27028 [db1:27017], db2:27028 [db2:27017]"},
		{"machine name unknown or useless", []searchNode{
			{Host: "db1:27017", MongotHost: "localhost:27028"},
			{Host: "db2:27017", MongotHost: "localhost:27028", machine: "localhost"},
		}, "db1:27028 [db1:27017], db2:27028 [db2:27017]"},
		{"shared remote mongot", []searchNode{
			{Host: "db1:27017", MongotHost: "search1:27028", machine: "db1"},
			{Host: "db2:27017", MongotHost: "Search1:27028", machine: "db2"},
		}, "search1:27028 [db1:27017 db2:27017]"},
	} {
		var got []string
		for _, m := range groupMongots(c.nodes) {
			got = append(got, fmt.Sprintf("%s %v", m.Address, m.Nodes))
		}
		if s := strings.Join(got, ", "); s != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, s, c.want)
		}
	}
}

func TestParseMongotMetrics(t *testing.T) {
	if parseMongotMetrics("# HELP x y\nother_metric 1\n") != nil {
		t.Error("metrics of another program accepted")
	}
	m := parseMongotMetrics(`# HELP mongot_jvm_memory_used_bytes
mongot_jvm_memory_used_bytes{Scope="jvm",area="heap",id="G1 Eden Space"} 2.0
mongot_jvm_memory_used_bytes{Scope="jvm",area="heap",id="G1 Old Gen"} 3.0
mongot_jvm_memory_used_bytes{Scope="jvm",area="nonheap",id="Metaspace"} 9.0
mongot_jvm_memory_max_bytes{Scope="jvm",area="heap",id="G1 Eden Space"} -1.0
mongot_jvm_memory_max_bytes{Scope="jvm",area="heap",id="G1 Old Gen"} 8.2E9
mongot_command_vectorSearchCommandTotalLatency_seconds_count{timeUnit="seconds"} 4
mongot_index_stats_numLuceneDocs{generationId_logString="a-f6-u0-a0",indexId_logString="a"} 5.0
mongot_index_stats_numLuceneDocs{generationId_logString="a-f6-u1-a0",indexId_logString="a"} 3.0
mongot_index_stats_indexing_replicationLagMs{indexId_logString="a"} NaN
mongot_index_stats_requiredMemoryBytes{generationId_logString="a-f6-u0-a0",indexId_logString="a"} 2.304E7
mongot_jvm_memory_committed_bytes{Scope="jvm",area="heap",id="G1 Old Gen"} 7.0
mongot_jvm_buffer_memory_used_bytes{Scope="jvm",id="direct"} 11.0
mongot_jvm_buffer_memory_used_bytes{Scope="jvm",id="mapped"} 13.0
mongot_jvm_buffer_count_buffers{Scope="jvm",id="mapped"} 2.0
mongot_jvm_buffer_memory_used_bytes{Scope="jvm",id="mapped - 'non-volatile memory'"} 0.0
mongot_jvm_gc_pause_seconds_count{Scope="jvm",cause="G1 Evacuation Pause"} 3
mongot_jvm_gc_pause_seconds_count{Scope="jvm",cause="Metadata GC Threshold"} 2
mongot_jvm_gc_pause_seconds_max{Scope="jvm",cause="G1 Evacuation Pause"} 0.024
mongot_jvm_gc_pause_seconds_max{Scope="jvm",cause="Metadata GC Threshold"} 0.005
mongot_system_process_majorPageFaults_operations 42.0
`)
	if ix := m.Indexes["a"]; ix.Memory != 2.304e7 {
		t.Errorf("memory of the index: %v", ix.Memory)
	}
	mem := m.Memory
	if len(mem.Pools) != 3 || *mem.Pools[1] != (mongotPool{Heap: true, Name: "G1 Old Gen", Used: 3, Committed: 7}) || mem.Pools[2].Heap {
		t.Errorf("pools: %+v", mem.Pools)
	}
	if mem.DirectBytes != 11 || mem.MappedBytes != 13 || mem.MappedCount != 2 || mem.GCPauses != 5 || mem.GCMaxSeconds != 0.024 || mem.MajorFaults != 42 {
		t.Errorf("memory: %+v", mem)
	}
	if mem.Resident != nil {
		t.Error("resident memory made up")
	}
	if m := parseMongotMetrics("mongot_system_process_residentMemory_bytes 5.0E8\n"); m.Memory.Resident == nil || *m.Memory.Resident != 5e8 {
		t.Errorf("resident memory: %v", m.Memory.Resident)
	}
	if m.HeapUsed != 5 || m.HeapMax != 8.2e9 || m.VectorSearch.Count != 4 || m.Indexes["a"].Docs != 5 || m.Indexes["a"].LagMs != 0 {
		t.Errorf("got %+v, index %+v", m, m.Indexes["a"])
	}
}

// The lines are those of mongot 1.70.3 with builds paused, with no server to
// sync from, and so on.
func TestWhyPending(t *testing.T) {
	const status = `mongot_index_stats_indexStatusCode{generationId_logString="a-f6-u%d-a0",indexFeatureVersion="4",indexId_logString="a",status="%s"} 1.0` + "\n"
	const failed = `mongot_index_stats_indexing_initialSyncExceptions_total{generationId_logString="a-f6-u%d-a0",indexFeatureVersion="4",indexId_logString="a"} 2.0` + "\n"
	const noOp = `mongot_replication_mongodb_manager{type="noOp"} 1.0` + "\n"
	const recovered = `mongot_replication_mongodb_manager{type="noOp"} 0.0` + "\n" + `mongot_replication_mongodb_manager{type="normal"} 1.0` + "\n"
	const queued = `mongot_initialsync_queue_queuedSyncs{indexType="search",replicationType="DEFAULT"} 1.0
mongot_initialsync_queue_queuedSyncs{indexType="vector_search",replicationType="DEFAULT"} 2.0
mongot_initialsync_queue_queuedSyncs{indexType="vector_search_auto_embedding",replicationType="AUTO_EMBEDDING"} 9.0
mongot_initialsync_dispatcher_queuedSyncs{replicationType="DEFAULT"} 3.0` + "\n"
	const building = `mongot_initialsync_dispatcher_inProgressSyncs{indexType="search",replicationType="DEFAULT"} 2.0` + "\n"
	disk := func(used float64) string {
		return fmt.Sprintf("mongot_system_disk_space_data_path_free_bytes %g\nmongot_system_disk_space_data_path_total_bytes 1000\n", 1000-10*used)
	}
	waits, waitsFailed := fmt.Sprintf(status, 0, "NOT_STARTED"), fmt.Sprintf(status+failed, 0, "NOT_STARTED", 0)
	for _, c := range []struct{ name, metrics, want string }{
		{"built", fmt.Sprintf(status, 0, "STEADY") + disk(87), ""},
		{"building", fmt.Sprintf(status, 0, "INITIAL_SYNC") + disk(87), ""},
		{"collection not on this shard", fmt.Sprintf(status, 0, "DOES_NOT_EXIST") + disk(87), ""},
		{"disk over 85%", waitsFailed + recovered + disk(87), "Probably paused, as the disk is 87.0% full."},
		{"disk over 85%, not tried yet", fmt.Sprintf(status, 0, "UNKNOWN") + disk(87), "Probably paused"},
		{"disk freed, but not to 80%", waitsFailed + disk(83), "Probably paused, as the disk is 83.0% full."},
		{"disk below the pause, no attempt failed", waits + disk(83), "mongot has not started"},
		{"disk freed", waitsFailed + disk(70), "Failed attempts to build it: 2."},
		{"no server to sync from", waits + noOp + disk(30), "mongot has no server to sync from."},
		{"disk over 90%", waits + noOp + disk(92), "All indexing is paused, as the disk is 92.0% full."},
		{"disk over 90% before", waits + noOp + disk(87), "mongot replicates nothing."},
		{"queue", waits + recovered + queued + building + disk(30), "Waiting for its turn: 2 running, 3 queued."},
		{"queue, not a full disk", waits + queued + building + disk(87), "Waiting for its turn"},
		{"queue stopped", waits + queued + disk(30), "Queued, but mongot runs no builds."},
		{"no disk metrics", waits, "mongot has not started"},
		{"new version waits", fmt.Sprintf(status+failed+status, 0, "STEADY", 1, 1, "NOT_STARTED") + disk(83), "Probably paused"},
		{"failures of the version in use", fmt.Sprintf(status+failed+status, 0, "STEADY", 0, 1, "NOT_STARTED") + disk(83), "mongot has not started"},
	} {
		got := parseMongotMetrics(c.metrics).Indexes["a"]
		if got == nil {
			got = &mongotIndexMetrics{}
		}
		if !strings.HasPrefix(got.Pending, c.want) || (c.want == "") != (got.Pending == "") {
			t.Errorf("%s: %q, want %q", c.name, got.Pending, c.want)
		}
	}
}

func TestWithoutUnknownField(t *testing.T) {
	cmd := bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{}}, {Key: "newInternal", Value: 1}, {Key: "$_x", Value: 1}}
	for _, c := range []struct {
		err   string
		left  int
		retry bool
	}{
		{"(Location10742703) BSON field 'newInternal' is an unknown field", 3, true},
		{"(Location40415) BSON field 'FindCommandRequest.$_x' is an unknown field.", 3, true},
		{"BSON field 'find' is an unknown field", 4, false},            // the command itself
		{"BSON field 'readConcern.foo' is an unknown field", 4, false}, // not at the top level
		{"not authorized", 4, false},
	} {
		got, retry := withoutUnknownField(cmd, errors.New(c.err))
		if len(got) != c.left || retry != c.retry {
			t.Errorf("%s: got %v, retry %v", c.err, got, retry)
		}
	}
}

func TestGroupClients(t *testing.T) {
	conn := func(app, driver, client string, command bson.D) bson.D {
		return bson.D{{Key: "appName", Value: app}, {Key: "client", Value: client}, {Key: "command", Value: command},
			{Key: "clientMetadata", Value: bson.D{{Key: "driver", Value: bson.D{{Key: "name", Value: driver}}}}}}
	}
	routed := func(app, driver, client, clientOfMongos string) bson.D {
		return bson.D{{Key: "appName", Value: app}, {Key: "client", Value: client}, {Key: "clientMetadata", Value: bson.D{
			{Key: "driver", Value: bson.D{{Key: "name", Value: driver}}}, {Key: "mongos", Value: bson.D{{Key: "client", Value: clientOfMongos}}}}}}
	}
	hello := bson.D{{Key: "hello", Value: 1}}
	got := groupClients([]bson.D{
		// Two processes of one application: each watches the server over two connections
		conn("shop", "PyMongo", "10.0.0.1:4001", hello), conn("shop", "PyMongo", "10.0.0.1:4002", nil),
		conn("shop", "PyMongo", "10.0.0.2:4001", bson.D{{Key: "isMaster", Value: 1}}), conn("shop", "PyMongo", "10.0.0.2:4002", nil),
		conn("shop", "PyMongo", "10.0.0.1:4003", nil), conn("shop", "PyMongo", "10.0.0.2:4003", nil), conn("shop", "PyMongo", "[fd00::1]:4003", nil),
		// No name, one connection
		conn("", "nodejs", "10.0.0.3:4001", nil),
		// Only watching
		conn("idle", "nodejs", "10.0.0.4:4001", hello), conn("idle", "nodejs", "10.0.0.4:4002", nil),
		// The cluster itself, mongot and this tool
		conn("", "NetworkInterfaceTL-ReplNetwork", "10.0.0.5:4001", nil), conn("OplogFetcher", "MongoDB Internal Client", "10.0.0.5:4002", nil),
		conn("mongot steady state sync", "mongo-java-driver|mongot-sync", "10.0.0.5:4003", nil), conn(ownAppName, "mongo-go-driver", "10.0.0.6:4001", nil),
		// On a shard, operations that came through a mongos: waiting, and running
		conn("shop", "PyMongo", "", nil), routed("shop", "PyMongo", "10.0.0.7:4001", "10.0.0.1:5001"),
		// On that mongos, the client itself
		routed("web", "nodejs", "10.0.0.8:4001", "10.0.0.8:4001"),
	})
	want := []flowClient{
		{App: "shop", Driver: "PyMongo", Hosts: []string{"10.0.0.1", "10.0.0.2", "fd00::1"}, Connections: 3},
		{App: "", Driver: "nodejs", Hosts: []string{"10.0.0.3"}, Connections: 1},
		{App: "web", Driver: "nodejs", Hosts: []string{"10.0.0.8"}, Connections: 1},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("groupClients() = %+v, want %+v", got, want)
	}
}

func TestCountOps(t *testing.T) {
	cmd := func(n int64) map[string]interface{} { return map[string]interface{}{"total": n, "failed": int64(0)} }
	got := countOps(map[string]interface{}{
		"opcounters":     map[string]interface{}{"insert": int64(1), "update": int32(2), "delete": int64(4), "query": int64(1000), "getmore": int64(1000)},
		"opcountersRepl": map[string]interface{}{"insert": int64(8), "update": int64(16), "delete": int64(32)},
		"metrics":        map[string]interface{}{"commands": map[string]interface{}{"find": cmd(100), "aggregate": cmd(200), "getMore": cmd(1000)}},
	})
	if want := (opTotals{reads: 300, writes: 7, applied: 56}); got != want {
		t.Errorf("countOps() = %+v, want %+v", got, want)
	}
	if got := countOps(map[string]interface{}{}); got != (opTotals{}) {
		t.Errorf("countOps of an empty reply = %+v", got)
	}
}

func TestFindMongotVersion(t *testing.T) {
	// The explain output of a search without and with an index, shortened
	for name, reply := range map[string]bson.D{
		"mongotQuery": {{Key: "stages", Value: bson.A{bson.D{{Key: "$_internalSearchMongotRemote", Value: bson.D{
			{Key: "explain", Value: bson.D{{Key: "metadata", Value: bson.D{{Key: "mongotVersion", Value: "1.70.3"}}}}}}}}}}},
		"top": {{Key: "ok", Value: 1.0}, {Key: "mongotVersion", Value: "1.70.3"}},
	} {
		if got := findKey(reply, "mongotVersion"); got != "1.70.3" {
			t.Errorf("%s: findKey() = %v", name, got)
		}
	}
	if got := findKey(bson.D{{Key: "ok", Value: 0.0}}, "mongotVersion"); got != nil {
		t.Errorf("findKey() without the key = %v", got)
	}

	now := time.Now()
	for _, c := range []struct {
		name    string
		v       mongotVersion
		started time.Time
		want    bool
	}{
		{"same start", mongotVersion{"1.70.3", now.Add(-time.Hour), now.Add(-time.Hour)}, now.Add(-time.Hour + time.Second), true},
		{"restarted, maybe upgraded", mongotVersion{"1.70.3", now.Add(-time.Hour), now.Add(-time.Minute)}, now.Add(-10 * time.Second), false},
		{"no metrics, asked recently", mongotVersion{"1.70.3", time.Time{}, now.Add(-time.Minute)}, time.Time{}, true},
		{"no metrics, asked long ago", mongotVersion{"1.70.3", time.Time{}, now.Add(-time.Hour)}, time.Time{}, false},
		{"not found, asked recently", mongotVersion{"", now, now.Add(-time.Minute)}, now, true},
		{"not found, asked long ago", mongotVersion{"", now, now.Add(-time.Hour)}, now, false},
	} {
		if got := c.v.current(c.started); got != c.want {
			t.Errorf("%s: current() = %v", c.name, got)
		}
	}
}

func TestCallKey(t *testing.T) {
	// The same as recordedKey() in templates/index.html has to make
	got := callKey("/api/x", url.Values{
		"uri":     {"mongodb://u:p%40w@h1:1,h2:2/?replicaSet=rs&authSource=admin"},
		"node":    {"mongodb://u:p@b:1/?directConnection=true", "mongodb+srv://a.example.net"},
		"db":      {"my db"},
		"minMs":   {"0"},
		"cmdType": {""},
		"ports":   {`{"h:1":{"health":2}}`},
	})
	if want := "/api/x\ndb=my db\nnode=b:1!\nnode=a.example.net\nuri=h1:1,h2:2"; got != want {
		t.Errorf("callKey() = %q, want %q", got, want)
	}
}

func TestCleanCredentials(t *testing.T) {
	var c credentials
	c.addURI("mongodb://admin:p%40ss%22w@h1:1/?tls=true&tlsCertificateKeyFilePassword=k3y")
	c.addURI("mongodb://own:Tr0ub4dor%263%2F@h9:1/?replicaSet=b")
	in := `{"z":"mongodb://admin:p%40ss%22w@h1:1/?tls=true\u0026tlsCertificateKeyFilePassword=k3y","a":1,"m":[` +
		`"to mongodb+srv://other:secret@h2/db","for admin:p@ss\"w@h3","\"quoted\" \\","someone@example.com","ftp://joe:pw@h/x"],"n":12345678901234567890,` +
		`"log":"{\"argv\":[\"Tr0ub4dor&3/\"],\"x\":\"Tr0ub4dor%263%2F\"} mongodb://u:a/b@c@h4/db"}`
	want := `{"z":"mongodb://h1:1/?tls=true\u0026tlsCertificateKeyFilePassword=********","a":1,"m":[` +
		`"to mongodb+srv://h2/db","for admin:********@h3","\"quoted\" \\","someone@example.com","ftp://h/x"],"n":12345678901234567890,` +
		`"log":"{\"argv\":[\"********\"],\"x\":\"********\"} mongodb://h4/db"}`
	got, err := c.clean([]byte(in))
	if err != nil || string(got) != want {
		t.Errorf("clean() %v\n got %s\nwant %s", err, got, want)
	}
	if err := c.verify(got); err != nil {
		t.Errorf("verify() of the cleaned text: %v", err)
	}
	for _, bad := range []string{`["x Tr0ub4dor\u00263/ y"]`, `{"a":"mongodb://u:p@h/"}`} {
		if c.verify([]byte(bad)) == nil {
			t.Errorf("verify(%s) found nothing", bad)
		}
	}
	// k3y and p@ss"w are too short to be masked wherever they occur, but are reported.
	if !c.wordsIn([]byte("a k3y b")) || c.wordsIn([]byte("nothing")) {
		t.Error("wordsIn() is wrong")
	}
}

func TestMaskJSON(t *testing.T) {
	const m = maskedText
	for in, want := range map[string]string{
		// JSON, plain and in a string in JSON
		`{"user":"joe","password":"x1","n":5}`:                         `{"user":"joe","password":"` + m + `","n":5}`,
		`{"pwd": "a\"b,}", "roles":["r"]}`:                             `{"pwd": "` + m + `", "roles":["r"]}`,
		`{"log":"{\"passwd\":\"a\\\"b\",\"n\":1}"}`:                    `{"log":"{\"passwd\":\"` + m + `\",\"n\":1}"}`,
		`{"password":{"$in":["a","b"],"$exists":true},"x":"y"}`:        `{"password":{"$in":["` + m + `","` + m + `"],"$exists":true},"x":"y"}`,
		`{"apiKey":123456,"api_key":"k","clientSecret":null}`:          `{"apiKey":"` + m + `","api_key":"` + m + `","clientSecret":null}`,
		`{"credentials":{"SCRAM-SHA-256":{"storedKey":"q","n":"z"}}}`:  `{"credentials":{"SCRAM-SHA-256":{"storedKey":"` + m + `","n":"` + m + `"}}}`,
		`{"saslStart":1,"mechanism":"PLAIN","payload":"AGpvZQ=="}`:     `{"saslStart":1,"mechanism":"PLAIN","payload":"` + m + `"}`,
		`{"argv":["mongod","--keyFilePassword","abc","--port","1"]}`:   `{"argv":["mongod","--keyFilePassword","` + m + `","--port","1"]}`,
		`{"cmd":"mongosh -u joe --password hunter2 --quiet"}`:          `{"cmd":"mongosh -u joe --password ` + m + ` --quiet"}`,
		`{"a":"password=hunter2&x=1","b":"{ password: \"q\", c: 1 }"}`: `{"a":"password=` + m + `\u0026x=1","b":"{ password: \"` + m + `\", c: 1 }"}`,
		// A long log line is cut anywhere
		`{"log":"{\"password\":\"abc"}`: `{"log":"{\"password\":\"` + m + `"}`,
		`{"log":"{\"password\":"}`:      `{"log":"{\"password\":"}`,
		`{"log":"password=","x":"a"}`:   `{"log":"password=","x":"a"}`,
		// Nothing secret: index keys, flags, names, text about passwords
		`{"key":{"password":1},"name":"password_1"}`:          `{"key":{"password":1},"name":"password_1"}`,
		`{"passwordDigestor":false,"msg":"password changed"}`: `{"passwordDigestor":false,"msg":"password changed"}`,
		`{"collection":"passwords","tokens":5}`:               `{"collection":"passwords","tokens":5}`,
	} {
		got := maskJSON(in, maskText)
		if got != want {
			t.Errorf("maskJSON(%s)\n got %s\nwant %s", in, got, want)
		}
		if !json.Valid([]byte(got)) {
			t.Errorf("maskJSON(%s) is no valid JSON: %s", in, got)
		}
		if again := maskJSON(got, maskText); again != got {
			t.Errorf("masking twice changes %s into %s", got, again)
		}
	}
}

// Whatever a password looks like, and however deep the JSON in strings it is in
// goes, nothing of it stays, and what is around it does.
func TestMaskAnyPassword(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	odd := []string{`"`, `\`, `'`, `{`, `}`, `[`, `]`, `,`, `:`, ` `, `=`, `&`, `<`, `@`, `/`, `%`, `\"`, `\\`, "\n", "é", "$"}
	for i := 0; i < 5000; i++ {
		pw := ""
		for j := 0; j <= rnd.Intn(4); j++ {
			pw += "Zq9x"
			for k := rnd.Intn(3); k > 0; k-- {
				pw += odd[rnd.Intn(len(odd))]
			}
		}
		var v interface{} = bson.M{[]string{"password", "pwd", "client_secret"}[rnd.Intn(3)]: pw}
		if rnd.Intn(3) == 0 {
			v = bson.M{"password": bson.M{"$in": []string{pw, pw}}}
		}
		v = bson.M{"after": "kept1", "aaa": "kept2", "q": v}
		for depth := rnd.Intn(4); depth > 0; depth-- {
			b, _ := json.Marshal(v)
			v = bson.M{"msg": string(b), "z": "kept3"}
		}
		in, _ := json.Marshal(v)
		got := maskJSON(string(in), maskText)
		if strings.Contains(got, "Zq9x") || strings.Count(got, "kept") != strings.Count(string(in), "kept") || !json.Valid([]byte(got)) {
			t.Fatalf("password %q\n in %s\nout %s", pw, in, got)
		}
	}
}

func TestMaskOnRequest(t *testing.T) {
	api := maskOnRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { jsonErr(w, `bad {"password":"x1"}`, 418) }))
	for header, want := range map[string]string{"": `x1`, "1": maskedText} {
		r, w := httptest.NewRequest("POST", "/api/x", nil), httptest.NewRecorder()
		r.Header.Set(maskHeader, header)
		api.ServeHTTP(w, r)
		if w.Code != 418 || !strings.Contains(w.Body.String(), want) || header != "" && strings.Contains(w.Body.String(), "x1") {
			t.Errorf("with %q: %d %s", header, w.Code, w.Body)
		}
	}
}

// fakeAPI answers like the API of a cluster with four shards. One node of b is
// down, c and d have users of their own.
type fakeAPI struct {
	sync.Mutex
	asked map[string]int // by path and node
}

func (f *fakeAPI) refuses(uri string) bool {
	return (strings.Contains(uri, "@c1:") || strings.Contains(uri, "@d1:")) && !strings.Contains(uri, "own:0wn%2Fpassw0rd@")
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const cred, direct = "mongodb://root:s3cret@", "/?directConnection=true"
	uri := formURI(r)
	f.Lock()
	f.asked[r.URL.Path+" "+hostFromURI(uri)]++
	f.Unlock()
	if hostFromURI(uri) == "b2:1" {
		jsonErr(w, "ping failed for "+uri, 500)
		return
	}
	if f.refuses(uri) {
		jsonErr(w, "authentication failed for "+uri, 500)
		return
	}
	set := func(name, hosts string) map[string]string {
		return map[string]string{"id": name, "role": "shard", "uri": cred + hosts + "/?replicaSet=" + name}
	}
	switch r.URL.Path {
	case "/api/topology":
		jsonOK(w, map[string]interface{}{"type": "sharded", "nodes": []interface{}{set("a", "a1:1"), set("b", "b1:1,b2:1"),
			set("c", "c1:1"), set("d", "d1:1"),
			map[string]string{"id": "mongos-0", "role": "mongos", "uri": cred + "r1:1"}}})
	case "/api/rs/status/all":
		out := []map[string]string{}
		for _, u := range r.Form["rs_uri"] {
			st := map[string]string{"uri": u}
			if f.refuses(u) {
				st["error"] = "authentication failed for " + u
			}
			out = append(out, st)
		}
		jsonOK(w, out)
	case "/api/rs/members":
		members := []MemberNode{{ID: "a/a1:1", Role: "primary", URI: cred + "a1:1" + direct, RS: "a"}, {ID: "b/b1:1", Role: "primary", URI: cred + "b1:1" + direct, RS: "b"},
			{ID: "b/b2:1", Role: "secondary", URI: cred + "b2:1" + direct, RS: "b"}, {ID: "b/b3:1", Role: "arbiter", URI: cred + "b3:1" + direct, RS: "b"}}
		for _, u := range r.Form["rs_uri"] {
			if rs := extractShardID(u); (rs == "c" || rs == "d") && !f.refuses(u) {
				members = append(members, MemberNode{ID: rs + "/" + rs + "1:1", Role: "primary", URI: deriveURI(u, rs+"1:1", "directConnection=true"), RS: rs})
			}
		}
		jsonOK(w, members)
	case "/api/db/stats":
		jsonOK(w, []map[string]string{{"name": "admin"}, {"name": "config"}, {"name": "shop"}})
	case "/api/db/coll-stats":
		jsonOK(w, []map[string]interface{}{{"name": "items", "isSharded": r.FormValue("db") == "shop"}})
	case "/api/db/profiler-entries":
		w.Write([]byte(`[{"ns":"shop.items","commandEJSON":"{\"find\":\"items\"}"}]`))
	case "/api/server/hostinfo":
		panic("broken handler")
	default:
		jsonOK(w, map[string]string{"uri": uri})
	}
}

func TestReport(t *testing.T) {
	api := &fakeAPI{asked: map[string]int{}}
	file := filepath.Join(t.TempDir(), "report.html")
	o := reportOptions{uri: "mongodb://root:s3cret@r1:1/", output: file, oplogMinutes: 0, zstdLevel: 1}
	var asked []string
	ask := func(part, why string, last login, lastPart string) (login, bool) {
		asked = append(asked, part+"|"+why+"|"+lastPart)
		switch len(asked) {
		case 1:
			return login{"own", "wrong-passw0rd"}, true
		case 2:
			return login{"own", "0wn/passw0rd"}, true
		}
		return login{}, false
	}
	if err := runReport(api, o, ask); err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if left, _ := filepath.Glob(filepath.Join(filepath.Dir(file), ".mca-report-*")); len(left) > 0 {
		t.Errorf("temporary files left behind: %v", left)
	}
	_, rest, _ := strings.Cut(string(page), `<script id="data" type="application/zstd;base64">`)
	packed, _, _ := strings.Cut(rest, "</script>")
	raw, err := base64.StdEncoding.DecodeString(packed)
	if err != nil {
		t.Fatal(err)
	}
	dec, _ := zstd.NewReader(nil)
	data, err := dec.DecodeAll(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"shard c|The login was refused.|", "shard c|The login was refused.|", "shard d|The login was refused.|shard c"}; !reflect.DeepEqual(asked, want) {
		t.Errorf("asked for %q, want %q", asked, want)
	}
	for _, secret := range []string{"s3cret", "passw0rd", "commandEJSON"} {
		if strings.Contains(string(data), secret) || strings.Contains(string(page), "root:"+secret) {
			t.Errorf("the report contains %q", secret)
		}
	}
	for _, link := range []string{"fonts.googleapis.com", `src="/`, "url(/fonts"} {
		if strings.Contains(string(page), link) {
			t.Errorf("the report needs the network: %s", link)
		}
	}
	var d reportData
	if err := json.Unmarshal(data, &d); err != nil {
		t.Fatal(err)
	}
	if want := []string{"admin", "shop"}; !reflect.DeepEqual(d.DBs, want) {
		t.Errorf("databases = %v, want %v", d.DBs, want)
	}
	for key, want := range map[string]string{
		"/api/server/status\nuri=a1:1!":                                                           `{"uri":"mongodb://a1:1/?directConnection=true"}`,
		"/api/server/status\nuri=b2:1!":                                                           `{"error":"ping failed for mongodb://b2:1/?directConnection=true"}`,
		"/api/server/hostinfo\nuri=r1:1":                                                          `{"error":"internal error: broken handler"}`,
		"/api/db/chunk-distribution\nns=shop.items\nuri=r1:1":                                     `{"uri":"mongodb://r1:1/"}`,
		"/api/db/profiler-entries\ndb=shop\nlimit=100\nuri=b1:1!":                                 `[{"ns":"shop.items"}]`,
		"/api/search/status\nnode=a1:1!\nnode=b1:1!\nnode=b2:1!\nnode=c1:1!\nnode=r1:1\nuri=r1:1": `{"uri":"mongodb://r1:1/"}`,
		"/api/rs/status/all\nrs_uri=d1:1\nuri=r1:1":                                               `[{"error":"authentication failed for mongodb://d1:1/?replicaSet=d","uri":"mongodb://d1:1/?replicaSet=d"}]`,
		"/api/rs/config\nuri=c1:1":                                                                `{"uri":"mongodb://c1:1/?replicaSet=c"}`,
		"/api/current-op\nuri=c1:1!":                                                              `{"uri":"mongodb://c1:1/?directConnection=true"}`,
		"/api/user/users\ndb=shop\nuri=d1:1":                                                      `{"error":"authentication failed for mongodb://d1:1/?replicaSet=d"}`,
		"/api/user/users\ndb=shop\nuri=b1:1,b2:1":                                                 `{"uri":"mongodb://b1:1,b2:1/?replicaSet=b"}`,
		"/api/server/getparam\nparam=flowControlTargetLagSeconds\nuri=a1:1!":                      `{"uri":"mongodb://a1:1/?directConnection=true"}`,
		"/api/db/indexes\ncollection=items\ndb=admin\nuri=r1:1":                                   `{"uri":"mongodb://r1:1/"}`,
	} {
		if got := string(d.Calls[key].Body); got != want {
			t.Errorf("%q = %s, want %s", key, got, want)
		}
	}
	why := []missingPart{
		{"b2:1", "instance", "It could not be reached.", "ping failed for mongodb://b2:1/?directConnection=true"},
		{"d", "shard", "The login was refused. No other credentials were given.", "authentication failed for mongodb://d1:1/?replicaSet=d"},
	}
	if !reflect.DeepEqual(d.Missing, why) {
		t.Errorf("missing = %+v, want %+v", d.Missing, why)
	}
	for call, n := range api.asked {
		if strings.HasSuffix(call, " d1:1") {
			t.Errorf("the shard that refuses the login was asked %d times for %s", n, call)
		}
	}
	if n := api.asked["/api/ping b2:1"]; n != 1 {
		t.Errorf("the node that is down was pinged %d times", n)
	}
	for call := range api.asked {
		if strings.HasSuffix(call, " b2:1") && call != "/api/ping b2:1" {
			t.Errorf("the node that is down was asked for %s", call)
		}
	}
	for key := range d.Calls {
		if strings.Contains(key, "uri=b3:1") && !strings.HasPrefix(key, "/api/db/security-status") {
			t.Errorf("the arbiter was asked for %q", key)
		}
	}

	for _, bad := range []reportOptions{{uri: "", zstdLevel: 1}, {uri: "h:1", zstdLevel: 1}, {uri: o.uri}, {uri: o.uri, zstdLevel: 1, oplogMinutes: -1},
		{uri: o.uri, zstdLevel: 1, output: filepath.Join(file, "x")}, {uri: "mongodb://root:s3cret@b2:1", zstdLevel: 1, output: file}} {
		if err := runReport(api, bad, nil); err == nil || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("runReport(%+v) = %v", bad, err)
		}
	}
}

func TestSession(t *testing.T) {
	call := func(h http.HandlerFunc, body string) (int, string) {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest("POST", "/", strings.NewReader(body)))
		return w.Code, strings.TrimSpace(w.Body.String())
	}
	const session = `{"uri":"mongodb://root:s3cret@h:1/"}`
	var seals [2]struct{ Sealed string }
	for i := range seals {
		_, body := call(handleSessionSeal, session)
		if err := json.Unmarshal([]byte(body), &seals[i]); err != nil {
			t.Fatal(err)
		}
		if raw, err := base64.StdEncoding.DecodeString(seals[i].Sealed); err != nil || strings.Contains(string(raw), "s3cret") {
			t.Errorf("sealed session %q, %v", raw, err)
		}
		if code, body := call(handleSessionOpen, seals[i].Sealed); code != 200 || body != session {
			t.Errorf("opened %d %s", code, body)
		}
	}
	if seals[0] == seals[1] {
		t.Error("the same session is sealed the same way twice")
	}
	damaged := []byte(seals[0].Sealed)
	damaged[30] ^= 1
	for _, bad := range []string{"", "x", "AAAA", string(damaged), seals[0].Sealed[:40]} {
		if code, body := call(handleSessionOpen, bad); code < 400 || !strings.Contains(body, "error") {
			t.Errorf("open(%q) = %d %s", bad, code, body)
		}
	}
	if code, _ := call(handleSessionSeal, "no json"); code != 400 {
		t.Errorf("sealing something else gives %d", code)
	}
}
