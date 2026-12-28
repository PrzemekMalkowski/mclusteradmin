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

// Sharding status, balancer, default write concern and chunk distribution.

package main

import (
	"context"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ── Sharding status + controls ────────────────────────────────────────────────

type BalancerRound struct {
	Time    string                 `json:"time"`
	Error   bool                   `json:"error"`
	Details map[string]interface{} `json:"details"`
}

type MigResult struct {
	Note  string `json:"note"`
	Count int    `json:"count"`
}

func handleShStatus(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)

	nodes, err := discoverTopology(uri)
	if err != nil {
		jsonOK(w, map[string]interface{}{"notSharded": true, "error": err.Error()})
		return
	}

	balancer, _ := runCmd(uri, "admin", bson.D{{Key: "balancerStatus", Value: 1}})
	dbs, _ := runCmd(uri, "admin", bson.D{{Key: "listDatabases", Value: 1}})
	rwcRes, _ := runCmd(uri, "admin", bson.D{{Key: "getDefaultRWConcern", Value: 1}})

	// ── Balancer round history (last 5 from config.actionlog) ──
	var balRounds []BalancerRound
	if brRes, err2 := runCmd(uri, "config", bson.D{
		{Key: "find", Value: "actionlog"},
		{Key: "filter", Value: bson.D{{Key: "what", Value: "balancer.round"}}},
		{Key: "sort", Value: bson.D{{Key: "time", Value: -1}}},
		{Key: "limit", Value: 5},
	}); err2 == nil {
		if cursor := toMap(brRes["cursor"]); cursor != nil {
			for _, row := range toSlice(cursor["firstBatch"]) {
				m := toMap(row)
				if m == nil {
					continue
				}
				br := BalancerRound{Details: toMap(m["details"])}
				if br.Details != nil {
					if e, ok := br.Details["errorOccured"].(bool); ok {
						br.Error = e // sic: this is how the server spells it
					} else if e, ok := br.Details["errorOccurred"].(bool); ok {
						br.Error = e
					}
				}
				// time field is a bson.DateTime → already converted to RFC3339 string
				br.Time, _ = m["time"].(string)
				balRounds = append(balRounds, br)
			}
		}
	}
	// Count failed in last 5
	failedRounds := 0
	for _, br := range balRounds {
		if br.Error {
			failedRounds++
		}
	}

	// ── Migration results last 24 h (config.changelog, what=moveChunk.from) ──
	cutoff := bson.NewDateTimeFromTime(time.Now().Add(-24 * time.Hour))
	migCounts := map[string]int{}
	migrations, _ := findDocs(uri, "config", "changelog", bson.D{
		{Key: "what", Value: "moveChunk.from"},
		{Key: "time", Value: bson.D{{Key: "$gt", Value: cutoff}}},
	}, options.Find().SetProjection(bson.D{{Key: "details.note", Value: 1}}).SetLimit(20000))
	for _, d := range migrations {
		note := "unknown"
		if details, ok := lookup(d, "details").(bson.D); ok {
			if n, ok := lookup(details, "note").(string); ok && n != "" {
				note = n
			}
		}
		migCounts[note]++
	}
	var migResults []MigResult
	for note, cnt := range migCounts {
		migResults = append(migResults, MigResult{Note: note, Count: cnt})
	}
	sort.Slice(migResults, func(i, j int) bool { return migResults[i].Count > migResults[j].Count })
	if len(migResults) == 0 {
		migResults = []MigResult{{Note: "No migrations in last 24h", Count: 0}}
	}

	jsonOK(w, map[string]interface{}{
		"nodes":        nodes,
		"balancer":     balancer,
		"dbs":          dbs,
		"rwconcern":    rwcRes,
		"balRounds":    balRounds,
		"failedRounds": failedRounds,
		"migResults":   migResults,
	})
}

func handleBalancerToggle(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	enable := r.FormValue("enable") == "true"
	cmd := bson.D{{Key: "balancerStop", Value: 1}}
	if enable {
		cmd = bson.D{{Key: "balancerStart", Value: 1}}
	}
	res, err := runWriteCmd(uri, "admin", cmd)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, res)
}

func handleSetWriteConcern(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	wStr := r.FormValue("w")
	jStr := r.FormValue("j")
	wtStr := r.FormValue("wtimeout")

	wc := bson.D{}
	if wStr != "" {
		// Atoi, not Sscanf: "2dc" is a custom write concern tag, not 2.
		if wNum, err := strconv.Atoi(wStr); err == nil {
			wc = append(wc, bson.E{Key: "w", Value: wNum})
		} else {
			wc = append(wc, bson.E{Key: "w", Value: wStr})
		}
	}
	if jStr != "" {
		wc = append(wc, bson.E{Key: "j", Value: jStr == "true"})
	}
	if wtStr != "" {
		wt, err := strconv.ParseInt(wtStr, 10, 64)
		if err != nil || wt < 0 {
			jsonErr(w, "wtimeout must be a non-negative number of milliseconds", 400)
			return
		}
		wc = append(wc, bson.E{Key: "wtimeout", Value: wt})
	}

	res, err := runWriteCmd(uri, "admin", bson.D{
		{Key: "setDefaultRWConcern", Value: 1},
		{Key: "defaultWriteConcern", Value: wc},
	})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, res)
}

// ── Chunk Distribution ─────────────────────────────────────────────────────────

type ChunkDist struct {
	ShardID    string  `json:"shardId"`
	ChunkCount int     `json:"chunkCount"`
	ChunkPct   float64 `json:"chunkPct"`
	DataSize   int64   `json:"dataSize"`
	Objects    int64   `json:"objects"`
	DataPct    float64 `json:"dataPct"`
	ObjPct     float64 `json:"objPct"`
}

type ChunkDistResult struct {
	Namespace    string      `json:"namespace"`
	ShardKey     string      `json:"shardKey"`
	TotalChunks  int         `json:"totalChunks"`
	Distribution []ChunkDist `json:"distribution"`
	BalanceScore float64     `json:"balanceScore"` // 0-1: 1=perfectly balanced, 0=highly imbalanced

	// IncludesOrphans marks sizes taken from collStats (servers before 6.0.3).
	IncludesOrphans bool `json:"includesOrphans"`
}

// shardedCollections returns the shard key of every sharded collection, by
// namespace; filter narrows the scan of config.collections. On a replica set
// config.collections does not exist and the result is empty.
func shardedCollections(uri string, filter bson.D) (map[string]bson.D, error) {
	docs, err := findDocs(uri, "config", "collections",
		append(filter, bson.E{Key: "dropped", Value: bson.D{{Key: "$ne", Value: true}}}))
	if err != nil {
		return nil, err
	}
	out := map[string]bson.D{}
	for _, d := range docs {
		// Since 5.0 "unsplittable" entries track collections that are NOT
		// sharded (e.g. after moveCollection).
		if u, _ := lookup(d, "unsplittable").(bool); u {
			continue
		}
		ns, _ := lookup(d, "_id").(string)
		key, _ := lookup(d, "key").(bson.D)
		if ns != "" && key != nil {
			out[ns] = key
		}
	}
	return out, nil
}

// inDatabase is a config.collections filter for the collections of one database.
func inDatabase(dbName string) bson.D {
	return bson.D{{Key: "_id", Value: bson.Regex{Pattern: "^" + regexp.QuoteMeta(dbName) + "\\."}}}
}

func handleShardedCollections(w http.ResponseWriter, r *http.Request) {
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	if dbName == "" {
		jsonErr(w, "db required", 400)
		return
	}
	sharded, err := shardedCollections(uri, inDatabase(dbName))
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	collections := []string{}
	for ns := range sharded {
		collections = append(collections, strings.TrimPrefix(ns, dbName+"."))
	}
	sort.Strings(collections)
	jsonOK(w, map[string]interface{}{"collections": collections})
}

func handleChunkDistribution(w http.ResponseWriter, r *http.Request) {
	uri := formURI(r)
	ns := strings.TrimSpace(r.FormValue("ns")) // "dbName.collName"
	dbName, coll, ok := strings.Cut(ns, ".")
	if !ok || dbName == "" || coll == "" {
		jsonErr(w, "ns must be a full namespace (db.collection)", 400)
		return
	}

	sharded, err := shardedCollections(uri, bson.D{{Key: "_id", Value: ns}})
	if err != nil {
		if isAuthErr(err) {
			jsonErrWithShard(w, err.Error(), extractShardID(uri), rawFormURI(r), 401)
			return
		}
		jsonErr(w, err.Error(), 500)
		return
	}
	key, ok := sharded[ns]
	if !ok {
		jsonErr(w, "Collection not found or not sharded: "+ns, 404)
		return
	}
	result := ChunkDistResult{Namespace: ns, ShardKey: formatKeyPattern(key), Distribution: []ChunkDist{}}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	shards := map[string]*ChunkDist{}
	shard := func(id string) *ChunkDist {
		if shards[id] == nil {
			shards[id] = &ChunkDist{ShardID: id}
		}
		return shards[id]
	}
	// Seed with every shard, so that one holding nothing shows up as empty
	// instead of being silently left out of the balance score.
	if ls, err := runCmd(uri, "admin", bson.D{{Key: "listShards", Value: 1}}); err == nil {
		for _, s := range toSlice(ls["shards"]) {
			if id, _ := toMap(s)["_id"].(string); id != "" {
				shard(id)
			}
		}
	}

	if err := ownedDataPerShard(ctx, c, ns, shard); err != nil {
		// $shardedDataDistribution needs 6.0.3+. collStats works everywhere but
		// also counts orphaned documents, which the UI points out.
		debugLog("$shardedDataDistribution: %v — falling back to collStats", err)
		if err := storedDataPerShard(ctx, c, dbName, coll, shard); err != nil {
			jsonErr(w, "Failed to get shard distribution: "+err.Error(), 500)
			return
		}
		result.IncludesOrphans = true
	}
	if err := chunksPerShard(ctx, c, ns, shard); err != nil {
		jsonErr(w, "Failed to count chunks: "+err.Error(), 500)
		return
	}

	var totalData, totalObjs int64
	for _, s := range shards {
		totalData += s.DataSize
		totalObjs += s.Objects
		result.TotalChunks += s.ChunkCount
	}
	pct := func(part, total int64) float64 {
		if total == 0 {
			return 0
		}
		return float64(part) / float64(total) * 100
	}
	avg := float64(totalData) / float64(max(len(shards), 1))
	var variance float64
	for _, s := range shards {
		s.ChunkPct = pct(int64(s.ChunkCount), int64(result.TotalChunks))
		s.DataPct = pct(s.DataSize, totalData)
		s.ObjPct = pct(s.Objects, totalObjs)
		result.Distribution = append(result.Distribution, *s)
		variance += math.Pow(float64(s.DataSize)-avg, 2) / float64(len(shards))
	}
	result.BalanceScore = 1
	if avg > 0 {
		result.BalanceScore = 1 - math.Min(1, math.Sqrt(variance)/avg)
	}
	sort.Slice(result.Distribution, func(i, j int) bool {
		a, b := result.Distribution[i], result.Distribution[j]
		if a.DataSize != b.DataSize {
			return a.DataSize > b.DataSize
		}
		return a.ShardID < b.ShardID
	})
	jsonOK(w, result)
}

// ownedDataPerShard fills sizes from $shardedDataDistribution, which excludes
// orphaned documents.
func ownedDataPerShard(ctx context.Context, c *mongo.Client, ns string, shard func(string) *ChunkDist) error {
	cur, err := c.Database("admin").Aggregate(ctx, bson.A{
		bson.D{{Key: "$shardedDataDistribution", Value: bson.D{}}},
		bson.D{{Key: "$match", Value: bson.D{{Key: "ns", Value: ns}}}},
	})
	if err != nil {
		return err
	}
	var docs []bson.D
	if err := cur.All(ctx, &docs); err != nil {
		return err
	}
	for _, d := range docs {
		for _, s := range toSlice(docToMap(d)["shards"]) {
			m := toMap(s)
			if id, _ := m["shardName"].(string); id != "" {
				shard(id).DataSize = toInt64(m["ownedSizeBytes"])
				shard(id).Objects = toInt64(m["numOwnedDocuments"])
			}
		}
	}
	return nil
}

func storedDataPerShard(ctx context.Context, c *mongo.Client, dbName, coll string, shard func(string) *ChunkDist) error {
	raw, err := readCmd(ctx, c, dbName, bson.D{{Key: "collStats", Value: coll}})
	if err != nil {
		return err
	}
	for id, s := range toMap(docToMap(raw)["shards"]) {
		shard(id).DataSize = toInt64(toMap(s)["size"])
		shard(id).Objects = toInt64(toMap(s)["count"])
	}
	return nil
}

func chunksPerShard(ctx context.Context, c *mongo.Client, ns string, shard func(string) *ChunkDist) error {
	config := c.Database("config")
	var coll bson.D
	if err := config.Collection("collections").FindOne(ctx, bson.D{{Key: "_id", Value: ns}}).Decode(&coll); err != nil {
		return err
	}
	// Chunks reference their collection by uuid since 5.0, by namespace before.
	match := bson.A{bson.D{{Key: "ns", Value: ns}}}
	if uuid := lookup(coll, "uuid"); uuid != nil {
		match = append(match, bson.D{{Key: "uuid", Value: uuid}})
	}
	cur, err := config.Collection("chunks").Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: match}}}},
		bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$shard"},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}},
		}}},
	})
	if err != nil {
		return err
	}
	var rows []bson.D
	if err := cur.All(ctx, &rows); err != nil {
		return err
	}
	for _, d := range rows {
		if id, _ := lookup(d, "_id").(string); id != "" {
			shard(id).ChunkCount = int(toInt64(lookup(d, "n")))
		}
	}
	return nil
}
