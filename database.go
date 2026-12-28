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

// Database / collection statistics and index management.

package main

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ── DB Stats ──────────────────────────────────────────────────────────────────

type ShardDist struct {
	ShardID     string  `json:"shardId"`
	DataSize    int64   `json:"dataSize"`
	StorageSize int64   `json:"storageSize"`
	Objects     int64   `json:"objects"`
	DataPct     float64 `json:"dataPct"`
	ObjPct      float64 `json:"objPct"`
}

type DBStat struct {
	Name               string      `json:"name"`
	SizeOnDisk         int64       `json:"sizeOnDisk"`
	DataSize           int64       `json:"dataSize"`
	StorageSize        int64       `json:"storageSize"`
	IndexSize          int64       `json:"indexSize"`
	Objects            int64       `json:"objects"`
	Collections        int64       `json:"collections"`        // accurate: from listCollections
	ShardedCollections int64       `json:"shardedCollections"` // from config.collections
	Indexes            int64       `json:"indexes"`
	AvgObjSize         float64     `json:"avgObjSize"`
	PrimaryShard       string      `json:"primaryShard"`
	IsPartitioned      bool        `json:"isPartitioned"`
	ShardDist          []ShardDist `json:"shardDist"`
}

func handleDbStats(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)

	listRes, err := runCmd(uri, "admin", bson.D{{Key: "listDatabases", Value: 1}})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	dbs := toSlice(listRes["databases"])

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	// Fetch sharded collection set from config.collections (sharded clusters only).
	// Key: "dbName.collName".
	shardedColls, _ := shardedCollections(uri, bson.D{})

	// Fetch primary shard per DB from config.databases
	primaryShards := map[string]string{}
	partitioned := map[string]bool{}
	dbConf, _ := findDocs(uri, "config", "databases", bson.D{})
	for _, d := range dbConf {
		dbName, _ := lookup(d, "_id").(string)
		primaryShards[dbName], _ = lookup(d, "primary").(string)
		partitioned[dbName], _ = lookup(d, "partitioned").(bool)
	}

	var mu sync.Mutex
	var stats []DBStat
	var wg sync.WaitGroup

	for _, dbRaw := range dbs {
		dbm := toMap(dbRaw)
		if dbm == nil {
			continue
		}
		name, _ := dbm["name"].(string)
		if name == "" {
			continue
		}
		sizeOnDisk := toInt64(dbm["sizeOnDisk"])

		wg.Add(1)
		go func(name string, sizeOnDisk int64) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			st := DBStat{
				Name:          name,
				SizeOnDisk:    sizeOnDisk,
				PrimaryShard:  primaryShards[name],
				IsPartitioned: partitioned[name],
			}

			// ── Accurate collection count via listCollections ──
			// dbStats.collections is unreliable through mongos.
			if names, err2 := c.Database(name).ListCollectionNames(ctx, bson.D{}); err2 == nil {
				st.Collections = int64(len(names))
				// Count sharded collections for this DB
				for _, colName := range names {
					if _, ok := shardedColls[name+"."+colName]; ok {
						st.ShardedCollections++
					}
				}
			}

			// ── dbStats for sizes, objects, indexes ──
			if raw, err2 := readCmd(ctx, c, name, bson.D{
				{Key: "dbStats", Value: 1},
				{Key: "scale", Value: 1},
			}); err2 == nil {
				m := docToMap(raw)
				st.DataSize = toInt64(m["dataSize"])
				st.StorageSize = toInt64(m["storageSize"])
				st.IndexSize = toInt64(m["indexSize"])
				st.Objects = toInt64(m["objects"])
				st.Indexes = toInt64(m["indexes"])
				st.AvgObjSize = toFloat64(m["avgObjSize"])

				// ── Per-shard distribution from raw field (mongos only) ──
				if rawShards := toMap(m["raw"]); rawShards != nil {
					totalData := st.DataSize
					totalObjs := st.Objects
					if totalData == 0 {
						totalData = 1
					}
					if totalObjs == 0 {
						totalObjs = 1
					}
					for shardKey, shardRaw := range rawShards {
						sm := toMap(shardRaw)
						if sm == nil {
							continue
						}
						// shardKey is "rsName/host:port,..." — extract rsName only
						shardID := shardKey
						if idx := strings.Index(shardKey, "/"); idx >= 0 {
							shardID = shardKey[:idx]
						}
						sd := ShardDist{
							ShardID:     shardID,
							DataSize:    toInt64(sm["dataSize"]),
							StorageSize: toInt64(sm["storageSize"]),
							Objects:     toInt64(sm["objects"]),
						}
						sd.DataPct = float64(sd.DataSize) / float64(totalData) * 100
						sd.ObjPct = float64(sd.Objects) / float64(totalObjs) * 100
						st.ShardDist = append(st.ShardDist, sd)
					}
					sort.Slice(st.ShardDist, func(i, j int) bool {
						return st.ShardDist[i].DataSize > st.ShardDist[j].DataSize
					})
				}
			}

			mu.Lock()
			stats = append(stats, st)
			mu.Unlock()
		}(name, sizeOnDisk)
	}
	wg.Wait()
	sort.Slice(stats, func(i, j int) bool { return stats[i].DataSize > stats[j].DataSize })
	jsonOK(w, stats)
}

// ── Collection Stats ──────────────────────────────────────────────────────────

type CollStat struct {
	Name           string  `json:"name"`
	Count          int64   `json:"count"`
	DataSize       int64   `json:"dataSize"`
	StorageSize    int64   `json:"storageSize"`
	TotalIndexSize int64   `json:"totalIndexSize"`
	AvgObjSize     float64 `json:"avgObjSize"`
	NumIndexes     int64   `json:"numIndexes"`
	IsSharded      bool    `json:"isSharded"`
	ShardKey       string  `json:"shardKey,omitempty"`
}

func handleCollStats(w http.ResponseWriter, r *http.Request) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	names, err := c.Database(dbName).ListCollectionNames(ctx, bson.D{})
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	// Get sharded collections from config
	shardedColls, _ := shardedCollections(uri, inDatabase(dbName))

	var mu sync.Mutex
	var stats []CollStat
	var wg sync.WaitGroup

	for _, name := range names {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			raw, err2 := readCmd(ctx, c, dbName, bson.D{
				{Key: "collStats", Value: name},
				{Key: "scale", Value: 1},
			})
			if err2 != nil {
				return // views have no stats
			}
			m := docToMap(raw)
			ns := dbName + "." + name
			sk, isSharded := shardedColls[ns]
			cs := CollStat{
				Name:           name,
				Count:          toInt64(m["count"]),
				DataSize:       toInt64(m["size"]),
				StorageSize:    toInt64(m["storageSize"]),
				TotalIndexSize: toInt64(m["totalIndexSize"]),
				NumIndexes:     toInt64(m["nindexes"]),
				IsSharded:      isSharded,
				ShardKey:       formatKeyPattern(sk),
			}
			cs.AvgObjSize = toFloat64(m["avgObjSize"])
			mu.Lock()
			stats = append(stats, cs)
			mu.Unlock()
		}(name)
	}
	wg.Wait()
	sort.Slice(stats, func(i, j int) bool { return stats[i].DataSize > stats[j].DataSize })
	if stats == nil {
		stats = []CollStat{}
	}
	jsonOK(w, stats)
}

// ── Index Management ──────────────────────────────────────────────────────────

type IndexInfo struct {
	Name        string     `json:"name"`
	Keys        orderedDoc `json:"keys"` // field order is part of the definition
	Unique      bool       `json:"unique"`
	Sparse      bool       `json:"sparse"`
	TTL         int64      `json:"ttl"`
	Partial     bool       `json:"partial"`
	Hidden      bool       `json:"hidden"`
	Accesses    int64      `json:"accesses"`
	Since       string     `json:"since"`
	SizeBytes   int64      `json:"sizeBytes"`
	ShardKeyIdx bool       `json:"shardKeyIdx"` // true = sole index covering shard key
}

func handleListIndexes(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	coll := strings.TrimSpace(r.FormValue("collection"))
	if dbName == "" || coll == "" {
		jsonErr(w, "db and collection required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// listIndexes
	listCur, err := c.Database(dbName).Collection(coll).Indexes().List(ctx)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	var specs []bson.D
	if err := listCur.All(ctx, &specs); err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	// $indexStats
	usageMap := map[string]int64{}
	sinceMap := map[string]string{}
	if cursor, err2 := c.Database(dbName).Collection(coll).Aggregate(ctx,
		bson.A{bson.D{{Key: "$indexStats", Value: bson.D{}}}},
	); err2 == nil {
		defer cursor.Close(ctx)
		var rows []bson.D
		cursor.All(ctx, &rows)
		for _, row := range rows {
			m := bsonToAny(row).(map[string]interface{})
			name, _ := m["name"].(string)
			if acc := toMap(m["accesses"]); acc != nil {
				// A sharded collection yields one row per shard and index.
				usageMap[name] += toInt64(acc["ops"])
				since, _ := acc["since"].(string)
				if old := sinceMap[name]; old == "" || since < old {
					sinceMap[name] = since
				}
			}
		}
	}

	// Index sizes from collStats
	sizeMap := map[string]int64{}
	if statsRes, err2 := readCmd(ctx, c, dbName, bson.D{
		{Key: "collStats", Value: coll}, {Key: "scale", Value: 1},
	}); err2 == nil {
		sm := bsonToAny(statsRes).(map[string]interface{})
		if isz := toMap(sm["indexSizes"]); isz != nil {
			for k, v := range isz {
				sizeMap[k] = toInt64(v)
			}
		}
	}

	var indexes []IndexInfo
	// Shard key (sharded collections only; empty on a plain replica set).
	ns := dbName + "." + coll
	sharded, _ := shardedCollections(uri, bson.D{{Key: "_id", Value: ns}})
	shardKey := sharded[ns]
	// Only an index that has the shard key as its prefix can support it.
	coversShardKey := func(idxKeys bson.D) bool {
		if len(shardKey) == 0 || len(idxKeys) < len(shardKey) {
			return false
		}
		for i := range shardKey {
			if idxKeys[i].Key != shardKey[i].Key {
				return false
			}
		}
		return true
	}
	for _, spec := range specs {
		name, _ := lookup(spec, "name").(string)
		keys, _ := lookup(spec, "key").(bson.D)
		ttl := int64(-1)
		if v := lookup(spec, "expireAfterSeconds"); v != nil {
			ttl = toInt64(v)
		}
		unique, _ := lookup(spec, "unique").(bool)
		sparse, _ := lookup(spec, "sparse").(bool)
		hidden, _ := lookup(spec, "hidden").(bool)
		ordered, _ := bsonToOrdered(keys).(orderedDoc)
		indexes = append(indexes, IndexInfo{
			Name: name, Keys: ordered,
			Unique: unique, Sparse: sparse, Hidden: hidden,
			Partial:     lookup(spec, "partialFilterExpression") != nil,
			TTL:         ttl,
			Accesses:    usageMap[name],
			Since:       sinceMap[name],
			SizeBytes:   sizeMap[name],
			ShardKeyIdx: coversShardKey(keys),
		})
	}
	// If more than one non-hidden index covers the shard key, none is "the sole" one
	// and dropping any of them is allowed. Only lock when count == 1.
	coverCount := 0
	for _, idx := range indexes {
		if idx.ShardKeyIdx && !idx.Hidden {
			coverCount++
		}
	}
	if coverCount != 1 {
		for i := range indexes {
			indexes[i].ShardKeyIdx = false
		}
	}
	if indexes == nil {
		indexes = []IndexInfo{}
	}
	jsonOK(w, indexes)
}

func handleDropIndex(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	coll := strings.TrimSpace(r.FormValue("collection"))
	name := strings.TrimSpace(r.FormValue("name"))
	if dbName == "" || coll == "" || name == "" {
		jsonErr(w, "db, collection and name required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var res bson.D
	err = c.Database(dbName).RunCommand(ctx, bson.D{
		{Key: "dropIndexes", Value: coll},
		{Key: "index", Value: name},
	}).Decode(&res)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, map[string]string{"ok": "1", "message": "Dropped index " + name})
}
