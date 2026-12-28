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

// Oplog statistics and write-volume analysis.

package main

import (
	"context"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ── Oplog Stats ───────────────────────────────────────────────────────────────

func handleOplogStats(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	rsURIs := r.Form["rs_uri"]
	if len(rsURIs) == 0 {
		rsURIs = []string{formURI(r)}
	}
	shardCreds := parseShardCredentials(r)

	type MemberLag struct {
		Host       string   `json:"host"`
		State      string   `json:"state"`
		LagSecs    *float64 `json:"lagSecs"`    // null = unknown (no primary, or the member is down)
		OptimeTS   int64    `json:"optimeTS"`   // applied optime — seconds component of the BSON timestamp
		OptimeDate string   `json:"optimeDate"` // applied optime — wall-clock date (RFC3339)
	}
	type RSOplog struct {
		SetName     string      `json:"setName"`
		URI         string      `json:"uri"`
		SizeMB      float64     `json:"sizeMB"`
		UsedMB      float64     `json:"usedMB"`
		UsedPct     float64     `json:"usedPct"`
		WindowHours float64     `json:"windowHours"`
		FirstTS     int64       `json:"firstTS"`     // oldest oplog entry — unix seconds (UTC)
		LastTS      int64       `json:"lastTS"`      // newest oplog entry — unix seconds (UTC)
		Count       int64       `json:"count"`       // oplog.rs document count
		AvgObjSize  float64     `json:"avgObjSize"`  // average oplog entry size, bytes
		WriteRateMB float64     `json:"writeRateMB"` // average oplog write rate, MB/hour
		EstRetHours float64     `json:"estRetHours"` // estimated retention once the oplog is full, hours
		Members     []MemberLag `json:"members"`
		Error       string      `json:"error,omitempty"`
	}

	var mu sync.Mutex
	var results []RSOplog
	var wg sync.WaitGroup

	for _, rsURI := range rsURIs {
		wg.Add(1)
		go func(rsURI string) {
			defer wg.Done()
			// Report the masked URI (no credentials) — it's rendered in the UI.
			result := RSOplog{URI: maskURI(rsURI)}

			// Substitute per-shard credentials: rs_uri values come from the
			// frontend topology and historically embed the mongos credentials.
			finalURI := applyShardCredentials(rsURI, shardCreds)

			c, err := getClient(finalURI)
			if err != nil {
				result.Error = err.Error()
				mu.Lock()
				results = append(results, result)
				mu.Unlock()
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			// RS name from replSetGetStatus
			if sm, err2 := runCmd(finalURI, "admin", bson.D{{Key: "replSetGetStatus", Value: 1}}); err2 == nil {
				result.SetName, _ = sm["set"].(string)

				// Primary optime for lag calc
				var primaryOptime float64
				for _, mem := range toSlice(sm["members"]) {
					mm := toMap(mem)
					if mm == nil {
						continue
					}
					if state, _ := mm["stateStr"].(string); state == "PRIMARY" {
						// Use optimeDate which bsonToAny converts to RFC3339 string
						if od, ok := mm["optimeDate"].(string); ok {
							if t, err3 := time.Parse(time.RFC3339, od); err3 == nil {
								primaryOptime = float64(t.Unix())
							}
						}
					}
				}
				for _, mem := range toSlice(sm["members"]) {
					mm := toMap(mem)
					if mm == nil {
						continue
					}
					host, _ := mm["name"].(string)
					state, _ := mm["stateStr"].(string)
					// Lag needs a reference point and a live member: a DOWN member
					// reports a 1970 optime and arbiters have none at all.
					var lag *float64
					if primaryOptime > 0 && (state == "PRIMARY" || state == "SECONDARY" || state == "RECOVERING" || state == "ROLLBACK") {
						if od, ok := mm["optimeDate"].(string); ok {
							if t, err3 := time.Parse(time.RFC3339, od); err3 == nil {
								v := math.Max(0, primaryOptime-float64(t.Unix()))
								lag = &v
							}
						}
					}
					ml := MemberLag{Host: host, State: state, LagSecs: lag}
					// replSetGetStatus → members[].optime is the applied optime for
					// that member (what the connected node reports as optimes.appliedOpTime
					// for itself). The seconds component shows exactly where each
					// secondary has caught up to in the oplog stream.
					if ot := toMap(mm["optime"]); ot != nil {
						ml.OptimeTS = tsSecondsFromAny(ot["ts"])
					}
					if od, ok := mm["optimeDate"].(string); ok {
						ml.OptimeDate = od
					}
					result.Members = append(result.Members, ml)
				}
			}

			// Oplog collection stats. We request scale=1 (bytes) and convert to
			// MB ourselves: a MB scale would also divide avgObjSize, rendering it
			// useless, and count must stay as a raw document count.
			if raw, err2 := readCmd(ctx, c, "local", bson.D{
				{Key: "collStats", Value: "oplog.rs"},
				{Key: "scale", Value: 1},
			}); err2 != nil {
				result.Error = "oplog stats: " + err2.Error()
			} else {
				m := docToMap(raw)
				const mb = 1024 * 1024
				result.SizeMB = toFloat64(m["maxSize"]) / mb
				result.UsedMB = toFloat64(m["size"]) / mb
				result.Count = toInt64(m["count"])
				result.AvgObjSize = toFloat64(m["avgObjSize"])
				if result.SizeMB > 0 {
					result.UsedPct = result.UsedMB / result.SizeMB * 100
				}
			}

			// Oplog window: time diff between first and last entry.
			firstCur, err2 := c.Database("local").Collection("oplog.rs").Find(ctx,
				bson.D{}, options.Find().
					SetLimit(1).
					SetSort(bson.D{{Key: "$natural", Value: 1}}).
					SetProjection(bson.D{{Key: "ts", Value: 1}}),
			)
			lastCur, err3 := c.Database("local").Collection("oplog.rs").Find(ctx,
				bson.D{}, options.Find().
					SetLimit(1).
					SetSort(bson.D{{Key: "$natural", Value: -1}}).
					SetProjection(bson.D{{Key: "ts", Value: 1}}),
			)
			if err2 == nil && err3 == nil {
				// Decode the BSON Timestamp directly into a typed struct. Routing
				// it through bsonToAny() (which boxes the timestamp into a
				// map[string]uint32) was the reason the window always read 0.
				type oplogTS struct {
					Ts bson.Timestamp `bson:"ts"`
				}
				var firstDoc, lastDoc oplogTS
				if firstCur.Next(ctx) {
					firstCur.Decode(&firstDoc)
				}
				if lastCur.Next(ctx) {
					lastCur.Decode(&lastDoc)
				}
				firstCur.Close(ctx)
				lastCur.Close(ctx)
				ft, lt := int64(firstDoc.Ts.T), int64(lastDoc.Ts.T)
				result.FirstTS = ft
				result.LastTS = lt
				if lt > ft {
					result.WindowHours = float64(lt-ft) / 3600
					// Average write rate (MB/h) over the window and the projected
					// retention once the oplog reaches its configured max size.
					if result.WindowHours > 0 && result.UsedMB > 0 {
						result.WriteRateMB = result.UsedMB / result.WindowHours
						if result.WriteRateMB > 0 && result.SizeMB > 0 {
							result.EstRetHours = result.SizeMB / result.WriteRateMB
						}
					}
				}
			}

			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		}(rsURI)
	}
	wg.Wait()
	sort.Slice(results, func(i, j int) bool { return results[i].SetName < results[j].SetName })
	jsonOK(w, results)
}

// ── Oplog Write Analysis ───────────────────────────────────────────────────────
// Per-collection breakdown of recent oplog write volume on a single member.
//
// NOTE ON THE TIME FILTER: the "obvious" approach of comparing $ts (a BSON
// Timestamp) against a Date built from $$NOW does NOT work — in MongoDB's BSON
// type ordering a Timestamp always sorts AFTER a Date, so $gte:["$ts", <Date>]
// is unconditionally true and the pipeline would silently scan the entire
// oplog instead of the last N minutes. Instead we anchor to the oplog's own
// clock: take the newest entry's timestamp seconds and build a Timestamp lower
// bound at (newest - minutes*60). That filter is both correct and efficient,
// because oplog.rs is naturally ordered by ts.
//
// $bsonSize requires MongoDB 4.4+. On older servers the aggregation will return
// an error, which is surfaced verbatim to the UI.
func handleOplogAnalyze(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	if uri == "" {
		jsonErr(w, "uri required", 400)
		return
	}

	minutes := 10
	if v := strings.TrimSpace(r.FormValue("minutes")); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			minutes = n
		}
	}
	if minutes < 1 {
		minutes = 1
	}
	if minutes > 1440 {
		minutes = 1440
	}

	limit := 15
	if v := strings.TrimSpace(r.FormValue("limit")); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			limit = n
		}
	}
	if limit < 1 {
		limit = 1
	}
	if limit > 50 {
		limit = 50
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	// This query can be heavy on a busy primary, so give it room but keep a cap.
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	coll := c.Database("local").Collection("oplog.rs")

	// Newest entry → anchor for the time window (oplog clock, not wall clock).
	type oplogTS struct {
		Ts bson.Timestamp `bson:"ts"`
	}
	var newest oplogTS
	{
		cur, e := coll.Find(ctx, bson.D{}, options.Find().
			SetLimit(1).
			SetSort(bson.D{{Key: "$natural", Value: -1}}).
			SetProjection(bson.D{{Key: "ts", Value: 1}}))
		if e != nil {
			jsonErr(w, e.Error(), 500)
			return
		}
		if cur.Next(ctx) {
			cur.Decode(&newest)
		}
		cur.Close(ctx)
	}
	if newest.Ts.T == 0 {
		jsonOK(w, map[string]interface{}{
			"ok": "1", "minutes": minutes, "from": 0, "to": 0,
			"collections": []interface{}{},
		})
		return
	}

	lowerSecs := int64(newest.Ts.T) - int64(minutes)*60
	if lowerSecs < 0 {
		lowerSecs = 0
	}
	lower := bson.Timestamp{T: uint32(lowerSecs), I: 0}

	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.D{
			{Key: "ts", Value: bson.D{{Key: "$gte", Value: lower}}},
			{Key: "op", Value: bson.D{{Key: "$in", Value: bson.A{"i", "u", "d", "c"}}}},
		}}},
		bson.D{{Key: "$addFields", Value: bson.D{
			{Key: "entrySizeBytes", Value: bson.D{{Key: "$bsonSize", Value: "$$ROOT"}}},
		}}},
		bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$ns"},
			{Key: "totalBytes", Value: bson.D{{Key: "$sum", Value: "$entrySizeBytes"}}},
			{Key: "operationCount", Value: bson.D{{Key: "$sum", Value: 1}}},
		}}},
		bson.D{{Key: "$project", Value: bson.D{
			{Key: "collection", Value: "$_id"},
			{Key: "totalMB", Value: bson.D{{Key: "$round", Value: bson.A{
				bson.D{{Key: "$divide", Value: bson.A{"$totalBytes", 1048576}}}, 2,
			}}}},
			{Key: "operationCount", Value: 1},
			{Key: "avgSizeKB", Value: bson.D{{Key: "$round", Value: bson.A{
				bson.D{{Key: "$divide", Value: bson.A{
					bson.D{{Key: "$divide", Value: bson.A{"$totalBytes", "$operationCount"}}}, 1024,
				}}}, 2,
			}}}},
		}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "totalMB", Value: -1}, {Key: "operationCount", Value: -1}}}},
		bson.D{{Key: "$limit", Value: limit}},
	}

	cur, err := coll.Aggregate(ctx, pipeline, options.Aggregate().SetAllowDiskUse(true))
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	defer cur.Close(ctx)

	type CollOplog struct {
		Collection     string  `bson:"collection" json:"collection"`
		TotalMB        float64 `bson:"totalMB"    json:"totalMB"`
		OperationCount int64   `bson:"operationCount" json:"operationCount"`
		AvgSizeKB      float64 `bson:"avgSizeKB"  json:"avgSizeKB"`
	}
	rows := []CollOplog{}
	if err := cur.All(ctx, &rows); err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	jsonOK(w, map[string]interface{}{
		"ok":          "1",
		"minutes":     minutes,
		"from":        lowerSecs,
		"to":          int64(newest.Ts.T),
		"collections": rows,
	})
}
