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

// BSON → JSON conversion and loose-typed value accessors.

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ── BSON → JSON-safe ─────────────────────────────────────────────────────────

// orderedDoc is a document that keeps its field order when marshalled to JSON.
// Go maps come out alphabetically, which misreports everything where order is
// meaningful: compound index keys, shard keys, sort specs, pipelines.
type orderedDoc []bson.E

func (d orderedDoc) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, e := range d {
		if i > 0 {
			buf.WriteByte(',')
		}
		k, err := json.Marshal(e.Key)
		if err != nil {
			return nil, err
		}
		v, err := json.Marshal(e.Value)
		if err != nil {
			return nil, err
		}
		buf.Write(k)
		buf.WriteByte(':')
		buf.Write(v)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// bsonToAny converts BSON to JSON-safe values, with documents as maps that
// handlers can pick fields from.
func bsonToAny(v interface{}) interface{} { return convertBSON(v, false) }

// bsonToOrdered is bsonToAny for pass-through output: documents keep their
// field order.
func bsonToOrdered(v interface{}) interface{} { return convertBSON(v, true) }

func docToMap(d bson.D) map[string]interface{} {
	return bsonToAny(d).(map[string]interface{})
}

// lookup returns a top-level field of a document.
func lookup(d bson.D, key string) interface{} {
	for _, e := range d {
		if e.Key == key {
			return e.Value
		}
	}
	return nil
}

// findKey returns the first value stored under key at any depth.
func findKey(v interface{}, key string) interface{} {
	switch v := v.(type) {
	case bson.D:
		for _, e := range v {
			if e.Key == key {
				return e.Value
			}
			if found := findKey(e.Value, key); found != nil {
				return found
			}
		}
	case bson.A:
		for _, x := range v {
			if found := findKey(x, key); found != nil {
				return found
			}
		}
	}
	return nil
}

// setField replaces a top-level field, appending it when absent.
func setField(d bson.D, key string, val interface{}) bson.D {
	for i := range d {
		if d[i].Key == key {
			d[i].Value = val
			return d
		}
	}
	return append(d, bson.E{Key: key, Value: val})
}

// formatKeyPattern renders an index or shard key in definition order,
// e.g. "region: 1, user: hashed".
func formatKeyPattern(d bson.D) string {
	parts := make([]string, len(d))
	for i, e := range d {
		parts[i] = fmt.Sprintf("%s: %v", e.Key, e.Value)
	}
	return strings.Join(parts, ", ")
}

func convertBSON(v interface{}, ordered bool) interface{} {
	switch x := v.(type) {
	case bson.D:
		if ordered {
			d := make(orderedDoc, len(x))
			for i, e := range x {
				d[i] = bson.E{Key: e.Key, Value: convertBSON(e.Value, true)}
			}
			return d
		}
		m := make(map[string]interface{}, len(x))
		for _, e := range x {
			m[e.Key] = convertBSON(e.Value, false)
		}
		return m
	case bson.A:
		a := make([]interface{}, len(x))
		for i, e := range x {
			a[i] = convertBSON(e, ordered)
		}
		return a
	case bson.ObjectID:
		return map[string]string{"$oid": x.Hex()}
	case bson.DateTime:
		return x.Time().UTC().Format("2006-01-02T15:04:05.000Z07:00")
	case bson.Timestamp:
		return map[string]interface{}{"$timestamp": map[string]uint32{"t": x.T, "i": x.I}}
	case bson.Binary:
		return map[string]interface{}{"$binary": fmt.Sprintf("%x", x.Data), "subType": x.Subtype}
	case bson.Decimal128:
		return x.String()
	case bson.Regex:
		return map[string]string{"$regex": x.Pattern, "$options": x.Options}
	case bson.JavaScript:
		return map[string]string{"$code": string(x)}
	case bson.MinKey:
		return map[string]int{"$minKey": 1}
	case bson.MaxKey:
		return map[string]int{"$maxKey": 1}
	case bson.Undefined, nil:
		return nil
	case bson.Symbol:
		return string(x)
	case int32:
		return x
	case int64:
		return x
	case float64:
		// JSON cannot represent IEEE 754 NaN or ±Inf (mongo returns NaN for
		// avgObjSize on empty collections, etc.). Map them to nil so the
		// encoder never hits an UnsupportedValueError mid-stream.
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return x
	case bool:
		return x
	default:
		return fmt.Sprintf("%v", x)
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func toInt64(v interface{}) int64 {
	switch x := v.(type) {
	case int32:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case float64:
		return int64(x)
	}
	return 0
}

// tsSecondsFromAny extracts the seconds component (T) from the value that
// bsonToAny() produces for a BSON Timestamp, i.e.
//
//	{"$timestamp": {"t": <uint32>, "i": <uint32>}}
//
// The inner map is created as map[string]uint32 by bsonToAny, so a plain
// toMap() (which only matches map[string]interface{}) would miss it — which
// is exactly why the oplog "Window" used to always read 0. This helper copes
// with both shapes.
func tsSecondsFromAny(v interface{}) int64 {
	m, ok := v.(map[string]interface{})
	if !ok {
		return 0
	}
	inner, ok := m["$timestamp"]
	if !ok {
		return 0
	}
	switch t := inner.(type) {
	case map[string]uint32:
		return int64(t["t"])
	case map[string]interface{}:
		return toInt64(t["t"])
	}
	return 0
}

func toFloat64(v interface{}) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int32:
		return float64(x)
	case int64:
		return float64(x)
	case int:
		return float64(x)
	case uint32:
		return float64(x)
	case uint64:
		return float64(x)
	}
	return 0
}

func toMap(v interface{}) map[string]interface{} {
	m, _ := v.(map[string]interface{})
	return m
}

func toSlice(v interface{}) []interface{} {
	s, _ := v.([]interface{})
	return s
}
