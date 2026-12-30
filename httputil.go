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

// JSON response helpers, view-only guard and debug logging.

package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

// debugLog prints a message only if debug mode is enabled
func debugLog(format string, v ...interface{}) {
	if debugMode {
		msg := fmt.Sprintf(format, v...)
		log.Println("[DEBUG]", msg)
	}
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────

func jsonErr(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func jsonErrWithShard(w http.ResponseWriter, msg string, shardID string, originalURI string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":       msg,
		"failedShard": shardID,
		"failedUri":   originalURI,
	})
}

func jsonOK(w http.ResponseWriter, v interface{}) {
	// Marshal to a buffer first. If the value contains an un-encodable type
	// (e.g. any NaN that slipped through bsonToAny) we return a clean error
	// JSON instead of writing truncated bytes to the response stream.
	b, err := json.Marshal(v)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(500)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "json encoding failed: " + err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
	_, _ = w.Write([]byte{'\n'})
}

// readOnlyGuard wraps an http.HandlerFunc and returns 403 with a JSON error
// when the server is running in --view-only mode.
func readOnlyGuard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if viewOnly {
			jsonErr(w, "Server is running in view-only mode — write operations are disabled", http.StatusForbidden)
			return
		}
		if person := personOf(r); person != "" {
			log.Printf("%s: %s on %.200q", person, r.URL.Path, hostFromURI(formURI(r))) // quoted, or line breaks could forge entries
		}
		next(w, r)
	}
}
