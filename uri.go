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

// Connection-URI parsing, credential handling and option inheritance.

package main

import (
	"net/http"
	"net/url"
	"strings"
)

// uriParts is a MongoDB connection string split into its components. All
// fields hold the text exactly as it appears in the URI (still
// percent-encoded), so join() round-trips.
type uriParts struct {
	scheme   string // "mongodb://" or "mongodb+srv://"
	userinfo string // "user:pass", "user" or ""
	hosts    string // "h1:27017,h2:27017"
	path     string // default auth database, without the slash
	query    string // options, without the question mark
}

func splitURI(uri string) (uriParts, bool) {
	i := strings.Index(uri, "://")
	if i < 0 {
		return uriParts{}, false
	}
	p := uriParts{scheme: uri[:i+3]}
	rest := uri[i+3:]
	if q := optionsAt(rest); q >= 0 {
		rest, p.query = rest[:q], rest[q+1:]
	}
	// The last '@' ends the userinfo: hosts can never contain one, while a
	// sloppily encoded password can.
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		p.userinfo, rest = rest[:at], rest[at+1:]
	}
	if s := strings.Index(rest, "/"); s >= 0 {
		rest, p.path = rest[:s], rest[s+1:]
	}
	p.hosts = rest
	return p, true
}

// optionsAt returns where the question mark before the options is, or -1. One
// in the password, which the driver accepts too, has no @ or / before it.
func optionsAt(rest string) int {
	for q := 0; q < len(rest); q++ {
		if rest[q] == '?' && (strings.ContainsAny(rest[:q], "@/") || !strings.Contains(rest[q:], "@")) {
			return q
		}
	}
	return -1
}

func (p uriParts) join() string {
	s := p.scheme
	if p.userinfo != "" {
		s += p.userinfo + "@"
	}
	s += p.hosts
	if p.path != "" || p.query != "" {
		s += "/" + p.path
	}
	if p.query != "" {
		s += "?" + p.query
	}
	return s
}

func (p uriParts) hostList() []string {
	var out []string
	for _, h := range strings.Split(p.hosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			out = append(out, h)
		}
	}
	return out
}

// option returns the raw value of a query option (names are case-insensitive).
func (p uriParts) option(name string) string {
	for _, kv := range strings.Split(p.query, "&") {
		if k, v, _ := strings.Cut(kv, "="); strings.EqualFold(k, name) {
			return v
		}
	}
	return ""
}

// withoutOptions drops the named options from the query string.
func (p uriParts) withoutOptions(names ...string) uriParts {
	var keep []string
next:
	for _, kv := range strings.Split(p.query, "&") {
		if kv == "" {
			continue
		}
		k, _, _ := strings.Cut(kv, "=")
		for _, n := range names {
			if strings.EqualFold(k, n) {
				continue next
			}
		}
		keep = append(keep, kv)
	}
	p.query = strings.Join(keep, "&")
	return p
}

// inheritedOptions returns the authentication and TLS options of a connection
// string as a query fragment. URIs built for discovered nodes (shards, config
// servers, mongos, individual members) must carry them: without tls=… a
// TLS-only cluster refuses the connection, and without authSource=… a user
// living outside `admin` cannot authenticate.
func inheritedOptions(seed string) string {
	p, ok := splitURI(seed)
	if !ok {
		return ""
	}
	var out []string
	hasTLS := false
	authenticated := p.userinfo != "" || p.option("authMechanism") != ""
	for _, kv := range strings.Split(p.query, "&") {
		k, _, _ := strings.Cut(kv, "=")
		k = strings.ToLower(k)
		switch {
		case k == "tls" || k == "ssl":
			hasTLS = true
			out = append(out, kv)
		case strings.HasPrefix(k, "tls") || strings.HasPrefix(k, "sslcl") || strings.HasPrefix(k, "sslce"),
			k == "sslinsecure":
			out = append(out, kv)
		case strings.HasPrefix(k, "auth") && authenticated:
			out = append(out, kv)
		}
	}
	// mongodb+srv:// implies TLS; the derived URIs use plain mongodb://.
	if strings.HasPrefix(p.scheme, "mongodb+srv") && !hasTLS {
		out = append(out, "tls=true")
	}
	if p.path != "" && authenticated && p.option("authSource") == "" {
		out = append(out, "authSource="+p.path)
	}
	return strings.Join(out, "&")
}

// deriveURI builds a URI for other hosts of the same cluster, reusing the
// seed's credentials and its authentication / TLS options.
func deriveURI(seed, hosts string, opts ...string) string {
	p, _ := splitURI(seed)
	if inh := inheritedOptions(seed); inh != "" {
		opts = append(opts, inh)
	}
	return uriParts{
		scheme: "mongodb://", userinfo: p.userinfo, hosts: hosts,
		query: strings.Join(opts, "&"),
	}.join()
}

// encodeUserinfo percent-encodes plain-text credentials for use in a URI.
// QueryEscape turns spaces into '+', which userinfo does not decode.
func encodeUserinfo(username, password string) string {
	return escapeUserinfo(username) + ":" + escapeUserinfo(password)
}

func escapeUserinfo(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }

// maskURI hides the password, for logging and display.
func maskURI(uri string) string {
	p, ok := splitURI(uri)
	if !ok {
		return uri
	}
	if user, _, hasPass := strings.Cut(p.userinfo, ":"); hasPass {
		p.userinfo = user + ":***"
	}
	return p.join()
}

// extractShardID returns a human label for a target: the replica-set name when
// the URI has one, its host list otherwise. It never includes credentials.
func extractShardID(uri string) string {
	p, ok := splitURI(uri)
	if !ok {
		return uri
	}
	if rs := p.option("replicaSet"); rs != "" {
		return rs
	}
	return p.hosts
}

// hostFromURI returns the bare host:port list, for display only.
func hostFromURI(uri string) string {
	p, ok := splitURI(uri)
	if !ok {
		return uri
	}
	return p.hosts
}

// ── per-shard credentials ─────────────────────────────────────────────────────

type shardCred struct {
	username, password string
	hosts              []string
}

// formURI returns the request's target URI with per-shard credentials applied.
// This is the central choke point: every handler that dials the `uri` form
// value gets shard-credential substitution for free, so a member URI carrying
// the mongos credentials (the frontend's default) is transparently rewritten
// to the credentials the user supplied for that shard.
func formURI(r *http.Request) string {
	_ = r.ParseForm() // idempotent; parseShardCredentials reads r.Form directly
	return applyShardCredentials(rawFormURI(r), parseShardCredentials(r))
}

// rawFormURI returns the `uri` form value verbatim — NO shard-credential
// substitution. Required by /api/ping, which the auth modal uses to test
// *candidate* credentials embedded in the URI: substituting stored credentials
// there would silently test the wrong identity.
func rawFormURI(r *http.Request) string { return strings.TrimSpace(r.FormValue("uri")) }

// parseShardCredentials reads the shard_creds_* arrays, keyed by shard id.
// shard_creds_hosts[] is a parallel array with each shard's member host:port
// list, needed because individual-member URIs carry no shard name.
func parseShardCredentials(r *http.Request) map[string]shardCred {
	creds := map[string]shardCred{}
	ids := r.Form["shard_creds_id[]"]
	users := r.Form["shard_creds_user[]"]
	passes := r.Form["shard_creds_pass[]"]
	hosts := r.Form["shard_creds_hosts[]"]
	for i := 0; i < len(ids) && i < len(users) && i < len(passes); i++ {
		c := shardCred{username: users[i], password: passes[i]}
		if i < len(hosts) {
			c.hosts = uriParts{hosts: hosts[i]}.hostList()
		}
		creds[ids[i]] = c
	}
	return creds
}

// applyShardCredentials swaps in shard-specific credentials when the URI
// targets a shard the user authenticated to separately. Hosts and replica-set
// names are compared exactly: substring matching would send shard1's password
// to shard10.
func applyShardCredentials(uri string, creds map[string]shardCred) string {
	if len(creds) == 0 {
		return uri
	}
	p, ok := splitURI(uri)
	if !ok {
		return uri
	}
	rs := p.option("replicaSet")
	for id, c := range creds {
		if c.username == "" || c.password == "" {
			continue
		}
		if !(rs != "" && rs == id) && !sharesHost(p.hostList(), c.hosts) {
			continue
		}
		debugLog("applyShardCredentials: using %s credentials for %s", id, maskURI(uri))
		p.userinfo = encodeUserinfo(c.username, c.password)
		// The main connection's auth options describe a different account:
		// shard-local users are created in `admin` and use SCRAM.
		return p.withoutOptions("authSource", "authMechanism", "authMechanismProperties").join()
	}
	return uri
}

func sharesHost(a, b []string) bool {
	for _, x := range a {
		for _, y := range b {
			if strings.EqualFold(x, y) {
				return true
			}
		}
	}
	return false
}
