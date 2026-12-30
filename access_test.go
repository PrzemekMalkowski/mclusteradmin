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
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func write(t *testing.T, file, text string) {
	t.Helper()
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

const realPassword = "p@ss:w/rd?1&x%41"

// testCluster is one that has found its hosts and does not look for more.
func testCluster(t *testing.T, uri string) *fixedCluster {
	t.Helper()
	file := filepath.Join(t.TempDir(), "password")
	write(t, file, realPassword+"\n")
	c, err := newFixedCluster(uri, file)
	if err != nil {
		t.Fatal(err)
	}
	c.trust("db1:27017", "db2:27017", "DB3")
	c.looked = time.Now()
	return c
}

func TestResolve(t *testing.T) {
	c := testCluster(t, "mongodb://ui@router:27017/?authSource=admin&tls=true&readPreference=nearest")
	pub, secret := "ui:"+passwordPlaceholder, "ui:"+escapeUserinfo(realPassword)
	if u := c.publicURI(); u != "mongodb://"+pub+"@router:27017/?authSource=admin&tls=true&readPreference=nearest" {
		t.Errorf("public URI: %s", u)
	}
	for _, x := range []struct{ uri, want string }{
		{c.publicURI(), "mongodb://" + secret + "@router:27017/?authSource=admin&tls=true&readPreference=nearest"},
		{"mongodb://" + pub + "@db1:27017,db2:27017/?replicaSet=rs0&authSource=admin", "mongodb://" + secret + "@db1:27017,db2:27017/?replicaSet=rs0&authSource=admin&tls=true"},
		{"mongodb://" + pub + "@db3:27017/?directConnection=true", "mongodb://" + secret + "@db3:27017/?directConnection=true&authSource=admin&tls=true"},
		// Options from a request do not count.
		{"mongodb://" + pub + "@db1:27017/?authMechanism=PLAIN&tls=false&tlsInsecure=true&proxyHost=evil&authSource=x", "mongodb://" + secret + "@db1:27017/?authSource=admin&tls=true"},
		{"mongodb://" + pub + "@db1:27017/?replicaSet=a%26tls%3Dfalse", "mongodb://" + secret + "@db1:27017/?replicaSet=a%26tls%3Dfalse&authSource=admin&tls=true"},
		// The login of a shard
		{"mongodb://admin:x%40y@db1:27017/?replicaSet=rs0&tls=false", "mongodb://admin:x%40y@db1:27017/?replicaSet=rs0&tls=true"},
		{"mongodb://db1/", "mongodb://db1/?tls=true"},
		{"mongodb://" + pub + "@evil:27017/", ""},
		{"mongodb://" + pub + "@db1:27017,evil:27017/", ""},
		{"mongodb://" + pub + "@db1:27018/", ""},
		{"mongodb://admin:x@evil:27017/", ""},
		{"mongodb+srv://" + pub + "@evil.example.com/", ""},
		{"  mongodb://" + pub + "@evil/", ""},
		{"mongodb://" + pub + "@", ""},
		{"evil:27017", ""},
		{"", ""},
	} {
		got, err := c.resolve(x.uri, true)
		if got != x.want || (err == nil) != (x.want != "") {
			t.Errorf("%q\n got %q, %v\nwant %q", x.uri, got, err, x.want)
		}
	}
	if err := c.hide(errors.New("cannot parse mongodb://" + secret + "@x")); strings.Contains(err.Error(), "rd") {
		t.Errorf("the error shows the password: %v", err)
	}
}

func TestResolveSRV(t *testing.T) {
	c := testCluster(t, "mongodb+srv://ui@cluster.example.net/")
	secret := "ui:" + escapeUserinfo(realPassword)
	for uri, want := range map[string]string{
		c.publicURI(): "mongodb+srv://" + secret + "@cluster.example.net",
		deriveURI(c.publicURI(), "db1:27017", "directConnection=true"):  "mongodb://" + secret + "@db1:27017/?directConnection=true&tls=true",
		"mongodb://ui:" + passwordPlaceholder + "@cluster.example.net/": "", // the name is not a host
	} {
		if got, err := c.resolve(uri, true); got != want || (err == nil) != (want != "") {
			t.Errorf("%s: %q, %v, want %q", uri, got, err, want)
		}
	}
}

// Whatever a request asks for, the driver must see hosts of the cluster only.
func TestResolveHostile(t *testing.T) {
	c := testCluster(t, "mongodb://ui@router:27017/?authSource=admin")
	parts := []string{"mongodb://", "mongodb+srv://", "MONGODB://", "@", "@", "/", "/", "?", ",", ":", "&", "=", "#", "\\", " ", "\t", "\n", "%40", "%2F", "%3F", "%2C", "%00", "[", "]",
		"db1:27017", "db1:27017", "db2", "evil:27017", "evil", "evil.sock", "ui:" + passwordPlaceholder, "ui:" + passwordPlaceholder + "@", "u:p@", "replicaSet=", "directConnection=true", "authMechanism=PLAIN", "authSource=", "tls=false"}
	rnd := rand.New(rand.NewSource(1))
	accepted, withPassword := 0, 0
	for i := 0; i < 60000; i++ {
		uri := "mongodb://"
		for n := 1 + rnd.Intn(9); n > 0; n-- {
			uri += parts[rnd.Intn(len(parts))]
		}
		if i%2 == 0 { // something inserted into a good one
			uri = "mongodb://ui:" + passwordPlaceholder + "@db1:27017,db2:27017/?replicaSet=rs0"
			for n := 1 + rnd.Intn(3); n > 0; n-- {
				at := rnd.Intn(len(uri) + 1)
				uri = uri[:at] + parts[rnd.Intn(len(parts))] + uri[at:]
			}
		}
		got, err := c.resolve(uri, true)
		if err != nil {
			continue
		}
		accepted++
		o := options.Client().ApplyURI(got)
		if o.Validate() != nil {
			continue // the driver does not connect
		}
		for _, h := range o.Hosts {
			if c.unknown([]string{h}) != "" {
				t.Fatalf("%q became %q, which leads to %s", uri, got, h)
			}
		}
		if o.Auth != nil && o.Auth.Password == realPassword {
			withPassword++
			if o.Auth.AuthMechanism != "" || o.Auth.AuthSource != "admin" || o.Auth.Username != "ui" {
				t.Fatalf("%q became %q, which signs in in another way", uri, got)
			}
		}
	}
	if accepted < 5000 || withPassword < 1000 {
		t.Errorf("only %d accepted and %d with the password: this test does not test much", accepted, withPassword)
	}
}

func TestNewFixedCluster(t *testing.T) {
	file := filepath.Join(t.TempDir(), "pw")
	write(t, file, "secret")
	empty := filepath.Join(t.TempDir(), "empty")
	write(t, empty, "\n")
	for _, x := range []struct{ uri, file, err string }{
		{"mongodb://ui@h/", file, ""},
		{"mongodb://h1,h2/?replicaSet=rs", "", ""},
		{"mongodb+srv://ui@cluster.invalid/?srvMaxHosts=2", file, ""}, // not looked up yet
		{"mongodb+srv://ui@cluster.invalid/?tls=maybe", file, "--connect"},
		{"mongodb://h/?authMechanism=MONGODB-X509&tls=true", "", ""},
		{"mongodb://ui:secret@h/", "", "must not have a password"},
		{"mongodb://ui@h/", "", "--password-file"},
		{"mongodb://h/", file, "needs a user name"},
		{"mongodb://ui@h/", empty, "is empty"},
		{"mongodb://ui@h/", file + "x", "no such file"},
		{"mongodb://ui@h/?tls=maybe", file, "--connect"},
		{"h:27017", "", "needs a connection string"},
	} {
		_, err := newFixedCluster(x.uri, x.file)
		if (err == nil) != (x.err == "") || err != nil && !strings.Contains(err.Error(), x.err) {
			t.Errorf("%s with %q: %v, want %q", x.uri, x.file, err, x.err)
		}
	}
}

func TestPasswordChange(t *testing.T) {
	c := testCluster(t, "mongodb://ui@router/")
	c.read = time.Time{}
	if c.checkPassword() {
		t.Error("the same password is taken for a new one")
	}
	write(t, c.passwordFile, "second")
	if c.checkPassword() {
		t.Error("the file is read all the time")
	}
	c.read = time.Time{}
	if !c.checkPassword() || c.userinfo() != "ui:second" || c.passwordGeneration() != 1 {
		t.Errorf("the new password was not noticed: %s", c.userinfo())
	}
	os.Remove(c.passwordFile)
	c.read = time.Time{}
	if c.checkPassword() || c.userinfo() != "ui:second" {
		t.Error("without the file, the password is gone")
	}
}

func TestReadTokens(t *testing.T) {
	// As Kubernetes mounts a Secret
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "..2026_12_30"), 0o700); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("x", 30)
	for name, token := range map[string]string{"anna": long + "1\n", "ben": long + "2", "carl": "short", "dora": long + "1"} {
		write(t, filepath.Join(dir, "..2026_12_30", name), token)
	}
	_ = os.Symlink("..2026_12_30", filepath.Join(dir, "..data"))
	for _, name := range []string{"anna", "ben", "carl", "dora"} {
		_ = os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name))
	}
	tokens, skipped, err := readTokens(dir)
	if err != nil || !reflect.DeepEqual(peopleIn(tokens), []string{"anna", "ben"}) || len(skipped) != 2 {
		t.Errorf("%v, left out %q, %v", peopleIn(tokens), skipped, err)
	}
	if _, err := newSignIn(t.TempDir()); err == nil {
		t.Error("it starts without any token")
	}
	if _, err := newSignIn(filepath.Join(dir, "missing")); err == nil {
		t.Error("it starts without the directory")
	}
}

func TestSignIn(t *testing.T) {
	dir := t.TempDir()
	token := map[string]string{"anna": randomHex(32), "ben": randomHex(32)}
	for name, x := range token {
		write(t, filepath.Join(dir, name), x)
	}
	s, err := newSignIn(dir)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("page")) })
	mux.HandleFunc("/api/data", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("data for " + personOf(r))) })
	api := ownPageOnly(s.guard(mux))
	var cookie *http.Cookie
	ask := func(method, path, form string, header ...string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "http://mca.example"+path, strings.NewReader(form))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		for i := 0; i+1 < len(header); i += 2 {
			r.Header.Set(header[i], header[i+1])
		}
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w
	}
	login := func(token string, header ...string) *httptest.ResponseRecorder {
		cookie = nil
		w := ask("POST", "/api/login", url.Values{"token": {token}}.Encode(), header...)
		if c := w.Result().Cookies(); len(c) == 1 {
			cookie = c[0]
		}
		return w
	}
	expect := func(what string, w *httptest.ResponseRecorder, code int, body string) {
		t.Helper()
		if w.Code != code || !strings.Contains(w.Body.String(), body) {
			t.Errorf("%s: %d %q, want %d %q", what, w.Code, w.Body, code, body)
		}
	}
	expect("the page is for everybody", ask("GET", "/", ""), 200, "page")
	for _, path := range []string{"/api/data", "/api/me", "/api/", "/other", "/api/login", "//api/data", "/fonts/../api/data", "/static/../api/data"} {
		if w := ask("GET", path, ""); strings.Contains(w.Body.String(), "data for") || path[1] != '/' && !strings.Contains(path, "..") && w.Code != 401 {
			t.Errorf("without a sign-in, %s gives %d %q", path, w.Code, w.Body)
		}
	}
	if w := ask("POST", "/api/data", ""); w.Header().Get(signInHeader) == "" {
		t.Error("the page cannot tell that a sign-in is needed")
	}
	for _, wrong := range []string{"", "anna", token["anna"][:63], token["anna"] + "0", strings.ToUpper(token["anna"] + "a")} {
		expect("wrong token "+wrong, login(wrong), 403, "not known")
		if cookie != nil {
			t.Error("a wrong token gives a cookie")
		}
	}
	expect("token in the address", ask("POST", "/api/login?token="+token["anna"], ""), 403, "not known")

	expect("sign-in", login(token["anna"]+"\n"), 200, "anna")
	if !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.Secure {
		t.Errorf("cookie: %v", cookie)
	}
	expect("signed in", ask("POST", "/api/data", ""), 200, "data for anna")
	annas := cookie
	expect("behind HTTPS", login(token["ben"], "X-Forwarded-Proto", "https"), 200, "ben")
	if !cookie.Secure {
		t.Error("over HTTPS the cookie is not marked as secure")
	}
	expect("two people at once", ask("POST", "/api/data", ""), 200, "data for ben")
	bens := cookie

	for _, h := range [][]string{{"Sec-Fetch-Site", "cross-site"}, {"Sec-Fetch-Site", "same-site"}, {"Origin", "http://evil.example"}, {"Origin", "null"}, {"Origin", "http://mca.example:3000"}} {
		expect("from another site "+h[1], ask("POST", "/api/data", "", h...), 403, "another website")
	}
	for _, h := range [][]string{{"Sec-Fetch-Site", "same-origin"}, {"Sec-Fetch-Site", "none"}, {"Origin", "http://mca.example"}, {"Sec-Fetch-Site", "same-origin", "Origin", "https://outside.example"}} {
		expect("from the page itself "+h[1], ask("POST", "/api/data", "", h...), 200, "data for ben")
	}
	expect("a link to the page", ask("GET", "/", "", "Sec-Fetch-Site", "cross-site"), 200, "page")

	// Ben's token is taken away, and Anna's replaced.
	os.Remove(filepath.Join(dir, "ben"))
	expect("not at every request", ask("POST", "/api/data", ""), 200, "data for ben")
	s.read = time.Time{}
	expect("token taken away", ask("POST", "/api/data", ""), 401, "sign in")
	cookie = annas
	expect("the other one stays", ask("POST", "/api/data", ""), 200, "data for anna")
	write(t, filepath.Join(dir, "anna"), randomHex(32))
	s.read = time.Time{}
	expect("token replaced", ask("POST", "/api/data", ""), 401, "sign in")
	expect("old token", login(token["anna"]), 403, "not known")

	write(t, filepath.Join(dir, "anna"), token["anna"])
	s.read = time.Time{}
	login(token["anna"])
	kept := cookie
	if w := ask("POST", "/api/logout", ""); w.Code != 200 || !slices.ContainsFunc(w.Result().Cookies(), func(c *http.Cookie) bool { return c.MaxAge < 0 }) {
		t.Errorf("sign-out: %d %v", w.Code, w.Result().Cookies())
	}
	cookie = kept
	expect("after signing out", ask("POST", "/api/data", ""), 401, "sign in")
	login(token["anna"])
	for id, in := range s.sessions {
		in.until = time.Now().Add(-time.Second)
		s.sessions[id] = in
	}
	expect("the next day", ask("POST", "/api/data", ""), 401, "sign in")
	cookie = bens
	expect("the cookie of somebody without a token", ask("POST", "/api/data", ""), 401, "sign in")
}
