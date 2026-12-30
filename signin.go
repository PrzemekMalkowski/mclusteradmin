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

// Sign-in to the web UI with a token per person (--tokens). The directory has a
// file for each, named after the person, as a Secret mounted in Kubernetes has.

package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	minTokenLength  = 20
	tokensReadEvery = 5 * time.Second
	signInLasts     = 12 * time.Hour
	signInHeader    = "X-Sign-In" // tells the page that the answer 401 is about this, not about MongoDB
)

type tokenHash = [sha256.Size]byte

type signIn struct {
	dir    string
	cookie string // cookies are shared by all ports of a host, so each process has its own name

	mu       sync.Mutex
	tokens   map[string]tokenHash // by person
	read     time.Time
	sessions map[string]signedIn // by the value of the cookie
}

type signedIn struct {
	person string
	token  tokenHash // when it is not theirs any more, the session ends
	until  time.Time
}

func newSignIn(dir string) (*signIn, error) {
	tokens, skipped, err := readTokens(dir)
	if err != nil {
		return nil, fmt.Errorf("--tokens: %w", err)
	}
	for _, why := range skipped {
		log.Println("Token left out:", why)
	}
	if len(tokens) == 0 {
		return nil, fmt.Errorf("--tokens: no usable token in %s. It needs a file per person, named after them, with a token of at least %d characters in it", dir, minTokenLength)
	}
	return &signIn{dir: dir, cookie: "mca-" + randomHex(4), tokens: tokens, read: time.Now(), sessions: map[string]signedIn{}}, nil
}

func randomHex(bytes int) string {
	b := make([]byte, bytes)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// readTokens returns the tokens by person, and why others were left out.
func readTokens(dir string) (tokens map[string]tokenHash, skipped []string, err error) {
	files, err := os.ReadDir(dir) // sorted by name
	if err != nil {
		return nil, nil, err
	}
	tokens = map[string]tokenHash{}
	owner := map[tokenHash]string{}
	for _, f := range files {
		name := f.Name()
		if strings.HasPrefix(name, ".") { // ..data and the like, of Kubernetes
			continue
		}
		file := filepath.Join(dir, name)
		if st, err := os.Stat(file); err != nil {
			return nil, nil, err
		} else if st.IsDir() {
			continue
		}
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, nil, err
		}
		token := strings.TrimSpace(string(b))
		if len(token) < minTokenLength {
			skipped = append(skipped, fmt.Sprintf("the one of %s has less than %d characters", name, minTokenLength))
			continue
		}
		h := sha256.Sum256([]byte(token))
		if other, taken := owner[h]; taken {
			skipped = append(skipped, fmt.Sprintf("the one of %s is that of %s too", name, other))
			continue
		}
		owner[h], tokens[name] = name, h
	}
	return tokens, skipped, nil
}

func (s *signIn) people() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return peopleIn(s.tokens)
}

func peopleIn(tokens map[string]tokenHash) []string {
	var names []string
	for name := range tokens {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// refresh reads the tokens again from time to time. Call it with the lock held.
func (s *signIn) refresh() {
	if time.Since(s.read) < tokensReadEvery {
		return
	}
	s.read = time.Now()
	tokens, skipped, err := readTokens(s.dir)
	if err != nil {
		log.Println("The tokens stay as they are:", err)
		return
	}
	before, now := peopleIn(s.tokens), peopleIn(tokens)
	if !slices.Equal(before, now) {
		log.Printf("Tokens changed. They are now for: %s", strings.Join(now, ", "))
		for _, why := range skipped {
			log.Println("Token left out:", why)
		}
	}
	s.tokens = tokens
}

// person returns who sent a request, or "".
func (s *signIn) person(r *http.Request) string {
	c, err := r.Cookie(s.cookie)
	if err != nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refresh()
	in, ok := s.sessions[c.Value]
	if !ok {
		return ""
	}
	if token, has := s.tokens[in.person]; !has || token != in.token || time.Now().After(in.until) {
		delete(s.sessions, c.Value)
		return ""
	}
	return in.person
}

// start begins a session for the owner of a token.
func (s *signIn) start(token string) (id, person string, err error) {
	h := sha256.Sum256([]byte(strings.TrimSpace(token)))
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refresh()
	for name, t := range s.tokens {
		if subtle.ConstantTimeCompare(t[:], h[:]) == 1 {
			person = name
		}
	}
	if person == "" {
		return "", "", errors.New("This token is not known.")
	}
	now := time.Now()
	for old, in := range s.sessions {
		if now.After(in.until) {
			delete(s.sessions, old)
		}
	}
	id = randomHex(32)
	s.sessions[id] = signedIn{person: person, token: h, until: now.Add(signInLasts)}
	return id, person, nil
}

func (s *signIn) setCookie(w http.ResponseWriter, r *http.Request, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{Name: s.cookie, Value: value, Path: "/", MaxAge: maxAge, HttpOnly: true,
		SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https"})
}

func (s *signIn) handleLogin(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	id, person, err := s.start(r.PostFormValue("token"))
	if err != nil {
		log.Printf("Sign-in refused, from %s", origin(r))
		jsonErr(w, err.Error(), http.StatusForbidden)
		return
	}
	log.Printf("%s signed in, from %s", person, origin(r))
	s.setCookie(w, r, id, 0)
	jsonOK(w, map[string]string{"user": person})
}

func (s *signIn) handleLogout(w http.ResponseWriter, r *http.Request) {
	if person := s.person(r); person != "" {
		c, _ := r.Cookie(s.cookie)
		s.mu.Lock()
		delete(s.sessions, c.Value)
		s.mu.Unlock()
		log.Printf("%s signed out", person)
	}
	s.setCookie(w, r, "", -1)
	jsonOK(w, map[string]bool{"ok": true})
}

// origin tells for the log where a request came from.
func origin(r *http.Request) string {
	if via := r.Header.Get("X-Forwarded-For"); via != "" {
		return fmt.Sprintf("%s (says %.100q)", r.RemoteAddr, via)
	}
	return r.RemoteAddr
}

// openPath tells whether a path is for everybody: the page without any data.
func openPath(path string) bool {
	return path == "/" || strings.HasPrefix(path, "/fonts/") || strings.HasPrefix(path, "/static/")
}

type personKey struct{}

// personOf returns who sent a request, "" if there is no sign-in.
func personOf(r *http.Request) string {
	name, _ := r.Context().Value(personKey{}).(string)
	return name
}

// guard lets only people who are signed in through to anything but the page.
func (s *signIn) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case openPath(r.URL.Path):
			next.ServeHTTP(w, r)
		case r.URL.Path == "/api/login" && r.Method == http.MethodPost:
			s.handleLogin(w, r)
		case r.URL.Path == "/api/logout" && r.Method == http.MethodPost:
			s.handleLogout(w, r)
		default:
			person := s.person(r)
			if person == "" {
				w.Header().Set(signInHeader, "1")
				jsonErr(w, "Please sign in.", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, person)))
		}
	})
}

// handleMe tells the page who is signed in, and where to connect to.
func handleMe(w http.ResponseWriter, r *http.Request) {
	me := map[string]string{"user": personOf(r)}
	if cluster != nil {
		me["connect"] = cluster.publicURI()
	}
	w.Header().Set("Cache-Control", "no-store")
	jsonOK(w, me)
}

// ownPageOnly refuses requests that the browser sends for another website. Such
// a site cannot read the answers, but the requests would still have an effect.
func ownPageOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !openPath(r.URL.Path) && fromOtherSite(r) {
			jsonErr(w, "refused: the request comes from another website. If it does not, a proxy in front of MClusterAdmin changes the Host header, and has to keep it.", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func fromOtherSite(r *http.Request) bool {
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" {
		return site != "same-origin" && site != "none"
	}
	// Browsers leave that out over plain HTTP, unless it is to localhost.
	if o := r.Header.Get("Origin"); o != "" {
		u, err := url.Parse(o)
		return err != nil || !strings.EqualFold(u.Host, r.Host)
	}
	return false // no browser, or an old one with a request that only reads
}
