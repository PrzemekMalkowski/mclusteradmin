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

// The web UI for one cluster (--connect), with the password in a file. The
// password never leaves this process: connection strings carry a placeholder,
// in the browser as well as in all other parts of the program, and only the
// functions that connect put the password in, for hosts of that cluster only.

package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/sync/singleflight"
)

const (
	passwordPlaceholder = "kept-on-the-server"
	passwordReadEvery   = 5 * time.Second
	lookEvery           = 10 * time.Second
	lookFor             = 15 * time.Second // a request waits no longer for that
)

type fixedCluster struct {
	preset       uriParts // from --connect, with the placeholder if there is a password
	passwordFile string

	looking singleflight.Group

	mu         sync.Mutex
	password   string
	generation int // counts the changes of the password
	read       time.Time
	hosts      map[string]bool // found in the cluster, as hostKey() returns them
	looked     time.Time
}

// cluster is nil unless this MClusterAdmin is for one cluster only.
var cluster *fixedCluster

func newFixedCluster(uri, passwordFile string) (*fixedCluster, error) {
	p, ok := splitURI(strings.TrimSpace(uri))
	if !ok || len(p.hostList()) == 0 {
		return nil, errors.New("--connect needs a connection string, such as mongodb://user@host:27017/?authSource=admin")
	}
	user, _, hasPassword := strings.Cut(p.userinfo, ":")
	switch {
	case hasPassword:
		return nil, errors.New("--connect must not have a password, as others can see it there: put it in a file and name that with --password-file")
	case passwordFile != "" && user == "":
		return nil, errors.New("--password-file needs a user name in --connect, as in mongodb://user@host:27017")
	case passwordFile == "" && user != "" && p.option("authMechanism") == "":
		return nil, errors.New("--connect has a user name: name the file with the password with --password-file")
	}
	c := &fixedCluster{preset: p, passwordFile: passwordFile, hosts: map[string]bool{}}
	if passwordFile != "" {
		c.preset.userinfo = user + ":" + passwordPlaceholder
		password, err := passwordFrom(passwordFile)
		if err != nil {
			return nil, err
		}
		c.password, c.read = password, time.Now()
	}
	check := c.preset
	if strings.HasPrefix(p.scheme, "mongodb+srv") {
		// There it is no host, but a name for several. Checked as it is, it would
		// be looked up, and MClusterAdmin not start while the DNS is down.
		check.scheme = "mongodb://"
		check = check.withoutOptions("srvMaxHosts", "srvServiceName")
	} else {
		c.trust(p.hostList()...)
	}
	if err := options.Client().ApplyURI(check.join()).Validate(); err != nil {
		return nil, fmt.Errorf("--connect: %w", err)
	}
	return c, nil
}

func passwordFrom(file string) (string, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("--password-file: %w", err)
	}
	password := strings.TrimRight(string(b), "\r\n")
	if password == "" {
		return "", fmt.Errorf("--password-file: %s is empty", file)
	}
	return password, nil
}

// publicURI is the connection string that everybody may see.
func (c *fixedCluster) publicURI() string { return c.preset.join() }

// userinfo returns the user name and the password for use in a URI.
func (c *fixedCluster) userinfo() string {
	user, _, _ := strings.Cut(c.preset.userinfo, ":")
	if c.passwordFile == "" {
		return c.preset.userinfo
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return user + ":" + escapeUserinfo(c.password)
}

// checkPassword reads the file again from time to time, as it changes along with
// the Secret in Kubernetes. It tells whether there is a new password.
func (c *fixedCluster) checkPassword() bool {
	if c.passwordFile == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Since(c.read) < passwordReadEvery {
		return false
	}
	c.read = time.Now()
	password, err := passwordFrom(c.passwordFile)
	if err != nil {
		debugLog("the password stays as it is: %v", err)
		return false
	}
	if password == c.password {
		return false
	}
	c.password = password
	c.generation++
	return true
}

func (c *fixedCluster) passwordGeneration() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

// hide removes the password from an error message, should the driver quote it.
func (c *fixedCluster) hide(err error) error {
	if msg := c.secrets().removeKnown(err.Error()); msg != err.Error() {
		return errors.New(msg)
	}
	return err
}

// hostKey makes hosts comparable.
func hostKey(host string) string {
	host = strings.ToLower(strings.TrimSpace(host))
	if i := strings.LastIndex(host, ":"); i < 0 || strings.HasSuffix(host, "]") {
		host += ":27017"
	}
	return host
}

// trust notes hosts as members of the cluster. Only call it with what the
// cluster itself said, never with something from a request.
func (c *fixedCluster) trust(hosts ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, h := range hosts {
		if h != "" {
			c.hosts[hostKey(h)] = true
		}
	}
}

// trustHosts is trust() for code that runs without --connect too. A list of
// hosts may have the name of the replica set in front.
func trustHosts(hosts string) {
	if cluster != nil {
		_, list := splitRSHost(hosts)
		cluster.trust(uriParts{hosts: list}.hostList()...)
	}
}

// trustMembers does that with the members in a reply to replSetGetStatus.
func trustMembers(status map[string]interface{}) {
	for _, m := range toSlice(status["members"]) {
		name, _ := toMap(m)["name"].(string)
		trustHosts(name)
	}
}

func (c *fixedCluster) unknown(hosts []string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, h := range hosts {
		if !c.hosts[hostKey(h)] {
			return h
		}
	}
	return ""
}

// checkHosts fails if one of the hosts is not in the cluster. For one it does
// not know it looks again, as members come and go, but not at every request.
func (c *fixedCluster) checkHosts(hosts []string) error {
	if len(hosts) == 0 {
		return errors.New("no host given")
	}
	if c.unknown(hosts) == "" {
		return nil
	}
	found := c.looking.DoChan("", func() (interface{}, error) {
		c.mu.Lock()
		recently := time.Since(c.looked) < lookEvery
		c.mu.Unlock()
		if !recently {
			c.look()
			c.mu.Lock()
			c.looked = time.Now()
			c.mu.Unlock()
		}
		return nil, nil
	})
	select {
	case <-found:
	case <-time.After(lookFor):
	}
	if h := c.unknown(hosts); h != "" {
		return fmt.Errorf("%s is not in the cluster that this MClusterAdmin is for", h)
	}
	return nil
}

// look finds the hosts of the cluster. It connects only to hosts it has found,
// or it would wait for itself.
func (c *fixedCluster) look() {
	seeds := []string{c.publicURI()}
	if nodes, err := discoverTopology(c.publicURI()); err == nil {
		seeds = nil
		for _, n := range nodes {
			if n.Role != "mongos" {
				seeds = append(seeds, n.URI)
			}
		}
	}
	var wg sync.WaitGroup
	for _, uri := range seeds {
		wg.Add(1)
		go func(uri string) {
			defer wg.Done()
			if st, err := runCmd(uri, "admin", bson.D{{Key: "replSetGetStatus", Value: 1}}); err == nil {
				trustMembers(st)
			}
		}(uri)
	}
	wg.Wait()
}

// resolve turns a connection string with the placeholder into one to connect
// with. Nothing is taken over from it but the hosts, once they are checked, and
// a few harmless options: with others a request could, for one, have the
// password sent in clear text. The same goes for connection strings with the
// login of a shard that a user has typed in, except that this login is kept.
func (c *fixedCluster) resolve(uri string, check bool) (string, error) {
	uri = strings.TrimSpace(uri)
	if uri == c.publicURI() {
		p := c.preset
		p.userinfo = c.userinfo()
		return p.join(), nil
	}
	p, ok := splitURI(uri)
	if !ok {
		return "", errors.New("not a connection string")
	}
	hosts := p.hostList()
	if check {
		if err := c.checkHosts(hosts); err != nil {
			return "", err
		}
	}
	own := p.userinfo != "" && p.userinfo != c.preset.userinfo
	keep := []string{"replicaSet", "directConnection"}
	if own {
		keep = append(keep, "authSource", "authMechanism")
	}
	var opts []string
	for _, name := range keep {
		if v := p.option(name); v != "" {
			if plain, err := url.QueryUnescape(v); err == nil {
				v = plain
			}
			opts = append(opts, name+"="+strings.ReplaceAll(url.QueryEscape(v), "+", "%20"))
		}
	}
	for _, kv := range strings.Split(inheritedOptions(c.publicURI()), "&") {
		if kv != "" && (p.userinfo == c.preset.userinfo || !strings.HasPrefix(strings.ToLower(kv), "auth")) {
			opts = append(opts, kv)
		}
	}
	out := uriParts{scheme: "mongodb://", hosts: strings.Join(hosts, ","), query: strings.Join(opts, "&")}
	switch {
	case own:
		user, password, _ := strings.Cut(p.userinfo, ":")
		out.userinfo = escapeUserinfo(unescapeUserinfo(user)) + ":" + escapeUserinfo(unescapeUserinfo(password))
	case p.userinfo != "":
		out.userinfo = c.userinfo()
	}
	return out.join(), nil
}

func unescapeUserinfo(s string) string {
	if plain, err := url.PathUnescape(s); err == nil {
		return plain
	}
	return s
}

// secrets are for removing the password from what is made for sharing.
func (c *fixedCluster) secrets() *credentials {
	p := c.preset
	p.userinfo = c.userinfo()
	s := &credentials{}
	s.addURI(p.join())
	return s
}

// forgetClients drops all connections, so that new ones use the new password.
// Requests under way can still finish on the old ones.
func forgetClients() {
	clientsMu.Lock()
	old := clients
	clients = newClients()
	clientsMu.Unlock()
	time.AfterFunc(30*time.Second, func() {
		for _, c := range old {
			disconnect(c)
		}
	})
}
