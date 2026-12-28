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

// Live traffic of every node, and who sends it, for the Cluster Topology page.

package main

import (
	"context"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// flowWindow is the time between the two samples the rates come from.
const flowWindow = 2 * time.Second

// flowClient is an application as one node sees it.
type flowClient struct {
	App         string   `json:"app"`    // "" if the client does not name itself
	Driver      string   `json:"driver"` // "PyMongo", "nodejs|Mongoose" …
	Hosts       []string `json:"hosts"`
	Connections int      `json:"connections"` // without those that only monitor
}

type flowNode struct {
	Host         string       `json:"host"`
	Error        string       `json:"error,omitempty"`
	Version      string       `json:"version,omitempty"`
	Uptime       int64        `json:"uptime"`
	Connections  int64        `json:"connections"`
	Available    int64        `json:"available"`
	Reads        float64      `json:"reads"`      // per second
	Writes       float64      `json:"writes"`     // per second, from clients
	Applied      float64      `json:"applied"`    // per second, from replication
	WroteFirst   interface{}  `json:"wroteFirst"` // date of its newest oplog entry at the first sample
	WroteLast    interface{}  `json:"wroteLast"`  // and at the second one
	Clients      []flowClient `json:"clients"`
	ClientsError string       `json:"clientsError,omitempty"`
}

// handleFlow samples the nodes given as "node" parameters, all at the same time.
func handleFlow(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uris := r.Form["node"]
	nodes := make([]flowNode, len(uris))
	var wg sync.WaitGroup
	for i, uri := range uris {
		wg.Add(1)
		go func(n *flowNode, uri string) {
			defer wg.Done()
			n.Host = hostFromURI(uri)
			n.sample(uri)
		}(&nodes[i], uri)
	}
	wg.Wait()
	jsonOK(w, map[string]interface{}{"nodes": nodes, "windowSecs": flowWindow.Seconds()})
}

func (n *flowNode) sample(uri string) {
	if _, err := getClient(uri); err != nil {
		n.Error = err.Error()
		return
	}
	// Before the first sample, so that it does not count itself as a read.
	clients, err := currentClients(uri)
	n.Clients = clients
	if err != nil {
		n.ClientsError = err.Error()
	}
	cmd := slimServerStatus(map[string]bool{"metrics": true, "repl": true})
	first, err := runCmd(uri, "admin", cmd)
	if err != nil {
		n.Error = err.Error()
		return
	}
	time.Sleep(flowWindow)
	second, err := runCmd(uri, "admin", cmd)
	if err != nil {
		n.Error = err.Error()
		return
	}
	n.Version, _ = second["version"].(string)
	n.Uptime = toInt64(second["uptime"])
	lastWrite := func(status map[string]interface{}) interface{} {
		return toMap(toMap(status["repl"])["lastWrite"])["lastWriteDate"]
	}
	n.WroteFirst, n.WroteLast = lastWrite(first), lastWrite(second)
	conns := toMap(second["connections"])
	n.Connections, n.Available = toInt64(conns["current"]), toInt64(conns["available"])

	secs := float64(toInt64(second["uptimeMillis"])-toInt64(first["uptimeMillis"])) / 1000
	if secs <= 0 {
		return // restarted in between
	}
	a, b := countOps(first), countOps(second)
	rate := func(from, to int64) float64 { return max(0, float64(to-from)/secs) }
	n.Reads, n.Writes, n.Applied = rate(a.reads, b.reads), rate(a.writes, b.writes), rate(a.applied, b.applied)
}

type opTotals struct{ reads, writes, applied int64 }

// countOps adds up the operations a serverStatus reply reports. Reads are
// counted by command: opcounters.query includes aggregations only since 8.0,
// and opLatencies.reads the oplog polling of the secondaries as well.
func countOps(status map[string]interface{}) opTotals {
	commands := toMap(toMap(status["metrics"])["commands"])
	writes := func(section string) int64 {
		ops := toMap(status[section])
		return toInt64(ops["insert"]) + toInt64(ops["update"]) + toInt64(ops["delete"])
	}
	t := opTotals{writes: writes("opcounters"), applied: writes("opcountersRepl")}
	for _, name := range []string{"find", "aggregate", "count", "distinct"} {
		t.reads += toInt64(toMap(commands[name])["total"])
	}
	return t
}

// currentClients returns the applications connected to a node.
func currentClients(uri string) ([]flowClient, error) {
	c, err := getClient(uri)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cursor, err := c.Database("admin").Aggregate(ctx, bson.A{
		bson.D{{Key: "$currentOp", Value: bson.D{
			{Key: "allUsers", Value: true},
			{Key: "idleConnections", Value: true},
			{Key: "localOps", Value: true},
		}}},
		bson.D{{Key: "$match", Value: bson.D{{Key: "clientMetadata.driver.name", Value: bson.D{{Key: "$exists", Value: true}}}}}},
		bson.D{{Key: "$project", Value: bson.D{
			{Key: "client", Value: 1}, {Key: "appName", Value: 1}, {Key: "clientMetadata.driver.name", Value: 1},
			{Key: "clientMetadata.mongos.client", Value: 1},
			{Key: "command.hello", Value: 1}, {Key: "command.isMaster", Value: 1}, {Key: "command.ismaster", Value: 1},
		}}},
	})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var ops []bson.D
	if err := cursor.All(ctx, &ops); err != nil {
		return nil, err
	}
	return groupClients(ops), nil
}

// groupClients sums up $currentOp entries by application. Connections among the
// servers of the cluster, from mongot and from this tool are left out.
func groupClients(ops []bson.D) []flowClient {
	type group struct {
		flowClient
		monitors int
		hosts    map[string]bool
	}
	groups := map[[2]string]*group{}
	for _, raw := range ops {
		op := docToMap(raw)
		address, _ := op["client"].(string)
		app, _ := op["appName"].(string)
		metadata := toMap(op["clientMetadata"])
		driver, _ := toMap(metadata["driver"])["name"].(string)
		// A mongos adds the address of its client to the metadata and passes them
		// on. On the shard, such an operation has no address or, while it runs,
		// the one of the mongos.
		via, forwarded := toMap(metadata["mongos"])["client"].(string)
		if address == "" || forwarded && via != address || driver == "" || app == ownAppName || strings.HasPrefix(app, "mongot ") ||
			strings.HasPrefix(driver, "NetworkInterface") || strings.HasPrefix(driver, "MongoDB Internal") {
			continue
		}
		key := [2]string{app, driver}
		g := groups[key]
		if g == nil {
			g = &group{flowClient: flowClient{App: app, Driver: driver}, hosts: map[string]bool{}}
			groups[key] = g
		}
		g.Connections++
		if host, _, err := net.SplitHostPort(address); err == nil {
			address = host
		}
		g.hosts[address] = true
		if cmd := toMap(op["command"]); cmd["hello"] != nil || cmd["isMaster"] != nil || cmd["ismaster"] != nil {
			g.monitors++
		}
	}
	clients := []flowClient{}
	for _, g := range groups {
		// A driver watches every server over two connections: one on which a
		// hello is always waiting, and one that measures the round trip. An
		// application that has no others does not use this node.
		if g.Connections -= 2 * g.monitors; g.Connections <= 0 {
			continue
		}
		for h := range g.hosts {
			g.Hosts = append(g.Hosts, h)
		}
		sort.Strings(g.Hosts)
		clients = append(clients, g.flowClient)
	}
	sort.Slice(clients, func(i, j int) bool {
		a, b := clients[i], clients[j]
		if a.Connections != b.Connections {
			return a.Connections > b.Connections
		}
		return a.App+a.Driver < b.App+b.Driver
	})
	return clients
}
