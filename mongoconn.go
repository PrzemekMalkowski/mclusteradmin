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

// MongoDB client pool and command / query helpers.

package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"golang.org/x/sync/singleflight"
)

const defaultCmdTimeout = 15 * time.Second

var (
	clientsMu   sync.RWMutex
	clients     = newClients()
	clientDials singleflight.Group
)

func newClients() map[string]*mongo.Client { return map[string]*mongo.Client{} }

func disconnect(c *mongo.Client) { _ = c.Disconnect(context.Background()) }

// getClient returns the pooled client for a URI, connecting on first use.
// Concurrent first requests for the same URI share one connection attempt.
func getClient(uri string) (*mongo.Client, error) {
	if cluster != nil && cluster.checkPassword() {
		forgetClients()
	}
	clientsMu.RLock()
	c, ok := clients[uri]
	clientsMu.RUnlock()
	if ok {
		return c, nil
	}
	v, err, _ := clientDials.Do(uri, func() (interface{}, error) {
		clientsMu.RLock()
		c, ok := clients[uri]
		clientsMu.RUnlock()
		if ok {
			return c, nil
		}
		return dialClient(uri)
	})
	if err != nil {
		return nil, err
	}
	return v.(*mongo.Client), nil
}

// ownAppName is how the connections of this tool show up on the servers.
const ownAppName = "MClusterAdmin"

func dialClient(uri string) (*mongo.Client, error) {
	if cluster == nil {
		c, err := dial(uri)
		if err == nil {
			clientsMu.Lock()
			clients[uri] = c
			clientsMu.Unlock()
		}
		return c, err
	}
	generation := cluster.passwordGeneration()
	real, err := cluster.resolve(uri, true)
	if err != nil {
		return nil, err
	}
	c, err := dial(real)
	if err != nil {
		return nil, cluster.hide(err)
	}
	clientsMu.Lock()
	defer clientsMu.Unlock()
	if generation == cluster.passwordGeneration() { // else it has the old password
		clients[uri] = c
	}
	return c, nil
}

func dial(uri string) (*mongo.Client, error) {
	opts := options.Client().
		ApplyURI(uri).
		SetServerSelectionTimeout(5 * time.Second).
		SetConnectTimeout(5 * time.Second)
	// A replica set that lost its primary is exactly when a DBA needs this
	// tool, so reads must not insist on one. Writes always go to the primary.
	if opts.ReadPreference == nil {
		opts.SetReadPreference(readpref.PrimaryPreferred())
	}
	// Lets a DBA, and the Cluster Topology page, tell these connections from
	// those of applications.
	if opts.AppName == nil {
		opts.SetAppName(ownAppName)
	}
	c, err := mongo.Connect(opts)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	if err = c.Ping(ctx, readpref.PrimaryPreferred()); err != nil {
		// Without this, the abandoned client keeps monitoring (and retrying)
		// the unreachable hosts for as long as the process lives.
		go disconnect(c)
		return nil, fmt.Errorf("ping failed: %w", err)
	}
	return c, nil
}

// readCmd runs a read-only command. RunCommand ignores the client's read
// preference and defaults to the primary, so it has to be passed explicitly.
func readCmd(ctx context.Context, c *mongo.Client, dbName string, cmd bson.D) (bson.D, error) {
	var raw bson.D
	err := c.Database(dbName).RunCommand(ctx, cmd,
		options.RunCmd().SetReadPreference(readpref.PrimaryPreferred())).Decode(&raw)
	return raw, err
}

// runCmdRaw runs a command and returns the reply with field order intact.
func runCmdRaw(uri, dbName string, cmd bson.D, timeout time.Duration) (bson.D, error) {
	c, err := getClient(uri)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return readCmd(ctx, c, dbName, cmd)
}

// runCmd runs a command and returns the reply as JSON-safe maps.
func runCmd(uri, dbName string, cmd bson.D) (map[string]interface{}, error) {
	raw, err := runCmdRaw(uri, dbName, cmd, defaultCmdTimeout)
	if err != nil {
		return nil, err
	}
	return docToMap(raw), nil
}

// runWriteCmd runs a state-changing command on the primary (or on the node
// itself for directConnection URIs).
func runWriteCmd(uri, dbName string, cmd bson.D) (map[string]interface{}, error) {
	c, err := getClient(uri)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultCmdTimeout)
	defer cancel()
	var raw bson.D
	if err := c.Database(dbName).RunCommand(ctx, cmd).Decode(&raw); err != nil {
		return nil, err
	}
	return docToMap(raw), nil
}

// findDocs returns every matching document. Reading `cursor.firstBatch` of a
// raw find command instead would silently stop at the server's default batch
// of 101 documents.
func findDocs(uri, dbName, coll string, filter bson.D, opts ...options.Lister[options.FindOptions]) ([]bson.D, error) {
	c, err := getClient(uri)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultCmdTimeout)
	defer cancel()
	cur, err := c.Database(dbName).Collection(coll).Find(ctx, filter, opts...)
	if err != nil {
		return nil, err
	}
	var docs []bson.D
	err = cur.All(ctx, &docs)
	return docs, err
}

// isAuthErr reports whether an error means the credentials were missing,
// rejected or insufficient.
func isAuthErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	for _, m := range []string{"unauthorized", "not authorized", "requires authentication", "authentication failed", "authenticationfailed"} {
		if strings.Contains(s, m) {
			return true
		}
	}
	return false
}
