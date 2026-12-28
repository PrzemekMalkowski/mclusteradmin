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

// User and role management, including cross-shard sync.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ── User & Role Management ────────────────────────────────────────────────────

type RoleRef struct {
	Role string `json:"role"`
	Db   string `json:"db"`
}

type RoleInfo struct {
	Name           string    `json:"name"`
	Database       string    `json:"db"`
	InheritedRoles []RoleRef `json:"inheritedRoles"`
	PrivilegeCount int       `json:"privilegeCount"`
	IsBuiltin      bool      `json:"isBuiltin"`
}

type UserInfo struct {
	Username string    `json:"username"`
	Database string    `json:"db"`
	Roles    []RoleRef `json:"roles"` // a role name alone is ambiguous: read@shop ≠ read@admin
}

func handleGetRoles(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	showBuiltinStr := r.FormValue("showBuiltinRoles")
	showPrivilegesStr := r.FormValue("showPrivileges")

	if dbName == "" {
		jsonErr(w, "db required", 400)
		return
	}

	showBuiltin := showBuiltinStr != "false"
	showPrivileges := showPrivilegesStr == "true"

	debugLog("handleGetRoles: uri=%s, db=%s, showBuiltin=%v, showPrivileges=%v", maskURI(uri), dbName, showBuiltin, showPrivileges)

	c, err := getClient(uri)
	if err != nil {
		debugLog("handleGetRoles: getClient error: %v", err)
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var result bson.D
	err = c.Database(dbName).RunCommand(ctx, bson.D{
		{Key: "rolesInfo", Value: 1},
		{Key: "showBuiltinRoles", Value: showBuiltin},
		{Key: "showPrivileges", Value: showPrivileges},
	}).Decode(&result)

	if err != nil {
		debugLog("handleGetRoles: rolesInfo command error: %v", err)
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}

	// Convert BSON to regular Go types
	resultMap := bsonToAny(result).(map[string]interface{})
	debugLog("handleGetRoles: result type: %T, keys: %v", resultMap, len(resultMap))

	var roles []RoleInfo
	if rolesRaw, ok := resultMap["roles"]; ok {
		debugLog("handleGetRoles: roles field found, type: %T", rolesRaw)
		if rolesList, ok := rolesRaw.([]interface{}); ok {
			debugLog("handleGetRoles: found %d roles", len(rolesList))
			for _, r := range rolesList {
				if rm, ok := r.(map[string]interface{}); ok {
					inheritedRoles := []RoleRef{}
					if ir, ok := rm["inheritedRoles"]; ok {
						if irList, ok := ir.([]interface{}); ok {
							for _, irItem := range irList {
								if irMap, ok := irItem.(map[string]interface{}); ok {
									role, _ := irMap["role"].(string)
									db2, _ := irMap["db"].(string)
									if role != "" {
										inheritedRoles = append(inheritedRoles, RoleRef{Role: role, Db: db2})
									}
								}
							}
						}
					}

					privilegeCount := 0
					if priv, ok := rm["privileges"]; ok {
						if privList, ok := priv.([]interface{}); ok {
							privilegeCount = len(privList)
						}
					}

					isBuiltin := false
					if ib, ok := rm["isBuiltin"].(bool); ok {
						isBuiltin = ib
					}

					name, _ := rm["role"].(string)
					roles = append(roles, RoleInfo{
						Name:           name,
						Database:       dbName,
						InheritedRoles: inheritedRoles,
						PrivilegeCount: privilegeCount,
						IsBuiltin:      isBuiltin,
					})
				}
			}
		} else {
			debugLog("handleGetRoles: roles is not []interface{}, type: %T", rolesRaw)
		}
	} else {
		debugLog("handleGetRoles: no 'roles' field in result")
	}

	debugLog("handleGetRoles: returning %d roles", len(roles))
	sort.Slice(roles, func(i, j int) bool { return roles[i].Name < roles[j].Name })
	if roles == nil {
		roles = []RoleInfo{}
	}
	jsonOK(w, roles)
}

// handleConnectionStatus — POST /api/user/connection-status
// Returns the currently authenticated identity and effective roles as seen
// by the connected server, via db.runCommand({connectionStatus: 1,
// showPrivileges: true}). The frontend uses this to show a "Your Session"
// card so the DBA can verify which identity their actions are running as
// before they create/sync users or roles.
func handleConnectionStatus(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var res bson.D
	// showPrivileges adds the fully-resolved inheritedPrivileges array, which
	// is what surfaces to the UI as "what can this session actually do" —
	// otherwise we'd only see role names and have to chase them ourselves.
	err = c.Database("admin").RunCommand(ctx, bson.D{
		{Key: "connectionStatus", Value: 1},
		{Key: "showPrivileges", Value: true},
	}).Decode(&res)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	jsonOK(w, bsonToAny(res))
}

func handleGetUsers(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))

	if dbName == "" {
		jsonErr(w, "db required", 400)
		return
	}

	debugLog("handleGetUsers: uri=%s, db=%s", maskURI(uri), dbName)

	c, err := getClient(uri)
	if err != nil {
		debugLog("handleGetUsers: getClient error: %v", err)
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var result bson.D
	err = c.Database(dbName).RunCommand(ctx, bson.D{
		{Key: "usersInfo", Value: 1},
	}).Decode(&result)

	if err != nil {
		debugLog("handleGetUsers: usersInfo command error: %v", err)
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}

	// Convert BSON to regular Go types
	resultMap := bsonToAny(result).(map[string]interface{})
	debugLog("handleGetUsers: result type: %T, keys: %v", resultMap, len(resultMap))

	var users []UserInfo
	if usersRaw, ok := resultMap["users"]; ok {
		debugLog("handleGetUsers: users field found, type: %T", usersRaw)
		if usersList, ok := usersRaw.([]interface{}); ok {
			debugLog("handleGetUsers: found %d users", len(usersList))
			for _, u := range usersList {
				if um, ok := u.(map[string]interface{}); ok {
					roles := []RoleRef{}
					if rolesRaw, ok := um["roles"]; ok {
						if rolesList, ok := rolesRaw.([]interface{}); ok {
							for _, role := range rolesList {
								if roleMap, ok := role.(map[string]interface{}); ok {
									if roleName, ok := roleMap["role"].(string); ok {
										roleDb, _ := roleMap["db"].(string)
										roles = append(roles, RoleRef{Role: roleName, Db: roleDb})
									}
								}
							}
						}
					}

					username, _ := um["user"].(string)
					users = append(users, UserInfo{
						Username: username,
						Database: dbName,
						Roles:    roles,
					})
				}
			}
		} else {
			debugLog("handleGetUsers: users is not []interface{}, type: %T", usersRaw)
		}
	} else {
		debugLog("handleGetUsers: no 'users' field in result")
	}

	debugLog("handleGetUsers: returning %d users", len(users))
	sort.Slice(users, func(i, j int) bool { return users[i].Username < users[j].Username })
	if users == nil {
		users = []UserInfo{}
	}
	jsonOK(w, users)
}

func handleCreateRole(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	roleName := strings.TrimSpace(r.FormValue("roleName"))
	dbName := strings.TrimSpace(r.FormValue("db"))
	privilegesJSON := r.FormValue("privileges")         // JSON string
	inheritedRolesJSON := r.FormValue("inheritedRoles") // JSON string

	if roleName == "" || dbName == "" {
		jsonErr(w, "roleName and db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Parse privileges from JSON
	var privileges []interface{}
	if privilegesJSON != "" {
		if err := json.Unmarshal([]byte(privilegesJSON), &privileges); err != nil {
			jsonErr(w, "invalid privileges JSON: "+err.Error(), 400)
			return
		}
	}

	// Parse inherited roles from JSON
	var inheritedRoles []interface{}
	if inheritedRolesJSON != "" {
		if err := json.Unmarshal([]byte(inheritedRolesJSON), &inheritedRoles); err != nil {
			jsonErr(w, "invalid inheritedRoles JSON: "+err.Error(), 400)
			return
		}
	}

	// createRole requires both arrays; nil would be sent as null and rejected.
	if privileges == nil {
		privileges = []interface{}{}
	}
	if inheritedRoles == nil {
		inheritedRoles = []interface{}{}
	}
	cmd := bson.D{
		{Key: "createRole", Value: roleName},
		{Key: "privileges", Value: privileges},
		{Key: "roles", Value: inheritedRoles},
	}

	var result bson.M
	err = c.Database(dbName).RunCommand(ctx, cmd).Decode(&result)
	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}

	jsonOK(w, map[string]string{"ok": "1", "message": "Role " + roleName + " created"})
}

func handleUpdateUserRoles(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	username := strings.TrimSpace(r.FormValue("username"))
	dbName := strings.TrimSpace(r.FormValue("db"))
	rolesJSON := r.FormValue("roles") // JSON string: [{role: "name", db: "dbname"}]

	if username == "" || dbName == "" {
		jsonErr(w, "username and db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Parse roles from JSON
	var roles []interface{}
	if rolesJSON != "" {
		if err := json.Unmarshal([]byte(rolesJSON), &roles); err != nil {
			jsonErr(w, "invalid roles JSON: "+err.Error(), 400)
			return
		}
	}

	if len(roles) == 0 {
		jsonErr(w, "at least one role required", 400)
		return
	}

	cmd := bson.D{
		{Key: "grantRolesToUser", Value: username},
		{Key: "roles", Value: roles},
	}

	var result bson.M
	err = c.Database(dbName).RunCommand(ctx, cmd).Decode(&result)
	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}

	jsonOK(w, map[string]string{"ok": "1", "message": "Roles updated for user " + username})
}

// handleGetRoleDetail fetches full privileges for one role
func handleGetRoleDetail(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	dbName := strings.TrimSpace(r.FormValue("db"))
	roleName := strings.TrimSpace(r.FormValue("roleName"))

	if dbName == "" || roleName == "" {
		jsonErr(w, "db and roleName required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var result bson.D
	err = c.Database(dbName).RunCommand(ctx, bson.D{
		{Key: "rolesInfo", Value: bson.A{bson.D{{Key: "role", Value: roleName}, {Key: "db", Value: dbName}}}},
		{Key: "showPrivileges", Value: true},
		{Key: "showBuiltinRoles", Value: false},
	}).Decode(&result)

	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}

	resultMap := bsonToAny(result).(map[string]interface{})
	rolesList := toSlice(resultMap["roles"])
	if len(rolesList) == 0 {
		jsonErr(w, "role not found", 404)
		return
	}
	jsonOK(w, rolesList[0])
}

func handleDeleteRole(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	roleName := strings.TrimSpace(r.FormValue("roleName"))
	dbName := strings.TrimSpace(r.FormValue("db"))

	if roleName == "" || dbName == "" {
		jsonErr(w, "roleName and db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cmd := bson.D{{Key: "dropRole", Value: roleName}}

	var result bson.M
	err = c.Database(dbName).RunCommand(ctx, cmd).Decode(&result)
	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}

	jsonOK(w, map[string]string{"ok": "1", "message": "Role " + roleName + " deleted"})
}

func handleCreateUser(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	username := strings.TrimSpace(r.FormValue("username"))
	password := r.FormValue("password") // verbatim: spaces are legal in passwords
	dbName := strings.TrimSpace(r.FormValue("db"))
	rolesJSON := r.FormValue("roles") // [{role:"...",db:"..."}]

	if username == "" || password == "" || dbName == "" {
		jsonErr(w, "username, password and db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var roles []interface{}
	if rolesJSON != "" {
		if err := json.Unmarshal([]byte(rolesJSON), &roles); err != nil {
			jsonErr(w, "invalid roles JSON: "+err.Error(), 400)
			return
		}
	}
	if roles == nil {
		roles = []interface{}{}
	}

	cmd := bson.D{
		{Key: "createUser", Value: username},
		{Key: "pwd", Value: password},
		{Key: "roles", Value: roles},
	}

	var result bson.M
	err = c.Database(dbName).RunCommand(ctx, cmd).Decode(&result)
	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}
	jsonOK(w, map[string]string{"ok": "1", "message": "User " + username + " created"})
}

func handleDeleteUser(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	username := strings.TrimSpace(r.FormValue("username"))
	dbName := strings.TrimSpace(r.FormValue("db"))

	if username == "" || dbName == "" {
		jsonErr(w, "username and db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var result bson.M
	err = c.Database(dbName).RunCommand(ctx,
		bson.D{{Key: "dropUser", Value: username}},
	).Decode(&result)
	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}
	jsonOK(w, map[string]string{"ok": "1", "message": "User " + username + " deleted"})
}

// handleSetUserRoles replaces all roles on a user (revokeAll + grant).
// MongoDB 6.0+ updateUser command handles this atomically.
func handleSetUserRoles(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	username := strings.TrimSpace(r.FormValue("username"))
	dbName := strings.TrimSpace(r.FormValue("db"))
	rolesJSON := r.FormValue("roles")

	if username == "" || dbName == "" {
		jsonErr(w, "username and db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var roles []interface{}
	if rolesJSON != "" {
		if err := json.Unmarshal([]byte(rolesJSON), &roles); err != nil {
			jsonErr(w, "invalid roles JSON: "+err.Error(), 400)
			return
		}
	}
	if roles == nil {
		roles = []interface{}{}
	}

	cmd := bson.D{
		{Key: "updateUser", Value: username},
		{Key: "roles", Value: roles},
	}

	var result bson.M
	err = c.Database(dbName).RunCommand(ctx, cmd).Decode(&result)
	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}
	jsonOK(w, map[string]string{"ok": "1", "message": "Roles updated for " + username})
}

// ─── Cross-shard user/role sync ───────────────────────────────────────────
//
// In a sharded cluster, cluster-wide users live on the config servers and are
// federated via mongos, but each shard also has its own *local* user/role
// store (used e.g. by replication and shard-local applications). When a DBA
// creates a user/role on one shard's primary, the others don't see it. These
// handlers help bring missing entries across.

// formTargetURIs reads the multi-valued `targetUri` form field and applies
// per-shard credentials to each URI. The frontend sends one form value per
// target — commas can't be used as a separator because they appear inside
// replica-set URIs (multi-host strings).
func formTargetURIs(r *http.Request, creds map[string]shardCred) []string {
	raw := r.Form["targetUri"]
	out := make([]string, 0, len(raw))
	for _, t := range raw {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		out = append(out, applyShardCredentials(t, creds))
	}
	return out
}

// handleCheckPresence — POST /api/user/check-presence
// Inputs: kind=user|role, name, db, targetUris (comma-separated)
// Output: [{shardId, uri (masked), exists, error}]
//
// Used by the sync modal to populate the "missing on these shards" list
// before the DBA confirms the push. Tolerates per-target errors: an
// unreachable shard reports the error string rather than failing the call.
func handleCheckPresence(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	kind := strings.TrimSpace(r.FormValue("kind"))
	name := strings.TrimSpace(r.FormValue("name"))
	dbName := strings.TrimSpace(r.FormValue("db"))
	if (kind != "user" && kind != "role") || name == "" || dbName == "" {
		jsonErr(w, "kind (user|role), name, db, targetUri[] required", 400)
		return
	}
	shardCreds := parseShardCredentials(r)
	targets := formTargetURIs(r, shardCreds)
	if len(targets) == 0 {
		jsonErr(w, "at least one targetUri required", 400)
		return
	}

	type result struct {
		ShardId string `json:"shardId"`
		Uri     string `json:"uri"`
		Exists  bool   `json:"exists"`
		Error   string `json:"error,omitempty"`
	}
	results := make([]result, 0, len(targets))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, t := range targets {
		res := result{ShardId: extractShardID(t), Uri: maskURI(t)}
		c, err := getClient(t)
		if err != nil {
			res.Error = err.Error()
			results = append(results, res)
			continue
		}
		var cmd bson.D
		if kind == "user" {
			cmd = bson.D{{Key: "usersInfo", Value: bson.D{
				{Key: "user", Value: name}, {Key: "db", Value: dbName},
			}}}
		} else {
			cmd = bson.D{{Key: "rolesInfo", Value: bson.A{bson.D{
				{Key: "role", Value: name}, {Key: "db", Value: dbName},
			}}}}
		}
		var raw bson.D
		if err := c.Database(dbName).RunCommand(ctx, cmd).Decode(&raw); err != nil {
			res.Error = err.Error()
			results = append(results, res)
			continue
		}
		rm := bsonToAny(raw).(map[string]interface{})
		key := "users"
		if kind == "role" {
			key = "roles"
		}
		if arr, ok := rm[key].([]interface{}); ok && len(arr) > 0 {
			res.Exists = true
		}
		results = append(results, res)
	}
	jsonOK(w, results)
}

// handleSyncUser — POST /api/user/sync-user
// Inputs: uri (source), username, password (mode=plaintext only), db,
//
//	targetUri[] (multi-valued), mode (optional: "plaintext" | "clone")
//
// Two modes:
//
//	plaintext (default) — the supported path. Reads the user's role list
//	  from `usersInfo` on the source and runs `createUser` on every target
//	  with the DBA-supplied plaintext password. Each shard ends up with its
//	  own SCRAM salt and hash for the same plaintext — perfectly fine for
//	  authentication; just not byte-identical credentials.
//
//	clone — the back-door path. Reads the full user document from the
//	  source (with showCredentials:true so the SCRAM-SHA-1/256 credentials,
//	  including iterationCount, salt, storedKey, and serverKey, are
//	  returned), then drives `_mergeAuthzCollections` on each target via a
//	  temporary collection (`admin.tempusers`). This is the same internal
//	  command mongorestore uses to import users with their hashes intact.
//	  Inserting into admin.system.users directly is *not* allowed, so the
//	  temp-collection + merge dance is the only way.
//
//	Privilege requirement for clone:
//	  The MClusterAdmin session must have the built-in `restore` role on the
//	  target's admin database (or `__system`). `userAdminAnyDatabase` alone
//	  is not enough — `_mergeAuthzCollections` is restricted to backup/
//	  restore service accounts because it can overwrite *any* user or role
//	  on the target.
//
//	Security note for clone:
//	  Cloning bypasses createUser's password-strength enforcement (none
//	  today, but a guard nevertheless) and copies whatever auth state the
//	  source has — including SCRAM-SHA-1-only users that the rest of the
//	  deployment may have disabled. Use with care.
func handleSyncUser(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	srcUri := formURI(r)
	username := strings.TrimSpace(r.FormValue("username"))
	password := r.FormValue("password")
	dbName := strings.TrimSpace(r.FormValue("db"))
	mode := strings.TrimSpace(r.FormValue("mode"))
	if mode == "" {
		mode = "plaintext"
	}
	if mode != "plaintext" && mode != "clone" {
		jsonErr(w, "mode must be 'plaintext' or 'clone'", 400)
		return
	}
	if username == "" || dbName == "" {
		jsonErr(w, "username, db, targetUri[] required", 400)
		return
	}
	if mode == "plaintext" && password == "" {
		jsonErr(w, "password required in plaintext mode", 400)
		return
	}

	shardCreds := parseShardCredentials(r)
	targets := formTargetURIs(r, shardCreds)
	if len(targets) == 0 {
		jsonErr(w, "at least one targetUri required", 400)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	srcClient, err := getClient(srcUri)
	if err != nil {
		jsonErr(w, "source: "+err.Error(), 500)
		return
	}

	type result struct {
		ShardId string `json:"shardId"`
		Uri     string `json:"uri"`
		Ok      bool   `json:"ok"`
		Updated bool   `json:"updated,omitempty"` // plaintext mode: updateUser ran instead of createUser
		Skipped bool   `json:"skipped,omitempty"`
		Error   string `json:"error,omitempty"`
	}
	results := make([]result, 0, len(targets))

	if mode == "plaintext" {
		updateIfExists := r.FormValue("updateIfExists") == "1"
		// Standard path: copy role list only, re-hash a fresh password.
		var rawSrc bson.D
		err = srcClient.Database(dbName).RunCommand(ctx, bson.D{
			{Key: "usersInfo", Value: bson.D{{Key: "user", Value: username}, {Key: "db", Value: dbName}}},
		}).Decode(&rawSrc)
		if err != nil {
			jsonErr(w, "fetch user: "+err.Error(), 500)
			return
		}

		srcMap := bsonToAny(rawSrc).(map[string]interface{})
		usersArr, ok := srcMap["users"].([]interface{})
		if !ok || len(usersArr) == 0 {
			jsonErr(w, "user '"+username+"' not found on source", 404)
			return
		}
		roles := usersArr[0].(map[string]interface{})["roles"]
		if roles == nil {
			roles = []interface{}{}
		}

		for _, t := range targets {
			res := result{ShardId: extractShardID(t), Uri: maskURI(t)}
			c, err := getClient(t)
			if err != nil {
				res.Error = err.Error()
				results = append(results, res)
				continue
			}
			cmd := bson.D{
				{Key: "createUser", Value: username},
				{Key: "pwd", Value: password},
				{Key: "roles", Value: roles},
			}
			var raw bson.D
			if err := c.Database(dbName).RunCommand(ctx, cmd).Decode(&raw); err != nil {
				if strings.Contains(err.Error(), "already exists") {
					if updateIfExists {
						// User exists; overwrite role list (and password) to
						// match the source. This is the "drift-repair" path —
						// the DBA explicitly opted in via the modal checkbox.
						updateCmd := bson.D{
							{Key: "updateUser", Value: username},
							{Key: "roles", Value: roles},
							{Key: "pwd", Value: password},
						}
						var uRaw bson.D
						if uerr := c.Database(dbName).RunCommand(ctx, updateCmd).Decode(&uRaw); uerr != nil {
							res.Error = "update failed: " + uerr.Error()
						} else {
							res.Ok = true
							res.Updated = true
						}
					} else {
						res.Skipped = true
					}
				} else {
					res.Error = err.Error()
				}
			} else {
				res.Ok = true
			}
			results = append(results, res)
		}
		jsonOK(w, results)
		return
	}

	// ── clone mode: _mergeAuthzCollections via temp collection ───────────
	// 1. Fetch the full user doc *with credentials* from the source. The
	//    response from usersInfo with showCredentials:true is at users[0]
	//    and contains _id, user, db, credentials, roles, etc. We pass that
	//    same shape into admin.tempusers on each target.
	var rawSrc bson.D
	err = srcClient.Database(dbName).RunCommand(ctx, bson.D{
		{Key: "usersInfo", Value: bson.D{{Key: "user", Value: username}, {Key: "db", Value: dbName}}},
		{Key: "showCredentials", Value: true},
	}).Decode(&rawSrc)
	if err != nil {
		jsonErr(w, "fetch user with credentials: "+err.Error(), 500)
		return
	}

	srcUsers, _ := lookup(rawSrc, "users").(bson.A)
	if len(srcUsers) == 0 {
		jsonErr(w, "user '"+username+"' not found on source", 404)
		return
	}
	userDoc, _ := srcUsers[0].(bson.D)
	if lookup(userDoc, "credentials") == nil {
		jsonErr(w, "source returned no credentials — does the connected user have viewUser or showCredentials permission?", 403)
		return
	}

	// Reshape the document into an admin.system.users one. userId is dropped
	// (the server regenerates it). Values are copied as raw BSON so customData
	// keeps its types.
	mergeDoc := bson.D{{Key: "_id", Value: dbName + "." + username}}
	for _, k := range []string{"user", "db", "credentials", "roles", "customData", "authenticationRestrictions"} {
		if v := lookup(userDoc, k); v != nil {
			mergeDoc = append(mergeDoc, bson.E{Key: k, Value: v})
		}
	}

	// Use a unique temp collection per call to avoid collisions if two DBAs
	// run sync simultaneously. mongorestore uses "admin.tempusers" as a
	// well-known name, but it doesn't tolerate concurrent runs — we generate
	// a per-request suffix so concurrent syncs don't trample each other.
	suffix := time.Now().UnixNano()
	tempUsersColl := fmt.Sprintf("tempusers_%d", suffix)
	tempRolesColl := fmt.Sprintf("temproles_%d", suffix)

	for _, t := range targets {
		res := result{ShardId: extractShardID(t), Uri: maskURI(t)}
		c, err := getClient(t)
		if err != nil {
			res.Error = err.Error()
			results = append(results, res)
			continue
		}
		adminDb := c.Database("admin")
		usersColl := adminDb.Collection(tempUsersColl)
		rolesColl := adminDb.Collection(tempRolesColl)

		// Best-effort cleanup of any stale collections from a previous failed
		// attempt — ignore errors since they usually won't exist.
		_ = usersColl.Drop(ctx)
		_ = rolesColl.Drop(ctx)

		if _, ierr := usersColl.InsertOne(ctx, mergeDoc); ierr != nil {
			res.Error = "insert temp user doc: " + ierr.Error()
			results = append(results, res)
			continue
		}
		// Modern MongoDB requires `tempRolesCollection` to be set even when
		// we're only merging users (the IDL parser is strict about it). Pass
		// an empty collection so the role-merge portion is a no-op.
		// See mongo-tools JIRA TOOLS-2946 for the historical rationale.
		_ = adminDb.CreateCollection(ctx, tempRolesColl)

		// drop:false → merge with existing users (doesn't wipe other accounts).
		// drop:true would replace the entire authoritative user set on the
		// target — never what an interactive sync wants.
		// `db` scopes the merge to user docs whose stored `db` field matches.
		// MongoDB 7.0+ rejects the command without it (IDLFailedToParse).
		// See https://pkg.go.dev/github.com/mongodb/mongo-tools/mongorestore.
		mergeCmd := bson.D{
			{Key: "_mergeAuthzCollections", Value: 1},
			{Key: "db", Value: dbName},
			{Key: "tempUsersCollection", Value: "admin." + tempUsersColl},
			{Key: "tempRolesCollection", Value: "admin." + tempRolesColl},
			{Key: "drop", Value: false},
			{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}},
		}
		var raw bson.D
		merr := adminDb.RunCommand(ctx, mergeCmd).Decode(&raw)
		// Always drop both temp collections, regardless of merge result.
		_ = usersColl.Drop(ctx)
		_ = rolesColl.Drop(ctx)

		if merr != nil {
			if strings.Contains(merr.Error(), "already exists") ||
				strings.Contains(merr.Error(), "duplicate key") {
				res.Skipped = true
			} else {
				res.Error = merr.Error()
			}
		} else {
			res.Ok = true
		}
		results = append(results, res)
	}
	jsonOK(w, results)
}

// handleSyncRole — POST /api/user/sync-role
// Inputs: uri (source), roleName, db, targetUris (comma-separated)
// Reads the role's privileges + inheritedRoles from the source and creates
// it on every target. Unlike users, no password is needed.
func handleSyncRole(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	srcUri := formURI(r)
	roleName := strings.TrimSpace(r.FormValue("roleName"))
	dbName := strings.TrimSpace(r.FormValue("db"))
	if roleName == "" || dbName == "" {
		jsonErr(w, "roleName, db, targetUri[] required", 400)
		return
	}

	shardCreds := parseShardCredentials(r)
	targets := formTargetURIs(r, shardCreds)
	if len(targets) == 0 {
		jsonErr(w, "at least one targetUri required", 400)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Fetch source role definition with privileges.
	srcClient, err := getClient(srcUri)
	if err != nil {
		jsonErr(w, "source: "+err.Error(), 500)
		return
	}
	var rawSrc bson.D
	err = srcClient.Database(dbName).RunCommand(ctx, bson.D{
		{Key: "rolesInfo", Value: bson.A{bson.D{{Key: "role", Value: roleName}, {Key: "db", Value: dbName}}}},
		{Key: "showPrivileges", Value: true},
	}).Decode(&rawSrc)
	if err != nil {
		jsonErr(w, "fetch role: "+err.Error(), 500)
		return
	}

	srcMap := bsonToAny(rawSrc).(map[string]interface{})
	rolesArr, ok := srcMap["roles"].([]interface{})
	if !ok || len(rolesArr) == 0 {
		jsonErr(w, "role '"+roleName+"' not found on source", 404)
		return
	}
	role := rolesArr[0].(map[string]interface{})
	if b, _ := role["isBuiltin"].(bool); b {
		jsonErr(w, "cannot sync built-in roles", 400)
		return
	}
	privileges := role["privileges"]
	if privileges == nil {
		privileges = []interface{}{}
	}
	// `roles` holds the direct parents. `inheritedRoles` is the transitive
	// closure; copying that would flatten the hierarchy on the target.
	inheritedRoles := role["roles"]
	if inheritedRoles == nil {
		inheritedRoles = []interface{}{}
	}

	type result struct {
		ShardId string `json:"shardId"`
		Uri     string `json:"uri"`
		Ok      bool   `json:"ok"`
		Skipped bool   `json:"skipped,omitempty"`
		Error   string `json:"error,omitempty"`
	}
	results := make([]result, 0, len(targets))

	for _, t := range targets {
		res := result{ShardId: extractShardID(t), Uri: maskURI(t)}
		c, err := getClient(t)
		if err != nil {
			res.Error = err.Error()
			results = append(results, res)
			continue
		}
		cmd := bson.D{
			{Key: "createRole", Value: roleName},
			{Key: "privileges", Value: privileges},
			{Key: "roles", Value: inheritedRoles},
		}
		var raw bson.D
		if err := c.Database(dbName).RunCommand(ctx, cmd).Decode(&raw); err != nil {
			if strings.Contains(err.Error(), "already exists") {
				res.Skipped = true
			} else {
				res.Error = err.Error()
			}
		} else {
			res.Ok = true
		}
		results = append(results, res)
	}
	jsonOK(w, results)
}

// handleUpdateRole replaces inherited roles + privileges on a custom role.
func handleUpdateRole(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	uri := formURI(r)
	roleName := strings.TrimSpace(r.FormValue("roleName"))
	dbName := strings.TrimSpace(r.FormValue("db"))
	privilegesJSON := r.FormValue("privileges")
	inheritedJSON := r.FormValue("inheritedRoles")

	if roleName == "" || dbName == "" {
		jsonErr(w, "roleName and db required", 400)
		return
	}

	c, err := getClient(uri)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var privileges []interface{}
	if privilegesJSON != "" {
		if err := json.Unmarshal([]byte(privilegesJSON), &privileges); err != nil {
			jsonErr(w, "invalid privileges JSON: "+err.Error(), 400)
			return
		}
	}
	if privileges == nil {
		privileges = []interface{}{}
	}

	var inheritedRoles []interface{}
	if inheritedJSON != "" {
		if err := json.Unmarshal([]byte(inheritedJSON), &inheritedRoles); err != nil {
			jsonErr(w, "invalid inheritedRoles JSON: "+err.Error(), 400)
			return
		}
	}
	if inheritedRoles == nil {
		inheritedRoles = []interface{}{}
	}

	cmd := bson.D{
		{Key: "updateRole", Value: roleName},
		{Key: "privileges", Value: privileges},
		{Key: "roles", Value: inheritedRoles},
	}

	var result bson.M
	err = c.Database(dbName).RunCommand(ctx, cmd).Decode(&result)
	if err != nil {
		if isAuthErr(err) {
			shardID := extractShardID(uri)
			jsonErrWithShard(w, err.Error(), shardID, uri, 401)
		} else {
			jsonErr(w, err.Error(), 500)
		}
		return
	}
	jsonOK(w, map[string]string{"ok": "1", "message": "Role " + roleName + " updated"})
}
