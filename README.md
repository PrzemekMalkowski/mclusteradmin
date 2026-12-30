# 🍃 MClusterAdmin — admin panel for MongoDB

> A lightweight, single-binary web admin panel for MongoDB DBAs — replica sets and sharded clusters auto-discovery included.

[![License: GPL v3](https://img.shields.io/badge/License-GPL%20v3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)
[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go)](https://go.dev/)
[![MongoDB](https://img.shields.io/badge/MongoDB-4.2%2B-00ED64?logo=mongodb)](https://www.mongodb.com/)

MClusterAdmin is a zero-dependency, self-hosted MongoDB administration interface written in Go.  
Connect to any standalone instance, replica set, or sharded cluster with a single URI and get an instant overview of your cluster health, operations, data distribution, users, and more — all through a clean UI with dark and light modes.  
The tool is very lightweight in terms of resource requirements and size (binary around 16MB), so should be ideal as a **sidecar container** to your MongoDB cluster deployment.  
No need for any agents, or SSH access, MClusterAdmin connects directly to all MongoDB instances it is able to find through the router (mongos) or replica set member connection string.  
It is meant to fill the gap in DBA-oriented GUI tools, focused on replication, sharding and general quick cluster overview and simple administrative operations.   
MClusterAdmin is **not** intended for viewing or editing data collections, there are plenty of other tools available for that. It is also not a long term monitoring or alerting solution. For that, I strongly recommend [Percona Monitoring and Management (PMM)](https://docs.percona.com/percona-monitoring-and-management/3/) for the best monitoring experience.

> [!WARNING]
> **MClusterAdmin is currently in beta.** It is not recommended for production use.
> Expect breaking changes between versions. Always test in a safe environment before
> connecting to any live data. Use at your own risk.
---
## 📸 Screenshots

<table>
  <tr>
    <td><a href="docs/screenshots/rs_status.png"><img src="docs/screenshots/rs_status.png" alt="Replica Set Status" width="280"/></a></td>
    <td><a href="docs/screenshots/server_status.png"><img src="docs/screenshots/server_status.png" alt="Server Status" width="280"/></a></td>
    <td><a href="docs/screenshots/ops.png"><img src="docs/screenshots/ops.png" alt="Operations" width="280"/></a></td>
  </tr>
  <tr>
    <td align="center"><em>Replica Set Status</em></td>
    <td align="center"><em>Server Status</em></td>
    <td align="center"><em>Operations</em></td>
  </tr>
  <tr>
    <td><a href="docs/screenshots/db_stats.png"><img src="docs/screenshots/db_stats.png" alt="Database Stats" width="280"/></a></td>
    <td><a href="docs/screenshots/col_stats.png"><img src="docs/screenshots/col_stats.png" alt="Collection Stats" width="280"/></a></td>
    <td><a href="docs/screenshots/sharding_status.png"><img src="docs/screenshots/sharding_status.png" alt="Sharding Status" width="280"/></a></td>
  </tr>
  <tr>
    <td align="center"><em>Database Stats</em></td>
    <td align="center"><em>Collection Stats</em></td>
    <td align="center"><em>Sharding Status</em></td>
  </tr>
  <tr>
    <td><a href="docs/screenshots/slow_queries.png"><img src="docs/screenshots/slow_queries.png" alt="Slow Queries" width="280"/></a></td>
    <td><a href="docs/screenshots/log_view.png"><img src="docs/screenshots/log_view.png" alt="Log View" width="280"/></a></td>
    <td><a href="docs/screenshots/live_traffic.png"><img src="docs/screenshots/live_traffic.png" alt="Live Traffic" width="280"/></a></td>
  </tr>
  <tr>
    <td align="center"><em>Slow Queries</em></td>
    <td align="center"><em>Log View</em></td>
    <td align="center"><em>Live Traffic</em></td>
  </tr>
  <tr>
    <td><a href="docs/screenshots/users_roles.png"><img src="docs/screenshots/users_roles.png" alt="Users & Roles" width="280"/></a></td>
    <td><a href="docs/screenshots/query_explain.png"><img src="docs/screenshots/query_explain.png" alt="Query Explain" width="280"/></a></td>
  </tr>
  <tr>
    <td align="center"><em>Users &amp; Roles</em></td>
    <td align="center"><em>Query Explain</em></td>
  </tr>
</table>

---

## ✨ Features

### Overview
| Feature | Description |
|---------|-------------|
| **Cluster Topology** | The cluster drawn along the way the data takes: applications (by `appName` or driver), routers, primaries, and the secondaries with their sync sources, including chained ones. Lines show requests, replication with its lag, cluster metadata and search queries, and are as thick as the traffic measured on them. Click a node for its details; auto-refresh is optional |

### Replica Set
| Feature | Description |
|---------|-------------|
| **RS Status** | Member states, health, uptime, sync sources, election term; with Percona Operator for MongoDB also the Kubernetes node of each member, and a warning where members of one replica set share a node |
| **RS Configuration** | Visual config graph, priority bars, vote map, timing settings, write concern |

### Sharded Cluster
| Feature | Description |
|---------|-------------|
| **Topology Discovery** | Auto-detects mongos, shards, and config server from a single URI |
| **Sharding Status** | Shard list, balancer state, write concern, migration results (last 24 h) |
| **Balancer Control** | Start / stop the balancer, view last 5 balancer rounds and their outcome |
| **Chunk Distribution** | Per-collection chunk and data distribution across shards, with a balance score |
| **Database Stats** | Data size, storage, index size, object count, sharded vs. local collections — with per-shard breakdown |

### Operations & Diagnostics
| Feature | Description |
|---------|-------------|
| **Server Status** | Connections, network I/O, document metrics, lock queues, command counters (top 25) |
| **Host Info** | CPU, cores, RAM, OS, open-file limits, NUMA state |
| **Network Compression** | Per-compressor (snappy/zstd/zlib) bytes-in/out with utilisation bars |
| **WiredTiger Stats** | Full WiredTiger, tcmalloc, and memory section from `serverStatus` |
| **Memory** | Where a server's resident memory goes, from `serverStatus`: WiredTiger cache, other allocations, memory tcmalloc keeps free, and the rest, with warnings and optional auto-refresh. On MongoDB 8.0+ it can switch on tcmalloc heap profiling (`heapProfilingSampleIntervalBytes`) and shows which part of the server holds the sampled memory, with call stacks and the change over time. `mongot` instances are in the selector too: Java heap and garbage collection, memory outside the heap, page faults, and what the vector indexes need compared with what the heap leaves free. The process’s resident memory is shown when `mongot` reports it (1.80 does, 1.70 does not) |
| **Flow Control** | Enable/disable flow control and set target lag per mongod |
| **Live Traffic Monitor** | Real-time, multi-host charts for op counters (inserts/queries/updates/deletes/commands/getmores), connections, network throughput, resident memory, and lock queue depth — configurable polling interval (1–30 s) and rolling time window (5 min – 4 h); uses the lightweight `/api/server/metrics` endpoint so each poll fetches only the requested `serverStatus` sections (~2–4 KB instead of ~300–500 KB); data stays in browser memory only |
| **Current Ops** | Live operation list with runtime, plan summary, lock wait, app name — expand any row for full command and metadata |
| **Kill Operations** | Single-op kill or batch kill with filters (op type, namespace, app name, minimum runtime) |
| **Slow Query Profiler** | Per-mongod profiler control with the full v7 surface — level (0/1/2), `slowMs`, `sampleRate`, and a **server-side capture filter** built from structured inputs (namespace, command type, min docsExamined, planSummary, client IP, user name) so only matching ops are written to `system.profile`. Mongos is intentionally excluded from the instance selector since the profiler is per-mongod. Browse captured entries with a separate client-side filter, sortable columns, full raw profile entry expansion, and a **🔬 Explain** button per row that runs `explain` via mongos (avoiding the "improperly connected to a sharded cluster" auth error) and shows a **per-shard execution visualization** — stage chain, indexes used with their keyPattern, and the merger pipeline — alongside the raw JSON tree. Level 2 surfaces an explicit production warning since it captures every operation. Filter can be removed via a dedicated **Unset Filter** button (`db.setProfilingLevel(level, {filter: "unset"})`). |
| **Log Viewer** | View `global`, `rs`, or `startupWarnings` lines from the in-memory `getLog` cache (the most recent ≤1024 events — not the on-disk file), with severity/text filters, a "show last N" range selector, warning/error counts, and a click-to-expand interactive JSON tree (with Expand All / Collapse All) for structured (4.4+) log entries |

### Data & Indexes
| Feature | Description |
|---------|-------------|
| **Collection Stats** | Count, data size, storage size, index size, shard key — across all collections in a DB |
| **Index Management** | List indexes with usage counters, sizes, TTL, hidden/partial/sparse flags; drop indexes (shard-key index protection). Search and vector search indexes of the collection are listed too |
| **Search (mongot)** | [Percona Search for MongoDB](https://docs.percona.com/percona-search-for-mongodb/): each `mongot` with its version, health, Java heap, disk, CPU, `$search` / `$vectorSearch` counts and latency, and the nodes that use it; all search and vector search indexes with status per `mongot`, documents, size, indexing lag and queries, and for an index that stays `PENDING` the likely reason. Create, edit and drop search indexes |
| **Oplog Stats** | Oplog size, usage %, document count, average entry size, retention window with a `tFirst → tLast` coverage timeline, average write rate (MB/h) and projected retention at capacity, per-member applied optime and replication lag, plus an on-demand per-collection write-volume breakdown of the recent oplog |

### Sharing
| Feature | Description |
|---------|-------------|
| **HTML Export** | **⬇ Export** saves the selected views, for the selected instances and databases, as one self-contained HTML file that opens offline in any browser, with expandable JSON, logs and slow queries. Live Traffic is not included. Oplog write statistics per collection can be added; this is off by default because it scans the recent oplog of every replica set. The data in the file is compressed with zstd: level 1 by default, other levels or none can be picked in the dialog. Connection passwords are removed; host, database and user names are kept, and logs, slow queries and current operations can contain values from your data — review the file before sharing it |
| **Report Mode** | `mca --report` writes everything about a cluster to one HTML file without starting the web UI, see [Report mode](#report-mode) |
| **Styles** | Light and dark mode, and a choice of two styles in the header: *Classic*, the default, and *Console*, which is denser, has no icons and uses color the way a code editor does: by role and kind of value, with amber and red kept for warnings and problems. HTML exports keep the style they were made in |

### Security
| Feature | Description |
|---------|-------------|
| **Users & Roles** | View, create, and delete users; assign/revoke roles; create and update custom roles with a privilege builder. In sharded clusters, **🔄 sync** any user or role to other shards — the modal queries each shard's presence first and pre-selects only the missing targets; for user sync you supply a password (MongoDB never returns the source SCRAM hash), for role sync only `privileges` and `inheritedRoles` are copied |
| **Security Status** | Per-member authentication posture (whether access control is required) from `getCmdLineOpts` `security.authorization` — with keyFile / `clusterAuthMode` / TLS context — a prominent warning when any reachable node has no access control, plus authentication-mechanism usage counters (SCRAM-SHA-1/256, MONGODB-X509, etc.) from `serverStatus`. Works for standalone, replica set, and sharded clusters |
| **Per-Shard Auth** | Prompt for shard-specific credentials when a shard has different auth from the mongos |
| **Sign-in** | Optional: a token per person, and a connection to one cluster whose password never leaves the server. See [Kubernetes](#kubernetes) |
| **Password Masking** | Connection URIs are masked in the browser UI — passwords are never displayed |

---

## 🚀 Getting Started

### Prerequisites

- **Go 1.22+** (for building from source)
- A running **MongoDB 4.2+** instance (standalone, replica set, or sharded cluster)

### Build

```bash
git clone https://github.com/PrzemekMalkowski/mclusteradmin.git
cd mclusteradmin
go build -o mca .
```

### Run

```bash
# Plain HTTP on port 8787 (default)
./mca

# Custom port
./mca --tcp_port 9090

# HTTPS with an auto-generated self-signed certificate
./mca --tls

# HTTPS with your own certificate
./mca --tls --cert /path/to/cert.pem --key /path/to/key.pem

# Enable verbose server-side debug logging
./mca --debug

# Read-only mode — all write/mutating operations are disabled in the UI and blocked at the API level
./mca --view-only
```

Open your browser at `http://localhost:8787` (or `https://localhost:8787` if TLS is enabled).

### Kubernetes

The image `ghcr.io/przemekmalkowski/mclusteradmin` (amd64) runs as a pod next to the cluster, where it can reach every member by its internal name. Everyone who is to use it gets a token of their own, and nobody has to know the password of the cluster.

Run all commands below in the namespace of the MongoDB cluster: add `-n <namespace>` to each, or set it once with `kubectl config set-context --current --namespace=<namespace>`.

**1. Create the tokens**, in a Secret with one entry per person. The YAML in step 3 names only the Secret, so it can be kept in Git:

```bash
kubectl create secret generic mca-tokens \
  --from-literal=anna="$(openssl rand -hex 32)" \
  --from-literal=ben="$(openssl rand -hex 32)"

# To hand Anna hers
kubectl get secret mca-tokens -o jsonpath='{.data.anna}' | base64 -d
```

**2. Choose the MongoDB user** that MClusterAdmin connects with. Percona Operator for MongoDB has already created two that suit, on the routers and on every shard. Their passwords are in a Secret of the operator, so there is nothing to create:

| User | Key of its password | What to expect |
|------|---------------------|----------------|
| `clusterMonitor` | `MONGODB_CLUSTER_MONITOR_PASSWORD` | Cannot change anything in MongoDB. Every page works, but whether a search index is `READY` or `PENDING`, and why, is not known, and users are not listed |
| `databaseAdmin` | `MONGODB_DATABASE_ADMIN_PASSWORD` | Every page works. This user may write to all databases and even create a `root` user, so nothing but the view-only mode of MClusterAdmin keeps people from changes |

The YAML below uses `clusterMonitor`. For a user of your own, or a cluster without the operator, see [below](#with-a-user-of-your-own).

**3. Start MClusterAdmin.** First look up the host of your cluster and the name of that Secret, which need not match the name of the cluster:

```bash
kubectl get psmdb -o custom-columns='HOST:.status.host,SECRET:.spec.secrets.users'
```

Save this as `mclusteradmin.yaml`, and change the three lines marked with `# <-`. The file has two parts, separated by `---`: the Deployment runs MClusterAdmin, and the Service gives it a fixed address inside Kubernetes.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: mclusteradmin
spec:
  replicas: 1 # who is signed in is kept in memory
  selector: {matchLabels: {app: mclusteradmin}}
  template:
    metadata:
      labels: {app: mclusteradmin}
    spec:
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 65532}
      containers:
        - name: mca
          image: ghcr.io/przemekmalkowski/mclusteradmin:0.3.9
          args:
            - --connect=mongodb://clusterMonitor@my-cluster-name-mongos:27017/?authSource=admin # <- user, and HOST
            - --password-file=/etc/mca/db/password
            - --tokens=/etc/mca/tokens
          ports: [{containerPort: 8787}]
          readinessProbe: {tcpSocket: {port: 8787}}
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
          volumeMounts:
            - {name: db, mountPath: /etc/mca/db, readOnly: true}
            - {name: tokens, mountPath: /etc/mca/tokens, readOnly: true}
      volumes:
        - name: db
          secret:
            secretName: my-cluster-name-secrets # <- SECRET
            items: # only this password, as the Secret has those of all users
              - {key: MONGODB_CLUSTER_MONITOR_PASSWORD, path: password} # <- key of the user
        - {name: tokens, secret: {secretName: mca-tokens}}
---
apiVersion: v1
kind: Service
metadata:
  name: mclusteradmin
spec:
  selector: {app: mclusteradmin}
  ports: [{port: 8787}]
```

One command creates both:

```bash
kubectl apply -f mclusteradmin.yaml
kubectl rollout status deploy/mclusteradmin   # waits until it runs
```

If you prefer a file for each, split it at the `---` and apply them in any order. After a change to the file, run the same command again.

If the pod stays in `ContainerCreating`, `kubectl describe pod -l app=mclusteradmin` tells why at the end. With `secret "…" not found`, the name of a Secret in the file is wrong, or it is in another namespace.

**4. Open it.** Whoever has access to the namespace can use a port-forward, which needs no further setup. Leave it running and open `http://localhost:8787`:

```bash
kubectl port-forward svc/mclusteradmin 8787
```

**5. For people without `kubectl` (optional)**, add an Ingress on your internal network. It needs an Ingress controller in the cluster, and HTTPS, as the tokens would otherwise cross the network in clear text. Save this as `mclusteradmin-ingress.yaml`, and change `mca.example.internal` in both places to a name that leads to your Ingress controller:

```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: mclusteradmin
spec:
  tls:
    - {hosts: [mca.example.internal], secretName: mca-cert}
  rules:
    - host: mca.example.internal
      http:
        paths:
          - {path: /, pathType: Prefix, backend: {service: {name: mclusteradmin, port: {number: 8787}}}}
```

Then store the certificate for that name, and apply the file:

```bash
kubectl create secret tls mca-cert --cert=tls.crt --key=tls.key
kubectl apply -f mclusteradmin-ingress.yaml
```

The page asks for the token and connects by itself. A sign-in ends when the browser is closed, after 12 hours, or when MClusterAdmin restarts.

**Adding and removing people** needs no restart. Kubernetes passes the change on within a minute or two; who is removed is signed out then, and the others notice nothing. To replace a token, add the person again.

```bash
# Add Carla, then remove Ben
kubectl patch secret mca-tokens -p "{\"stringData\":{\"carla\":\"$(openssl rand -hex 32)\"}}"
kubectl patch secret mca-tokens --type=json -p '[{"op":"remove","path":"/data/ben"}]'
```

What to know about it:

- **The password stays on the server.** The browser gets a placeholder instead, and MClusterAdmin uses the password only for hosts that it found in the cluster itself. A changed password in the Secret is picked up without a restart as well.
- **Everyone sees the same.** All share one MongoDB user, so the log of MongoDB does not tell them apart; the log of MClusterAdmin (`kubectl logs deploy/mclusteradmin`) has who signed in, from where, and who called for a change. Queries with their values and log lines are visible to all of them.
- **View-only is on** in this mode, for everyone. For administrators, run a second one with other tokens, `--view-only=false`, and a user that may make changes, such as `databaseAdmin`.
- **Who may read Secrets** in the namespace can read all tokens and the password.

Without `--connect`, `--password-file` and `--tokens`, everyone pastes a connection string of their own, for any cluster, and MClusterAdmin has no login: then keep the Service internal and put no Ingress in front of it. With `--tokens` alone there is a sign-in first.

#### With Percona Operator for MongoDB

Tested with version 1.23.1 of [the operator](https://docs.percona.com/percona-operator-for-mongodb/index.html):

- **Host.** For a sharded cluster, use the Service of the routers, which is named after the cluster: `<cluster>-mongos:27017`. The shards, the config servers and all routers are found from there. Without sharding, use the Service of the replica set: `<cluster>-rs0:27017`. If MClusterAdmin runs in another namespace, add that of the cluster, as in `<cluster>-mongos.<namespace>:27017`, and copy the Secret with the password there, as a pod can only use those of its own namespace.
- **Passwords.** When you change the password of `clusterMonitor` or `databaseAdmin` in the Secret, the operator sets it on the routers and shards, and MClusterAdmin picks it up within a minute or two. Until then, new connections can fail.
- **Search.** The operator turns the metrics of `mongot` off. Without them, the Search and Memory pages show no heap, disk use or indexing lag, and most reasons why an index is `PENDING` are missing. To turn them on:

  ```yaml
  spec:
    search:
      configuration: |
        metrics:
          enabled: true
  ```

- **Shared nodes.** RS Status and Cluster Topology warn where several members of one replica set run on the same Kubernetes node, and tell whether the set could still elect a primary without that node. By default the operator does not schedule them like that; `affinity.antiAffinityTopologyKey: none` in the custom resource allows it.

#### With a user of your own

The [`madmin-ro`](#recommended-madmin-ro-user--read-only--monitoring-only) user sees the status of search indexes and still cannot change anything in MongoDB. It is also the one to use in a cluster without the operator. Store its password in a Secret:

```bash
kubectl create secret generic madmin-ro --from-literal=password="$(openssl rand -hex 24)"
```

In `mclusteradmin.yaml`, put `madmin-ro` into `--connect`, and use `secretName: madmin-ro` with `{key: password, path: password}`. Create the user with this password on a router and on the primary of every shard, and change the password there too when you change it. Where a shard does not have the user, MClusterAdmin asks everyone for another login for that shard.

The operator can create the user, but in a sharded cluster only on the routers, not on the shards:

```yaml
spec:
  users:
    - name: madmin-ro
      db: admin
      passwordSecretRef: {name: madmin-ro, key: password}
      roles:
        - {name: clusterMonitor, db: admin}
        - {name: readAnyDatabase, db: admin}
        - {name: read, db: local}
```

### Report mode

```bash
# Everything about the cluster into mclusteradmin-<host>-<time>.html
MONGODB_URI='mongodb://madmin-ro:secret@mongos1:27017/?authSource=admin' ./mca --report

# With the file name, and the writes of the last 10 minutes of the oplog
./mca --report --uri 'mongodb://localhost:27017/' --output report.html --oplog-minutes 10

# From a container, over standard output
docker run --rm -e MONGODB_URI mclusteradmin --report --output - > report.html
```

`--report` collects the data of all views for every instance, database and collection, writes one self-contained HTML file, and exits; no web UI is started, and nothing is changed on the cluster. The file opens offline in any browser and offers both styles, light and dark. The exit code is 0 once the file is written.

In sharded clusters the shards are asked directly, and they have users of their own. Where a shard or the config servers refuse the login, or the user may not read the replica set status there, the report asks for another one before it collects anything:

```
shard sh02: The login was refused.
  User name there (Enter to leave it out): admin
  Password:
  Signed in to shard sh02
```

`=` as the user name repeats the login that worked for the last shard. As in the web UI, these users have to be in the `admin` database of the shard. Nothing is asked when standard input or standard error is not a terminal, as in a cron job, or with `< /dev/null`; a container needs `docker run -it`, and the file in a mounted directory instead of on standard output.

A shard left out, a node that is down or a missing privilege does not stop the report. It is then marked *Incomplete*, the views without that data say what is missing and why, and the *Missing Parts* page lists all of it, down to single failed requests. The missing parts are also printed at the end.

- The `madmin-ro` user [below](#recommended-madmin-ro-user--read-only--monitoring-only) is enough for all views except Users & Roles.
- A connection string given in `--uri` is visible to other users of the host in the process list; one in `MONGODB_URI` is not.
- Host and user names, queries with their values, and log lines are in the file. Look through it before sharing it. It is created readable by its owner only.
- [Passwords are left out](#passwords-in-reports-and-exports).
- Live Traffic is not included, nor are the system databases `config` and `local`.

### Passwords in reports and exports

Passwords are taken out of the data before it goes into a report or an HTML export. These are replaced by `********`, or removed:

- the passwords of the connection and of the shards, wherever they occur, also URL-encoded or escaped; a report is checked for them once more before it is written, and not written if one is found
- the credentials in any connection string or URL (`scheme://user:password@host`), and TLS key passwords in connection options
- in queries, documents and log lines, the values of fields and command-line options that hold a password by their name: those with `password`, `passwd`, `pwd`, `passphrase`, `secret`, `credential`, `api_key`, `private_key`, `access_token` and the like in it

What cannot be recognized is a password of your application in a field with another name, such as `{code: "hunter2"}`. A connection password that may be an ordinary word, such as `admin` (under 8 characters, or under 12 with only letters or no letters), is removed only where something marks it as a password, since the same text may be a database or user name; a report says so when that text occurs in it.

### Command-line flags

| Flag | Default | Description |
|------|---------|-------------|
| `--tcp_port` | `8787` | TCP port to listen on |
| `--tls` | `false` | Enable HTTPS |
| `--cert` | `mca.crt` | Path to TLS certificate file |
| `--key` | `mca.key` | Path to TLS private key file |
| `--debug` | `false` | Enable server-side debug logging |
| `--view-only` | `false` | Disable all write/mutating operations — destructive UI controls are hidden and the API returns `403` for any write attempt |
| `--connect` | — | Make the web UI for one cluster, which it connects to by itself: the connection string, without a password. Needs `--tokens`, and turns on `--view-only` unless `--view-only=false` is given. See [Kubernetes](#kubernetes) |
| `--password-file` | — | With `--connect`: file with the password of the user |
| `--tokens` | — | Ask for a token before showing anything: directory with one file per person, named after them, with a token of at least 20 characters in it |
| `--report` | `false` | Write everything about a cluster to an HTML file instead of starting the web UI |
| `--uri` | `$MONGODB_URI` | With `--report`: connection string of the cluster |
| `--output` | `mclusteradmin-<host>-<time>.html` | With `--report`: file to write, `-` for standard output |
| `--oplog-minutes` | `0` | With `--report`: also analyze the writes of the last minutes in the oplog of every replica set, which reads that part of it |
| `--zstd-level` | `1` | With `--report`: compression level of the data, 1–22 |
| `--version` | — | Print version and exit |

---

## 🔌 Connecting

Paste a standard MongoDB connection URI into the input field and click **Connect**:

```
mongodb://username:password@host:27017
mongodb://username:password@host:27017/?replicaSet=myRS
mongodb://username:password@mongos1:27017,mongos2:27017/
mongodb+srv://username:password@cluster.example.mongodb.net/
```

- Credentials are masked in the UI after connecting.
- For **sharded clusters**, connect to a **mongos** router — MClusterAdmin will automatically discover all shards and the config server.
- For **replica sets**, connect to any member; MClusterAdmin will build the full topology.
- If individual shards require different credentials from the mongos, MClusterAdmin will prompt you per shard.
- The connection lasts until you click **Disconnect**, close the tab, or MClusterAdmin is restarted. Reloading the page keeps it, along with the page, instance, database and collection you were on. The Back and Forward buttons of the browser move between the pages you opened. Each tab has a connection of its own.

---

## 🔑 Required MongoDB Privileges

MClusterAdmin authenticates as a regular MongoDB user — there is no separate user database inside the tool. Every dashboard runs admin commands on your behalf, so the connected user must hold the privileges those commands require. The tables below break the privilege requirements down per dashboard so you can grant the minimum set that fits your use case.

> [!NOTE]
> In a **sharded cluster**, create the user on a `mongos` against the `admin` database — MongoDB writes it to the config servers and it is then valid cluster-wide. Create users only on each shard's primary when you need shard-local accounts (the per-shard authentication prompt in MClusterAdmin uses these).

### Per-dashboard privilege map

| Dashboard / Feature | Built-in role(s) needed | Underlying commands / actions |
|---------------------|-------------------------|------------------------------|
| Topology Discovery, RS Status, Cluster Topology | `clusterMonitor` | `listShards`, `getCmdLineOpts`, `replSetGetStatus`, `replSetGetConfig`, find on `config.mongos`, `$currentOp`, `serverStatus` |
| RS Configuration — **view** | `clusterMonitor` | `replSetGetConfig`, `getDefaultRWConcern` |
| RS Configuration — **apply changes** | `clusterManager` | `replSetReconfig`, `setDefaultRWConcern` |
| Sharding Status, Chunk Distribution, Database Stats | `clusterMonitor` | `balancerStatus`, `listDatabases`, find / aggregate on `config.collections`, `config.chunks`, `config.databases`, `config.changelog` |
| Balancer Control | `clusterManager` | `balancerStart`, `balancerStop` |
| Collection Stats, Index Management — **list** | `readAnyDatabase` *(or `dbAdminAnyDatabase`)* | `dbStats`, `collStats`, `listCollections`, `listIndexes`, `$indexStats` |
| Index Management — **drop index** | `dbAdminAnyDatabase` | `dropIndex` |
| Search — **view** | `clusterMonitor` + `readAnyDatabase` | `getParameter`, find on `__mdb_internal_search`, `$listSearchIndexes` |
| Search — **create / edit / drop index** | `dbAdminAnyDatabase` | `createSearchIndexes`, `updateSearchIndex`, `dropSearchIndex` |
| Server Status, Host Info, Network Compression, WiredTiger, Memory, Top Commands, Live Traffic Monitor | `clusterMonitor` | `serverStatus`, `hostInfo`, `top`, `getParameter` |
| Flow Control — **set** | `hostManager` | `setParameter` (`enableFlowControl`, `flowControlTargetLagSeconds`) |
| Memory — **heap profiling on/off** (MongoDB 8.0+) | `hostManager` | `setParameter` (`heapProfilingSampleIntervalBytes`) |
| Current Ops | `clusterMonitor` | `$currentOp` with `inprog` action |
| Kill Operations | `hostManager` | `killop` |
| Slow Queries — **browse `system.profile`** | `clusterMonitor` | find on `<db>.system.profile` |
| Slow Queries — **change profiling level / sampleRate / capture filter** | `dbAdminAnyDatabase` | `profile` command (`enableProfiler`) with `slowms`, `sampleRate`, and `filter` options |
| Slow Queries — **EXPLAIN on user collection** | `readAnyDatabase` | privileges of the underlying op (`find`, `aggregate`, `count`, …); explain is routed through mongos so cluster-wide reads work; explaining `update` / `delete` additionally requires write privileges on the target collection |
| Log Viewer | `clusterMonitor` | `getLog` |
| Oplog Stats | `clusterMonitor` + `read` on `local` | `replSetGetStatus`, `serverStatus`, `collStats` and find on `local.oplog.rs` |
| Users & Roles — **view / manage** | `userAdminAnyDatabase` | `usersInfo`, `rolesInfo`, `createUser`, `dropUser`, `updateUser`, `createRole`, `updateRole`, `dropRole` |
| Users & Roles — **cross-shard sync** | `userAdminAnyDatabase` on each target shard | `usersInfo` / `rolesInfo` (read source), `createUser` / `createRole` (write target). Per-shard credentials apply: when individual shards use different credentials from mongos, MClusterAdmin's per-shard auth prompt collects them |

### Recommended `madmin` user — full functionality

The set below covers **every** MClusterAdmin dashboard except explain of `update` / `delete` ops on user collections (which would also require write privileges — see the note below). It deliberately avoids `root` and `clusterAdmin` so the user cannot drop databases.

Run this on a `mongos` (for sharded) or any RS member's primary (for replica sets):

```js
use admin
db.createUser({
  user: "madmin",
  pwd:  passwordPrompt(),   // or a literal string
  roles: [
    { role: "clusterMonitor",       db: "admin" },  // monitoring, RS / sharding status, getLog, find on system.profile and config.*
    { role: "clusterManager",       db: "admin" },  // balancer, default RWC, replSetReconfig
    { role: "hostManager",          db: "admin" },  // killOp, setParameter (flow control, heap profiling)
    { role: "dbAdminAnyDatabase",   db: "admin" },  // drop index, profile command, dbStats / collStats on any DB
    { role: "readAnyDatabase",      db: "admin" },  // explain on user collections, find on any DB
    { role: "userAdminAnyDatabase", db: "admin" },  // user / role management
    { role: "read",                 db: "local" }   // oplog.rs (Oplog Stats dashboard)
  ]
})
```

Then connect with:

```
mongodb://madmin:<password>@<host>:27017/?authSource=admin
```

> [!TIP]
> If you also want to **EXPLAIN** `update` and `delete` operations from the profiler (a niche case — explain on writes still requires the underlying write privileges even though no rows are touched), add `{ role: "readWriteAnyDatabase", db: "admin" }` to the role list. Otherwise the Explain button on `update` / `remove` profile rows will return an authorization error, while everything else keeps working.

### Recommended `madmin-ro` user — read-only / monitoring only

For operators who should only **view** the cluster, pair this user with the `--view-only` flag so destructive UI controls are also hidden:

```js
use admin
db.createUser({
  user: "madmin-ro",
  pwd:  passwordPrompt(),
  roles: [
    { role: "clusterMonitor",  db: "admin" },
    { role: "readAnyDatabase", db: "admin" },
    { role: "read",            db: "local" }
  ]
})
```

This account can use every monitoring-only dashboard (RS Status, Cluster Topology, Sharding Status, Server Status, Host Info, Live Traffic, Current Ops, Slow Queries with EXPLAIN, Log Viewer, Oplog Stats, Database / Collection Stats, Index list). All write-back features (balancer toggle, RS reconfig, flow control, kill op, drop index, set profile level, user / role management) will be refused both by MClusterAdmin (when launched with `--view-only`) and by MongoDB itself (insufficient privileges).

### Quick alternative — `root`

If you don't mind giving the tool full superuser rights (typical for a DBA's own session), `root` covers everything in one role:

```js
db.createUser({ user: "madmin", pwd: passwordPrompt(), roles: [ { role: "root", db: "admin" } ] })
```

This is the simplest option but the least defensible from a least-privilege standpoint.

---

## 🗂 Project Structure

```
mclusteradmin/
├── main.go         # Flags, routes, embedded UI
├── mongoconn.go    # Client pool, command helpers
├── uri.go          # Connection strings, per-shard credentials
├── topology.go     # Cluster discovery
├── replset.go      # Replica set status and configuration
├── flow.go         # Traffic per node and connected applications, for Cluster Topology
├── sharding.go     # Balancer, chunk distribution
├── server.go       # Server status, host info, WiredTiger, logs
├── memory.go       # Memory summary, heap profiling
├── heapstacks.go   # Sorts heap profile call stacks into sub-systems
├── database.go     # Database, collection and index statistics
├── oplog.go        # Oplog statistics and analysis
├── search.go       # Percona Search: mongot instances, search indexes
├── ops.go          # Current operations, killOp
├── profiler.go     # Profiler, explain
├── users.go        # Users and roles
├── security.go     # Security status
├── export.go       # Compression for HTML exports
├── report.go       # --report: collects the answers of the API into one HTML file
├── prompt.go       # --report: asks for the credentials of a shard
├── redact.go       # Keeps passwords out of reports and exports
├── signin.go       # --tokens: sign-in, and refusing requests from other websites
├── cluster.go      # --connect: one cluster, with its password kept on the server
├── session.go      # Encrypts the connection a browser tab keeps for reloads
├── tls.go          # Self-signed certificate
├── bsonutil.go     # BSON to JSON conversion
├── httputil.go     # JSON responses, view-only guard
├── templates/
│   ├── index.html  # Single-page frontend (vanilla JS)
│   ├── app.css     # Generated Tailwind CSS classes
│   ├── console.css # The optional Console style
│   ├── fonts/      # IBM Plex, used by the Console style (SIL Open Font License)
│   └── fzstd.js    # zstd decoder for HTML exports (MIT, by Arjun Barrett)
└── scripts/
    └── build-css.sh  # Regenerates app.css
```

The entire application, UI included, ships as a single self-contained binary.  
No database, no configuration file, and no external services are required to run.

---

## 🛠 API Reference

All endpoints accept `POST` requests with `application/x-www-form-urlencoded` bodies and return `application/json`.

### Core

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/ping` | `uri` | Test connectivity, returns latency in ms |
| `POST /api/session/seal`, `/api/session/open` | JSON body; the `sealed` text | Encrypt and decrypt what the page needs to reconnect after a reload; the key is made at start and never leaves the process |
| `POST /api/login`, `/api/logout` | `token`; — | With `--tokens`: sign in and out. Without a session, all others answer 401 |
| `GET /api/me` | — | Who is signed in, and with `--connect` the connection string to use, with a placeholder for the password |
| `POST /api/topology` | `uri` | Discover cluster topology (sharded / replica set / standalone) |

### Replica Set

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/rs/status/all` | `uri`, `rs_uri[]` | `replSetGetStatus` — fan-out across all RS URIs |
| `POST /api/rs/config` | `uri` | `replSetGetConfig` |
| `POST /api/rs/members` | `uri`, `rs_uri[]` | List individual mongod members with direct-connection URIs |
| `POST /api/rs/member/patch` | `uri`, `member_id`, `priority`, `hidden`, `votes`, `secondaryDelaySecs` | Reconfigure a single RS member |
| `POST /api/rs/flow-control` | `uri`, `enable`, `targetLagSecs` | Enable/disable flow control or adjust target lag |

### Sharding

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/sh/status` | `uri` | Sharding status — balancer, shards, databases, migration history |
| `POST /api/sh/balancer` | `uri`, `enable` | Start (`true`) or stop (`false`) the balancer |
| `POST /api/sh/write-concern` | `uri`, `w`, `j`, `wtimeout` | Set default write concern |

### Server

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/server/status` | `uri` | `db.serverStatus()` — full output |
| `POST /api/server/metrics` | `uri`, `sections` | Lightweight partial `serverStatus` — pass a comma-separated list of top-level sections (e.g. `opcounters,connections,network`) and the server suppresses all other expensive sections; used by the Live Traffic Monitor poller |
| `POST /api/server/hostinfo` | `uri` | `hostInfo` + memory from `serverStatus` |
| `POST /api/server/top-commands` | `uri` | Top 25 commands by call count |
| `POST /api/server/getparam` | `uri`, `param` | `getParameter` for a named parameter |
| `POST /api/server/memory` | `uri` | Memory sections of `serverStatus`, host memory, heap sampling state and, while sampling is on, the heap profile with classified call stacks (read with `getLog`) |
| `POST /api/server/heap-profiling` | `uri`, `interval` | Set `heapProfilingSampleIntervalBytes` (MongoDB 8.0+): `0` is off, otherwise at least 10000. Not kept across restarts |

### Search (mongot)

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/search/status` | `node[]`, `ports` | `mongotHost` of each node, and version, health and metrics, memory included, of every `mongot` found that way. `ports`: optional JSON, `{"host:27028": {"health": 8080, "metrics": 9946}}` |
| `POST /api/search/indexes` | `uri`, `db`, `collection` | All search indexes, or those of one collection, with definition and status per `mongot` |
| `POST /api/search/create-index` | `uri`, `db`, `collection`, `name`, `type`, `definition` | `type` is `search` or `vectorSearch`, `definition` is JSON |
| `POST /api/search/update-index` | `uri`, `db`, `collection`, `name`, `definition` | Replace the definition of an index |
| `POST /api/search/drop-index` | `uri`, `db`, `collection`, `name` | Drop a search index |

MClusterAdmin learns the address of each `mongot` from `mongotHost` of the `mongod` and `mongos` processes. For health and metrics it connects to `mongot` directly, over HTTP: ports 8080 and 9946 as in Percona's documentation, or the two ports after the gRPC port, as set up by [mlaunch-go](https://github.com/PrzemekMalkowski/mlaunch-go). Other ports can be entered on the page. In `mongot.yml`, `healthCheck.address` and `metrics.address` have to be reachable from MClusterAdmin; with `localhost` they are not, unless both run on one host. In Kubernetes, see [above](#kubernetes) for how to turn the metrics on. Everything else works without them, except for most reasons why an index is `PENDING`.

`mongot` gives no reason for `PENDING`. MClusterAdmin concludes it from the metrics (a build paused because of the disk, no server to sync from, a queue of builds, failed attempts) and from the heartbeats of the `mongot` processes. The percentages of disk use at which `mongot` pauses are its defaults; other values in `mongot.yml` are not visible from outside.

The version comes from the explain output of a search that a `mongod` runs on `local.startup_log`; `mongot` logs it as a search without an index, once per start.

### Export

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/export/compress` | `level` (query string, 1–22) | Returns the request body compressed with zstd; used by the HTML export. The encoder has four speeds, so levels are rounded to about 1, 3, 7 and 11 |

To get the raw JSON out of a compressed export or a report:

```bash
grep -m1 '^<script id="data"' export.html | sed 's/^[^>]*>//;s/<.*//' | base64 -d | zstd -d > export.json
```

### Databases & Collections

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/db/stats` | `uri` | Database list with sizes, collection counts, per-shard distribution |
| `POST /api/db/coll-stats` | `uri`, `db` | Collection stats for every collection in a database |
| `POST /api/db/sharded-collections` | `uri`, `db` | List sharded collections in a database |
| `POST /api/db/chunk-distribution` | `uri`, `ns` | Chunk and data distribution for a sharded namespace |
| `POST /api/db/indexes` | `uri`, `db`, `collection` | List indexes with usage stats and sizes |
| `POST /api/db/drop-index` | `uri`, `db`, `collection`, `name` | Drop a named index |
| `POST /api/db/oplog-stats` | `uri`, `rs_uri[]` | Oplog size, usage, document count, average entry size, retention window with first/last timestamps, average write rate, projected retention at capacity, and per-member applied optime + lag |
| `POST /api/db/oplog-analyze` | `uri`, `minutes`, `limit` | Per-collection write-volume breakdown of the recent oplog (last `minutes`, default 10) — total MB, operation count, and average op size, sorted by volume; requires `$bsonSize` (MongoDB 4.4+) |

### Operations

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/current-op` | `uri` | `$currentOp` — all users, idle connections, idle cursors |
| `POST /api/kill-op` | `uri`, `opid` | Kill a single operation |
| `POST /api/kill-op` | `uri`, `batch=true`, `op`, `ns`, `app`, `min_secs`, `dry_run` | Batch kill with filters. With `dry_run=true` returns the matching operations without killing them |

### Profiler & Logs

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/db/profiler-level` | `uri`, `db` | Get current profiling level — returns `was`, `slowms`, `sampleRate`, and any server-side `filter` document |
| `POST /api/db/profiler-level-set` | `uri`, `db`, `level`, `slowMs`, `sampleRate`, `filter` | Set profiling level and threshold. `sampleRate` is a float in `[0.0, 1.0]` and is sent only when supplied. `filter` is either a JSON match document (applied at capture time, level 1 only) or the literal string `"unset"` to remove an existing filter — matches `db.setProfilingLevel(level, {filter: "unset"})` in the v7 docs |
| `POST /api/db/profiler-entries` | `uri`, `db`, `ns`, `cmdType`, `planSummary`, `user`, `minMs`, `minDocsExamined`, `minCpuMs`, `limit` | Browse `system.profile`. `cmdType` (`find` / `aggregate` / `count` / `distinct` / `findAndModify` / `update` / `delete` / `insert` / `getMore`) matches both legacy `op` values and modern `command.<name>` shapes |
| `POST /api/db/explain` | `uri`, `db`, `command` (JSON), `op`, `ns`, `verbosity` | Run `explain` on a profiled command — strips driver metadata (`lsid`, `$clusterTime`, `$db`, etc.), reorders the inner command so the explainable op (`find` / `aggregate` / `count` / `distinct` / `findAndModify` / `update` / `delete` / `mapReduce`) is the first key, and returns the raw `explain` output. `verbosity` accepts `queryPlanner`, `executionStats` (default), or `allPlansExecution` |
| `POST /api/db/log` | `uri`, `kind` | `getLog` (global / rs / startupWarnings) |
| `POST /api/db/security-status` | `uri`, `node_id[]`, `node_role[]`, `node_uri[]` | Per-member authentication posture from `getCmdLineOpts` + authentication-mechanism usage counters from `serverStatus`; falls back to inspecting `uri` for standalone  |
| `POST /api/db/wiredtiger` | `uri` | WiredTiger, tcmalloc, and memory sections |

### Users & Roles

| Endpoint | Key Parameters | Description |
|----------|---------------|-------------|
| `POST /api/user/users` | `uri`, `db` | List users in a database, with roles as `{role, db}` |
| `POST /api/user/create-user` | `uri`, `db`, `username`, `password`, `roles` | Create a user |
| `POST /api/user/delete-user` | `uri`, `db`, `username` | Drop a user |
| `POST /api/user/set-user-roles` | `uri`, `db`, `username`, `roles` | Replace a user's roles |
| `POST /api/user/update-user-roles` | `uri`, `db`, `username`, `roles` | Grant additional roles |
| `POST /api/user/roles` | `uri`, `db`, `showBuiltinRoles` | List roles in a database |
| `POST /api/user/role-detail` | `uri`, `db`, `roleName` | Full privileges for one role |
| `POST /api/user/create-role` | `uri`, `db`, `roleName`, `privileges`, `inheritedRoles` | Create a custom role |
| `POST /api/user/update-role` | `uri`, `db`, `roleName`, `privileges`, `inheritedRoles` | Update a custom role |
| `POST /api/user/delete-role` | `uri`, `db`, `roleName` | Drop a custom role |
| `POST /api/user/check-presence` | `uri`, `kind` (`user`\|`role`), `name`, `db`, `targetUri[]` | Check whether a user or role exists on each of the given target shard URIs. Returns one entry per target with `{shardId, uri, exists, error}` — tolerant of per-target failures so unreachable shards report their error rather than failing the whole call |
| `POST /api/user/sync-user` | `uri`, `db`, `username`, `password`, `targetUri[]` | Copy a user from the source URI to each target shard. The handler reads the role list from the source via `usersInfo` and creates the user on every target with the supplied plaintext password (MongoDB never exposes SCRAM hashes). Per-target `{ok, skipped, error}` — `skipped` indicates "user already exists, left alone" |
| `POST /api/user/sync-role` | `uri`, `db`, `roleName`, `targetUri[]` | Copy a custom role to each target shard. Fetches `privileges` and `inheritedRoles` from the source via `rolesInfo` with `showPrivileges:true` and creates the role on every target. Built-in roles cannot be synced. Per-target `{ok, skipped, error}` |

---

## 🔒 Security Considerations

MClusterAdmin is designed as an **internal / ops tool**. Before exposing it:

- **Do not expose MClusterAdmin on a public interface** without authentication in front of it (e.g. reverse proxy with HTTP Basic Auth, VPN, or SSH tunnel). `--tokens` is meant for an internal network.
- Enable TLS (`--tls`) whenever the tool is accessed over an untrusted network.
- By default MClusterAdmin has no login of its own and relies on the access control of MongoDB, via the connection string. With `--tokens` everyone signs in with a token of their own first, and with `--connect` they do not need a connection string: see [Kubernetes](#kubernetes), though both work anywhere. Use HTTPS with them.
- Requests that a browser sends on behalf of another website are refused. A reverse proxy has to keep the `Host` header for that (in nginx, `proxy_set_header Host $http_host;`).
- Use `--view-only` when granting access to operators or teams who need visibility into the cluster but must not be able to alter it. In this mode all destructive UI controls are hidden and every mutating API endpoint returns `403 Forbidden` regardless of the MongoDB user's own privileges.
- All destructive operations (kill op, drop index, delete user/role, stop balancer) require explicit user action in the UI.
- To survive a reload of the page, the connection is kept in the session storage of the browser tab, encrypted with a key that only the running MClusterAdmin process has. **Disconnect** removes it for good; closing the tab does too, unless the browser reopens the closed tab. The browser history holds host, database and collection names, but no credentials.

---

## 🤝 Contributing

Pull requests and issues are welcome!  
Please open an issue first to discuss significant changes.

```bash
# Run locally during development
go run . --debug --tcp_port 8787

# Tests
go test .

# After using a new Tailwind class in templates/index.html
# (needs the standalone Tailwind CSS v3 binary, see the script)
scripts/build-css.sh
```

---

## 📜 License

MClusterAdmin is free software: you can redistribute it and/or modify it under the terms of the  
**GNU General Public License version 3** only, as published by the Free Software Foundation; see [LICENSE](LICENSE).

This program is distributed in the hope that it will be useful, but **WITHOUT ANY WARRANTY**;  
without even the implied warranty of **MERCHANTABILITY** or **FITNESS FOR A PARTICULAR PURPOSE**.  
See the [GNU General Public License](https://www.gnu.org/licenses/gpl-3.0) for more details.
