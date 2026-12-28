# Changelog

All notable changes to MClusterAdmin will be documented in this file.

## v0.3.8 (2026-12-28)

### Added

- Light mode, with a switch in the header (dark stays the default)
- Optional *Console* style, chosen in the header: denser, without icons, with bundled fonts and a petrol and aqua palette in which amber and red are kept for warnings and problems; the classic style stays the default
- Export of the views to a single self-contained HTML file, optionally with oplog write statistics per collection; the data in it is compressed with zstd (level 1 by default)
- Memory page: resident memory by use, WiredTiger cache, tcmalloc free lists, and heap profiling on MongoDB 8.0+ (`heapProfilingSampleIntervalBytes`); for `mongot` the Java heap, garbage collection, page faults and the memory its vector indexes need
- Report mode: `mca --report` collects the data of all views and writes them to one self-contained HTML file, without starting the web UI; it asks for the credentials of shards that refuse the login, and says what is missing where they are not given
- Passwords are kept out of reports and exports: those of the connection, those in connection strings, and the values of fields named like one in queries, documents and log lines
- Cluster Topology page, in place of the Cluster Diagram: applications, routers, primaries and secondaries along the way the data takes, with live reads and writes, replication sources and lag
- Percona Search for MongoDB: `mongot` instances (version, health, heap, disk, queries, indexing lag) on a new Search page and in the Cluster Topology, and management of search and vector search indexes
- Slow Queries: copy the full profile entry as JSON
- The connection survives a reload of the page and lasts until Disconnect; Back and Forward of the browser move between the pages, with the instance, database and collection chosen there
- Standalone servers are recognized as such
- Unit tests

### Changed

- `main.go` split into separate files by function
- The UI is compiled into the binary and no longer loads Tailwind from a CDN; the `templates/` directory is not needed at run time
- The Cluster Diagram page is gone; Cluster Topology has its member details and actions
- The connections of the tool identify themselves to the server as `MClusterAdmin` (unless the connection string sets `appName`)
- API: user roles are returned as `{role, db}`; oplog sizes are fractional MB

### Fixed

- License: the `LICENSE` file of all previous versions (v0.3.1 to v0.3.7) had the text of the LGPL. That was a typo and never intended: the project is, and was always meant to be, licensed under the GPL version 3 only, as the README says. The headers of the source files no longer mention later versions
- Users & Roles: editing a user dropped the database of each role; saving after a failed load could remove all roles; roles without privileges could not be created
- Passwords were visible in the Raw JSON panels and in the browser console
- A connection string with an unescaped `?` in the password was misread, and a part of the password shown as the host
- Database, collection and user names with quotes or HTML in them broke pages or could run as script
- Explain: dates, ObjectIds and sort order were altered, and updates and deletes were rejected; plans from sharded clusters and MongoDB 8.0 are now summarized correctly
- Explain: most commands profiled on a shard failed with "unknown field" on MongoDB 8.3, and sorted finds on sharded collections failed
- Compound index and shard keys were shown in alphabetical order; hashed keys were not shown
- Chunk distribution failed before MongoDB 6.0.3
- Batch kill could match internal operations, and its preview could differ from what was killed
- Member editing failed on MongoDB 4.4; an invalid priority was silently saved as 0
- WiredTiger tickets, checkpoints and evictions were empty on MongoDB 8.0
- Oplog statistics showed 0 MB and no write rate for small oplogs
- Only one mongos was listed when several run on the same address
- TLS and authentication options of the connection string were not used for the other cluster members
- Failed connections were reported as a replica set
- Connecting again to a server that had gone down was reported as successful
- A slow page could overwrite the page opened after it
- Average object size was shown as 0 for some collections; the network compression table mixed up sent and received; the cluster diagram showed made-up mongos figures

## v0.3.7 (2026-07-22)

- Project renamed from `mongoadmin` to `mclusteradmin`; binary renamed to `mca`
- Upgraded MongoDB Go driver to v2.8.0
- Refreshed documentation screenshots
- Added Dockerfile
- README overhaul

## Earlier versions

See the [commit history](https://github.com/PrzemekMalkowski/mclusteradmin/commits/master) for changes prior to v0.3.7.
