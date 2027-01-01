# MongoDB verification and compatibility

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Verification](#verification) · [Compatibility scope](#compatibility-scope)

## Verification

`npm test` builds the project, checks exported types, and runs local tests. `npm run test:package` packs and installs a fresh copy offline, runs the single-database, multi-database and separate-process CLI modes, and verifies writes across a restart. Use `npm run test:package -- --network-shards` to include the ten-process network recovery scenario with the installed CLI. `npm run lint` checks formatting.

The larger suites run locally. Point the environment variables at a MongoDB 8.0 executable and a checkout of [MongoDB specifications](https://github.com/mongodb/specifications).

```sh
export MONGOD=/path/to/mongod
export BSON_CORPUS=/path/to/specifications/source/bson-corpus/tests
export RETRY_WRITES_SUITE=/path/to/specifications/source/retryable-writes/tests/unified
export CRUD_SUITE=/path/to/specifications/source/crud/tests/unified
export CHANGE_STREAM_SUITE=/path/to/specifications/source/change-streams/tests/unified
npm run test:corpus
npm run test:parity
npm run test:windows
npm run test:densify
npm run test:projection
npm run test:positional
npm run test:transforms
npm run test:math
npm run test:schema
npm run test:output
npm run test:timeseries
npm run test:columns
npm run test:capped
npm run test:arrays
npm run test:array-predicates
npm run test:array-updates
npm run test:array-modifiers
npm run test:numeric-updates
npm run test:empty-timestamps
npm run test:empty-timestamps -- --sharded
npm run test:bitwise
npm run test:strings
npm run test:dates
npm run test:casts
npm run test:groups
npm run test:aggregation-memory
npm run test:bson-depth
npm run test:validate
npm run test:backup
npm run test:pipeline-limits
npm run test:graph
npm run test:graph-plans
npm run test:lookup
npm run test:views
npm run test:foreign-views
npm run test:query-settings
npm run test:query-stats
npm run test:plan-cache
npm run test:sample
npm run test:auth
npm run test:users
npm run test:roles
npm run test:builtin-roles
npm run test:restrictions
npm run test:tls
npm run test:retry-writes
npm run test:retry-fixtures
npm run test:read-concern
npm run test:operations
npm run test:sessions
npm run test:union
npm run test:equality-joins
npm run test:indexes
npm run test:index-scans
npm run test:covered
npm run test:sort-merge
npm run test:distinct
npm run test:counts
npm run test:hashed
npm run test:wildcard
npm run test:find-options
npm run test:find-modify
npm run test:write-plans
npm run test:expression-bounds
npm run test:find-batches
npm run test:sort-ties
npm run test:sort-memory
npm run test:statistics
npm run test:compression
npm run test:gridfs
GRIDFS_SUITE=/path/to/specifications/source/gridfs/tests npm run test:gridfs-fixtures
npm run test:compression-stress
npm run test:range-stats
npm run test:db-hash
npm run test:catalog
npm run test:collection-placement
npm run test:shard-keys
npm run test:shard-analysis
npm run test:shard-distribution
npm run test:shard-databases
npm run test:rename
npm run test:geo
npm run test:text
npm run test:redact
npm run test:ttl
npm run test:clustered
npm run test:index-scans -- --clustered
npm run test:conversion
npm run test:recovery
npm run test:incremental
npm run test:crud
npm run test:changes
npm run test:transactions
npm run test:replica-set
npm run test:process-replicas
npm run test:peers
MONGOD=/path/to/mongod MONGOS=/path/to/mongos npm run test:sharded
npm run test:shard-network
npm run test:multi-router
MONGOD=/path/to/mongod MONGOS=/path/to/mongos npm run test:multi-router-parity
MONGOD=/path/to/mongod MONGOS=/path/to/mongos npm run test:shard-network-parity
npm run test:peer-parity
npm run test:peer-network
npm run test:elections
npm run test:raw-updates
npm run test:split-events
npm run test:stream-fixtures
npm run test:sharded-stream-fixtures
npm run test:browser
```

The parity runner launches its own temporary MongoDB on loopback. It compares one set of inputs across MongoDB, the embedded API, and the local server through the official driver. The CRUD runner checks operation results, errors, driver events, and final documents. Its summary separates skipped fixtures and differences reproduced with the same driver against a temporary reference server.

The covered query runner compares raw BSON results, field order, projection stages, and examined key and document counts with MongoDB 8.0.12. It checks ordinary finds, leading aggregation projections, multikey paths, partial indexes, missing fields, mixed numeric types, and pagination.

The hashed index runner checks signed 64-bit BSON keys, compound scans, equality and membership queries, index hints, validation errors, collation, and pagination against MongoDB 8.0.12.

The find and modify runner compares document images, result metadata, stored records, BSON command replies, error codes and read-only execution plans with MongoDB 8.0.12.

The find options runner compares BSON results, error codes, execution stages, and scan work for index bounds and record metadata. It also compares aggregation projections with MongoDB 8.0.12 and checks multikey pagination against independently ordered index entries.

The wildcard index runner compares creation rules, key counts, queries, counts, and explain plans across MongoDB 8.0.12, the embedded engine, and the official driver. It also checks indexed results against collection scans for nested arrays, positional paths, and projected subtrees.

The count runner compares the embedded API and the official driver with MongoDB 8.0.12 for legacy counts, `countDocuments()`, `$count`, pagination, validation errors, and index work. It also compares indexed counts with full scans of mixed BSON values and nested arrays.

The distinct runner checks BSON values, index selection, key and document counts, array path traversal, field validation, and reply size limits against MongoDB 8.0.12.

The sort ties runner compares exact document order with MongoDB 8.0.12 on Linux through both APIs. It covers heap boundaries, projected pages, indexed reads and writes, window partitions, array sorting and execution plans.

The sorted merge runner compares embedded and driver results with MongoDB 8.0.12. It checks BSON output, per-scan direction and counts, duplicates, the 200-scan boundary, and document reads for paginated queries.

The array modifier suite compares stored BSON bytes, write counts, and error codes with MongoDB 8.0.12 for `$push`, `$addToSet`, `$pull`, `$pullAll`, and `$pop`. It includes collated membership, nested arrays, typed numbers, and queries that match zero documents.

The array update suite checks nested filters, overlapping paths, collation, literal field names, and upserts against MongoDB 8.0.12. It compares results, error codes, and the stored documents after each operation.

The array predicate suite compares the embedded API and the local server with MongoDB 8.0.12 for `$all`, `$elemMatch`, literal arrays, regular expressions, validation errors, write targets, and compound index scans in both directions.

The index suite compares automatic and hinted reads, counts, write targets, key counts, multikey paths, ordering, and errors with MongoDB. The local scan suite checks indexed queries against full scans and computes positional key constraints directly from the test documents.

The group runner compares scalar and array group keys, index scans, ranked selections, fixed and automatic buckets, the 13 rounding series, BSON result types, collation, decimal arithmetic, and error codes. A second pass checks 100,000 seeded documents against independent sums, rankings, and sorted bucket boundaries.

The output runner compares stored BSON, collection creation and error codes for merge modes, variables, unique indexes, collations, cross-database writes and atomic replacement. It checks partial results at the 100,000-operation and 16 MiB boundaries, including a one-byte change in payload size. It also reopens a file containing a maximum-sized insert with a generated identifier. The change-stream suite also compares output events against a replica set.

The time-series runner compares creation, indexes, measurement reads, metadata updates, deletions, transactions, bucket counts and bounds, late arrivals, and aggregation output with MongoDB. Local tests exercise deterministic TTL deadlines and recovery from file and IndexedDB snapshots.

The capped collection runner compares byte and record limits, update growth, resizing, conversion, transaction rules, and rollover events with MongoDB. It checks tailable scans through the embedded API and the official driver, including empty polls, cursor position loss, and query plans. A seeded run checks documents, byte counts, and index counts after each of 1,600 mixed writes and cap changes.

The column runner reads buckets from MongoDB 8.0.12 through the embedded engine and local server, then asks MongoDB to unpack locally encoded buckets. It checks BSON types and values in both directions, compares the binary payloads byte for byte, and exercises projections, filters and malformed inputs.

The schema runner compares find and aggregation results, validator creation, accepted documents, and BSON error details across both APIs. It covers exact numeric boundaries, tuple items, dependencies, nested properties, logical rules, and the size and depth limits for validation reports.

The math runner checks rounding, powers, roots, logarithms, BSON types, and error codes against MongoDB 8.0.12. It counts exact matches separately from last-place differences in logarithms, exponentials, and powers. Set `MATH_DETAILS=1` to inspect examples. Set `MATH_STRICT=1` to require exact reference matches as well. The default allows one representable step for transcendental calculations and always requires the embedded and driver results to agree byte for byte.

The backup runner compares lock counts, BSON response types, admin database and option errors, operation visibility, timeouts and waiting writes against standalone and replica-set MongoDB 8.0.12.

The validation runner compares embedded and driver reports with MongoDB 8.0.12 across standalone and replica-set options, schema warnings, multikey changes, time-series buckets and checkpoint reads.

The BSON depth runner compares stored documents, command envelopes, query paths and aggregation output with MongoDB 8.0.12 at the default, minimum, maximum and a custom depth.

The pipeline limits runner checks the default and custom startup settings against MongoDB 8.0.12. It covers nested reads, views, time-series inputs, change streams, updates, output stages, representative queries for query settings, and query plans.

The sort memory runner compares blocking sorts, top-k pages, server parameters, error codes and execution plans. Use `npm run test:sort-memory-stress` separately to exercise 98, 100 and 102 MiB payloads against MongoDB and both local APIs.

The aggregation memory runner compares byte thresholds, results, and error codes against MongoDB 8.0.12. Use `npm run test:aggregation-memory-stress` separately to check the default 100 MiB limits on both APIs.

The transforms runner compares BSON field order, conditional expressions, nested array assignments, pipeline updates, upserts, error codes, and stored documents across both APIs. A separate embedded check verifies one million assignments across 5,000 nested records.

The expression bounds runner compares mixed BSON values, compound indexes, command variables, write previews and correlated lookup statistics with MongoDB. It also compares generated predicates against full scans and checks a bounded join over 50,000 inventory records.

The equality join runner compares results, strategies, index selection, pagination, and scan counts against MongoDB 8.0.12 through both APIs. Its local workload checks every match for 5,000 orders and 50,000 multikey inventory records.

The lookup runner compares BSON results and errors for array joins, nested pipelines, views, inline documents, unions, sampling, and unwinding. It also joins 20,000 orders against 20,000 inventory records and checks each matching row.

The views runner compares query results, explain plans, errors and cursor batches with MongoDB 8.0.12. A local workload checks covered reads, indexed counts and 50 pages through nested views over 100,000 documents.

The TLS runner generates a temporary CA and client certificates, then compares SCRAM and X.509 connections against MongoDB 8.0.12. It removes the test material after shutdown.

The role runner compares role definitions, inheritance, privilege changes, address rules, and collection access against MongoDB 8.0.12. The built-in role runner compares the catalog, effective privileges, allowed and denied driver commands, and delegated administration against both standalone and replica-set servers.

The address restriction runner compares IPv4 and IPv6 loopback connections, CIDR ranges, account updates, and rule validation against MongoDB 8.0.12. It requires both loopback interfaces.

The user-management runner compares live account changes, role grants, account lookups, user IDs, and command errors using the official driver against both servers.

The authentication runner compares anonymous, reader, editor, and administrator commands against a temporary MongoDB server with access control enabled. The retryable write fixtures also exercise authenticated connections and retryable handshake failures.

The retryable write runner compares raw command replies and stored documents with MongoDB 8.0.12. Its local stress run replays 4,000 statements across four databases, then reopens both storage formats. The fixture runner checks the upstream unified retryable write suite with in-process fault injection.

The read concern runner compares standalone and replica set responses with MongoDB 8.0.12. It covers logical clocks, historical reads, session consistency, cursor batches and validation errors. The local stress run checks 1,024 cross-database transactions with two listeners and 32 simultaneous readers.

The operations runner compares administrative commands, active and idle cursors, transaction details, command previews and cancellation with standalone and replica set instances of MongoDB 8.0.12. A local stress run uses two listeners, 48 driver reads and 512 embedded streams.

The session runner compares command validation, session listings, user filters, cursor ownership, cancellation, and timed cache publication with MongoDB 8.0.12. Local tests cover storage retries, expiry, reopening, and transaction identity.

The query settings runner compares standalone and replica set commands, representative query hashes, debug shapes, index selection, rejection and administrative listing against MongoDB 8.0.12. A local stress run checks simultaneous updates and reads across four databases.

The plan cache runner compares classic query hashes, index eligibility, trial scores, filter commands, catalog changes and replanning against MongoDB 8.0.12. A local stress run checks eviction by entry count and byte size, plus cursor snapshots across a cache clear.

The sampling runner checks membership, uniqueness, score order, stage counts, execution plans and error codes against MongoDB 8.0.12. A local workload measures tree reads across 100,000 records and checks the 5% cutoff and indexed counts.

The foreign views runner compares BSON results, error codes, execution plans and source index activity for `$lookup` and `$graphLookup` against MongoDB 8.0.12. Its local workload joins 1,000 orders to 100,000 records and traverses a 2,000-node cycle twice.

The union runner compares results, BSON types, error codes, index access, and nested explain plans with MongoDB 8.0.12. A local workload checks covered reads and pages across two 50,000-record collections.

The graph plan runner checks foreign index and collection scan counters, explain output, pagination, multikey paths, and restricted traversal against MongoDB 8.0.12. A local workload checks a wide traversal over 50,000 records, including repeated seeds and cycles.

The graph runner compares recursive joins and array sorting across cycles, overlapping paths, nested arrays, views, filters, and collations. It also walks a 20,000-document cycle in the embedded engine.

The casts runner checks BSON expression conversions, binary formats, UUIDs, exact millisecond values, fallback behavior, and server error codes. It compares generated doubles and per-document target expressions across both APIs.

The date runner checks BSON result types, calendar arithmetic, clock changes, parsing, formatting, and error codes. Its deterministic fixtures vary zones, units, and bin sizes per document.

The window runner compares results, BSON types, and error codes through the embedded API and the official Node.js driver. Large fixtures check full, growing, and sliding windows across the percentile buffer boundary.

The string runner compares BSON results and error codes for Unicode offsets, trimming, replacement, case conversion, regex queries and captures. It also checks dynamic patterns, projection fields, and the match buffer limit.

The bitwise runner checks signed integers, binary masks, sparse bit positions, indexed queries, update counts, and BSON result types. It also compares numeric predicates and size expressions.

The array runner compares BSON bytes and error codes across both APIs for array operations, sets, nested variables, field access, and object conversion. It includes mixed numeric types, collations, and generated arrays.

The positional runner compares find projections, updates, returned images, and stored documents across MongoDB 8.0.12, the embedded engine, and the official driver. It covers logical conditions, numbered paths, multiple arrays, collation, index hints, and error codes.

The projection runner compares BSON bytes for find and aggregation projections, including key order, nested arrays, computed fields, slices, and positional selections. It checks server error codes for conflicting projections.

The densify runner checks explicit ranges, partition and full bounds, all nine date units, BSON numeric promotion, collation, interpolation, and the generation limit. It also checks short previews over a billion-point range.

The large-event runner compares fragment packing, field order, image selection, resume tokens, and server counters with a MongoDB 8.0.12 replica set. Local checks cover one-byte size boundaries, history eviction, durable checkpoints, and driver batches.

The redaction runner checks recursive filtering, command variables, metadata, views, joins, writes, and change streams through both APIs against a MongoDB 8.0.12 replica set.

The text runner compares relevance scores, multilingual searches, phrases, exclusions, updates, and aggregation results through both APIs with MongoDB. It also checks 150 ranked pages against independent calculations on 20,000 articles.

The geospatial runner compares nearest-neighbor ordering, distances, regions, index definitions, and error codes across MongoDB, the embedded API, and the local server. It covers planar coordinates, GeoJSON shapes, time-series measurements, and correlated lookups. It also checks 200 filtered searches against independent full sorts on 20,000 planar points and 20,000 spherical points.

The find batch runner compares initial and subsequent batches, writes during a scan, snapshot reads, multi-index execution plans, cursor lifetimes, BSON size boundaries and error timing with a MongoDB 8.0.12 replica set. A separate memory check holds eleven cursors open across a write to a 50,000-record collection and verifies that the previous trees can be collected.

The rename runner checks collection identity, data, indexes, open cursors, watcher events and errors against a MongoDB 8.0.12 replica set. The recovery runner interrupts moves at six file commit boundaries.

The catalog runner compares database and collection filters, metadata, view definitions, cursor batches, `$listClusterCatalog` options, explain plans and command errors with MongoDB 8.0.12. It checks each server’s size totals against its own matching databases. The collection placement runner compares registration, ownership, UUID changes, unsharding, renaming, re-sharding and time-series bucket moves on two shards.

The statistics runner checks index usage, collection scans, scaled sizes, view and bucket counts, and option errors across MongoDB, the embedded API, and the local server.

The database checksum runner compares per-collection and combined checksums, UUIDs against the local catalog, and command errors with standalone and replica-set MongoDB. It verifies generated time-series buckets against their raw BSON.

The range statistics runner compares BSON sizes, bounded estimates, split keys, and error codes across MongoDB, the embedded API, and the local server. It covers compound and multikey indexes, repeated keys, time-series buckets, and command options.

The incremental runner compares published bytes for 80 updates across two databases with 4,096 starting documents. It counts manifests and checkpoints, verifies resumed events, and reopens both storage formats throughout the workload.

The local recovery runner stops disposable writers at six snapshot boundaries and nine incremental boundaries on Unix, injects sync failures, and races independent processes and database handles. It checks committed documents, indexes, resumed events and the next write after recovery for both single-database files and transactions spanning three databases.

The conversion suite compares duplicate groups, index metadata, write conflicts, dry runs, transaction rollback, expanded events, and large reports with a temporary MongoDB replica set.

The TTL runner checks index definitions, option changes, range validation, surviving documents, delete events, and preimages against a temporary MongoDB replica set.

The election runner compares step-down, promotion, freeze, and awaitable handshakes with MongoDB 8.0.12. A local run rotates the primary during 384 concurrent updates and checks all three members after each of 32 elections.

The optional Linux network runner uses `unshare`, `nsenter`, `ip` and OpenSSL. It needs unprivileged user and network namespaces. It starts three CLI members in isolated namespaces, with private bridges for drivers and replication. It exercises X.509 authentication, source address restrictions, replication link loss with the driver connection active, removal and rejoining of the isolated voter, cross-database transactions, failover and recovery. The regular peer tests also cover IPv6, DNS names, port reuse and delayed transfers.

The multi-router parity runner compares two active routers with two MongoDB 8.0.12 `mongos` processes. It checks concurrent increments, transaction visibility, chunk moves, resumed change events and final documents. It also runs the routing, stream, balancing and replica comparisons with shared coordination enabled. The recovery runner interrupts CLI routers on both sides of publication, changes the configuration primary during a write and verifies event replay after a fresh router joins. The stress runner uses three readers with primary, secondary and nearest preferences alongside a writer. It checks consistent snapshots across 12 transactions, six migrations and 24 replayed changes.

The network parity command runs the routing, stream, balancing, voter and configuration comparisons through TLS-connected data and configuration services. The network shard runner starts six data voters, three configuration voters and a router. It interrupts one primary per shard, kills the router and the configuration primary, verifies an independent election, then checks events, decisions and returning voters across two restarts. It also interrupts a configuration primary at three stages of a chunk move and checks placement and stream replay.

The sharded runner starts a MongoDB 8.0.12 router with single-member and three-member configurations for its configuration servers and data shards. It compares routing, chunk placement, hashed keys, index restrictions, transactions, query results, zone rules and automatic redistribution. The stream comparison checks event keys, expanded metadata, transaction order within each shard, resume tokens and document lookups after migration. The replicated run compares tagged reads, numeric and named write concerns, elections, cross-shard transactions and migration after failover. The configuration comparison covers two elections and continued reads and writes during a primary outage. Recovery checks kill the configuration primary at three points during a chunk move and stop the router on either side of a cross-shard transaction decision. The local stress run checks 192 increments through 36 primary changes and 12 chunk moves on every voter and after restart. The local recovery check interrupts manual and automatic migrations on both sides of catalog publication, including runs with a secondary offline on each shard.

The peer parity runner compares driver commands, elections, live configuration changes, replica tags, named write concerns, delayed secondary reads, arbiters, cluster defaults and forced recovery with MongoDB 8.0.12 using independent voters. The independent member runner checks authenticated elections, persistent votes, recovery across checkpoints, private databases, write concerns and change of primary during concurrent retryable writes. The process tests interrupt a cross-database transaction before and after majority acceptance, isolate a primary with disconnected and delayed peers, and kill five successive primaries after acknowledged writes. A delayed secondary test recovers an atomic cross-database transaction after the secondary and primary exit in sequence. Four crash tests interrupt the append and commit of each configuration during a voter addition and verify membership and acknowledged data after recovery. Three more interrupt a forced change after local installation, append and commit, then restart the survivor twice. Rollback tests interrupt a returning member after it accepts the elected branch, saves the offline archive and commits the replacement. They verify the recovered data, archive, private database and rollback ID.

The process replica runner repeats the replica set and election comparisons with separate Node.js processes. It checks concurrent writes during elections, mutual TLS, IPv6, and supervisor exits during metadata writes, publication, directory flush and acknowledgement for both deltas and checkpoints. Each recovery check opens the directory again and verifies both sides of a cross-database transaction, indexed reads and change stream resumption. The storage benchmark counts the bytes in the decision record, manifests, segments and complete snapshots across three members during 48 cross-database transactions on 1,024 seeded documents. It includes two full checkpoints in the incremental run.

The replica set runner compares discovery, member status, configuration, write concerns, secondary reads, and command errors against MongoDB 8.0.12 in standalone, one-member and three-member configurations. A local stress run checks 1,024 transactions across four databases with concurrent snapshot reads and 16 secondary catch-ups. The package check restarts persisted CLI data as a three-member set and reads it through a secondary.

The transaction runner compares transfers across three databases, bulk results, snapshot reads, aborts, change events, creation rules and error labels with a MongoDB replica set. It compares the final documents byte for byte in memory, in snapshot and incremental modes through both APIs, and after reopening all four files. It also resumes each saved stream.

The raw update runner compares BSON for standard and raw descriptions, historical images, replacement events, and error codes across the embedded engine, local server and a MongoDB replica set.

The change-stream comparison starts a temporary single-member replica set and compares events with the embedded API and driver. The two fixture commands exercise the MongoDB 8.0 change-stream cases for replica sets and sharded clusters. The sharded command opens a fresh router and two shard processes for each case. Both runners inject simulated failures in the test process, including connection closures and cursor errors. The public server accepts standard application commands.

The browser test uses installed Chrome. Run `bun scripts/runtime.mjs` and `deno run --allow-read --allow-write --allow-env --node-modules-dir=manual scripts/runtime.mjs` after building for file-backed runtime checks. For a local Workers check, install Miniflare 5 in a separate directory and set `WORKER_MODULES` to that directory before running `npm run test:worker`.

### Check sort memory across pages

Budget for both the retained page and the merge step. The sort fixtures
compare multi-pass output under collation and verify that returning early
releases temporary files.

```sh
npm run build
node --test test/sort-memory.test.mjs
```

## Compatibility scope

Current coverage includes standalone document operations, embedded transactions, local replica sets, local and networked data shards and configuration servers, parallel snapshot reads across active routers, automatic balancing and resumable sharded change streams, selected index plans and common aggregation pipelines. The executable tests show which query plans, privilege checks and write patterns each suite verifies.

## Handle errors

Import `MongoError` and `isMongoError` from
`mongodb-database` or
`mongodb-database/errors`. Use `isMongoError(error,
11000)` to narrow a caught value and its `code` in TypeScript. The guard
checks the error class and the exact code.
