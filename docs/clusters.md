# Local sharding and replication

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Local sharded clusters](#local-sharded-clusters) · [Local replica sets](#local-replica-sets) · [Independent voting members](#independent-voting-members) · [Retryable driver writes](#retryable-driver-writes)

## Local sharded clusters

Use a dedicated directory for a loopback router and independent shard processes. Each process maintains its own data file and indexes. The router accepts the official Node.js driver, including retryable writes, sessions and transactions.

```sh
npx mongodb-database --port 0 --database shop --shard-directory ./shop-cluster --shards 2
```

The CLI prints the router URI. Reopen the same directory to restore the saved member names and chunk boundaries. The JavaScript API also exposes each shard's process ID, storage directory, collection statistics and lifecycle controls.

```js
import { MongoClient } from "mongodb"
import { startShardedCluster } from "mongodb-database/server"

const cluster = await startShardedCluster({
  directory: "./inventory-cluster",
  shards: ["east", "west"],
})
const client = new MongoClient(cluster.uri)
try {
  const admin = client.db("admin")
  const items = client.db("shop").collection("items")
  await admin.command({ enableSharding: "shop", primaryShard: "east" })
  await admin.command({ shardCollection: "shop.items", key: { warehouse: 1 } })
  await items.insertMany([{ warehouse: 2 }, { warehouse: 7 }])
  await admin.command({ split: "shop.items", middle: { warehouse: 5 } })
  await admin.command({ moveChunk: "shop.items", find: { warehouse: 7 }, to: "west" })
  console.log(await Promise.all(cluster.shards.map(shard => shard.stats())))
  console.log(await items.find({ warehouse: 7 }).explain("executionStats"))
} finally {
  await client.close()
  await cluster.close()
}
```

Run the example in a fresh directory. The split places warehouse 5 and higher in the upper range. Moving that range transfers the second document to west. Inspect placement through `config.databases`, `config.collections`, `config.chunks` and `config.shards`. Use `listShards` to see the available destinations and `mergeChunks` to combine adjacent ranges.

Extend a key with `refineCollectionShardKey` after creating a supporting index. Refinement keeps the collection UUID and chunk owners and extends the existing range and zone boundaries.

```ts
const key = { warehouse: 1, sku: 1 }
await items.createIndex(key)
await admin.command({ refineCollectionShardKey: "shop.items", key })
```

Use `reshardCollection` to choose another key. The following command moves the collection to a single range on west. A successful redistribution creates a fresh UUID, retains the documents and compatible indexes, and builds a supporting index as needed.

```ts
await admin.command({
  reshardCollection: "shop.items",
  key: { sku: "hashed" },
  numInitialChunks: 1,
  shardDistribution: [{ shard: "west" }],
})
```

For exact placement, supply ordered `{ min, max, shard }` ranges covering the full new key space in `shardDistribution`. For automatic placement, choose `numInitialChunks` to suit the available key values. The default is 90. The router samples up to ten documents per requested chunk and sorts the sampled keys. Individual boundaries can vary between runs. Use `forceRedistribution: true` to redistribute on the same key. For a zoned collection, supply new `zones` entries with `min`, `max` and `zone`, or pass `zones: []` to clear them.

Both operations publish updated data and routing metadata together. Pass the current `collectionUUID` to limit the command to that specific collection identity. A change stream with `showExpandedEvents: true` reports the previous and current shard keys. The resharding event also includes the new UUID in `operationDescription.reshardUUID`.

Use `unshardCollection` to gather a sharded collection on one owner. Pass `toShard` to choose that owner. When omitted, this engine chooses the first range’s owner. Use `moveCollection` to place an unsharded collection on a specific shard.

```ts
await admin.command({ unshardCollection: "shop.items", toShard: "west" })
await admin.command({ moveCollection: "shop.items", toShard: "east" })
```

These collections appear in `$listClusterCatalog` with `tracked: true` and `sharded: false`. Their placement stays fixed through `movePrimary`, which moves the database’s untracked collections. A physical move creates a fresh collection UUID. Renaming within the same database preserves the owner and UUID. For time series, pass the logical collection name to `moveCollection` and inspect the corresponding `system.buckets` entry for placement.

Range keys support dotted and compound fields. An empty collection with a leading hashed key starts with ranges distributed across the shards. Use `numInitialChunks` to choose the initial count. For existing rows, first create an index starting with the shard key. Each sharded collection uses simple collation and a globally unique `_id` for merged reads.

The router targets shard key predicates and sends simple find, count and distinct filters to each selected process for indexed execution. It combines results for global sorts, skips, limits and aggregation. Use `shard.stop()` and `shard.restart()` to exercise targeted operations during an outage. A transaction takes a cluster snapshot and commits all affected partitions together.

#### Inspect shard ownership

Use `await cluster.shardedDataDistribution()` for a typed list of sharded collections. The driver exposes the same data through `$shardedDataDistribution` as the first stage of an `admin` database pipeline. The `clusterMonitor` role includes the required `shardedDataDistribution` privilege.

```js
const owners = await client.db("admin").aggregate([
  { $shardedDataDistribution: {} },
  { $match: { ns: "shop.items" } },
  { $unwind: "$shards" },
  { $replaceWith: "$shards" },
  { $sort: { shardName: 1 } },
]).toArray()
```

Each shard that owns a range appears once, including owners with zero documents. The router reads placement and counts from the same committed snapshot. `ownedSizeBytes` multiplies the shard’s whole-byte average BSON size by `numOwnedDocuments`. The local engine publishes migrations atomically, so `numOrphanedDocs` and `orphanedSizeBytes` are zero.

For exact logical byte totals, run `client.db("shop").command({ collStats: "items" })` and inspect `size` and `shards`. The `$collStats` and `$indexStats` stages include the responding shard and host. Storage and index sizes describe the local engine’s representation.

#### Inspect database usage across shards

Use `cluster.dbStats("shop")` for a database total and a `raw` report keyed by shard ID. Each report includes the collection, view, document and index counts from one member of that shard. The driver equivalents are `client.db("shop").stats()` and `client.db("shop").command({ dbStats: 1 })`.

```ts
const usage = await cluster.dbStats("shop", { scale: 1024, freeStorage: true })
for (const [id, shard] of Object.entries(usage.raw)) {
  console.log(id, shard.objects.toNumber(), shard.dataSize)
}
const inventory = await cluster.listDatabases({ filter: { name: /^shop/ } })
for (const db of inventory.databases) console.log(db.name, db.shards)
```

A collection with ranges on two shards contributes two collections to the total. After a final range moves, the donor retains the empty collection and index counts until it receives a range again or the collection is dropped. Use `$shardedDataDistribution` to see current owners.

The router applies the `listDatabases` filter to each shard's database entry before summing the matching sizes. The `shards` map contains the contributions in bytes. Use `{ nameOnly: true }` for a compact list. Reads through the driver honor database privileges and read preferences.

#### Independently hosted shard members

Run a service on each data host and give it a dedicated directory. By default, one router coordinates data shard elections and commits. Each member stores its own indexes, snapshots, change events and transaction decisions. The router uses a private BSON protocol over mutual TLS. Applications connect to the router using the MongoDB driver.

Give the router a client certificate and each voter a separate server certificate from a common CA. Include the address used by the router in each member certificate’s subject alternative names. Get the SHA-256 fingerprint of each public certificate with the following command. Copy the uppercase colon-separated value after the equals sign.

```sh
openssl x509 -in router.crt -noout -fingerprint -sha256
```

Choose a single cluster ID of 24 lowercase hexadecimal characters. For example, generate one with `node -e "console.log(require('node:crypto').randomBytes(12).toString('hex'))"`. Use it throughout the deployment. Replace the example ID, certificate pins and file paths below with your values.

Save this member configuration as `east-0.json` on the first host. Set the second host’s address to `10.1.0.12`, give it its own directory, certificate and key and use `"shard": "west"`. Set `host` to the local interface that accepts connections from the router.

```json
{
  "clusterId": "67bd3dfa4f9945dc86527f01",
  "directory": "./east-0",
  "shard": "east",
  "member": 0,
  "host": "10.1.0.11",
  "port": 28017,
  "routerFingerprint256": "<router certificate fingerprint>",
  "tls": { "ca": "./ca.pem", "cert": "./east-0.crt", "key": "./east-0.key" }
}
```

Start each member with its own configuration file. The service prints its listening address.

```sh
npx mongodb-database --shard-member-config east-0.json
```

Save the following as `network.json` on the router host. The CLI reads certificate files relative to the working directory. For an encrypted key, supply `tls.passphraseFile`.

```json
{
  "clusterId": "67bd3dfa4f9945dc86527f01",
  "tls": { "ca": "./ca.pem", "cert": "./router.crt", "key": "./router.key" },
  "shards": {
    "east": [{ "host": "10.1.0.11", "port": 28017, "fingerprint256": "<east certificate fingerprint>" }],
    "west": [{ "host": "10.1.0.12", "port": 28017, "fingerprint256": "<west certificate fingerprint>" }]
  }
}
```

```sh
npx mongodb-database --port 0 --shard-directory ./router --shard-network network.json --config-servers 3
```

Start every member before the first router launch. For three voters per shard, list three endpoints for each shard and set each service’s `member` to its zero-based array position. The router infers the replicas per shard. Use the same router directory, ordered shard names, member identities and certificate pins on restart. Addresses and ports can change between launches. This example uses local configuration servers. To host the catalog independently, add the configuration endpoints described below before the first launch. Back up the router and every member directory together while the deployment is stopped.

The JavaScript API exports `startShardMember(options)` and `startShardedCluster({ directory, networkShards })` from the server entry point. Supply PEM contents or buffers in each TLS configuration. The router exposes each voter’s `address`, `online`, `primary`, `secondary` and `reads`. Calling `stop()` on a router-side voter suspends its connection until `restart()`. Call the service’s `close()` to stop its listener. Router shutdown leaves independent services running.

A restarted router can open with a majority of each existing replicated shard available. The router reconnects automatically after interruptions and synchronizes returning voters from a verified copy. Inside `networkShards`, `connectTimeoutMS` defaults to 3,000 and `reconnectIntervalMS` defaults to 1,000. Each internal packet can carry up to 512 MiB including metadata. Size the data and retained history on each member to fit a complete snapshot within this limit.

#### Watching a sharded cluster

Open a collection, database or cluster stream through the router. The driver starts watching on the first read. Each shard saves its events with the committed data. The router merges them in commit order and keeps the same resume tokens through elections, chunk moves and restarts.

```js
const updates = items.watch([{ $match: { operationType: "update" } }], {
  fullDocument: "updateLookup",
  maxAwaitTimeMS: 100
})
try {
  await updates.tryNext()
  await items.updateOne({ warehouse: 7 }, { $inc: { stock: 1 } })
  const event = await updates.next()
  console.log(event.documentKey, event.fullDocument, event._id)
} finally {
  await updates.close()
}
```

Save the event’s `_id` after processing it and pass it as `resumeAfter` when reopening the stream. Set `changeHistory.maxEvents` and `changeHistory.maxBytes` on `startShardedCluster` to size the shared replay window. The defaults are 1,024 events and 16 MiB. A consumer that receives code 286 can rebuild its view from a fresh snapshot.

The document key contains the original values of the shard key fields and `_id`. Dotted paths appear as literal field names. A shard key update that transfers a row to another shard produces a delete and an insert with a shared transaction identity. Chunk migrations preserve the event history. The `updateLookup` option reads the latest matching document from its current owner. Use `showExpandedEvents: true` to include collection creation, index creation and `shardCollection` events.

#### Replicated shards

Set `replicasPerShard: 3` when creating a cluster to give each shard three voting processes and separate data directories. The default is one process per shard. The catalog saves the chosen count from one through seven. Reopen with just the directory to reuse the saved layout.

```sh
npx mongodb-database --port 0 --shard-directory ./replicated-shop --shards 2 --replicas-per-shard 3
```

Every changed shard prepares its new data on the elected primary and a voting majority before the router publishes the catalog. This durability rule applies even to `w: 1`. Request `w: 3` to wait for all three copies. A write concern timeout reports that the requested acknowledgments took too long. The write can already be committed.

Use the driver’s `primary`, `secondary`, `primaryPreferred`, `secondaryPreferred` and `nearest` preferences for reads. The router rotates between equally eligible members. Each member exposes its process ID, role, directory, read count and collection statistics. With a three-member shard, the following sequence takes the primary offline, writes through its successor and brings the original member up to date.

```js
const original = cluster.shards[0].primary
await original.stop()
try {
  await items.insertOne({ warehouse: 2 }, { writeConcern: { w: "majority" } })
} finally {
  await original.restart()
}
console.log(await original.stats())
```

Use `await shard.stepDown()` to rotate the primary with all members online. Inspect `shard.term` and `shard.primary` after the election. Returning members restore their data from a copy matching the committed checksum. Keep all member directories and the router catalog together for recovery.

#### Configuration servers

Use `configServers: 3` in a fresh cluster directory to replicate the routing catalog. In this local layout each configuration voter runs in its own process, stores its own election term, vote and log, and communicates through the router. Choose one through seven members at creation. Reopen with the directory alone to restore the configuration. The default layout uses a single catalog file.

```sh
npx mongodb-database --port 0 --shard-directory ./regional-cluster --shards 2 --replicas-per-shard 3 --config-servers 3
```

The router confirms the elected primary with a majority before loading placement. Splits, migrations and zone changes require a configuration majority. With one coordinating router, reads and ordinary writes to established ranges can continue from cached placement during a configuration election or quorum loss. A cross-shard transaction prepares every affected partition and records a single decision on a majority of the coordinating shard. Placement changes checkpoint these decisions into a new routing epoch. Recovery applies decisions from the current epoch.

```js
const cluster = await startShardedCluster({
  directory: "./regional-cluster",
  configServers: 3,
  replicasPerShard: 3,
})
try {
  const config = cluster.config
  const previous = config.primary
  await config.stepDown()
  console.log(previous.id, config.primary.id, config.term)
  console.log(await Promise.all(config.members.map(member => member.status())))
} finally {
  await cluster.close()
}
```

Each configuration member exposes `id`, `pid`, `directory`, `online`, `primary`, `stop()`, `restart()` and `status()`. The status includes the local term, accepted log index, last log term and committed catalog revision. To rebuild a damaged offline member, call `await member.repair()` with a healthy majority available. Repair preserves the previous directory next to its replacement. Startup checks for a surviving majority before replacing a missing directory. Preserve the entire cluster directory together for backups.

#### Independently hosted configuration servers

For networked shards, you can run the routing catalog on one to seven dedicated services. Three voters can continue through one outage. The voters exchange heartbeats, votes and catalog entries directly over mutual TLS. They can elect a primary while the router is offline. The default deployment uses one router. To share the catalog across routers, configure a router group before starting the services.

Use the same cluster ID and router certificate as the data services. Issue a separate certificate for each configuration voter with both client and server authentication and the advertised names in its subject alternative names. Each voter listens on `port` for the router and `peerPort` for other voters. Use `peerHost` for a separate replication network. The optional `bindHost` and `peerBindHost` select local interfaces.

Save the following as `config-0.json`. Give each host the same ordered member list, its own zero-based `id`, a dedicated directory and its own key pair.

```json
{
  "id": 0,
  "clusterId": "67bd3dfa4f9945dc86527f01",
  "directory": "./config-0",
  "routerFingerprint256": "<router certificate fingerprint>",
  "tls": { "ca": "./ca.pem", "cert": "./config-0.crt", "key": "./config-0.key" },
  "members": [
    { "host": "10.1.0.21", "port": 28101, "peerPort": 28102, "fingerprint256": "<config 0 fingerprint>" },
    { "host": "10.1.0.22", "port": 28101, "peerPort": 28102, "fingerprint256": "<config 1 fingerprint>" },
    { "host": "10.1.0.23", "port": 28101, "peerPort": 28102, "fingerprint256": "<config 2 fingerprint>" }
  ]
}
```

Start each service on its own host with its matching file.

```sh
npx mongodb-database --config-member-config config-0.json
```

Add a top-level `configServers` array to the router’s `network.json` alongside `shards`. Copy each member’s `host`, `port` and `fingerprint256` in the same order. The router infers the count from this array. An explicit `--config-servers` count must match it. Start the router with a fresh directory and preserve that directory on every restart.

```sh
npx mongodb-database --port 0 --shard-directory ./network-router --shard-network network.json
```

In JavaScript, use `startConfigMember(options)` with PEM contents and pass the endpoints as `networkShards.configServers` to `startShardedCluster`. Inspect the service with `await service.status()`. On the router, `cluster.config.members[id].stop()` pauses the control connection and `restart()` restores it. The voter continues participating in elections until you call `await service.close()` on its host. The router retries interrupted configuration connections every 500 ms by default. Set `networkShards.reconnectIntervalMS` to tune both data and configuration connections.

A service with a preserved identity and missing or damaged voter state exposes `needsRepair`. Keep the service running and use `await cluster.config.members[id].repair()` from the router. It reads the committed catalog from a surviving majority, preserves the damaged files in `voter.saved-<id>` when present and waits for the replacement to catch up. Keep `config-member.bson` with the voter files to preserve ownership.

#### Multiple active routers

Use a router group when applications need several independent endpoints for the same data. Each router has its own listener, directory, driver sessions and cursors. All routers read and publish through the same configuration replica set. A new router can join with a fresh directory.

Start with the networked data and configuration services above. Choose an additional 24-character lowercase hexadecimal ID for the router group. Set the same top-level `routerGroup` value in every data service file, configuration service file and router network file before first launch. All routers in a group use the same pinned client certificate. Keep each service’s certificate and directory unique.

For example, add `"routerGroup": "67bd3dfa4f9945dc86527f02"` alongside `clusterId` in each file. Start the services, then run each command in its own terminal.

```sh
npx mongodb-database --port 27021 --shard-directory ./router-a --shard-network network.json
npx mongodb-database --port 27022 --shard-directory ./router-b --shard-network network.json
```

Give the driver both addresses. It can select either router for new operations and pins a transaction to one router. Keep the latest processed change-stream token so a replacement cursor can resume through another router.

```js
const client = new MongoClient("mongodb://127.0.0.1:27021,127.0.0.1:27022")
try {
  const items = client.db("shop").collection("items")
  await items.insertOne({ warehouse: 7, stock: 5 })
  console.log(await items.countDocuments({ warehouse: 7 }))
} finally {
  await client.close()
}
```

The JavaScript API accepts `routerGroup` on `startShardMember`, `startConfigMember` and the router’s `networkShards` object. Pass the same ordered endpoint lists, history settings and cluster identity to every router.

Different routers can execute reads at the same time, including while a writer prepares a transaction or moves a chunk. Each read confirms the committed catalog with a configuration majority. The data voters keep the selected versions in memory for the duration of the read. A query that starts before a move can finish on its original version while later queries use the new placement.

A targeted read with a current catalog contacts only the shards selected by its filter. When the catalog changes, a router can read all shards to reconstruct the shared event journal. Concurrent readers on a voter share the bytes of the same version and use separate query state. Allow memory for each distinct version in use and its active queries.

The configuration primary grants one writer at a time a turn to update the cluster. Each data voter records the election term and sequence before accepting changes. This protects newer data from a delayed writer during publication and cleanup. The turn ends on release, disconnect or a 30-second timeout. Commands on a single router use a local queue. Waiting change streams and write acknowledgments release that queue between checks.

If a file is retired before the read acquires its snapshot, the router refreshes the catalog and tries again before running the command. A voter that needs an election or repair can use the coordinated write path to recover.

Shared routing trades additional network and disk work for consistent placement and atomic publication across routers. Reads and writes resume once a configuration majority is available. Code 112 signals a rejected conflicting publication. For an ambiguous publication reported with code 64, check the committed result before retrying a non-idempotent write. Back up every voter directory together with the router directories while the group is stopped.

#### Tagged reads and write acknowledgments

`replicaTags` labels members by index on every shard. The length sets the number of replicas when supplied on its own. The catalog saves these labels and the named write concerns with the cluster. Replica tags select copies of the same data. Shard zones control placement of different ranges.

```js
const cluster = await startShardedCluster({
  directory: "./regional-shop",
  replicaTags: [
    { region: "west", rack: "1" },
    { region: "east", rack: "2" },
    { region: "east", rack: "3" },
  ],
  writeConcernModes: { bothRegions: { region: 2 } },
})
```

Pass `{ writeConcern: { w: "bothRegions", wtimeoutMS: 5000 } }` to a driver write to wait for two distinct regions on every affected shard. The equivalent inline pattern is `w: { region: 2 }`. For reads, import `ReadPreference` from `mongodb` and pass `new ReadPreference("secondary", [{ rack: "3" }, { region: "east" }, {}])` as the read preference. The router tries each tag document in order. The final empty document accepts any available secondary. Use `maxTimeMS` to give a matching member time to rejoin.

#### Automatic balancing and zones

The router checks placement every 10 seconds by default. Set `balancerIntervalMS` or the CLI flag `--balancer-interval-ms` to change the interval. The router compares BSON data sizes for each collection within each zone. A difference of three target ranges triggers a move. The default range size is 128 MiB. For a smaller local dataset, set a collection's `chunkSize` to 1 MiB. A value of zero restores the default.

Use the following commands with the open cluster and admin database from the example above. The zone assigns warehouses from 5 up to 10 to west. Set `zone: null` with the same bounds to clear the assignment.

```js
await admin.command({ addShardToZone: "west", zone: "regional" })
await admin.command({
  updateZoneKeyRange: "shop.items",
  min: { warehouse: 5 },
  max: { warehouse: 10 },
  zone: "regional",
})
await admin.command({
  configureCollectionBalancing: "shop.items",
  chunkSize: 1,
  enableBalancing: true,
})
await cluster.runBalancerRound()
console.log(await admin.command({ balancerCollectionStatus: "shop.items" }))
```

The router aligns range boundaries before moving misplaced chunks. Each round uses each shard for at most one migration. `runBalancerRound()` resolves to the number of moves completed. Use `balancerStatus`, `balancerStop` and `balancerStart` to inspect and control the scheduler. `configureCollectionBalancing` also accepts `enableAutoMerger` and `defragmentCollection`. The local merger combines eligible neighboring chunks with a shared owner and zone. Use `setAllowMigrations` to control both manual and automatic moves. Cluster settings, tags, ranges and collection overrides persist across restarts.

`moveRange` accepts a `toShard` and lower-inclusive `min` or upper-exclusive `max` boundaries within a chunk. The balancer keeps identical shard keys together and marks oversized indivisible ranges as jumbo. Use `clearJumboFlag` to request reconsideration after a change in distribution. The JavaScript option `onBalancerError` receives background failures. The next round retries pending placement work.

This mode targets development with a fixed set of shards. Writes and complex queries materialize selected partitions in router memory. The router serializes data commands and publishes a checksummed catalog that identifies the committed generation on each shard. The catalog also stores retry records, document identity digests and change-stream checkpoints. Each shard retains its own events. Preserve the router and member directories together when copying a closed cluster.

## Local replica sets

`startReplicaSet()` runs a primary and two electable voting secondaries in one Node.js process. The driver discovers all three from the connection string. Use the primary's embedded client and the driver together.

```ts
import { MongoClient } from "mongodb"
import { startReplicaSet } from "mongodb-database/server"

const set = await startReplicaSet({ database: "shop", setName: "inventory" })
const driver = new MongoClient(set.uri)

try {
  await set.db.collection("items").insertOne({ _id: 1, stock: 4 })
  const items = driver.db().collection<{ _id: number; stock: number }>("items")
  await items.updateOne({ _id: 1 }, { $inc: { stock: 1 } }, { writeConcern: { w: 3 } })
  const row = await items.findOne({ _id: 1 }, { readPreference: "secondary" })
  console.log(row?.stock) // 5
} finally {
  await driver.close()
  await set.close()
}
```

For the CLI, use `mongodb-ts --replica-set inventory --members 3 --database shop --client-path ./shop.client`. The initial primary listens on `--port` and the remaining members choose available loopback ports. The printed URI includes all members. The API also accepts a `ports` array and supports one through seven voting members.

Each secondary has its own database roots, snapshot history, cursors and access counters. At each primary commit, the engines fork immutable document and index trees together across databases. The primary runs TTL cleanup and accepts writes. An aggregation on a secondary can read that member’s snapshot and publish its `$out` or `$merge` results through the primary. The `local` database stays private to its member.

Use `set.members[1].uri` for a direct connection. Call `set.members[1].pauseReplication()` to observe a lagging secondary, then `resumeReplication()` to load the latest committed snapshot. The controls keep a voting majority active. With one secondary paused in a three-member set, a majority write completes and a write with `{ w: 3, wtimeoutMS: 500 }` waits up to 500 ms for catch-up. A write concern timeout leaves the primary write in place. Check `replSetGetStatus` for applied timestamps and `replSetGetConfig` for voting membership.

#### Elections and recovery

Each member has a loopback listener. `stop()` disconnects clients and releases the port. The remaining members elect a caught-up successor when an active majority is available. `restart()` reopens the same port and synchronizes the returning member. Use the set URI to let the driver follow elections with streaming `hello` responses.

```ts
const original = set.primary!
const discovered = new Promise<void>((resolve) => {
  function observe({ newDescription }: import("mongodb").ServerDescriptionChangedEvent) {
    if (newDescription.type === "RSPrimary" && newDescription.address !== original.host) {
      driver.off("serverDescriptionChanged", observe)
      resolve()
    }
  }
  driver.on("serverDescriptionChanged", observe)
})
await original.stop()
try {
  await discovered
  await driver.db().collection("items").insertOne({ _id: 2, stock: 6 })
} finally {
  await original.restart()
}
```

Run this example with a connected driver and a healthy three-member set. The local election and driver discovery happen separately. Waiting for the driver's primary notification keeps the next operation on the new primary. A request that races the outage can receive a network error. Use a timeout for the notification when testing extended outages.

Read `set.primary` to check leadership. During an election or a loss of quorum, it returns `undefined`. Read `set.client` and `set.db` again after an election to get the current primary. Existing handles stay attached to their original engine. The former primary rejects writes with code 10107. A transaction interrupted by step-down can be retried from the beginning.

Run `replSetStepDown` on the primary to request a handoff. Use a direct member connection to run `replSetFreeze` or `replSetStepUp` on a secondary. The local election coordinator selects an eligible member in configuration order. Paused members count toward the configured majority size and become eligible again after catch-up. For a fixed primary, choose `elections: false` or the CLI option `--fixed-primary`. This configuration gives member zero priority one and lists the other members as passive secondaries.

The members share one process and one durable storage adapter. With `clientPath`, storage ownership moves to the elected primary after pending saves finish. Each startup initializes the in-memory secondaries from the committed state. Supplying an existing `client` leaves its lifetime with the caller. Closing the set restores the latest state and storage ownership to that client. The set accepts the same TLS and account options as the single listener.

#### One process per member

Use `startProcessReplicaSet()` to exercise driver discovery and process failure with independently persisted copies. Each member runs its own Node.js process, TCP listener, embedded engine and data directory. The calling process supervises elections and commit decisions on one machine.

```sh
mongodb-ts --replica-set inventory --members 3 --replica-directory ./inventory --database shop --port 0
```

The programmatic API returns a set URI and direct member URIs. Use the driver for all database operations in this mode.

```ts
import { MongoClient } from "mongodb"
import { startProcessReplicaSet } from "mongodb-database/server"

const set = await startProcessReplicaSet({
  directory: "./inventory",
  database: "shop",
  setName: "inventory",
})
const driver = new MongoClient(set.uri)
try {
  const follower = set.members[2]
  await follower.stop()
  try {
    const items = driver.db().collection<{ _id: number; stock: number }>("items")
    await items.updateOne(
      { _id: 1 },
      { $inc: { stock: 1 } },
      { upsert: true, writeConcern: { w: "majority" } },
    )
  } finally {
    await follower.restart()
  }
  console.log(follower.pid, follower.directory)
} finally {
  await driver.close()
  await set.close()
}
```

New process sets use incremental replication with a checkpoint interval of 64 commits. A checkpoint contains the full replicated database. Between checkpoints, the primary sends one segment per commit with the changed records or time-series buckets, catalog edits, change events and retry history. Every database in a transaction shares that segment. A follower prepares ordinary changes on a private copy of the affected document and index trees.

A commit requires the primary and a voting majority, including for `w: 1`. Each available member flushes its segment and a checksummed list of the files needed to restore that generation. The supervisor atomically records the chosen generation in `replica.bson`. Members keep the previous generation through preparation and reclaim obsolete segments after the new checkpoint is durable. A higher write concern such as `w: 3` can wait for an offline member to rejoin.

| Storage choice | API option | CLI option |
| --- | --- | --- |
| Reopen using the saved settings | Omit `incremental` | Use the same replica directory |
| Enable incremental writes | `incremental: true` | `--incremental` |
| Choose a checkpoint interval | `incremental: { checkpointInterval: 32 }` | `--checkpoint-interval 32` |
| Write a complete snapshot per commit | `incremental: false` | `--no-incremental` |

Choose an interval from 1 to 4096 commits. Short intervals keep recovery chains small. Longer intervals spread the cost of a checkpoint across more writes. Existing full-snapshot directories keep their format by default. To switch formats, reopen with the desired setting. The next successful write creates the first checkpoint or complete snapshot in the new format.

After an unexpected member exit, the supervisor updates the remaining servers and coordinates a new election if needed. Call `restart()` to start a fresh process on the member’s original port. The member installs the latest generation before serving clients. An interrupted supervisor closes the child processes. Reopen the same directory with the same set name, member count and account settings to recover. Startup verifies every segment against the checksums in the selected generation. A returning member reuses healthy local files and fetches missing or damaged segments from the other copies. Recovery requires the committed manifest and at least one intact copy of each listed segment. Different members can supply different pieces. A directory lease gives one supervisor exclusive ownership.

Keep the whole directory together for recovery, including `replica.bson` and the member directories. Each member owns its private `local` data. Authenticated sets share a local account store, using `accounts.bson` in the set directory by default. Include the separate store in backups when using a custom `auth.storePath`. For a consistent offline copy, close the set first.

This mode uses a central supervisor, local files and process messaging. It provides single-host failover testing. The in-process `startReplicaSet()` API also provides direct embedded handles and replication pause controls.

## Independent voting members

Use `startReplicaMember()` or `--peer-config` to run each voter as a separate server. This experimental mode supports up to 50 members on one machine or across hosts. Choose one to seven voters and adjust membership through the driver. The default address is IPv4 loopback. Each process owns its driver port, peer port, certificate, election state and database directory. Three data-bearing voters can keep serving majority writes while one process is offline. Each process starts and stops independently.

Give each voter a separate certificate from a common CA, with both client and server usage. Include the advertised peer name or IP address in its subject alternative names. The local example uses `127.0.0.1`. Keep private keys in the corresponding member's directory for credentials, separate from the database directories. The member list uses the SHA-256 fingerprint of each public certificate. Generate a single set ID once and use the same ordered list and set ID on every restart.

The following example starts one member per invocation. Each process can read all three public certificates and its own private key. Set `MEMBER_ID` to `0`, `1` or `2` in each terminal.

```ts
import { X509Certificate } from "node:crypto"
import { readFile } from "node:fs/promises"
import { startReplicaMember, type ReplicaPeer } from "mongodb-database/server"

const id = Number(process.env.MEMBER_ID)
const certs = await Promise.all([0, 1, 2].map(i => readFile(`keys/peer-${i}.crt`)))
const members: ReplicaPeer[] = certs.map((cert, i) => ({
  port: 27017 + i,
  peerPort: 28017 + i,
  fingerprint256: new X509Certificate(cert).fingerprint256,
}))
const member = await startReplicaMember({
  id,
  setName: "inventory",
  setId: "647ec995cbd04a007206d13f",
  directory: `data/member-${id}`,
  members,
  peerTLS: {
    ca: await readFile("keys/ca.pem"),
    cert: certs[id],
    key: await readFile(`keys/peer-${id}.key`),
  },
  onError: console.error,
})
console.log(member.uri)
process.once("SIGTERM", () => member.close())
process.once("SIGINT", () => member.close())
```

For the CLI, save the same settings as JSON. Use file paths for `peerTLS.cert`, `peerTLS.key` and `peerTLS.ca`, and optionally supply `peerTLS.passphraseFile`. The CLI resolves paths from the working directory. Run `npx mongodb-database --peer-config member-0.json` in one terminal and repeat for the other IDs. Each startup prints a driver URI with its current visible members. The driver discovers the primary after the election. A fresh voter reports `STARTUP2` and begins accepting reads once it has installed a committed state. The API also supplies `directUri`, `isPrimary`, `term` and `close()`.

Peer connections use mutual TLS and verify the configured certificate fingerprints. Set `tls` separately for driver encryption. Supply the same static `auth.users` and `auth.roles` configuration to every member for authenticated driver access. Manage account changes through the member configurations. Each data member keeps its own `local` database.

#### Changing membership while the set is running

The ordered `members` list defines the trusted addresses and certificates. The index of each entry is its permanent member ID. Set `initialMembers` to the IDs of the first one to seven voters. It defaults to all IDs for lists of up to seven peers. Keep both startup settings identical on every member and across restarts. Each directory records subsequent changes to the active set.

For example, provision certificates and ports for IDs `0` through `3` in the example above and set `initialMembers: [0, 1, 2]` on every server. Start member `3` with the same settings and its own key and directory. Until it joins, `hello` returns `isreplicaset: true` and `replSetGetStatus` returns code 93. From an authenticated driver connection to the set, use an account with the cluster action `replSetConfigure` to add it.

```ts
const admin = client.db("admin")
const { config } = await admin.command({ replSetGetConfig: 1 })
config.version++
config.members.push({ _id: 3, host: "127.0.0.1:27020", votes: 1, priority: 1 })
await admin.command({ replSetReconfig: config, maxTimeMS: 30000 })
const current = await admin.command({ replSetGetConfig: 1, commitmentStatus: true })
console.log(current.config.version, current.commitmentStatus)
```

The primary synchronizes the joining member before counting its vote. The transition requires separate majorities of the old and new voters. The final configuration then commits on the new majority. After a timeout or lost connection, read the current configuration and commitment status before deciding whether to retry. A newly elected primary finishes a committed transition before serving writes.

Change one vote at a time. To remove member `3`, fetch the latest configuration, increment its version and set `config.members = config.members.filter(m => m._id !== 3)` before submitting it. Keep the current primary electable. To retire the primary, first use `replSetStepDown` and wait for another primary. A removed server retains its directory and can rejoin through the same add procedure.

Set `priority: 0` for a secondary that stays out of elections as a candidate. Use this priority for hidden members and for members with `votes: 0`. Higher positive priorities favor earlier election attempts. A fully synchronized secondary with higher priority schedules an election after a randomized delay. This planned takeover requires current primary consent and a voting majority. Use `replSetFreeze` on a secondary to postpone its election attempts during maintenance. A numeric write concern counts all active data-bearing members, including hidden and nonvoting secondaries. Majority write concerns count data-bearing voters. Driver seed URIs include visible data members. Use `directUri` to reach a hidden secondary.

The command supports indexed data members and a preconfigured arbiter with the existing server settings and quorum checks. Upgrade every member before the first live change. Live membership changes use durable election records starting with version 2. Existing version 1 directories open with their original voting rules.

#### Recovering after a majority goes offline

Use ordinary `replSetReconfig` for planned changes. Reserve `force: true` for disaster recovery. A forced change selects a new voting group from the trusted peers and can roll back writes previously acknowledged with `w: "majority"`. Isolate the former primary and other excluded voters first. Take an offline backup of each available member and compare their applied timestamps. Run the recovery command once on a surviving data member with the latest history, using its direct connection and an account with `replSetConfigure`.

For example, if members 1 and 2 are the two available voters from a five-member set, connect directly to member 1. Keep at least one data member electable.

```js
const admin = survivor.db("admin")
const { config } = await admin.command({ replSetGetConfig: 1 })
config.members = config.members.filter(m => [1, 2].includes(m._id))
await admin.command({ replSetReconfig: config, force: true, maxTimeMS: 30000 })
console.log(await admin.command({ replSetGetConfig: 1 }))
```

The receiving server persists the new configuration locally, raises its version by a large randomized amount, and shares it with the other survivors. The command may return before an election completes. The new set requires a majority of its own votes to elect a primary. Confirm the primary with `hello` and verify the data before resuming application traffic. A configuration that changes the implicit write concern requires a cluster-wide default set in advance. See [MongoDB’s recovery procedure](https://www.mongodb.com/docs/v8.0/tutorial/reconfigure-replica-set-with-unavailable-members/) for operational guidance.

Bring excluded members back one at a time. Check for `hello.isreplicaset` on their direct connections, then use ordinary membership changes on the recovered primary to add each member. A member rolling back after forced recovery or an arbiter election saves its displaced replicated databases as `rollback-<rbid>.bson` in its own directory before publishing the new history. Its private `local` data stays in place. Copy the archive to a separate path and open that copy with `EmbeddedClient.open()` to inspect or reconcile the old records. Allow free disk space for the full snapshot and manage archive retention with your backups. Upgrade every server before the first forced change, which uses version 5 election records.

#### Voting arbiters and cluster defaults

To give the third voter an arbiter role, set `members[2].arbiterOnly = true` on every server before first startup. Each set supports one arbiter. The ordered peer list fixes the role to that member ID, endpoint and certificate. Use a fresh directory and keep the role identical across restarts. An arbiter persists its identity, election term, vote and configuration. Replication sends it only control metadata. It reports `ARBITER` in `replSetGetStatus`, and `hello` lists its address under `arbiters`.

In a primary, secondary and arbiter set, two votes elect the primary. The implicit write concern is `w: 1`. A primary in contact with the arbiter can keep accepting local writes while the secondary is offline. Choose `w: "majority"` for writes that must survive failover. Both data members must then apply the write. A write concern timeout leaves the write pending replication. Majority reads and change streams use the last replicated data, subject to the configured snapshot and change history limits. A returning member replaces a divergent branch with the elected history and increments its durable `replSetGetRBID` value. Its private `local` database stays with that member.

For a live addition, reserve the arbiter in the original peer list, start with `initialMembers: [0, 1]` and start all three servers. Set an explicit cluster write concern before a change that affects the implicit default. For example, these commands preserve majority acknowledgment when adding the arbiter.

```js
const admin = client.db("admin")
await admin.command({
  setDefaultRWConcern: 1,
  defaultWriteConcern: { w: "majority", wtimeout: 5000 }
})
const { config } = await admin.command({ replSetGetConfig: 1 })
config.version++
config.members.push({ _id: 2, host: "127.0.0.1:27019", arbiterOnly: true })
await admin.command({ replSetReconfig: config, maxTimeMS: 30000 })
console.log(await admin.command({ getDefaultRWConcern: 1 }))
```

Use `defaultReadConcern: { level: "majority" }` to set the default for ordinary reads. Explicit command concerns take precedence. The cluster stores defaults across elections and restarts. Upgrade all members together before setting defaults, which use version 4 election records. An account administering defaults needs the corresponding `getDefaultRWConcern` and `setDefaultRWConcern` cluster actions.

#### Routing by replica tags

Assign string tags to members through `replSetReconfig`. The driver reads each visible member's tags in `hello` and uses them for read preferences. For example, the following configuration places the first two members in the west and a third in the east. Use values that describe the actual deployment.

```js
const admin = client.db("admin")
const { config } = await admin.command({ replSetGetConfig: 1 })
for (const member of config.members) {
  member.tags = { region: member._id === 2 ? "east" : "west", rack: "rack-" + member._id }
}
config.settings.getLastErrorModes.twoRegions = { region: 2, rack: 2 }
config.version++
await admin.command({ replSetReconfig: config, maxTimeMS: 30000 })

const orders = client.db("shop").collection("orders")
await orders.insertOne({ _id: 501 }, {
  writeConcern: { w: "twoRegions", wtimeoutMS: 5000 }
})
const order = await orders.findOne({ _id: 501 }, {
  readPreference: { mode: "secondaryPreferred", tags: [{ region: "east" }] }
})
```

Each key counts distinct values among members that applied the write. Two replicas in the west can cover two racks while contributing one region. Hidden and nonvoting members participate in tag counts. A raw driver command can specify a pattern directly, such as `writeConcern: { w: { region: 2 }, wtimeout: 5000 }`. Write concern errors describe the acknowledgement outcome. A committed document remains available after a timeout.

#### Keeping a delayed copy

Use a delayed secondary to inspect data as it stood before a recent change. Each independent member retains the immutable segments needed for the longest configured delay, including earlier checkpoints. A returning server fetches missing segments and publishes committed data in order. A disconnected server can keep applying the history it already holds. The local database stays private.

For a set with three regular voters and a fourth member with ID `3`, this example turns member `3` into a hidden, nonvoting secondary with an hour of delay. Choose the member while it is a secondary. Use synchronized clocks on all hosts.

```js
const admin = client.db("admin")
const { config } = await admin.command({ replSetGetConfig: 1 })
const archive = config.members.find(member => member._id === 3)
Object.assign(archive, { priority: 0, hidden: true, votes: 0, secondaryDelaySecs: 3600 })
config.version++
await admin.command({ replSetReconfig: config, maxTimeMS: 30000 })
```

Set `secondaryDelaySecs` from 0 to 31,622,400 seconds (366 days). A positive delay requires `priority: 0`. Driver discovery and the set URI list members with zero delay and `hidden: false`. Connect to the delayed member's `directUri` with a secondary read preference. Check `hello.secondaryDelaySecs` and `replSetGetStatus.optimes.appliedOpTime` there.

A committed configuration starts the delay for subsequent writes immediately. MongoDB 8.0.12 can finish a replication batch under the previous setting during the transition. This implementation measures elapsed time from the primary's recorded write time and checks for due data at each heartbeat and commit. Raising the delay preserves the current read position. Lowering it applies newly eligible writes. A value of zero brings the member current. Numeric, majority and tagged write concerns count the delayed member once it applies the write, subject to the usual voting and tag rules.

Plan disk space on every server for the write volume and checkpoints during the delay window. New writes advance the retention boundary and release expired segments after active transfers finish. Enabling delayed replication uses version 3 election records. Upgrade all members before enabling it. Keep independent backups for long-term recovery.

#### Running on separate hosts

Use a stable DNS name or IP address for each endpoint. Members can use the same port numbers on separate machines. Driver discovery publishes the driver endpoints in `hello`, the replica configuration, member status and connection URIs. Replication traffic uses the peer endpoints.

| Setting | Used by | Default |
| --- | --- | --- |
| `members[i].host` | Drivers connecting to `port` | `127.0.0.1` |
| `members[i].peerHost` | Other voters connecting to `peerPort` | The member’s `host` |
| `bindHost` | Local driver listener | This member’s `host` |
| `peerBindHost` | Local replication listener | `bindHost` when both advertised hosts match, otherwise `peerHost` |

Keep the ordered list of advertised endpoints identical on every voter. Pick addresses reachable by their intended clients. IPv6 addresses accept either plain or bracketed notation, with ports in the separate numeric fields. The local bind settings can change between restarts. For a private network, restrict the replication interface to the other voters.

For example, to use separate networks, build the member list from the same certificate files as above and merge the following settings into the member options.

```ts
const network = {
  members: certs.map((cert, i) => ({
    host: `db-${i}.example.test`,
    port: 27017,
    peerHost: `replica-${i}.internal.example.test`,
    peerPort: 28017,
    fingerprint256: new X509Certificate(cert).fingerprint256,
  })),
  bindHost: `192.0.2.${id + 1}`,
  peerBindHost: `198.51.100.${id + 1}`,
  tls: {
    cert: await readFile(`keys/db-${id}.crt`),
    key: await readFile(`keys/db-${id}.key`),
  },
  auth: JSON.parse(await readFile("keys/users.json", "utf8")),
}
```

Replace the example names and IPs with the deployed DNS records and interfaces. Each driver certificate covers its advertised `host`. Each peer certificate covers its `peerHost`. Driver listeners require TLS and accounts whenever the member list uses a DNS name or a non-loopback driver address, or the local driver bind address is outside IP loopback. The CLI accepts `authFile` for the static account JSON and file paths for `tls.cert`, `tls.key`, `tls.ca` and `tls.passphraseFile`. Configure the driver with the issuing CA and account credentials as described in [TLS and X.509 client certificates](drivers.md#tls-and-x509-client-certificates).

#### Elections and recovery

The default election timeout is 1,500 milliseconds. Set `electionTimeoutMS` from 300 to 120,000 to suit network, disk and process latency. A voter records its term and vote before replying. The winner confirms a voting majority in the new term before taking writes. With data-bearing voters throughout the set, even `w: 1` requires majority persistence. With an arbiter, choose `w: "majority"` for data durability across elections. A larger write concern can wait for more members to apply the write. Linearizable reads check current majority contact. A lost response leaves the outcome uncertain, so use retryable writes to repeat an eligible operation with the same identifiers.

Keep each data directory with its original voter identity. Each data directory contains `identity.bson`, `peer.bson`, the live immutable segments and any private database snapshots. The accepted and committed states stay separate until a majority decision. A restarting voter verifies its local files and fetches newer changes from the primary. Each voter has one active transfer, with room for the latest decision and one outstanding proposal. A checkpoint keeps segments available while a voter is fetching them. The `checkpointInterval` setting defaults to 64 commits and accepts 1 through 4096. Use the same setting on each server. Stop the members before copying their directories for an offline backup. Use fresh directories and a fresh set ID when provisioning a different list of trusted endpoints or certificates.

## Retryable driver writes

With `transactions: true`, the server advertises a single local member named `rs0`. The Node.js driver can then retry acknowledged inserts, single-document updates and deletes, `findAndModify`, and eligible collection and client bulk writes. Choose `retryWrites: false` on the driver to send each operation once. Use `startServer({ transactions: true, retryWrites: false })` or `--transactions --no-retry-writes` to keep the standalone handshake for all clients.

Let the driver retry an eligible write when a reply is interrupted. It resends the original session ID, transaction number and statement ID. The engine returns the original counts and upsert IDs for completed statements and can finish the remaining statements in a partial batch. A fresh application call receives a new transaction number and counts as new work.

Retry history and the affected data commit together. The latest transaction number per session has a 30-minute retry window, independent of the change stream and snapshot retention limits. File and IndexedDB storage retain retry records across restarts. A retryable `findAndModify` can retain the full returned document image, including fields omitted by a projection. The MongoDB 8.0.12 replay response uses that image.

The single-member handshake enables driver features while each open embedded client owns its local data and history.
