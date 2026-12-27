# MongoDB TypeScript — Embedded document database

Query and aggregate documents in Node.js with an embedded TypeScript database or connect through MongoDB drivers. Use BSON, indexes, transactions, and resumable change streams. The server defaults to loopback and supports networked replica and shard members. The ES module package has zero runtime dependencies.

[Quick start](#run-from-source) · [Transactions](#transactions) · [Change streams](#change-streams) · [Query plans](#inspect-query-plans) · [Features](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/FEATURES.md) · [Collections](#embedded-collections) · [Verification](#verification) · [Compatibility](#compatibility-scope)

Build local applications and run tests with reproducible data. This independent implementation targets MongoDB 8.0.

## Run from source

For the [embedded example](#embedded-collections), run the install and build
commands below. Run the third command to open a server for an external driver.
The installed CLI is `mongodb`, also available as `mongodb-ts` and `mongodb-typescript`.

Use Node.js 24 and npm. The certificate tests use the OpenSSL 3 command-line tool. The project uses the local package name `@lakehouse-typescript/mongodb-typescript`.

```sh
npm ci
npm run build
node dist/cli.js --port 0 --database shop --path ./shop.db
```

Copy the printed connection URI into your driver. The example uses `--port 0` to select an available port. Omit the flag to use port 27017. The server listens on IPv4 loopback by default. Use `--host ::1` for IPv6 loopback. Stop the server with Ctrl+C.

The server allows anonymous access by default. Run it on a trusted local machine. Add [local accounts](#local-accounts-and-database-roles) to require sign-in for data operations. To work entirely in one process, go straight to [embedded collections](#embedded-collections) after building.

## Embedded collections

After building, save this as `users.mjs` in the project root and run `node users.mjs`. The example opens an in-memory database in the same process, so you can run it independently of the server. The filter selects Ada and the projection returns just her name.

```js
import { MongoDB } from "@lakehouse-typescript/mongodb-typescript"

const db = await MongoDB.open()
try {
  const users = db.collection("users")
  await users.createIndex({ email: 1 }, { unique: true })
  await users.insertMany([
    { name: "Ada", email: "ada@example.org", age: 31 },
    { name: "Ben", email: "ben@example.org", age: 17 }
  ])
  const adults = await users.find({ age: { $gte: 18 } })
    .sort({ age: -1 })
    .project({ _id: 0, name: 1 })
    .toArray()
  console.log(adults) // [{ name: "Ada" }]
} finally {
  await db.close()
}
```

Use `db.collection<User>("users")` to type document inserts and read results. The engine generates an ObjectId for each new document that omits `_id`. Query filters accept BSON documents, dot paths, expressions and array conditions.

### Select fields from a document

Inclusion projections keep selected fields in source order and append computed fields in the order you specify. Dot paths and nested objects select fields inside documents and arrays. Use `$literal` for a numeric or boolean constant in a computed field.

For an order with several lines, use `orders.find({ "lines.sku": "A1" }).project({ "lines.$": 1 })` to return the first matching line. Use `{ lines: { $elemMatch: { qty: { $gte: 3 } } } }` in the projection for a separate selection condition. A find projection of `{ lines: { $slice: 2 } }` limits the array to its first two entries and keeps the other fields.

The positional `$` in a find projection or update uses one array position per matching document. To select the first line that satisfies several conditions together, use `{ lines: { $elemMatch: { sku: "A1", qty: { $gte: 3 } } } }` as the filter. The same filter works with `{ $inc: { "lines.$.qty": 1 } }` in an update.

When a query matches several arrays, MongoDB can use a position from one array in another. An update can extend the target array, while a projection reports error 51247 if the position is out of range. For independent selections, use a projection with `$elemMatch` or update with `$[line]` and `arrayFilters`.

### Update a counter and record the time

Use `$inc` to count each visit and `$currentDate` to record when it happened. The date stores wall-clock time in milliseconds. The BSON timestamp also carries an increment that orders writes within the same second.

```ts
await pages.updateOne(
  { _id: pageId },
  {
    $inc: { visits: 1 },
    $currentDate: { lastVisit: true, revision: { $type: "timestamp" } }
  },
  { upsert: true }
)
```

A new page starts with one visit. When a 32-bit counter grows beyond its range, the engine promotes it to a BSON Long. For an existing Decimal128 value, an increment of zero preserves its stored precision. Each timestamp field receives its own value, including fields in the same update.

### Store an empty BSON timestamp

On inserts and replacements, the engine fills a top-level `new Timestamp(0n)` with the next logical timestamp. Use `bypassEmptyTsReplacement: true` to store the zero value literally.

```ts
import { Timestamp } from "@lakehouse-typescript/mongodb-typescript"

await pages.insertOne(
  { _id: pageId, revision: new Timestamp(0n) },
  { bypassEmptyTsReplacement: true }
)
```

The option also applies to replacement upserts and bulk writes. The engine preserves zero timestamps in `_id`, nested documents, arrays, time-series measurements, and values assigned by `$set` or an update pipeline. For a wire command, set the option on the command itself. It is available outside strict Stable API v1.

### Update selected array elements

Use `$[]` to visit every element and `$[line]` to select elements with a named filter. This update adds one to the quantity of each matching line in every shipment.

```ts
await orders.updateOne(
  { _id: orderId },
  { $inc: { "shipments.$[].lines.$[line].qty": 1 } },
  { arrayFilters: [{ "line.sku": "A1", "line.qty": { $lt: 5 } }] }
)
```

Each filter sees the original document. When two filters select the same element, their updates can change separate fields. Overlapping assignments to the same field produce error 40 and leave that document unchanged. For an upsert, use an exact array equality in the query to supply the initial elements.

### Add, order, and remove array values

Use `$push` with `$each`, `$sort`, and `$slice` to keep the three highest scores. MongoDB inserts the new entries, sorts the array, and then takes the requested slice.

```ts
await players.updateOne(
  { _id: playerId },
  { $push: { scores: { $each: [81, 95], $sort: -1, $slice: 3 } } }
)
```

Use `$addToSet: { tags: { $each: ["sale", "new"] } }` to append distinct tags in input order. Place `$each` first in the `$addToSet` argument. A document with a different first field is a literal value.

For `a: [1, [1, 2], 3]`, the literal update `{ $pull: { a: 1 } }` leaves `[[1, 2], 3]`. The query form `{ $pull: { a: { $eq: 1 } } }` also matches the nested array containing `1` and leaves `[3]`. Use `$pullAll` to remove a list of exact values.

### Return a document and its write result

`findOneAndUpdate`, `findOneAndReplace` and `findOneAndDelete` return the previous document by default. Set `includeResultMetadata: true` to get a `ModifyResult` with the document in `value`. For updates and replacements, `returnDocument: "after"` selects the new document.

```ts
const result = await db.collection("inventory").findOneAndUpdate(
  { _id: "tea" },
  { $inc: { quantity: 5 } },
  { upsert: true, returnDocument: "after", includeResultMetadata: true }
)
console.log(result.value?.quantity)
if (result.lastErrorObject && "upserted" in result.lastErrorObject) {
  console.log("Created", result.lastErrorObject.upserted)
}
```

For acknowledged writes, `lastErrorObject.n` counts the selected or inserted record. Updates and replacements report `updatedExisting` even when the stored values stay the same. An insert reports `upserted` with the new identifier, including a supplied `null`. With `w: 0`, the metadata response is `{ ok: 1 }`.

MongoDB checks the projection syntax before writing. A calculation that depends on the returned row runs after the write. If that calculation fails, a standalone write can already be committed. Use a transaction to keep the write and the returned calculation together.

### Preview updates and deletes

Use `explainUpdate` and `explainDelete` to inspect a write while keeping your data and index usage counters unchanged. Each method selects one document by default. Set `multi: true` to evaluate all matches. An update accepts operators, a pipeline, or a single replacement document.

```ts
const inventory = db.collection("inventory")
const plan = await inventory.explainUpdate(
  { quantity: { $lt: 5 } },
  { $inc: { quantity: 10 } },
  { multi: true }
)
console.log(plan.stage, plan.input.stage, plan.totalDocsExamined)
if (plan.executionSuccess) console.log(plan.nMatched, plan.nWouldModify)
else console.log(plan.errorCode, plan.errorMessage)

const removal = await inventory.explainDelete({ expired: true }, { multi: true })
console.log(removal.nWouldDelete)
```

The counters follow MongoDB's explain stages. `UPDATE` counts each successful update attempt, including an identical result. `EXPRESS_UPDATE` compares the before and after documents. The plan reports prospective inserts in `nWouldUpsert`. A runtime error preserves the counts up to that point. The actual write performs storage checks such as unique index enforcement.

With the Node.js driver, pass `{ explain: "executionStats" }` to `updateOne`, `updateMany`, `deleteOne`, or `deleteMany`. For a replacement, use the driver's command interface.

```js
const preview = await db.command({
  explain: { update: "inventory", updates: [{ q: { _id: "tea" }, u: { quantity: 5 } }] },
  verbosity: "executionStats"
})
console.log(preview.executionStats.executionStages)
```

On a sharded cluster, read the counts for each shard from `preview.executionStats.executionStages.shards`. Each entry includes the shard name and its own `executionStages`. For example, `entry.executionStages.nWouldModify` gives the update count for that shard. When a single write searches multiple shards for a candidate, `preview.executionStats.inputStage` describes that search.

### Update fields with a pipeline

Pass an array of stages to `updateOne`, `updateMany`, or `findOneAndUpdate` to compute new values from the current document. Each expression in a stage reads the same input. The following stage can use the values created by the previous one.

```js
const shipments = db.collection("shipments")
await shipments.insertOne({
  _id: 8,
  warehouse: "north",
  lines: [{ sku: "tea", draft: true }, { sku: "coffee" }]
})
const shipment = await shipments.findOneAndUpdate(
  { _id: 8 },
  [
    { $set: { "lines.origin": "$warehouse" } },
    { $unset: ["lines.draft", "warehouse"] }
  ],
  { returnDocument: "after" }
)
// { _id: 8, lines: [{ sku: "tea", origin: "north" }, { sku: "coffee", origin: "north" }] }
```

In a pipeline, `$set` and `$addFields` follow dotted paths through each array element. Nested object syntax preserves existing sibling fields. Use `{ $set: { profile: { $literal: { active: true } } } }` to replace the entire profile. Use `$$REMOVE` in a conditional expression to remove a field for selected inputs.

Use `$replaceWith` or `$replaceRoot` to build the next document from an expression. For example, `{ $replaceWith: { $mergeObjects: [{ status: "new" }, "$$ROOT"] } }` supplies a default status and keeps any existing status.

### Validate incoming documents

Use the same `$jsonSchema` in a query and in a collection validator. This example requires a customer name, a pair of coordinates, and a currency whenever a total is present.

```ts
const invoiceRules = {
  $jsonSchema: {
    title: "Invoice",
    required: ["customer", "coordinates"],
    properties: {
      customer: { type: "string", minLength: 1 },
      coordinates: {
        type: "array",
        minItems: 2,
        items: [
          { type: "number", minimum: -180, maximum: 180 },
          { type: "number", minimum: -90, maximum: 90 }
        ],
        additionalItems: false
      },
      total: { bsonType: "decimal", minimum: 0 },
      currency: { enum: ["EUR", "USD"] }
    },
    dependencies: { total: ["currency"] }
  }
}
const invoices = await db.createCollection("invoices", { validator: invoiceRules })
await invoices.insertOne({ customer: "Ada", coordinates: [13.4, 52.5] })
const ready = await invoices.find(invoiceRules).toArray()
```

Use `db.modifyCollection("invoices", { validator: invoiceRules, validationLevel: "moderate" })` to roll out rules on an existing collection. Moderate validation checks inserts and edits to documents that already satisfy the validator. The default `"strict"` level checks every insert and update. Use `{ bypassDocumentValidation: true }` on an individual write, bulk operation, or output pipeline for an import that needs an exception.

A rejected write returns code `121`. Inspect `error.details.errInfo` in the embedded API or `error.errInfo` on a driver insert error. The report identifies the document, the failing properties and array positions, and the rules that apply. Schema titles and descriptions appear alongside the relevant rules.

### BSON nesting

A stored document can contain fields up to 180 levels deep by default. The root counts as level one. Each nested object or array adds a level for its fields or elements. For example, `{ items: [{ sku: "A1" }] }` reaches level three. Empty containers fit at the deepest field level.

Set `maxBSONDepth` to an integer from 21 through 250 when opening a database, client or server. The default is 200. The engine reserves 20 levels for internal BSON, including command envelopes. For example, `MongoDB.memory({ maxBSONDepth: 120 })` gives stored documents 100 levels. The CLI accepts `--max-bson-depth 120`. Read the active setting with `client.db("admin").command({ getParameter: 1, maxBSONDepth: 1 })`.

Inserts, updates and aggregation writes apply the storage limit even with `bypassDocumentValidation`. Overflow carries code `15`. For batch writes, check the statement index in `writeErrors`. The server checks the command envelope before executing its statements. The standalone BSON helpers use a fixed 200-level limit.

### Storage

| Open a database | Lifetime |
| --- | --- |
| `MongoDB.memory()` or `await MongoDB.open()` | In memory until close |
| `await MongoDB.open("./shop.db")` | Local file across processes and restarts |
| `await MongoDB.open({ indexedDB: "shop" })` | Browser origin across reloads |
| `await MongoDB.open({ storage: adapter })` | Custom adapter implementing the exported Storage interface |

By default, new file and IndexedDB stores encode a complete checksummed BSON snapshot for each successful write. The database and snapshot fit in memory together. Group related writes in a transaction or bulk operation to share a snapshot. Close each database when finished.

#### Store several databases together

Use `EmbeddedClient.open()` to keep named databases, indexes and their shared change history in one atomic revision. Reopen the same source to read the committed data and resume a watch from a saved token.

| Open a client | Storage |
| --- | --- |
| `new EmbeddedClient()` or `await EmbeddedClient.open()` | Memory |
| `await EmbeddedClient.open("./shop.client")` | Local file |
| `await EmbeddedClient.open({ indexedDB: "shop-client" })` | Browser IndexedDB |
| `await EmbeddedClient.open({ storage: adapter })` | Custom adapter |

In snapshot mode, each commit writes a complete client snapshot. Allow space in memory for the live databases, the previous snapshot and the new one. Group related changes in `client.transaction()` for a single save. A custom adapter receives the complete new and previous revisions in `save(data, previous)`. Compare the previous revision and publish the new bytes atomically.

Choose a dedicated file or IndexedDB name for each client. Use `MongoDB.open()` for single-database snapshots and `EmbeddedClient.open()` for client snapshots. Close the owning client when finished.

#### Incremental storage

For frequent small updates, enable incremental storage on a file or IndexedDB store. The first commit writes a full checkpoint. Later commits record changed documents, compressed time-series buckets, collection metadata and new history entries. A transaction spanning databases publishes all these changes together.

```js
import { EmbeddedClient } from "@lakehouse-typescript/mongodb-typescript"

const client = await EmbeddedClient.open({
  path: "./orders.client",
  incremental: { checkpointInterval: 32 }
})
try {
  await client.transaction(async tx => {
    await tx.db("shop").collection("orders").insertOne({ sku: "A1" })
    await tx.db("audit").collection("log").insertOne({ action: "ordered" })
  })
} finally {
  await client.close()
}
```

Use `incremental: true` for the default interval of 64 commits. Both `MongoDB.open()` and `EmbeddedClient.open()` accept the same settings. In the browser, use `await MongoDB.open({ indexedDB: "orders", incremental: true })`. For the server, supply `incremental: true` alongside `path` or `clientPath`, or add `--incremental` to the CLI command.

The interval sets the maximum number of segments to replay, including the checkpoint. Choose a value from 1 through 4,096. Shorter intervals reduce replay work and reclaim space sooner. Longer intervals spread checkpoint writes over more updates. Opening a store verifies checksums, replays changes and rebuilds indexes in memory. Allow room for a complete database and a checkpoint during compaction.

Opening an existing store preserves its storage mode and interval. To switch, open it with `incremental: true` or return to a single snapshot with `incremental: false`. The next successful write saves the new format. Custom adapters use the full snapshot interface.

#### Back up a running database

Call `fsync({ lock: true })` on the open database or client to finish earlier commits and hold a consistent revision. Reads continue while writes through the same client wait. Copy the snapshot file, or copy the manifest and its adjacent `.parts` directory together for incremental storage. Use a fresh destination directory for each backup.

```ts
import { cp, mkdir } from "node:fs/promises"

const client = await EmbeddedClient.open({ path: "orders.client", incremental: true })
try {
  await mkdir("backup")
  await client.fsync({ lock: true, maxTimeMS: 5000 })
  try {
    await cp("orders.client", "backup/orders.client")
    await cp("orders.client.parts", "backup/orders.client.parts", { recursive: true })
  } finally {
    await client.fsyncUnlock()
  }
} finally {
  await client.close()
}
```

Use this example with an incremental store that has published at least one commit. Keep the manifest and its segments together when restoring. Incremental segments may retain earlier versions of documents until the next checkpoint. The adjacent `.lock` directory belongs to the live writer.

Each acquisition increments `lockCount`. Release each lock once. The last unlock resumes waiting writers. A plain `fsync()` waits for previous publications. A lock on an `EmbeddedClient` or any of its databases covers every database sharing its storage, including mounted servers and TTL updates. For a custom adapter, implement `acquireBackup(previous)` and return an asynchronous release function to coordinate independent writers.

Independent file handles and IndexedDB clients report write conflict code 112 while another owner holds the storage reservation. IndexedDB uses Web Locks across tabs and workers where available, with a local registry for environments that supply IndexedDB alone. Open the backup separately and run `validate({ full: true })` on its collections to check the restored data.

With the official driver, use `client.db("admin").command({ fsync: 1, lock: true })` and `client.db("admin").command({ fsyncUnlock: 1 })`. The cluster actions are `fsync` and `unlock`. Keep a connection available for unlocking. `currentOp` reports `fsyncLock` and waiting writers. The server retains a lock across connection changes and releases its own locks during shutdown.

#### File commits and recovery

Use one writer per file on a local filesystem with atomic renames. Each file commit compares the previous snapshot or manifest, flushes a private staging file, and publishes it with a rename. Incremental writes also check the identities and timestamps of existing segments and flush each new segment before publishing its manifest. The file adapter also syncs the parent directory on Unix. Readers opened during a commit see a complete snapshot.

After an interruption, reopen the same path. The last published revision includes the documents, index definitions, and retained change history. The next write reclaims abandoned staging files automatically. A dead process can be recognized immediately on runtimes with process checks. Ordinary staging reservations with a reused or shared process ID, or limited process permissions, become eligible for recovery after two minutes of inactivity. Active backup reservations stay in place until release or confirmed process exit. Recovery revokes the previous writer’s unique staging path before allowing another commit.

The adapter recognizes earlier hard-link locks that refer to the published database or its matching staged snapshot. It preserves unfamiliar lock contents for inspection. Reserve the adjacent `.lock` path for the database and run one version of the engine at a time.

| Write outcome | How to proceed |
| --- | --- |
| Conflict, code 112 | Reopen the file and recheck application state before retrying. Inspect any unfamiliar lock reported by the error. |
| Checksum mismatch on open, code 14 | Keep the damaged file for inspection and restore a verified backup. |
| `FileCommitError`, code 64 with `details.published` | The new revision is visible and directory durability is uncertain. Call `await error.retrySync()` to repeat the directory sync alone. |

For driver transactions, a write concern error with `errInfo.published` means the revision is visible and the directory sync still needs confirmation. Choose the next step based on the server's lifetime.

- **The same server is running.** Retry `commitTransaction()` on the same session. Overlapping retries share the pending commit. The server remembers the latest completed transaction per session in memory for 30 minutes.
- **The server restarted.** Check the stored data before resubmitting work. A fresh application call can apply the change again.

### Logical sessions

Use `db.startSession()` to group collection operations under a logical session ID. Inside `withTransaction()`, use the database passed to the callback for every read and write. Committed change events carry the session ID and transaction number.

```js
import { EmbeddedClient } from "@lakehouse-typescript/mongodb-typescript"

const client = new EmbeddedClient()
const db = client.db("shop")
const session = db.startSession()
try {
  const orders = session.collection("orders")
  await orders.insertOne({ _id: 1, status: "new" })
  await session.withTransaction(async tx => {
    await tx.collection("orders").updateOne(
      { _id: 1 },
      { $set: { status: "paid" } }
    )
  })
  const active = await session.aggregate([
    { $listLocalSessions: {} },
    { $match: { "_id.id": session.id.id } }
  ]).next()
  console.log(active?.lastUse)
  await db.refreshLogicalSessionCache()
  const saved = client.db("config").collection("system.sessions")
  console.log(await saved.aggregate([{ $listSessions: {} }]).toArray())
} finally {
  await session.endSession()
  await db.refreshLogicalSessionCache()
  await client.close()
}
```

Databases in one `EmbeddedClient` share a session cache. `$listLocalSessions` shows activity since the latest refresh. Call `db.refreshSessions([session.id])` to renew a session and `db.endSessions([session.id])` to queue its removal. `session.endSession()` also closes the handle and its open cursors. Use `await db.killSessions([session.id])` to interrupt the current transaction and close cursors while keeping the ID available for future operations. An empty kill list targets every session.

The embedded API publishes the cache on `await db.refreshLogicalSessionCache()`. The local server also refreshes automatically every five minutes. Set `logicalSessionRefreshMillis` in `startServer()` to choose another interval. The `lsidTTLIndex` index on `lastUse` expires stored records after 30 minutes. Use a file-backed `EmbeddedClient` or `clientPath` to keep the config database across restarts. A single application database mount keeps its auxiliary config database in memory.

The driver server accepts `startSession`, `refreshSessions`, `endSessions`, `killSessions`, `killAllSessions` and `killAllSessionsByPattern`. Use the same driver session for each batch of a cursor. Run `$listLocalSessions` on a database and `$listSessions` on `config.system.sessions`. Both accept `{ allUsers: true }` or a `users` array of `{ user, db }` pairs. The loopback server uses the anonymous principal by default. Read `serverStatus.logicalSessionRecordCache` for the active count and the latest refresh statistics.

### Snapshot reads and causal sessions

Use a read-only snapshot session to keep several reads at the same committed revision. The first successful read that returns a snapshot timestamp sets `session.snapshotTime`. A lazy cursor selects its snapshot when you start reading. The session supports `find`, `findOne`, `distinct`, `countDocuments` and read-only aggregation.

```js
const db = MongoDB.memory({ snapshotHistory: { maxVersions: 256 } })
const orders = db.collection("orders")
const session = db.startSession({ snapshot: true })
try {
  await orders.insertOne({ _id: 1, status: "new" })
  const report = session.collection("orders")
  console.log(await report.countDocuments()) // 1
  const atClusterTime = session.snapshotTime
  await orders.insertOne({ _id: 2, status: "paid" })
  console.log(await report.countDocuments()) // 1
  console.log(await orders.countDocuments()) // 2

  const readConcern = { level: "snapshot", atClusterTime }
  console.log(await orders.distinct("status", {}, { readConcern })) // ["new"]
} finally {
  await session.endSession()
  await db.close()
}
```

`db.operationTime` returns the latest committed BSON timestamp. Databases on a single `EmbeddedClient` share a clock, including one timestamp for a cross-database transaction. A regular session tracks its latest operation by default. Pass a timestamp from the same client to `session.advanceOperationTime(time)` to carry a causal dependency between sessions. Choose `{ causalConsistency: false }` for independent operations.

The in-memory snapshot history keeps up to 256 prior revisions with a 64 MiB estimated size target per database or shared client. Set `snapshotHistory.maxVersions` and `snapshotHistory.maxBytes` when opening the database, client or server. A zero limit keeps just the latest revision. Change stream history has its own limits. Reopening a durable database restores the committed timestamp and starts a fresh snapshot history. If a requested revision has expired, code 239 (`SnapshotTooOld`) signals that a report should restart in a new session.

For the Node.js driver, use `startServer({ transactions: true })` and `client.startSession({ snapshot: true })`. Call `await client.connect()` before starting concurrent snapshot sessions so the driver has the server version. The local server returns `operationTime`, `$clusterTime` and snapshot timestamps across cursor batches. It uses one local commit history for read concern levels, including majority and linearizable reads. Standalone mode follows MongoDB's standalone read concern rules.

### Inspect and cancel live operations

Use `db.currentOperations()` for a cursor over live activity. Databases and server listeners attached to one `EmbeddedClient` share operation IDs. Each independent client has its own registry. The snapshot includes driver commands, embedded cursor waits and reads queued behind a pending save.

```ts
const activity = await db.currentOperations({
  idleCursors: true,
  idleConnections: true,
  idleSessions: true,
}).toArray()

const { inprog } = await db.currentOp({
  op: "getmore",
  ns: "shop.events",
  "command.comment": "inventory monitor",
})
const waiting = inprog.find(row => row.active && row.opid !== undefined)
if (waiting?.opid !== undefined) await db.killOp(waiting.opid)
```

The local server supports a collectionless `$currentOp` pipeline on `admin`, plus the `currentOp` and `killOp` commands. For example, `client.db("admin").aggregate([{ $currentOp: { idleCursors: true } }, { $match: { ns: "shop.events" } }])` selects operations and open cursors on the events collection. A cursor appears in its active `getMore` while in use. Between requests it appears as an `idleCursor` with its original command, batch count and document count. Enable `truncateOps` for abbreviated command previews. Comments remain available for filtering.

Read `serverStatus.connections` for current, active and cumulative connection counts. The `metrics.cursor.open` document tracks open cursors, cursors pinned by an active request and those with `noCursorTimeout`. When a cursor closes, its lifetime contributes to one `metrics.cursor.lifespan` bucket. The `moreThanOneBatch` counter includes cursors that reach a second batch and then close.

Use the active operation's `opid` for `killOp`. The cursor's 64-bit `cursorId` identifies it for `getMore` and `killCursors`. Cancellation is cooperative at wait points. Interrupting a pending tailable read or change stream closes that cursor with code 11601 and leaves sibling cursors usable. Cancelling a queued read lets the pending save finish. Synchronous execution runs to the next point where the runtime can process another request.

### Transactions

Use the handle passed to the callback for every operation in a transaction. A successful callback publishes the changes together. Throwing rolls them back. Concurrent commits to the parent database cause a write conflict with code 112.

```ts
await db.transaction(async tx => {
  const inventory = tx.collection("inventory")
  const result = await inventory.updateOne(
    { _id: "paper", units: { $gte: 2 } },
    { $inc: { units: -2 } }
  )
  if (result.matchedCount === 0) throw new Error("Insufficient inventory")
  await tx.collection("orders").insertOne({ item: "paper", units: 2 })
})
```

For an atomic group of updates, run `updateMany()` through the transaction handle and let errors propagate out of the callback. A standalone `updateMany()` commits one document at a time. Earlier changes stay committed if a later document encounters a validation or unique-index error.

### Transactions across databases

Use `EmbeddedClient.transaction()` to commit writes across databases in memory or in a durable client. The callback receives a client with `db()` and `bulkWrite()`. Every database shares the same snapshot, including a database first read late in the callback.

```ts
import { EmbeddedClient } from "@lakehouse-typescript/mongodb-typescript"

const client = await EmbeddedClient.open({ path: "./shop.client" })
try {
  await client.db("shop").collection("stock").updateOne(
    { _id: "paper" },
    { $setOnInsert: { units: 10 } },
    { upsert: true }
  )
  await client.transaction(async tx => {
    const stock = tx.db("shop").collection("stock")
    const sale = await stock.updateOne(
      { _id: "paper", units: { $gte: 2 } },
      { $inc: { units: -2 } }
    )
    if (sale.matchedCount === 0) throw new Error("Insufficient inventory")
    await tx.db("billing").collection("sales").insertOne({ item: "paper", units: 2 })
  })
} finally {
  await client.close()
}
```

For manual control, call `await client.beginTransaction()`, use the returned handle for all operations, and finish with `await handle.commit()` or `await handle.abort()`. Client transactions allow independent edits to separate documents. A concurrent change to a document you write, a conflicting unique key, or a change to the collection definition can cause a write conflict with code 112. Retry the whole transaction from a fresh snapshot. For a storage conflict with `error.details.errInfo.reopenRequired` in the embedded API or `error.errInfo.reopenRequired` in the driver, reopen the store first and recheck application state.

Both client methods accept `{ readConcern: { level: "snapshot" } }` as an options argument. The embedded engine uses one local snapshot for `"local"`, `"majority"` and `"snapshot"`. Use the default `"local"` for explicit collection creation and for indexes on new, empty collections. An insert can create its collection implicitly at all three levels.

A client watch receives the committed events in write order with a shared `clusterTime`, `lsid` and `txnNumber`. Each event has its own resume token.

### Change streams

Call `watch()` on an embedded collection, database, or `EmbeddedClient`. A stream follows committed writes, including transactions. The local server also supports the official driver's collection, database, and client watches.

```ts
const orders = db.collection("orders")
const stream = orders.watch([{ $match: { operationType: "insert" } }])
try {
  await orders.insertOne({ item: "paper", units: 2 })
  const event = await stream.next()
  if (event) {
    console.log(event.fullDocument)
    const checkpoint = event._id
    const resumed = orders.watch([], { resumeAfter: checkpoint })
    await resumed.close()
  }
} finally {
  await stream.close()
}
```

Embedded watches start immediately. `next()` waits for a change, `tryNext()` polls, and `for await` iterates until close or invalidation. Use `startAfter` for an invalidation token or `startAtOperationTime` to replay from a timestamp. Save a resume token after processing its event.

Set `fullDocument: "updateLookup"` to read the current document when consuming an update. For historical images, create the collection with `changeStreamPreAndPostImages: { enabled: true }` and use `fullDocument` or `fullDocumentBeforeChange` with `"whenAvailable"` or `"required"`. Set `showExpandedEvents: true` for collection and index changes, collection UUIDs and disambiguated update paths.

History defaults to 1,024 entries and a 16 MiB size target per database or shared client. Internal entries for collection changes and invalidations count toward the limit. The newest entry is always retained. File and IndexedDB snapshots include this history, which can retain earlier document values after updates and deletes. Configure both limits when opening the database or client.

```ts
const shop = await MongoDB.open({
  path: "./shop.db",
  databaseName: "shop",
  changeHistory: { maxEvents: 4096, maxBytes: 32 * 1024 * 1024 }
})
```

Resume tokens belong to the local history that produced them. When a reader falls behind the retained history, error 286 signals that the consumer should rebuild its view from a fresh snapshot. A file-backed stream follows commits on its open database handle. Reopen the file to read commits from another process.

### Read raw updates

By default, an update event describes changed fields, removed paths and truncated arrays in `updateDescription`. Set `showRawUpdateDescription: true` to read the version 2 delta in `rawUpdateDescription`. Both forms use the same resume token.

```ts
const inventory = db.collection("inventory")
await inventory.insertOne({ _id: "paper", units: 10 })
const stream = inventory.watch([], { showRawUpdateDescription: true })
try {
  await inventory.updateOne({ _id: "paper" }, { $inc: { units: 2 } })
  const event = await stream.tryNext()
  console.log(event?.rawUpdateDescription) // { $v: 2, diff: { u: { units: 12 } } }
} finally {
  await stream.close()
}
```

A document delta groups deletions under `d`, updates under `u` and insertions under `i`. A key such as `sitems` describes nested changes to `items`. Array deltas have `a: true`, with keys such as `u2` for an element, `s2` for a nested change and `l` for a shorter length. An update pipeline can emit a `replace` event with the full document when that representation is more compact.

With the official Node.js driver, pass the option directly to the aggregation stage. The following cursor selects updates that set the existing `units` field to 12.

```ts
const cursor = collection.aggregate([
  { $changeStream: { showRawUpdateDescription: true } },
  { $match: { "rawUpdateDescription.diff.u.units": 12 } }
])
```

Earlier snapshots keep their standard update descriptions. For a history entry that has only the standard description, raw replay reports code 280. Read that entry with a standard watch, then resume the raw stream from its token when the history reaches version 2 deltas.

### Read large change events

A single update can carry the previous document, the updated document, and a description of the changes. Place `$changeStreamSplitLargeEvent` last in the pipeline to receive oversized events in smaller parts. Put filters and projections before this stage to select the fields you need.

```ts
const stream = orders.watch(
  [{ $changeStreamSplitLargeEvent: {} }],
  { fullDocument: "whenAvailable", fullDocumentBeforeChange: "whenAvailable" },
)

for await (const event of stream) {
  if (event.splitEvent) {
    const { fragment, of } = event.splitEvent
    console.log("Part", fragment, "of", of)
  }
  console.log(event)
}
```

Each fragment carries a unique `_id` resume token. Numbering starts at 1. Every top-level field stays together and may appear in any fragment. Keep the data fields from each part, excluding `_id` and `splitEvent`, until you reach `fragment === of`. Smaller events keep their original shape.

Save a partial event together with its latest token to resume mid-event. Reopen the same pipeline and image options with `resumeAfter` set to that token. To checkpoint only complete events, save the last fragment's token after processing the assembled event. Size the history to retain the source event throughout recovery.

The embedded aggregation cursor also accepts a leading `$changeStream` stage. Its first read opens the stream. Use `tryNext()` to start listening before a write, and `close()` to release a pending read. Inspect `db.changeStreamStats` or the local server's `serverStatus().metrics.changeStreams` for split events, oversized failures, and expanded watches.

### Reading a cursor in batches

An embedded `find()` opens a stable snapshot on its first read. Collection scans, index scans and sorted merges read matches on demand. Use `hasNext()` to preview availability, `next()` to consume one result and `toArray()` to collect the remaining results. A loop that exits early closes the cursor. Use `rewind()` to run the query again against a fresh snapshot.

```ts
const recent = db.collection("orders").find({ account: "west" }).sort({ _id: -1 })
for await (const order of recent) {
  if (await handleOrder(order)) break
}
```

With the local server and the Node.js driver, `batchSize` controls how many documents the driver requests at a time. Collection scans resume from the last record. Each index scan resumes from its own last key and record ID. Later batches can include new inserts and updates. A document whose indexed value moves ahead of the cursor can appear again. Use snapshot read concern or a transaction for a consistent view across batches. A transaction also sees its own writes.

An indexed `$or` can visit one branch at a time. A sorted merge keeps one candidate from each active branch and advances the branch that supplied the last result. A covered projection can use an already queued key. When the engine still needs to fetch a document after a write, it checks that the record still has that key. Overlapping branches and multikey scans track record IDs to suppress duplicates.

A blocking sort reads all candidates before returning the first document. With a limit, it keeps up to `skip + limit` candidates in a heap. A pipeline can apply this optimization across projections and computed fields. For repeatable pages when several records have the same value, include a unique final key, such as `.sort({ placedAt: -1, _id: 1 })`. Equal keys can come back in a different order when the limit or index changes.

Views with additional pipeline stages, specialized indexes and time series can also buffer input.

### Inspect query plans

When ordinary indexes compete for a query, the embedded engine runs a bounded trial. The first execution records an inactive plan. A second run within the recorded work budget activates it. A cached scan uses the current query values and the current index snapshot. A large increase in work triggers a new trial.

```ts
const orders = db.collection("orders")
await orders.createIndex({ account: 1 })
await orders.createIndex({ status: 1 })
const query = { account: "west", status: "open" }
await orders.find(query).toArray()
await orders.find(query).toArray()
const plans = await orders.planCacheStats().toArray()
const details = await orders.find(query).explain("allPlansExecution")
```

Use `planCacheShapeHash` to group similar queries and `planCacheKey` to distinguish which indexes can serve them. The local server exposes trial work in `executionStats.allPlansExecution` and alternatives in `queryPlanner.rejectedPlans`. Explain runs an independent trial and preserves existing cache entries.

```ts
await orders.planCacheSetFilter({ query, indexes: ["account_1", { status: 1 }] })
const filters = await orders.planCacheListFilters()
await orders.planCacheClear({ query })
await orders.planCacheClearFilters({ query })
```

An index filter applies to a query shape, including its sort, projection dependencies and collation. It takes priority over a hint. Clearing plans keeps the filters. The driver accepts the same command names and a leading `$planCacheStats` aggregation stage. Each collection keeps up to 5,000 entries and 32 MiB of serialized plan records in memory. Index changes refresh the cache. Reopening the database starts a fresh cache and filter list. The engine assigns its own 64-bit solution identifiers and estimates entry size from the serialized BSON record.

### Inspect query statistics

Query statistics group completed `find` and `aggregate` cursors by query shape and execution options. The cache starts with sampling off. Each embedded client shares one in-memory cache across its databases, and each router has its own cache. Use a positive rate to sample up to that many operations each second, `-1` for every eligible operation and `0` to pause collection while keeping existing entries.

```ts
db.configureQueryStats({ samplesPerSecond: -1, cacheSize: "8MB" })
try {
  await orders.find({ account: "west" }).toArray()
  await orders.find({ account: "east" }).toArray()
} finally {
  db.configureQueryStats({ samplesPerSecond: 0 })
}
for await (const { key, metrics } of db.queryStats()) {
  console.log(key.queryShape, metrics.execCount.toString(), metrics.docsReturned.sum.toString())
}
```

The two account values share one string-shaped predicate. Each entry includes a query shape hash, a key hash, first and latest observation times, execution times, document and index work, and sort and plan counters. A cursor contributes once on exhaustion or close. The cache evicts older entries as it reaches its size limit. Use `cacheSize: "0MB"` to clear the cache and a positive size to enable it again. Use an explicit size in MB or GB for a consistent budget across runtimes.

To share a report with masked namespaces, field paths and index names, supply a private key of at least 32 bytes. Reuse the same key to correlate identifiers across reports. The ordinary view already replaces predicate literals with type placeholders.

```ts
import { Binary } from "@lakehouse-typescript/mongodb-typescript"

const keyBytes = crypto.getRandomValues(new Uint8Array(32))
const masked = await db.queryStats({
  transformIdentifiers: {
    algorithm: "hmac-sha-256",
    hmacKey: new Binary(keyBytes, Binary.SUBTYPE_SENSITIVE),
  },
}).toArray()
```

On the local server, use `setParameter` on `admin` with `internalQueryStatsRateLimit` and `internalQueryStatsCacheSize`. Run a collectionless aggregation on `admin` with `{ $queryStats: {} }` as the first stage. The `queryStatsRead` action permits ordinary reports and `queryStatsReadTransformed` permits masked reports. Inspect cache usage, evictions and rate limiting in `serverStatus().metrics.queryStats`.

### Manage query settings

Use a representative `find`, `aggregate` or `distinct` command to select a query shape. The example below directs matching reads to the account index created above. Each index hint names a database and collection, so a pipeline can also specify indexes for a foreign collection in `$lookup`.

```ts
const representative = {
  find: "orders",
  filter: { account: "west", status: "open" },
  $db: db.databaseName,
}
const rule = await db.setQuerySettings(representative, {
  indexHints: {
    ns: { db: db.databaseName, coll: "orders" },
    allowedIndexes: ["account_1"],
  },
})
const plan = await orders.find({ account: "east", status: "paid" }).explain()
const rules = await db.querySettings({ showDebugQueryShape: true }).toArray()
await db.removeQuerySettings(rule.queryShapeHash)
```

The shape preserves predicate order and BSON literal types. Using strings for both fields lets these two queries share a rule. Choose sample values suitable for storage because the catalog retains the representative command. The returned `queryShapeHash` also accepts updates through `db.setQuerySettings(hash, patch)`. An update merges the supplied fields into the existing settings.

Settings take priority over plan cache filters and hints. Use index names, key patterns or `{ $natural: 1 }` and `{ $natural: -1 }` for collection scans. The planner falls back to ordinary index selection when the requested indexes are unavailable. Use `reject: true` to block matching reads with code 411. Explain remains available for inspecting the shape and settings. For eligible equality joins, `queryFramework: "classic"` selects the pipeline implementation and `"sbe"` allows the embedded engine's optimized join.

An embedded client shares the settings catalog across databases and saves it with the database snapshot. On the local server, start with `transactions: true` to enable the replica set command surface. Run `setQuerySettings` and `removeQuerySettings` on `admin`. Use a collectionless aggregation with a leading `{ $querySettings: { showDebugQueryShape: true } }` to inspect the catalog.

### Analyze a candidate shard key

Start with key characteristics to check cardinality, frequent values, average BSON document size and correlation with insertion order. Create an index whose leading fields match the candidate key. This example works with a small populated collection.

```ts
await orders.createIndex({ account: 1 })
const { keyCharacteristics } = await db.analyzeShardKey(
  "orders",
  { account: 1 },
  { readWriteDistribution: false },
)
```

For a workload study, choose a key with enough distinct values to form 100 ranges. Both key characteristics and read/write distribution are enabled by default. Each distribution reports sample counts by command and, when samples exist, how many operations would reach each range.

```ts
await db.configureQueryAnalyzer("orders", { mode: "full", samplesPerSecond: 5 })
try {
  await orders.findOne({ account: "west" })
  await orders.find({ status: "open" }).limit(10).toArray()
} finally {
  await db.configureQueryAnalyzer("orders", { mode: "off" })
}
const samples = await db.listSampledQueries({ namespace: db.databaseName + ".orders" }).toArray()
const report = await db.analyzeShardKey("orders", { account: 1 })
```

Sampling is best effort. Choose a rate above zero and up to 50 samples per second. Routers share the budget for each collection. Samples retain filter and update values for seven days, so choose suitable data and limit access to the sample catalog. Analysis uses the current collection UUID, keeping each incarnation of a collection separate.

On the local server, use a replica set (`transactions: true`) or a sharded router. Run `configureQueryAnalyzer` and `analyzeShardKey` against `admin` with a fully qualified namespace such as `shop.orders`. To inspect samples, start a collectionless aggregation on `admin` with `{ $listSampledQueries: { namespace: "shop.orders" } }`.

### Sample documents

Use `$sample` to select records at random without replacement. A request larger than the available population returns every input record once. Put a filter first to sample only matching records.

```js
const events = db.collection("events")
const preview = await events.aggregate([{ $sample: { size: 10 } }]).toArray()
const scored = await events.aggregate([
  { $match: { category: "delivery" } },
  { $sample: { size: 5 } },
  { $project: { category: 1, score: { $meta: "randVal" } } }
]).toArray()
```

When the first stage after optimization is `$sample`, a collection with more than 100 records can use a random cursor for up to 5% of its records. The engine draws positions from the record tree and can stop after a requested page. With 100,000 records, the cutoff is 5,000. A larger sample reads the input in full.

Use `aggregate(pipeline).explain("executionStats")` to check the strategy. The embedded plan reports `sample.randomCursor`. The driver shows `MULTI_ITERATOR` and `$sampleFromRandomCursor` for a random cursor. Its input count includes prefetched records. The sample stage reports how many records it passed downstream.

Scan-based samples make a random score available through `$meta: "randVal"` and return the selected records in descending score order. The filtered example above uses this path. Requesting that score on the random cursor path produces MongoDB error 40218.

### Read through a view

Create indexes on the source collection. A view can use the same index for its filter, the caller's sort and the projected fields. Here the index contains everything needed to return the requested page.

```ts
const scores = db.collection("scores")
await scores.createIndex({ team: 1, rank: -1 })
const ranked = await db.createCollection("ranked", {
  viewOn: "scores",
  pipeline: [{ $match: { team: 1 } }]
})
const plan = await ranked.find()
  .sort({ rank: -1 })
  .skip(5)
  .limit(10)
  .project({ _id: 0, team: 1, rank: 1 })
  .explain("executionStats")
console.log(plan.view?.source, plan.indexName, plan.totalDocsExamined)
```

For nested views, the planner combines the view definitions and the caller's query. It can move independent filters and page limits ahead of calculations. A limit in the view still applies before a later filter, so filtering a top-ten view searches only those ten rows. View reads use the view's collation and aggregation projection rules.

The embedded plan identifies the source collection in `view.source` and reports pipeline statistics in `view.pipeline`. With the driver, look for the source in `queryPlanner.namespace`, either at the top level or inside the pipeline's `$cursor` stage. A covered read examines zero source documents.

Embedded view cursors keep their snapshot until you rewind. On the local server, a live index scan can see later inserts and requires the same index when it resumes. A buffered page can finish after the index is dropped.

### Aggregations and indexes

```ts
const orders = db.collection("orders")
await orders.createIndex({ item: 1 })
const plan = await orders.find({ item: "paper" }).explain()
const totals = await orders.aggregate([
  { $group: { _id: "$item", units: { $sum: "$units" } } },
  { $sort: { units: -1, _id: 1 } }
]).toArray()
```

For repeatable group rankings, break ties with the group identifier before applying a limit. Group order can vary between MongoDB processes. This query returns the five most frequent items, with equal counts ordered by item name.

```ts
const popular = await orders.aggregate([
  { $sortByCount: "$item" },
  { $sort: { count: -1, _id: 1 } },
  { $limit: 5 }
]).toArray()
```

The planner uses copy-on-write AVL trees for equality lookups, compound prefixes, ranges, and ordered scans in both directions. It can combine indexes for `$or` branches and deduplicates matching records before applying a limit. It checks whether a query satisfies a partial index filter before choosing that index.

For a query such as `{ 'a.0.x': { $in: [null, 2] } }`, the access plan can change which documents match in MongoDB 8.0.12. An index on `a.0.x` uses the element at position `0`. A collection scan also checks object fields named `0` inside the array, where a missing field can satisfy the null branch. A count that uses only index keys can also differ from a `find()` that checks each document. To apply collection-scan matching consistently, pass `{ hint: { $natural: 1 } }` to reads, counts, updates, and deletes.

An indexed `$expr` comparison can use a literal, a command variable or a constant calculation on either side of `$eq`, `$gt`, `$gte`, `$lt` or `$lte`. Expression comparisons use BSON type order across the interval. For example, a string sorts above a number. Ordinary field comparisons use type brackets. The planner intersects `$and` ranges and combines overlapping `$or` ranges, then checks the original expression against each candidate document. This final check distinguishes a missing value from an explicit `null` even when they share an index key.

Use `min()` and `max()` with an index hint to read a half-open interval. List every index field in key order. The scan starts at the lower bound and stops before the upper bound. For a descending field, larger values come first.

```ts
await orders.createIndex({ account: 1, units: -1 }, { name: "byUnits" })
const keys = await orders.find()
  .hint("byUnits")
  .min({ account: "west", units: 20 })
  .max({ account: "west", units: 5 })
  .returnKey(true)
  .toArray()
```

This reads index entries for the west account with more than 5 and at most 20 units. A filter on the same cursor checks the stored document within that interval. The embedded cursor and the local server also accept `min`, `max`, `returnKey`, and `showRecordId` as find options. With compound bounds, MongoDB 8.0.12 treats identical endpoint values for a sort field as fixed, even when an earlier field varies. The engine follows that ordering for explicitly bounded scans.

`returnKey(true)` returns the index entry that selected each document. A collection scan returns an empty object for each match. Use `showRecordId(true)` to add the local `$recordId`. Ordinary collections use a BSON `Long` allocated on insert. Clustered collections use BSON `Binary` derived from the key. String record IDs use UTF-8 key bytes, including for locale-aware comparisons. Updates and snapshot reloads preserve record IDs. Use `_id` for application identity.

```ts
const page = await orders.find({ account: "west" })
  .hint("byUnits")
  .sort({ units: -1 })
  .project({
    item: 1,
    entry: { $meta: "indexKey" },
    record: { $meta: "recordId" },
    position: { $meta: "sortKey" }
  })
  .limit(5)
  .toArray()
```

A leading aggregation `$project` can read the same scan metadata. Place the record ID projection directly after the initial `$match` to retain it before sorting or pagination. Use simple collation when comparing returned key bytes across engines. Locale-aware string indexes expose the local string value, while MongoDB can return encoded collation keys.

A hashed index supports equality lookups on one field, including as part of a compound key. Use ordinary ascending or descending fields for range filters and sorting. Each indexed path in a hashed index takes a single value.

```ts
await orders.createIndex({ account: "hashed", placedAt: -1 })
const recent = await orders.find({ account: "west" })
  .sort({ placedAt: -1 })
  .limit(5)
  .toArray()
const keys = await orders.aggregate([
  { $project: { account: 1, key: { $toHashedIndexKey: "$account" } } }
]).toArray()
```

`$toHashedIndexKey` returns a signed BSON `Long`. Several values can share an index key. For example, the doubles `1.1` and `1.7` both map to the key for `1`. The engine checks the original document after the index lookup. Use a consistent BSON numeric type for fractional keys. MongoDB truncates doubles and rounds Decimal128 values to the nearest even integer at ties, so the same fraction can reach different index entries depending on its BSON type.

For a locale-aware index, the embedded engine uses one representative key for each group of equivalent strings. This preserves equality within the active collation. Use simple collation for matching hash bounds across servers.

Use a wildcard index when documents have different sets of fields. For example, a store can query products by screen size, fabric, or any other attribute that appears later. A scoped wildcard indexes the leaves under one path. A compound index can put a shared field such as `tenant` first.

```ts
const products = db.collection("products")
await products.createIndex({ tenant: 1, "attributes.$**": 1 })
await products.insertOne({
  tenant: "west",
  attributes: { color: "blue", sizes: ["S", "M"] }
})
const medium = products.find({ tenant: "west", "attributes.sizes": "M" })
console.log(await medium.toArray())
```

Use `{ "$**": 1 }` for all fields except `_id`. The `wildcardProjection` option selects the paths to index. For example, `{ wildcardProjection: { attributes: 1, labels: 1 } }` includes two subtrees. For compound indexes with `"$**"`, give the ordinary fields their own space by excluding them from the wildcard projection. Choose single-valued fields for those ordinary keys.

An execution plan shows the indexed path in `$_path` and the selected field in the next key. Arrays can contribute several keys per document. Each matching document appears once. Queries that can match a missing field, such as `{ color: null }`, can use a full scan. The engine checks the stored document when a projection can turn a nonempty object into `{}`. This keeps equality and counts consistent with a full scan. MongoDB 8.0.12 can match the projected empty object in that case.

A covered query reads its result directly from index keys. Include the filter, sort, and output fields in the index. Set `_id: 0` when the output only needs fields from a secondary index.

```ts
await orders.createIndex({ item: 1, units: -1 }, { name: "byItem" })
const largest = orders.find({ item: "paper" })
  .sort({ units: -1 })
  .project({ _id: 0, units: 1 })
  .limit(5)
const stats = await largest.explain("executionStats")
console.log(stats.indexName, stats.covered, stats.totalDocsExamined)
console.log(await largest.toArray())
```

For a covered scan, `covered` is true and `totalDocsExamined` is zero. The driver exposes the projection above `IXSCAN` in the winning plan. The planner also considers a leading aggregation `$match`, `$sort`, `$skip`, `$limit`, and `$project` for index-only execution. Multikey indexes can supply scalar fields alongside an array filter.

When index keys establish every filter condition and supply the requested order, the planner can apply `skip` before reading full documents. Look for `skipBeforeFetch` in execution statistics. For example, skipping four matches and returning the next three can examine seven keys and fetch three documents.

For a sorted query with several equality values, the engine can merge ordered index scans. For example, the following index provides the five largest orders across two items. Including `_id` in the sort gives equal quantities a consistent order.

```ts
await orders.createIndex({ item: 1, units: -1, _id: 1 })
const page = orders.find({ item: { $in: ["paper", "pen"] } })
  .sort({ units: -1, _id: 1 })
  .limit(5)
const plan = await page.explain("executionStats")
console.log(plan.stage, plan.inputStages, plan.totalKeysExamined)
```

`SORT_MERGE` keeps one candidate from each ordered input. It advances the input that supplied the latest result and stops when the page is full. An `$or` query can use a different index for each branch. Overlapping branches and multikey entries contribute each matching record once. The planner expands up to 200 equality combinations and uses a separate sort for larger expansions.

Index entries represent a missing field with a null key. A covered projection can therefore return `null` for an absent field. Use `.hint({ $natural: 1 })` to preserve the original document shape when that distinction matters.

Use `countDocuments()` for a filtered count, including inside a driver transaction. Its `skip` accepts a nonnegative integer and its optional `limit` accepts a positive integer. The equivalent aggregation uses `$match`, pagination, and a group that adds one per document.

```ts
await orders.createIndex({ region: 1, units: -1 })
const filter = { region: "west", units: { $gte: 10 } }
const total = await orders.countDocuments(filter)
const pageSize = await orders.countDocuments(filter, { skip: 20, limit: 10 })
const plan = await orders.explainCount(filter)
console.log(total, pageSize, plan.stage, plan.nCounted, plan.totalDocsExamined)
```

`count()` and `explainCount()` follow the legacy server command. A zero limit counts every remaining match, and a negative limit uses its absolute value. An empty filter with the default plan uses the collection’s stored size (`RECORD_STORE_FAST_COUNT`). For a single exact index interval, `COUNT_SCAN` can use subtree totals to count duplicate keys and whole ranges. For multikey indexes the engine counts each document once. Explain reports logical keys examined, including the final end-of-range check for an exhausted legacy count scan.

Use `distinct()` to list the unique values of a field. A `DISTINCT_SCAN` can jump from one value to the next in an index, even when many records share the same value.

A leading `{ $group: { _id: "$region" } }` can use the same scan when a suitable index starts with the scalar field `region`. An optional `$match` on that field can narrow the scan. Check `explain("executionStats")` for the index name and the number of keys and documents examined. Array-valued group keys retain the entire array. A pipeline sort on `_id` alone compares these arrays as whole BSON values.

```ts
await orders.createIndex({ region: 1, item: 1 })
const region = { region: "west" }
const items = await orders.distinct("item", region)
const stats = await orders.explainDistinct("item", region)
console.log(items, stats.stage, stats.totalKeysExamined, stats.totalDocsExamined)
```

The official driver can request the same plan with `collection.distinct("item", region, { explain: "executionStats" })`. Scan counts describe the input to the final set of values. For example, two regions can contribute the same item twice and the returned array includes it once.

An indexed distinct scan can represent a missing field as `null` and an empty array as BSON `undefined`. Use `{ hint: { $natural: 1 } }` to read the fields directly from documents. When an array filter selects a document, distinct includes the other elements of its matching array as well.

For an array of line items, use `$elemMatch` to require the SKU and quantity on the same line. A compound multikey index keeps each line’s values together.

```ts
await orders.createIndex({ "lines.sku": 1, "lines.qty": -1 }, { name: "line" })
const filter = { lines: { $elemMatch: { sku: "A", qty: { $gte: 3 } } } }
const stats = await orders.find(filter).hint("line").explain("executionStats")
console.log(stats.totalKeysExamined, stats.totalDocsExamined, stats.multiKeyPaths)
console.log(await orders.validate())
```

Use `$all` with a separate `$elemMatch` for each requirement when different lines can satisfy them. This query finds orders with at least three units of A on one line and at least one unit of B on another.

```ts
const bundles = await orders.find({
  lines: {
    $all: [
      { $elemMatch: { sku: "A", qty: { $gte: 3 } } },
      { $elemMatch: { sku: "B", qty: { $gte: 1 } } }
    ]
  }
}).toArray()
```

For nested arrays, place `$elemMatch` on the array whose elements must satisfy all conditions. For example, `{ "shipments.lines": { $elemMatch: { sku: "A", qty: 3 } } }` lets a compound index on `shipments.lines.sku` and `shipments.lines.qty` use both values together. A separate outer `$elemMatch` on `shipments` can also require a carrier on that shipment. Use `explain("executionStats")` to inspect the index bounds and the number of documents each form examines.

Use `.sort({ createdAt: -1, _id: 1 })` for a stable order with a unique tie breaker. By default, results follow the chosen scan order. Use `.hint({ $natural: 1 })` for forward record order. An explicit sparse or partial index hint limits results to records in that index.

`db.modifyCollection("orders", { index: { name: "line", hidden: true } })` hides the index from the planner. Writes keep hidden indexes up to date and enforce their unique constraints. Set `hidden` to `false` to make the index available again.

Set a collection default with `db.createCollection("people", { collation: { locale: "en", strength: 2 } })` for case-insensitive comparisons. Indexes inherit the collection default. Use `.collation({ locale: "simple" })` for binary comparison on an individual query. Locale comparisons use the runtime’s `Intl.Collator`. The available locales and details of ordering depend on its ICU data.

Aggregations include joins, facets, grouping, projection, array expressions, and output with `$merge` and `$out`. A leading match and sort can use an index. Calling `explain()` on an output pipeline leaves its destination unchanged.

### Filter nested documents with `$redact`

Each document can decide which of its children to show. This pipeline removes private sections, including documents inside nested arrays. It keeps public sections intact and examines the children of every other document.

```ts
const visible = await db.collection("reports").aggregate([
  {
    $redact: {
      $switch: {
        branches: [
          { case: { $eq: ["$visibility", "private"] }, then: "$$PRUNE" },
          { case: { $eq: ["$visibility", "public"] }, then: "$$KEEP" },
        ],
        default: "$$DESCEND",
      },
    },
  },
]).toArray()
```

`$$ROOT` points to the original input document for this stage. `$$CURRENT` and paths like `$visibility` refer to the document under review. A `$$KEEP` decision includes all descendants. Use `$$DESCEND` wherever the children need their own checks.

`$$NOW` and `$$CLUSTER_TIME` stay fixed throughout an operation, including its views and join pipelines. The logical timestamp follows committed changes and is shared across databases on the same embedded client. Local sessions expose an empty `$$USER_ROLES` array. Command-level `let` expressions can use earlier bindings in declaration order.

### Rank documents with a text index

Create one text index per collection. Include each searchable field in the same index and use `weights` to give matches in some fields more influence. This example ranks a title match above the same word in the body.

```ts
const articles = db.collection("articles")
await articles.createIndex(
  { title: "text", body: "text" },
  { name: "articles_by_word", weights: { title: 4 }, default_language: "english" },
)
await articles.insertMany([
  { title: "Coffee beans", body: "A guide to roasting" },
  { title: "Breakfast", body: "Coffee and toast" },
  { title: "Coffee by the cup", body: "Decaf options" },
])

const filter = { $text: { $search: "coffee -decaf" } }
const score = { $meta: "textScore" } as const
const ranked = await articles.find(filter)
  .sort({ score, _id: 1 })
  .project({ title: 1, score })
  .toArray()
```

The search above returns “Coffee beans” first, then “Breakfast”. The minus sign excludes the article that mentions decaf. Use `$search: '"coffee beans"'` for a phrase. Space-separated terms match any of the terms, and each quoted phrase must occur in a searchable string. A secondary sort on `_id` gives tied scores a stable order.

Start an aggregation with `$match` to use the text index. Read the relevance score with `$meta` in later projections, expressions, and sort stages.

```ts
const best = await articles.aggregate([
  { $match: filter },
  { $sort: { score, _id: 1 } },
  { $limit: 5 },
  { $project: { title: 1, score } },
]).toArray()
```

Use `{ "$**": "text" }` to search strings throughout a document. A compound index such as `{ tenant: 1, body: "text" }` uses the equality condition on `tenant` to select that tenant’s index entries. The engine combines weights from matching terms and checks the original strings for phrases and exclusions. Inspect `.explain("executionStats")` for the parsed search terms, index prefix, and examined keys and documents.

The default language is English. Set `default_language` on the index, `language_override` to choose the document field that supplies a language, and `$language` on a search to choose the query language. Use `"none"` to keep stop words and original word endings. Version 3 folds case and diacritics by default. Set `$caseSensitive` or `$diacriticSensitive` to `true` for stricter matching.

The package bundles [Snowball 2.2.0](https://snowballstem.org/) stemmers for 15 languages under the BSD license. Its stop-word tables use [stopwords-iso](https://github.com/stopwords-iso/stopwords-iso) candidates checked against MongoDB 8.0.12. The generated modules carry their license notices and work offline.

### Search by location

Store longitude first and latitude second in a GeoJSON point. A `2dsphere` index supports nearest-neighbor searches over the globe. With a GeoJSON origin, `$minDistance`, `$maxDistance`, and the returned distance use meters.

```ts
const places = db.collection("places")
await places.createIndex({ location: "2dsphere" })
await places.insertMany([
  { name: "Library", location: { type: "Point", coordinates: [13.39, 52.52] } },
  { name: "Market", location: { type: "Point", coordinates: [13.41, 52.51] } },
])
const origin = { type: "Point", coordinates: [13.4, 52.52] }
const closest = await places.find({
  location: { $near: { $geometry: origin, $maxDistance: 1500 } },
}).limit(5).toArray()

const distances = await places.aggregate([
  {
    $geoNear: {
      near: origin,
      key: "location",
      distanceField: "km",
      distanceMultiplier: 0.001,
      includeLocs: "matchedLocation",
      maxDistance: 1500,
    },
  },
  { $limit: 5 },
]).toArray()
```

Start the pipeline with `$geoNear` to return the distance alongside each result. Its `query` option filters documents before selecting the nearest matches. The distance multiplier applies to the output after filtering. For a time-series collection, use points for indexed measurements, specify `key`, and follow the stage with `$match` for additional filters.

Use `$geoWithin` for containment and `$geoIntersects` for overlap. Both accept GeoJSON polygons through `$geometry`. For a spherical search with legacy coordinates, `$nearSphere` and `$centerSphere` use radians.

```ts
const nearby = await places.countDocuments({
  location: { $geoWithin: { $centerSphere: [origin.coordinates, 1500 / 6378100] } },
})
```

For a flat coordinate system, store `[x, y]` pairs, create a `2d` index, and use `{ position: { $near: [0, 0], $maxDistance: 20 } }` to search in the original units. The `min`, `max`, and `bits` index options control the coordinate range and cell precision.

The embedded engine stores point cells in Morton order and visits the nearest candidate cells first. A limit allows the search to stop once every remaining cell is farther away than the current results. Lines and polygons use a separate range that the engine checks for crossing edges and interior matches. Use `.explain("executionStats")` to see the chosen index and the number of documents examined. For a stable order among equal distances, follow `$geoNear` with a sort on the distance field and `_id`.

### Check collection integrity

Use `validate()` to compare stored records with index entries. Each report includes the namespace, collection UUID, errors, warnings and repair status. Use `metadata: true` for a quick catalog check. A full scan also verifies BSON, tree structure and time-series bucket contents.

```ts
const catalog = await orders.validate({ metadata: true })
const report = await orders.validate({ full: true })
console.log(catalog.uuid, report.valid, report.nrecords, report.keysPerIndex)
console.log(report.nNonCompliantDocuments, report.warnings)
```

`valid` describes structural integrity. Schema and BSON conformance warnings contribute independently to `nNonCompliantDocuments`. Time-series collections report physical bucket and index counts. Use `enforceFastCount: true` for a read-only comparison with stored counts and sizes.

Standalone validation can refresh stale multikey paths and stored data sizes. Use `await orders.validate({ repair: true })` to rebuild damaged index entries from the original documents. Repairs publish together after a successful check. Conflicting unique values remain available for review. The report includes counts for repaired entries and bounded samples of outstanding damage.

On a local server started with `transactions: true`, background validation reads the latest checkpoint. The server captures checkpoints every minute. To include the latest committed writes, request a checkpoint first with the official driver.

```ts
await client.db("admin").command({ fsync: 1 })
const checkpoint = await client.db("shop").command({ validate: "orders", background: true })
console.log(checkpoint.readTimestamp, checkpoint.nrecords)
```

### Rebuild collection indexes

Use `reIndex()` on an embedded collection to rebuild all its indexes from the stored documents. Schedule the operation when writes can wait. Each index scans the collection, and both generations of the index trees occupy memory until the new catalog is published and earlier readers finish.

```ts
const orders = db.collection("orders")
const result = await orders.reIndex()
console.log(result.nIndexesWas, result.nIndexes)
console.log(result.indexes.map(index => index.name))
```

The rebuild publishes every replacement together and keeps the collection UUID. A failed build or save leaves the previous indexes available. A successful rebuild resets index usage counters and clears cached plans. Clustered collections retain their primary storage and rebuild their secondary indexes. For a time series named `readings`, use `db.collection("system.buckets.readings").reIndex()`.

Pass `maxTimeMS` to set a deadline. Embedded callers can also pass an `AbortSignal`. Use a comment to find the operation with `currentOp` and cancel it with `killOp`. Cancellation covers time in the write queue and the index scan. Once storage starts saving, the operation returns the outcome of that save.

```ts
const controller = new AbortController()
const rebuild = orders.reIndex({
  signal: controller.signal,
  maxTimeMS: 30_000,
  comment: "orders maintenance"
})
// A cancel button can call controller.abort() while the rebuild runs.
await rebuild
```

On a standalone server, send `await db.command({ reIndex: "orders" })` with the Node.js driver. The `reIndex` privilege allows maintenance on a chosen collection. Open a fresh query after rebuilding an index used by an active cursor. MongoDB reports code 175 (`QueryPlanKilled`) when that cursor requests another batch.

Run `npm run test:reindex` to compare the local server with MongoDB 8.0. Add `-- --auth`, `-- --replica-set` or `-- --sharded` to check privileges and command availability.

### Compare database contents

Use `dbHash()` to compare a database with a restored copy. Each call reads one committed version, including when another write finishes during the scan. Pass collection names to limit the work. An omitted or empty list selects all eligible collections.

```ts
const options = { collections: ["orders", "customers"] }
const before = await db.dbHash(options)
const after = await restored.dbHash(options)
for (const name of options.collections) {
  const original = before.collections[name]
  const copy = after.collections[name]
  console.log(name, original !== undefined && original === copy)
}
console.log(before.md5, after.md5)
```

Check the returned collection names alongside `md5`. The combined checksum uses the collection checksums in name order. A rename can preserve that value. Compare `uuids` to check collection identity and `capped` to see which collections have size limits. Use these checksums for consistency checks and `validate()` for index integrity.

Ordinary collections use BSON documents in `_id` index order. Views contribute their definitions through `system.views`. For time-series data, select the physical name, such as `system.buckets.events`. Independent imports can generate different bucket IDs even for identical measurements.

Use local read concern outside a transaction. Pass `maxTimeMS` to bound the scan and `comment` to find it in `currentOp()`. The driver accepts both `dbHash` and `dbhash`. The `read` role includes the database-wide `dbHash` privilege, which also applies to filtered checks.

```ts
const report = await client.db("shop").command({
  dbHash: 1, collections: ["orders"], maxTimeMS: 5000, comment: "check restored orders"
})
console.log(report.collections.orders, report.timeMillis)
```

### Measure an indexed range and plan splits

Use `dataSize()` to count documents and measure their BSON size in bytes. In index order, the range includes `min` and stops before `max`. For ascending keys, you can omit `keyPattern` and use the field order in `min`.

```ts
await orders.createIndex({ tenant: 1, sequence: 1 })
const range = {
  keyPattern: { tenant: 1, sequence: 1 },
  min: { tenant: 42, sequence: 0 },
  max: { tenant: 42, sequence: 5000 }
} as const

const exact = await orders.dataSize(range)
const estimate = await orders.dataSize({ ...range, estimate: true })
if (exact.numObjects > 0) {
  const { splitKeys } = await orders.splitVector({ ...range, force: true })
  console.log(exact.size, estimate.size, splitKeys)
}
```

For a bounded measurement, use a visible, non-sparse, non-partial index with simple collation and single-valued keys. A matching compound index can include extra fields at the end. Range estimates multiply the indexed count by the collection's average document size rounded down to whole bytes. A whole-collection estimate returns the stored totals directly. Exact scans and bounded estimates include the first document that exceeds `maxObjects` or `maxSize` in bytes and set `maxReached: true`.

`splitVector()` suggests boundaries and leaves the data in place. Use `force: true` for a split near the middle, or set `maxChunkSize` in MiB or `maxChunkSizeBytes` in bytes for a target between 1 and 1024 MiB. Use `maxChunkObjects` to cap the object count per interval and `maxSplitPoints` to limit the number of suggestions. Both range methods accept `maxTimeMS`.

With the official driver, pass a fully qualified namespace. For physical time-series measurements, use the bucket namespace, such as `shop.system.buckets.events`. Grant `find` for measurements and `splitVector` for split planning on the target collection.

```ts
const admin = client.db("admin")
await admin.command({ dataSize: "shop.orders", ...range })
await admin.command({ splitVector: "shop.orders", ...range, maxChunkSize: 64 })
```

### Inspect index use and storage

Start an aggregation with `$indexStats` to see which indexes queries and updates use. Each executed plan counts once per index, including plans with several branches on the same index. Use `explain()` to inspect a plan while keeping the usage counters unchanged. Each index tracks its own start time. Reopening the database, rebuilding an index, or changing its visibility starts a new observation period.

```ts
const usage = await orders.aggregate([
  { $indexStats: {} },
  { $project: { name: 1, operations: "$accesses.ops", since: "$accesses.since" } },
  { $sort: { operations: -1 } }
]).toArray()

const sample = await orders.aggregate([
  { $collStats: {
    count: {},
    storageStats: { scale: 1024 },
    queryExecStats: {},
    latencyStats: { histograms: true }
  } }
]).next()

console.log(usage, sample?.queryExecStats.collectionScans)
console.log(await orders.stats(), await db.stats({ scale: 1024, freeStorage: true }))
```

`$collStats` reports collection scans, counts, and operation latency in microseconds. The embedded host is `embedded`. The local server reports its loopback address and port. The official driver also supports the `collStats` and `dbStats` commands.

Storage statistics measure logical BSON bytes. Each index entry contributes its encoded key tuple and an eight-byte record locator. The first size request after a key change measures that index and caches the result. Time-series storage uses packed buckets. Database totals include view definitions. A scale of 1024 reports KiB, with collection sizes rounded down and database totals retaining fractional units. These figures describe the data held by the engine. File snapshots also include metadata and retained change history.

For a file-backed database, `fsUsedSize` and `fsTotalSize` report usage and capacity of its filesystem in the requested units. Memory stores, empty database catalogs and runtimes without filesystem statistics return zero. A router adds the member readings, so shards on a shared disk each contribute that disk’s capacity.

### List databases and collections

Use `client.listDatabases()` on an `EmbeddedClient`. With the Node.js driver, use `client.db().admin().listDatabases()`. Both return committed databases in name order. Creating an empty collection adds its database to the catalog.

```ts
const inventory = await client.listDatabases({
  filter: { name: /^shop/, sizeOnDisk: { $gte: 0 } }
})
console.log(inventory.databases, inventory.totalSize, inventory.totalSizeMb)

const views = await client.db("shop")
  .listCollections({ type: "view" }, { nameOnly: true })
  .toArray()
console.log(views)
```

The size fields use 64-bit integers. Each database contributes the logical BSON and index bytes from its unscaled `db.stats().totalSize`. Totals cover the matching databases, with `totalSizeMb` rounded down to whole MiB. Set `nameOnly: true` to skip size calculations. Filters apply to the fields in the selected output. A name-only database row contains `name`, while a name-only collection row contains `name` and `type`.

Full collection listings include collection options, read-only status, UUIDs for physical collections and the default index definition where present. A rename within the same database preserves the UUID. Query `db.collection("system.views")` for the definitions of views and time-series collections. The catalog keeps its identity when the last view is removed. Use `createCollection()`, `modifyCollection()` and `dropCollection()` to manage definitions.

### Inspect the cluster catalog

Use `db.listClusterCatalog()` in the embedded API to get a typed cursor over the database’s collections, views and time-series buckets. Run it on `client.db("admin")` to list namespaces across databases. The same aggregation pipeline works with the embedded API and the Node.js driver.

```ts
const inventory = await client.db("admin").aggregate([
  { $listClusterCatalog: { tracked: true, shards: true, balancingConfiguration: true } },
  { $match: { db: "shop" } },
  { $sort: { ns: 1 } }
]).toArray()

for (const row of inventory) console.log(row.ns, row.type, row.shards)
```

Each entry includes the namespace, database, collection metadata and `sharded` flag. Sharded entries also include the shard key. Request `shards` for the current owners, `tracked` for routing catalog membership and `balancingConfiguration` for the balancing and migration settings, automatic merging and chunk size in MiB. Standalone databases report `[null]` for the owner list.

Run the stage first in a database pipeline outside a transaction. Database listings use the `listCollections` privilege on that database. On `admin`, use the cluster-level `listClusterCatalog` privilege, included in `clusterMonitor`. A router reads collection metadata and placement from the same committed revision. Filters, projections, grouping and sorting can run with metadata alone.

### Protect an operation with a collection UUID

Use the UUID from `listCollections()` when a job must act on the same physical collection it inspected earlier. A rename within the database keeps its UUID. A collection created later under the original name receives a fresh UUID.

```js
const items = db.collection("items")
const entry = await db.listCollections({ name: "items" }).next()
if (entry?.info.uuid) {
  const guard = { collectionUUID: entry.info.uuid }
  const rows = await items.find({ ready: true }, guard).toArray()
  await items.updateMany({ ready: true }, { $set: { checked: true } }, guard)
  console.log(rows.length)
}
```

Each operation checks the UUID in its own read snapshot or write queue. A mismatch raises code 361 (`CollectionUUIDMismatch`). The embedded error's `details.actualCollection` gives the new name in the same database, or `null` when the UUID is absent. A snapshot session continues to see the identity in its pinned catalog. Use a transaction when the documents must also stay consistent across steps.

Pass the same option to embedded finds, aggregation pipelines, `countDocuments()`, inserts, updates, replacements, deletes, find-and-modify methods, index creation and removal, `modifyCollection()` and drops. Collection bulk writes take one guard for the whole batch. For `EmbeddedClient.bulkWrite()`, set `collectionUUID` on each model that needs a check.

With the Node.js driver, send `collectionUUID` in a command such as `db.command({ find: "items", filter: {}, collectionUUID })`. For the `bulkWrite` command it belongs in each relevant `nsInfo` entry. Inspect the write errors in batch replies. Use a client that permits commands outside strict Stable API v1 for these checks.

Run `npm run test:collection-uuid` and `npm run test:collection-uuid -- --sharded` to compare command results with MongoDB 8.0.

### Follow a collection across renames

Use `collectionByUUID()` to keep reading the same physical collection after a rename within a database. The handle supports finds, counts, distinct values, query plans and index listings. It resolves the UUID when a read starts, so a lazy cursor created before a rename can open under the new name.

```js
const entry = await db.listCollections({ name: "items" }).next()
if (entry?.info.uuid) {
  const reader = db.collectionByUUID(entry.info.uuid)
  await db.collection("items").rename("archive")
  const rows = await reader.find({ ready: true }).toArray()
  console.log(rows.length)
}
```

A new collection named `items` gets its own UUID. If the original is dropped, a fresh read returns code 26 (`NamespaceNotFound`). Use `session.collectionByUUID(id)` in a snapshot session to keep reading the catalog and documents from the same point in time. A time series exposes its physical UUID through the `system.buckets.` collection.

With the Node.js driver on a direct connection, use `db.command({ find: id, filter: { ready: true } })`. The `count`, `distinct` and `listIndexes` commands also accept a BSON UUID. For `getMore`, use the collection name from the returned cursor namespace. With authorization enabled, grant `useUUID` on the cluster and `find` or `listIndexes` on the resolved collection. Use collection names through a sharded router.

Run `npm run test:read-by-uuid` to compare these commands with MongoDB 8.0. Add `-- --auth` for role checks or `-- --sharded` for router behavior.

### Rename or move a collection

For a new name in the same database, use `const orders = await db.collection("drafts").rename("orders")`. To move a collection between databases on the same client, use fully qualified names.

```ts
const archive = await client.renameCollection("shop.orders", "history.orders")
console.log(await archive.countDocuments())
```

The driver equivalent runs on the admin database.

```ts
await client.db("admin").command({
  renameCollection: "shop.orders",
  to: "history.orders"
})
```

An existing destination is protected by default. Set `dropTarget: true` to replace it. For a rename within one database, you can pass the source UUID as `collectionUUID` and the expected destination UUID as `dropTarget`. A mismatch returns code 361 and identifies the expected and actual collections.

A cross-database move gives the destination a fresh UUID and record IDs. It copies documents in natural order and rebuilds the indexes with the source settings. Allow memory for the original collection, the copy and the retained change history. The embedded engine publishes both database changes in one save. Use ordinary collections in application databases and run the move outside driver transactions.

A client watch can observe the temporary collection in the destination database, the copied inserts, the final rename and the source drop. Set `showExpandedEvents: true` to include collection and index creation. Source and destination collection watches receive an invalidation after their respective drop or rename event. A failed copy can leave a history of the temporary work and cleanup while both original collections stay intact.

A driver cursor can read documents it has already received. When the next batch needs a collection that moved or an index that was dropped, the server reports `QueryPlanKilled` (175). Open a new cursor on the destination to continue reading there. Embedded `find()` cursors keep their materialized results until closed or rewound.

### Write aggregation results

Use `$merge` to update individual documents. This example adds each incoming amount to the stored total for its account. The first write for an account inserts the incoming document. Call `.toArray()` to execute the pipeline.

```ts
const totals = db.collection("totals")
await totals.createIndex({ account: 1 }, { unique: true })

await db.aggregate([
  { $documents: [{ account: "a", cents: 250 }, { account: "a", cents: 125 }] },
  { $merge: {
    into: "totals",
    on: "account",
    let: { amount: "$cents" },
    whenMatched: [{ $set: { cents: { $add: ["$cents", "$$amount"] } } }],
    whenNotMatched: "insert"
  } }
]).toArray()

console.log((await totals.findOne({ account: "a" }))?.cents) // 375
```

The default merge key is `_id`. For a custom key, create a unique index on the same fields with the aggregation’s collation. A matching pipeline reads the stored document through `$field` and the incoming document through `$$new.field` by default. Explicit `let` expressions read the incoming document.

`$merge` prepares keys and variables in batches. Local writes use a 16 MiB batch budget and a maximum of 100,000 operations. The byte budget includes the update and its per-document variables. A preparation error leaves earlier batches in place. When an individual write fails, the other writes in its batch still run. Check the stored results before retrying an increment.

Use `$out` to replace a collection atomically while retaining its indexes and validation rules. Readers keep seeing the previous collection until the replacement succeeds. Collection watchers receive a rename followed by invalidation. Database watchers can also follow writes to the temporary collection.

```ts
await totals.aggregate([{ $match: { cents: { $gt: 0 } } }, { $out: "positiveTotals" }]).toArray()
```

Run output stages at the end of a pipeline outside transactions. With `EmbeddedClient` or a multi-database server, use `{ db: "reports", coll: "totals" }` as the value of `$out` or `$merge.into` to write into another database on the same client. A single database handle supports its own collections.

### Cluster a collection by _id

Create a [clustered collection](https://www.mongodb.com/docs/v8.0/core/clustered-collections/) when a common query reads a range of IDs. The primary tree supplies natural order, forward and reverse range scans, and the order of rows with equal secondary keys. The engine keeps numeric handles internally for snapshots and replication.

```js
const visits = await db.createCollection("visits", {
  clusteredIndex: { key: { _id: 1 }, unique: true, name: "byTime" },
  expireAfterSeconds: 86400
})
const end = Date.now()
await visits.insertMany([
  { _id: new Date(end), page: "contact" },
  { _id: new Date(end - 1000), page: "home" }
])
const range = { _id: { $gte: new Date(end - 60000), $lt: new Date(end) } }
console.log(await visits.find(range).toArray()) // the home visit
console.log((await visits.find(range).explain("executionStats")).stage) // CLUSTERED_IXSCAN
```

Choose a unique timestamp for each visit when using Date keys. The TTL monitor expires Date keys at the collection’s retention boundary. Set `expireAfterSeconds` through `db.modifyCollection()` to change the interval or use `"off"` to keep all records. Secondary TTL indexes can apply separate retention rules.

`listCollections()` reports the clustered key under `options.clusteredIndex`. The default name is `_id_`. Use the configured name or `{ _id: 1 }` as a hint. `listIndexes()` includes the primary key with `clustered: true`. The index usage and validation reports count separately maintained secondary indexes. A direct lookup can use `EXPRESS_CLUSTERED_IXSCAN`.

The embedded engine and local server keep each inclusive or exclusive endpoint attached to its value in either direction. In the comparison suite, descending `_id >= 2` and `_id < 4` returns `[3, 2]` here. MongoDB 8.0.12 and 8.0.20 returned `[4, 3]` on that clustered scan. The runner reports these cases separately and verifies the predicate against the forward scan.

### Keep a rolling log

Use a capped collection to keep recent records in insertion order. Set `size` in BSON bytes and add `max` for a document limit. Each insert removes the oldest records needed to fit both limits, always keeping the newest record. Change streams report the insert followed by the rollover deletes.

```ts
const log = await db.createCollection<{ message: string }>("log", {
  capped: true,
  size: 1024 * 1024,
  max: 1000
})
await log.insertOne({ message: "started" })
const tail = log.find({}, { tailable: true, awaitData: true, maxAwaitTimeMS: 100 })
try {
  console.log((await tail.next())?.message) // started
  const pending = tail.next()
  await log.insertOne({ message: "ready" })
  console.log((await pending)?.message) // ready
  console.log(await tail.tryNext()) // null after one empty poll
} finally {
  await tail.close()
}
```

Open the cursor after the first insert. A tail opened on an empty collection finishes immediately. For a live tail, `next()` and `hasNext()` wait for matching records. Use `tryNext()` to read a buffered record or request one batch. With `awaitData`, `maxAwaitTimeMS` controls the wait for each subsequent batch. A finite `limit` bounds the number of records returned by the embedded cursor.

When a reader falls behind and its position rolls out, the next batch raises error 136. Open a fresh cursor to read the surviving records. For replay across restarts, use a change stream with a saved resume token and sufficient event history.

```ts
await db.modifyCollection("log", { cappedSize: 2 * 1024 * 1024, cappedMax: 2000 })
const { size, count, max, maxSize } = await log.stats()
console.log({ size, count, max, maxSize })
```

Updated limits take effect on the next insert. Use `db.cloneCollectionAsCapped("log", "recent", 65536)` to make a capped copy, or `db.convertToCapped("log", 65536)` to replace the original collection. Both operations build a fresh collection with an `_id` index. Recreate any secondary indexes you need after conversion.

### Store time-series measurements

Use a BSON date for the time field. Choose stable metadata that identifies a series, such as a device and location. The engine groups readings by metadata and time range, including late arrivals that fit an earlier bucket.

```ts
const readings = await db.createCollection("readings", {
  timeseries: { timeField: "at", metaField: "sensor", granularity: "seconds" },
  expireAfterSeconds: 86400
})
const at = new Date()
await readings.insertMany([
  { at, sensor: { id: "west" }, temperature: 18 },
  { at: new Date(+at + 1000), sensor: { id: "west" }, temperature: 20 }
])
const average = await readings.aggregate([
  { $match: { "sensor.id": "west" } },
  { $group: { _id: "$sensor.id", mean: { $avg: "$temperature" } } }
]).next()
console.log(average) // { _id: "west", mean: 19 }
```

Collections with metadata start with a compound index on metadata and time. Each measurement has an independent record identity, so repeated `_id` values are valid. Use `updateMany` with a metadata filter and metadata update operators to edit series labels. Use `deleteOne` and `deleteMany` to remove individual readings or ranges.

| Granularity | Bucket start rounded down to | Maximum span |
| --- | --- | --- |
| `seconds` (default) | Minute | 1 hour |
| `minutes` | Hour | 1 day |
| `hours` | Day | 30 days |

For a custom interval, set `bucketRoundingSeconds` and `bucketMaxSpanSeconds` to the same positive integer. Use `db.modifyCollection` to increase the span, adjust retention, or set `expireAfterSeconds` to `"off"`. A bucket expires when the rounded start plus its maximum span and retention period reaches the TTL pass time. A partial TTL index on the time field can shorten retention for matching metadata.

```ts
await readings.createIndex(
  { at: 1 },
  { expireAfterSeconds: 3600, partialFilterExpression: { "sensor.id": "west" } }
)
```

Read measurements through the collection handle. For diagnostics, `db.collection("system.buckets.readings")` exposes metadata, counts, bounds and compressed BSON columns (binary subtype 7). Version 2 buckets hold readings in time order. Version 3 preserves the order of late arrivals. File and IndexedDB snapshots keep bucket identifiers across restarts. The engine reads older version 1 snapshots and writes compressed columns on the next successful change.

To inspect selected fields from a bucket, use the MongoDB 8.0 internal unpacking stage. The time field, metadata field and span match the collection settings.

```ts
const samples = await db.collection("system.buckets.readings").aggregate([
  { $match: { "meta.id": "west" } },
  { $_internalUnpackBucket: {
    timeField: "at",
    metaField: "sensor",
    bucketMaxSpanSeconds: 3600,
    include: ["at", "temperature"]
  } }
]).toArray()
```

Use `$out` to create a time-series collection from an aggregation with `{ db: db.databaseName, coll: "archive", timeseries: { timeField: "at", metaField: "sensor" } }`. Subsequent runs can use `{ $out: "archive" }` to retain its settings. Database change streams with `showExpandedEvents` report time-series creation and removal.

### Calculate and round numeric fields

Use `$round` for rounding ties to the nearest even digit and `$trunc` for rounding toward zero. The second argument selects the decimal place. A negative place rounds to the left of the decimal point.

```ts
const amounts = await db.aggregate([
  { $documents: [{ price: "2.675", units: 350 }] },
  { $project: {
    decimal: { $round: [{ $toDecimal: "$price" }, 2] },
    binary: { $round: [{ $toDouble: "$price" }, 2] },
    hundreds: { $round: ["$units", -2] },
    capacity: { $pow: [2, 62] }
  } }
]).next()

console.log(String(amounts?.decimal), amounts?.binary, amounts?.hundreds)
console.log(amounts?.capacity.toBigInt())
```

This prints `2.68 2.67 400` and `4611686018427387904n`. Decimal128 represents the price exactly. The nearest binary double is slightly below the midpoint. Convert a decimal string directly to Decimal128 to retain its original precision.

Use `$abs`, `$ceil`, `$floor`, `$sqrt`, `$pow`, `$exp`, `$ln`, `$log`, and `$log10` in projections, filters with `$expr`, and update pipelines. Integer powers keep their exact value through the signed 64-bit range. The embedded API uses `Long`, `Decimal128`, and `Double` wrappers to preserve BSON types when a JavaScript number alone would change the encoding. Use `$type` to inspect an expression’s BSON result.

### Search and slice text

Use the same unit for a search offset and a substring. The `CP` operators count Unicode code points. The `Bytes` operators count UTF-8 bytes. In this example the rocket takes one code point and four bytes, so the first tag starts at code point 2 and byte 5.

```js
const notes = db.collection("notes")
await notes.insertOne({ _id: "launch", text: "🚀 #news #café" })

const note = await notes.aggregate([
  { $match: { _id: "launch" } },
  { $project: {
    point: { $indexOfCP: ["$text", "#"] },
    byte: { $indexOfBytes: ["$text", "#"] },
    tag: { $substrCP: ["$text", 2, 5] },
    tags: { $regexFindAll: { input: "$text", regex: "#([a-zé]+)" } }
  } }
]).next()
console.log(note.tags.map(hit => [hit.idx, hit.captures[0]]))
// [[2, "news"], [8, "café"]]
```

Use `$regexMatch` for a boolean, `$regexFind` for the first match, and `$regexFindAll` for every match. Each result includes the matched text, the zero-based code-point index, and the captured groups in order. An optional group that skips a match contributes `null`.

The engine translates common PCRE2 syntax to the runtime’s Unicode regular expressions. Query filters and aggregation share inline modifiers, POSIX classes, named captures, backreferences, atomic groups, and possessive quantifiers. Use the string comparison runner below to check additional PCRE2 patterns for your application.

Use `$trim`, `$ltrim`, and `$rtrim` with a set of characters to remove from the ends. Use `$replaceOne` and `$replaceAll` with a literal search string. Choose a nonempty search string for multibyte text to preserve every UTF-8 character. Case conversion and `$strcasecmp` fold ASCII letters and preserve other code points.

### Filter and update bit flags

Use `$bitsAllSet`, `$bitsAnySet`, `$bitsAllClear`, or `$bitsAnyClear` with an array of bit positions, a numeric mask, or a BSON binary mask. Bit zero is the low bit of the first byte. Positions above bit 63 repeat the sign bit for signed integers. Binary fields use zero for positions beyond their last byte.

This example stores two flags, enables a third with `$bit`, and reads the low four bits. Use `Long` for signed 64-bit flags. The embedded API exports it alongside `MongoDB`.

```js
import { Long } from "@lakehouse-typescript/mongodb-typescript"

const devices = db.collection("devices")
await devices.insertOne({ _id: "sensor", flags: new Long(1n << 48n | 1n) })
await devices.updateOne({ _id: "sensor" }, { $bit: { flags: { or: 4 } } })

const sensor = await devices.aggregate([
  { $match: { flags: { $bitsAllSet: [0, 2, 48] } } },
  { $project: { low: { $bitAnd: ["$flags", 15] } } }
]).next()
console.log(sensor.low.toBigInt()) // 5n
```

For updates, `$bit` applies `and`, `or`, and `xor` in the order given. A new field starts at zero. Aggregations support `$bitAnd`, `$bitOr`, `$bitXor`, and `$bitNot`. Updates and aggregation expressions accept BSON int32 and int64 operands. A long operand promotes the result to int64.

Use `calculateObjectSize(document)` in application code to count BSON bytes directly. Use `$binarySize` for the byte length of a UTF-8 string or BSON binary payload and `$bsonSize` for the encoded size of a document. For example, `{ $project: { bytes: { $bsonSize: "$$ROOT" } } }` measures each input document.

### Work with arrays and sets

Use `$zip` to pair elements by position. Use `$filter` to keep matching pairs, then `$map` to select one value from each pair. This example finds the first two available sizes in catalog order.

```js
const catalog = db.collection("catalog")
await catalog.insertOne({ _id: "shirt", sizes: ["S", "M", "L", "XL"], stock: [0, 5, 2, 1] })

const item = await catalog.aggregate([
  { $match: { _id: "shirt" } },
  { $project: {
    available: { $map: {
      input: { $filter: {
        input: { $zip: { inputs: ["$sizes", "$stock"] } },
        as: "pair",
        cond: { $gt: [{ $last: "$$pair" }, 0] },
        limit: 2
      } },
      in: { $first: "$$this" }
    } },
    medium: { $indexOfArray: ["$sizes", "M"] },
    total: { $reduce: {
      input: "$stock", initialValue: 0, in: { $add: ["$$value", "$$this"] }
    } }
  } }
]).next()
// { _id: "shirt", available: ["M", "L"], medium: 1, total: 8 }
```

By default, `$zip` stops at the shortest input. Set `useLongestLength: true` to keep every position and supply one entry in `defaults` per input to choose padding values. Each missing position uses `null` by default.

Use `$setUnion`, `$setIntersection`, and `$setDifference` for distinct values. Compare sets with `$setEquals` or `$setIsSubset`. These operations apply the active collation and treat a nested array as one member. Use `$sortArray` when your application needs a specific order. The expressions `$allElementsTrue` and `$anyElementTrue` test the truth of top-level elements.

### Join orders to inventory

Use `$lookup` to match one or more order keys against another collection. This example keeps warehouses that have enough stock to fill the order.

```js
await db.collection("inventory").insertMany([
  { _id: "north", sku: "tea", stock: 12 },
  { _id: "south", sku: "tea", stock: 3 }
])

await db.collection("inventory").createIndex({ sku: 1, stock: 1 })
const order = await db.aggregate([
  { $documents: [{ sku: "tea", quantity: 5 }] },
  { $lookup: {
    from: "inventory",
    localField: "sku",
    foreignField: "sku",
    let: { requested: "$quantity" },
    pipeline: [
      { $match: { $expr: { $gte: ["$stock", "$$requested"] } } },
      { $project: { _id: 1, stock: 1 } }
    ],
    as: "warehouses"
  } }
]).next()
// { sku: "tea", quantity: 5, warehouses: [{ _id: "north", stock: 12 }] }
```

In this example, the compound index selects the SKU and starts its stock range at the quantity requested by each order. A following `$sort` and `$limit` can read a bounded page in index order. Use `aggregate(pipeline).explain("executionStats")` to check the plan. Embedded `lookupStats` entries report the pipeline stage number, `indexesUsed`, `totalKeysExamined`, `totalDocsExamined` and `collectionScans` for planned foreign matches. The driver returns those counters on the `$lookup` stage.

A foreign pipeline can reuse completed stages that produce the same results for every order. Stages that depend on a particular order run with that order’s variables. A limit that stops the inner pipeline early can cause a fresh scan for the next order.

For a simple equality join, put the foreign field first in an index. Here each order looks up the matching warehouses by SKU.

```js
const orders = db.collection("orders")
await orders.insertOne({ sku: "tea", quantity: 5 })
const matches = orders.aggregate([
  { $lookup: {
    from: "inventory", localField: "sku", foreignField: "sku", as: "warehouses"
  } }
])
const plan = await matches.explain("executionStats")
console.log(plan.strategy, plan.indexName, plan.totalKeysExamined)
```

The embedded plan reports `EQ_LOOKUP` for eligible equality joins. The driver exposes the strategy under `queryPlanner.winningPlan.queryPlan`. With `IndexedLoopJoin`, each distinct local key probes a matching foreign index. The engine checks the leading field, visibility, collation and coverage of the foreign collection when choosing the index. A compound index can serve both simple and correlated joins. The planner moves independent filters, sorts and pagination ahead of eligible joins. Conditions on the attached array run once the matches are available. The totals include the outer scan, which appears under `inputStage`.

For an unindexed join, the engine can build a `HashJoin` for up to 10,000 foreign records and 100 MiB of document data. Larger collections and queries with `allowDiskUse: false` use a `NestedLoopJoin` when a suitable index is unavailable. A missing collection produces an empty result array for each input.

A matching foreign row appears once even when several keys match. Missing fields and empty local arrays use a `null` key. The inner pipeline runs on the matches and can access the input through `let`. A nested join inherits those variables.

Use `$unwind` on the result array for one row per match. Set `preserveNullAndEmptyArrays: true` to keep unmatched orders. The `includeArrayIndex` option stores each array position as a BSON long.

### Join through a view

To share a stock filter across orders, create a view over the indexed inventory. Here the source index on `{ sku: 1, stock: 1 }` can answer the lookup using just its keys.

```js
await db.createCollection("inStock", {
  viewOn: "inventory",
  pipeline: [
    { $match: { stock: { $gt: 0 } } },
    { $project: { _id: 0, sku: 1, stock: 1 } }
  ]
})
const availability = orders.aggregate([
  { $lookup: {
    from: "inStock", localField: "sku", foreignField: "sku", as: "levels"
  } }
])
const report = await availability.explain("executionStats")
console.log(report.lookupStats[0].indexesUsed, report.lookupStats[0].totalDocsExamined)
```

The planner combines nested view definitions with the lookup predicate. It can follow a field copied under a new name and apply a condition on a group key before grouping. Filters on aggregate values run after grouping. A view that selects the latest ten records first restricts each lookup to those ten records.

For `$graphLookup`, keep `_id` in the view so each node has an identity. The traversal queries the view for new keys at each depth and shares cached matches across input rows. Check `graphStats` in the embedded execution plan for search counts, cache hits and the source indexes used.

### Combine collections

Use `$unionWith` to read current and archived orders together. The result keeps duplicates. A final sort sets the order across both collections.

```js
for (const name of ["orders", "archive"]) {
  await db.collection(name).createIndex({ customer: 1, placedAt: -1 })
}
const recent = db.collection("orders").aggregate([
  { $unionWith: "archive" },
  { $match: { customer: "Ada" } },
  { $project: { customer: 1, placedAt: 1, _id: 0 } },
  { $sort: { placedAt: -1 } },
  { $limit: 10 }
])
const plan = await recent.explain("executionStats")
console.log(plan.indexName, plan.unionStats.stages[0].plan.indexName)
```

Each input plans its own scan. Eligible filters and projections after a union run on both inputs, so both collections can answer this query from their indexes. A branch with its own pipeline applies that pipeline first. Use `{ $unionWith: { coll: "archive", pipeline: [{ $limit: 5 }] } }` to include up to five archived rows.

For a page in input order, the engine opens branches as needed. A page filled by the first input can finish there. Consecutive terminal unions in driver cursors open each collection when the previous one drains, with the original command variables and `$$NOW`. Stages such as a global sort or group can consume both inputs before returning a page.

The embedded plan exposes the leading scan and a `unionStats.stages` array. Each executed collection branch has a nested `plan`. The driver shows the corresponding `$cursor` under `$unionWith.pipeline`. Execution statistics describe the full plan for each opened branch. The outer stage reports the rows actually consumed.

For an inline source, start the pipeline in `$lookup` or `$unionWith` with `$documents` and omit the collection name. It accepts an array expression, including a variable such as `"$$items"`. Use `{ $documents: { $literal: items } }` to preserve strings beginning with a dollar sign. A subquery with `$sample`, `$sampleRate`, or `$rand` runs independently for each input.

### Follow links between documents

Use `$graphLookup` to follow a manager chain, a dependency list, or a network of related records. This example finds the active managers above one employee. Direct matches have depth zero. Each later step adds one, and each manager appears once, even if the links form a cycle.

```js
const employees = db.collection("employees")
await employees.insertMany([
  { _id: "Ada", manager: "Ben", active: true },
  { _id: "Ben", manager: "Cam", active: true },
  { _id: "Cam", active: true }
])
const team = await employees.aggregate([
  { $match: { _id: "Ada" } },
  { $graphLookup: {
    from: "employees",
    startWith: "$manager",
    connectToField: "_id",
    connectFromField: "manager",
    as: "managers",
    depthField: "depth",
    maxDepth: 4,
    restrictSearchWithMatch: { active: true }
  } },
  { $set: {
    managers: { $sortArray: { input: "$managers", sortBy: { depth: 1, _id: 1 } } }
  } }
]).next()
console.log(team.managers.map(person => person._id)) // ["Ben", "Cam"]
```

Use `$sortArray` to choose the result order explicitly. Set `maxDepth: 0` for direct matches only. An array in `startWith` supplies several starting values. The filter applies at each step, so only matching documents lead to further links. At each depth, the engine groups the outstanding keys into a single query. An index on `connectToField` lets that query read the matching records directly. For a restriction like `{ active: true }`, a compound index such as `{ active: 1, code: 1 }` can narrow a traversal that connects on `code`. Matching records are cached across starting rows in the same stage.

Use `aggregate(pipeline).explain("executionStats")` to inspect the work. Each embedded `graphStats` entry reports the stage number, searches, cache hits, indexes used, documents and keys examined, and collection scans. Each search covers the uncached keys at one depth. Each cache hit counts one reused key. The driver shows the graph stage and its output count. An adjacent `$unwind` on the graph result appears in the stage’s `unwinding` options. A following limit lets traversal stop once the page is full.

### Group results and build histograms

Use `$bucket` for fixed ranges. This example groups orders by value in cents and keeps the two largest orders in each range. An order for exactly 5,000 cents enters the range starting at 5,000. The default group collects values outside the listed ranges.

```js
const bands = await db.collection("orders").aggregate([
  { $bucket: {
    groupBy: "$cents",
    boundaries: [0, 5000, 10000, 50000],
    default: "other",
    output: {
      orders: { $count: {} },
      revenue: { $sum: "$cents" },
      largest: { $topN: {
        n: 2,
        sortBy: { cents: -1, _id: 1 },
        output: { id: "$_id", cents: "$cents" }
      } }
    }
  } }
]).toArray()
```

Use `{ $bucketAuto: { groupBy: "$cents", buckets: 5 } }` for approximately equal populations. Equal keys stay together, so the number of buckets can be smaller than requested. Each result gives `_id.min`, `_id.max`, and a count. Adjacent buckets share a boundary. The last bucket includes its upper endpoint. For nonnegative numeric inputs, choose a `granularity` such as `"1-2-5"`, `"R10"`, `"E24"`, or `"POWERSOF2"` to round the boundaries.

The same output accumulators work in `$group`, `$bucket`, and `$bucketAuto`. Use `$firstN` and `$lastN` for input order, `$minN` and `$maxN` for value order, and `$top`, `$bottom`, `$topN`, and `$bottomN` for a custom sort. Include a unique field such as `_id` at the end of `sortBy` for reproducible ties. Use `$stdDevPop` for a population or `$stdDevSamp` for a sample.

### Pipeline length and nesting

The default limit is 1,000 stages per pipeline. The engine checks both the submitted stages and the stages produced by parsing, before applying optimizations. For example, `$count` expands to a group and a projection, and `$documents` expands to four stages. Each facet branch and foreign pipeline gets a separate stage budget. A view read counts the resolved view definition together with the query. Time-series reads include the bucket unpacking stage.

Use `pipelineLengthLimit` when opening a database, client or server. The value is a positive 32-bit integer. Databases on a shared client use the same setting. For the CLI, pass `--pipeline-length-limit 1200`. Read the active setting with `client.db("admin").command({ getParameter: 1, internalPipelineLengthLimit: 1 })`. Choose a new value at startup.

```js
const db = MongoDB.memory({ pipelineLengthLimit: 1200 })
const result = await db.collection("orders").aggregate([
  { $match: { status: "paid" } },
  { $count: "paidOrders" }
]).next()
```

MongoDB error codes identify which limit was reached. Code 7749501 covers the submitted length and code 5054701 covers the expanded length. The nested pipeline limit is 20 levels. Each `$lookup`, `$unionWith` and `$graphLookup` adds a level, while `$facet` keeps the current level. Code 232 identifies a nesting overflow.

### Sorting large results

A blocking sort has a 100 MiB budget by default. Use an ordered index to stream matches, or combine a sort with a limit to keep a small page. For offset pagination, budget for the skipped rows as well as the returned page. The engine estimates the size of retained rows and sort keys and reserves space for merging runs. A one-row page uses a dedicated slot.

```js
const db = MongoDB.memory({
  aggregationLimits: { sortBytes: 8 * 1024 * 1024 },
  allowDiskUseByDefault: false
})
const orders = db.collection("orders")
const page = orders.find().sort({ placedAt: -1, _id: 1 }).limit(100).allowDiskUse()
const plan = await page.explain("executionStats")
console.log(plan.sortStats?.usedDisk, plan.sortStats?.spills)
```

`allowDiskUseByDefault` starts at `true`. Pass `{ allowDiskUse: true }` or `{ allowDiskUse: false }` to a find or aggregation to override the default. On a running server, use `getParameter` and `setParameter` on `admin` for both the default and the sort budget. The driver exposes `memLimit`, `type`, `totalDataSizeSorted`, `usedDisk`, `spills` and `spilledDataStorageSize` on a blocking `SORT` execution stage.

On Node.js, Bun and Deno with access to temporary storage, the engine writes sorted row positions to a private temporary file and merges them in bounded groups. It releases computed sort keys between runs and retains row references for the merge. Budget memory separately for the database, materialized pipeline documents and result arrays. File operations run synchronously. Spill counts and storage sizes describe this local file format.

Browser and worker builds sort in memory. Code 292 indicates that an in-memory sort exceeded its budget. Try an index matching the sort order, a smaller page or a larger `aggregationLimits.sortBytes` value. On runtimes with temporary storage, `allowDiskUse()` also lets the sort spill to disk.

### Aggregation memory limits

Use `aggregationLimits` with `MongoDB.memory`, `MongoDB.open`, `EmbeddedClient`, `EmbeddedClient.open`, or `startServer`. Each setting defaults to 100 MiB. The engine estimates the memory retained by individual operations. These estimates are separate from BSON reply sizes and total JavaScript heap usage.

```js
const db = MongoDB.memory({
  aggregationLimits: {
    pushBytes: 8 * 1024 * 1024,
    facetBytes: 32 * 1024 * 1024
  }
})
```

| Option | Applies to | Server parameter |
| --- | --- | --- |
| `sortBytes` | Blocking sorts in finds and pipelines | `internalQueryMaxBlockingSortMemoryUsageBytes` |
| `pushBytes` | Values retained by each `$push` | `internalQueryMaxPushBytes` |
| `addToSetBytes` | Distinct values retained by each `$addToSet` | `internalQueryMaxAddToSetBytes` |
| `topNBytes` | Positional, minimum, maximum, top and bottom N accumulators, including `$top` and `$bottom` | `internalQueryTopNAccumulatorBytes` |
| `rangeBytes` | Estimated array allocation for `$range` | `internalQueryMaxRangeBytes` |
| `mapReduceBytes` | Output of `$map` and each intermediate value of `$reduce` | `internalQueryMaxMapReduceExpressionBytes` |
| `facetBytes` | Combined output of all branches of one `$facet` | `internalQueryFacetMaxOutputDocSizeBytes` |
| `lookupBytes` | Intermediate documents retained by classic `$lookup` pipelines | `internalLookupStageIntermediateDocumentMaxSizeBytes` |

Supply positive integer byte counts. `sortBytes` also accepts zero to exercise the spill path. The minimum for `lookupBytes` is 16,793,600. Optimized equality joins use a separate 100 MiB array budget. A following `$unwind` on the joined field permits larger sets of matches. A growing window uses the classic accumulator budget. Removable windows keep their own sliding state.

For a running server, use `getParameter` and `setParameter` on `admin`. Settings apply to subsequent operations across the databases of the same client. Set limits on the owner when passing an existing database or client to `startServer`. Reopening storage uses the new instance’s settings.

```js
const admin = client.db("admin")
const previous = await admin.command({
  setParameter: 1,
  internalQueryMaxPushBytes: 16 * 1024 * 1024
})
console.log(previous.was)
```

Accumulators, expressions, facets and classic lookups use their own in-memory limits with either value of `allowDiskUse`. A limit error carries code 146 for an accumulator or expression, 4031700 for a facet, or 4568 for a classic lookup. For a predictable bound, apply a limit before collecting results or choose a fixed-size accumulator such as `$topN`. Exact thresholds can vary with the execution plan and the representation of nested documents.

### Convert imported fields

Use `$convert` to give invalid values and missing fields separate outcomes. This example keeps cents as exact BSON Long values, flags malformed amounts for review, and treats missing amounts as zero.

```js
const rows = await db.collection("payments").aggregate([
  { $set: {
    cents: { $convert: {
      input: "$rawCents",
      to: "long",
      onError: "review",
      onNull: { $toLong: 0 }
    } }
  } }
]).toArray()
```

The target accepts a BSON type name, its numeric code, or an expression that resolves to either form. The shorthand expressions `$toInt`, `$toLong`, `$toDouble`, `$toDecimal`, `$toBool`, `$toDate`, `$toString`, `$toObjectId`, and `$toUUID` return null for missing or null inputs. Conversion failures raise code 241. Use an integer string such as `"123"` for `$toInt`. To truncate a decimal string such as `"123.45"`, use `{ $toInt: { $toDecimal: "$amount" } }`.

For binary data, set `format` to `"base64"`, `"base64url"`, `"hex"`, `"utf8"`, or `"uuid"`. A target such as `{ type: "binData", subtype: 4 }` with `format: "uuid"` reads a hyphenated UUID. For binary input, `$toString` chooses UUID text for subtype 4 and Base64 for other subtypes.

### Dates and time zones

Use BSON dates for instants. The date expressions also read the timestamp portion of an ObjectId or BSON Timestamp. A named zone such as `Europe/Berlin` follows the runtime’s time-zone database. A numeric offset such as `+05:45` stays fixed. The default zone is UTC.

```ts
const events = db.collection("events")
const timezone = "Europe/Berlin"
const daily = await events.aggregate([
  { $set: {
    at: { $dateFromString: {
      dateString: "$localTime",
      format: "%Y-%m-%d %H:%M",
      timezone,
      onError: null
    } }
  } },
  { $match: { at: { $type: "date" } } },
  { $group: {
    _id: { $dateTrunc: { date: "$at", unit: "day", timezone } },
    count: { $sum: 1 }
  } },
  { $sort: { _id: 1 } },
  { $project: {
    _id: 0, count: 1,
    day: { $dateToString: { date: "$_id", format: "%Y-%m-%d", timezone } }
  } }
]).toArray()
```

Use `$dateAdd` or `$dateSubtract` with `unit: "day"` to keep a local appointment at the same wall-clock time through a daylight-saving change. Use `unit: "hour", amount: 24` to move by exactly 24 hours. Month arithmetic clamps to the last day of a shorter month. `$dateDiff` counts unit boundaries and returns a BSON Long. `$dateFromParts` and `$dateToParts` support calendar and ISO week dates.

Use `$toDate` with a BSON Long, Double or Decimal128 for epoch milliseconds. For an int32 field, use `{ $toDate: { $toLong: "$millis" } }`. The engine follows MongoDB 8.0.12’s signed millisecond remainder for pre-1970 calendar arithmetic. For example, adding one second to `new Date(-1)` returns `new Date(-1)` on that version. Adding 1,000 milliseconds returns `new Date(999)`.

The embedded API returns native `Date` objects across JavaScript’s supported range. More distant BSON dates use `BSONDate`, a `Date` subclass with an exact `toBigInt()` millisecond value. Use `EJSON.stringify()` to preserve those values in JSON. For clients that use native dates, project `{ millis: { $toLong: "$at" } }` on the server and read the result with `promoteLongs: false`.

### Window functions and missing values

Use `$densify` to create missing readings and `$fill` to supply their values. This pipeline adds a reading every 15 minutes for each sensor, interpolates temperatures, and uses `$setWindowFields` to calculate a trailing one-hour average and the previous reading.

```ts
const readings = db.collection("readings")
const series = await readings.aggregate([
  { $densify: {
    field: "at",
    partitionByFields: ["sensor"],
    range: { bounds: "partition", step: 15, unit: "minute" }
  } },
  { $fill: {
    partitionByFields: ["sensor"],
    sortBy: { at: 1 },
    output: { temperature: { method: "linear" } }
  } },
  { $setWindowFields: {
    partitionBy: "$sensor",
    sortBy: { at: 1 },
    output: {
      previous: { $shift: { output: "$temperature", by: -1 } },
      hourlyAverage: {
        $avg: "$temperature",
        window: { range: [-1, 0], unit: "hour" }
      },
      samples: { $count: {}, window: { documents: ["unbounded", "current"] } }
    }
  } },
  { $sort: { sensor: 1, at: 1 } }
]).toArray()
```

Use a unique BSON date in `at` for each sensor. With readings of 18 °C at 09:00 UTC and 24 °C at 09:30 UTC, the pipeline creates a 21 °C reading at 09:15 UTC. Use `method: "locf"` to carry forward the last observation or `value` for a fallback expression. Fallback expressions see the results of the method-based fills.

Choose `"partition"` for each sensor's own time span, `"full"` for a shared span, or `[start, end]` for a range that includes the start and excludes the end. Original documents pass through, including measurements outside the range. Generated documents contain the partition fields and the densified value. Use a final `$sort` to specify the output order.

For a numeric sequence, use a range such as `{ bounds: [0, 100], step: 5 }`. Both endpoints and the step use the same BSON numeric type. Each stage allows 500,000 generated documents. A following `$limit` can stop generation early, and a following `$count` can count the sequence as it is generated.

Document windows use row positions. Range windows use a single ascending numeric or date field and include both boundaries. A range bound of `0` includes all rows tied on the current sort value. The string `"current"` identifies the current row. Omitting the window gives an accumulator the entire partition. Each output reads the original input to its stage.

The engine supports ranking, shifts, moving sums and averages, counts, first and last values, minimum and maximum values, top and bottom selections, arrays and sets, standard deviation, covariance, derivatives, integrals, and exponential moving averages. Use `$median` and `$percentile` with `method: "approximate"` in a window, group, or projection. Groups and windows with an unbounded lower edge use a t-digest. Sliding windows use an ordered tree to select ranks as values enter and leave.

Partitions and output rows live in memory. Choose a bounded window for array-valued results such as `$push` to keep the output size predictable.

### Convert an existing index to unique

Use `prepareUnique` to block new duplicate keys while you resolve conflicts already in the collection. Existing documents can keep their current keys during other updates. The prepared state persists across restarts.

```ts
import { IndexConversionError } from "@lakehouse-typescript/mongodb-typescript"

const accounts = db.collection("accounts")
const name = await accounts.createIndex({ email: 1 }, { name: "email" })
await db.modifyCollection("accounts", { index: { name, prepareUnique: true } })

const index = { name, unique: true }
try {
  await db.modifyCollection("accounts", { index, dryRun: true })
  await db.modifyCollection("accounts", { index })
} catch (error) {
  if (!(error instanceof IndexConversionError)) throw error
  for (const { ids } of error.violations) console.log(ids)
}
```

Each entry in `violations` contains the document IDs that share one index key. The report includes up to 8 MiB of ID data and always includes at least one conflicting ID. An embedded error has `truncated: true` when more conflicts remain. Resolve each group according to the application’s rules, then repeat the dry run and conversion. Dry runs leave the index, stored data, and change streams unchanged.

To cancel preparation, set `prepareUnique: false` on the same index before conversion. The local server exposes this workflow through `collMod`. A conflict returns error 359 with the same `violations` array. Use the index name when several indexes share one key pattern.

### Automatic expiration

Use a single-field TTL index to delete documents after a retention period. A value of `0` treats the indexed date as the expiration time. A positive value adds that many seconds to the date. Specify whole seconds from 0 through 2,147,483,647.

```ts
const sessions = db.collection("sessions")
await sessions.createIndex({ lastSeen: 1 }, {
  name: "inactive",
  expireAfterSeconds: 3600,
  partialFilterExpression: { temporary: true }
})
await sessions.insertOne({ temporary: true, lastSeen: new Date() })

// Extend retention on the existing index.
await db.modifyCollection("sessions", {
  index: { name: "inactive", expireAfterSeconds: 7200 }
})
```

The earliest BSON date in an array determines expiration. The monitor processes documents represented by the index, including hidden indexes. A partial filter restricts expiration to documents satisfying the filter. Shortening retention makes older documents eligible on the next pass. Expiration releases unique keys and publishes ordinary delete events, including configured preimages.

Cleanup runs in the background every 60 seconds by default while the database is open and has a TTL index. A document remains readable until its deletion commits. The monitor works in batches of up to 4,096 documents per collection and rechecks the current indexes between batches. Each batch uses the same durable commit and conflict checks as application writes.

Use `ttlMonitorIntervalMS` with `MongoDB.open`, `MongoDB.memory`, `EmbeddedClient`, or `startServer`. Configure a supplied database or client on its own handle. The CLI accepts `--ttl-interval-ms`. A value of `0` selects manual cleanup, useful in tests and short-lived worker requests.

```ts
const cache = MongoDB.memory({ ttlMonitorIntervalMS: 0 })
try {
  const entries = cache.collection("entries")
  await entries.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 })
  await entries.insertOne({ expiresAt: new Date("2030-01-01T00:00:00Z") })
  const result = await cache.runTTLPass(new Date("2030-01-01T00:00:00Z"))
  console.log(result.deletedCount) // 1
} finally {
  await cache.close()
}
```

Call `db.runTTLPass()` outside a transaction to delete eligible documents immediately. An optional date sets the cutoff clock for that pass. Use `db.ttlStats` for counts and the most recent error. Background failures retry on the next scheduled pass. The local server exposes `ttlMonitorEnabled` and `ttlMonitorSleepSecs` through the admin database’s `getParameter` and `setParameter` commands. The `serverStatus` response combines TTL counters from open databases under `metrics.ttl`.

### Stream files with GridFS

Use [GridFS](https://specifications.readthedocs.io/en/latest/gridfs/gridfs-spec/) for files that span multiple documents. The default bucket stores file records in `fs.files` and 255 KiB chunks in `fs.chunks`. The first upload to an empty bucket prepares the filename and chunk indexes. Closing the upload publishes the file record, including its final length and upload time.

```js
const bucket = db.gridFSBucket({ bucketName: "attachments" })
const id = await bucket.uploadFromStream("note.txt", new TextEncoder().encode("hello"), {
  metadata: { team: "ops" }
})
const matches = await bucket.find({ "metadata.team": "ops" }).toArray()
const input = bucket.openDownloadStream(id, { start: 1, end: 4 })
console.log((await input.file).filename) // note.txt
console.log(await new Response(input).text()) // ell
```

Byte ranges include `start` and stop just before `end`. Use `openDownloadStreamByName("note.txt", { revision: 0 })` for the oldest revision or `revision: -1` for the newest, the default. Use `rename` and `delete` with a file ID, or `renameByName` and `deleteByName` for every revision of a filename.

The embedded API uses Web Streams. Pass a byte array, an iterable of byte arrays, an async iterable or a readable stream to `uploadFromStream`. Use `uploadFromStreamWithId` for a custom ID. For incremental writes, `openUploadStream` returns a writable stream with an immediate `id` and a `gridFSFile` record after close. Calling `abort()` on its writer removes the chunks from that upload. A source error also triggers cleanup. A storage error can leave partial chunks, which `bucket.delete(id)` cleans up even when it reports `FileNotFound`.

For Node.js pipelines, use the same bucket through the server entry point.

```js
import { createReadStream, createWriteStream } from "node:fs"
import { pipeline } from "node:stream/promises"
import { NodeGridFSBucket } from "@lakehouse-typescript/mongodb-typescript/server"

const files = new NodeGridFSBucket(db, { bucketName: "attachments" })
const upload = files.openUploadStream("report.pdf")
await pipeline(createReadStream("report.pdf"), upload)
await pipeline(files.openDownloadStream(upload.id), createWriteStream("copy.pdf"))
```

Set `readConcern`, `writeConcern`, `chunkSizeBytes` and `timeoutMS` on a bucket. A per-operation `timeoutMS` overrides the bucket deadline, and zero allows unlimited time. Pass an `AbortSignal` as `signal` to cancel an operation. The deadline includes time waiting for a source or destination. Storage writes already submitted can still finish.

### Use the official Node.js driver locally

```js
import { MongoClient } from "mongodb"
import { startServer } from "@lakehouse-typescript/mongodb-typescript/server"

const server = await startServer({ database: "shop" })
const client = new MongoClient(server.uri)
try {
  await client.db().collection("items").insertOne({ sku: "A1" })
  console.log(await server.db.collection("items").findOne({ sku: "A1" }))
} finally {
  await client.close()
  await server.close()
}
```

The default server hosts multiple databases in memory. For durable transactions across databases, use a client file and enable driver transactions.

```sh
node dist/cli.js --port 0 --database shop --client-path ./shop.client --transactions
```

The equivalent API is `await startServer({ database: "shop", clientPath: "./shop.client", transactions: true })`. Use the same `session` for each operation inside `session.withTransaction()`, including `client.bulkWrite()`. The server saves all participating databases and their change events together.

Use `{ client }` to share an open embedded client with the server. For one named database, use `{ db }`, `{ path: "./shop.db" }` or the CLI option `--path ./shop.db`. The caller retains ownership of a supplied database or client after server shutdown.

### Stable API version 1

Use the driver's `serverApi` option to send version 1 with every command, including the handshake, cursor batches and transaction commands. Set `requireApiVersion: true` on a local listener or pass `--require-api-version` to the CLI to require versioned clients. The default accepts both versioned and unversioned clients.

```js
import { MongoClient, ServerApiVersion } from "mongodb"
import { startServer } from "@lakehouse-typescript/mongodb-typescript/server"

const server = await startServer({ database: "shop", requireApiVersion: true })
const client = new MongoClient(server.uri, {
  appName: "inventory",
  serverApi: { version: ServerApiVersion.v1, strict: true, deprecationErrors: true }
})
try {
  const items = client.db().collection("items")
  await items.insertMany([{ sku: "A1" }, { sku: "B2" }])
  console.log(await items.find().sort({ sku: 1 }).batchSize(1).toArray())
} finally {
  await client.close()
  await server.close()
}
```

Strict mode checks command membership, command options and aggregation stages. Keep all three API settings consistent across batches and throughout a transaction. A client using `serverApi: { version: "1" }` can also use administrative commands. Run `db.command({ listCommands: 1 })` to inspect each command’s `apiVersions`, authentication and secondary-read settings. Run `db.command({ serverStatus: 1 })` on `admin` to see API usage by application under `metrics.apiVersions`.

Use `npm run test:stable-api` for replica set comparisons with MongoDB 8.0 and `npm run test:stable-api -- --sharded` for router comparisons.

### Check stored definitions against the Stable API

Before switching an application to strict mode, run `validateDBMetadata` to check the indexes and views it uses. The check reads the committed catalog and leaves the definitions and documents intact.

```js
import { EmbeddedClient } from "@lakehouse-typescript/mongodb-typescript"

const client = new EmbeddedClient()
try {
  const db = client.db("shop")
  await db.collection("items").createIndex({ sku: 1 }, { sparse: true })
  const apiParameters = { version: "1", strict: true }
  const report = await db.validateDBMetadata({ apiParameters })
  for (const error of report.apiVersionErrors) {
    console.log(error.ns, error.errmsg)
  }
} finally {
  await client.close()
}
```

The example reports the sparse index on `shop.items`. Strict version 1 queries use plans that exclude sparse and text indexes. Writes keep those indexes up to date for other clients. A view with an incompatible expression can add an entry to `apiVersionErrors`. A stage such as `$fill` raises an `APIStrictError` for the command.

A database handle checks its own collections. A client or sharded cluster checks all databases by default. Supply `db`, `collection`, or both to narrow the scope. Sharded reports identify each shard that stores the definition. If `hasMoreErrors` is true, repeat the check with a narrower scope to see more results.

Through the driver, use `db.command({ validateDBMetadata: 1, apiParameters: { version: "1", strict: true }, db: "shop" })` from an administrative client with the `validate` privilege on the selected database. The nested `apiParameters` choose the rules for the check. The driver's own `serverApi` settings apply to the command itself.

Run `npm run test:api-metadata` and `npm run test:api-metadata -- --sharded` for comparisons with MongoDB 8.0.

### Wire compression

The driver listener supports Snappy, zlib and Zstandard on standalone servers, replica members and sharded routers. Connections start with a plain handshake. The driver selects the first mutually supported codec in its preference list. The listener matches the codec on each incoming message, so compressed and plain clients can share a port.

```js
const server = await startServer({ compressors: ["zstd", "zlib"] })
const client = new MongoClient(server.uri, { compressors: ["zstd", "zlib"] })
try {
  const admin = client.db("admin")
  console.log((await admin.command({ hello: 1 })).compression)
  await client.db().collection("events").insertOne({ message: "hello".repeat(500) })
  console.log((await admin.command({ serverStatus: 1 })).network.compression)
} finally {
  await client.close()
  await server.close()
}
```

All three codecs are enabled by default. Pass `compressors: []` for plain messages. The CLI accepts `--network-message-compressors zstd,zlib` or `--network-message-compressors disabled`. A peer configuration file accepts the same `compressors` array as the server API.

The listener processes large Snappy messages in 32 KiB slices and CRC-32C checksums in 256 KiB slices. Other connections can make progress between slices. The listener stops processing a disconnected client's remaining slices. Run `npm run test:compression-stress` to measure response size, elapsed time and concurrent ping latency with large replies on your machine.

The server uses Node.js built-ins for zlib and Zstandard and a TypeScript Snappy codec. Client libraries provide their own codecs. The Node.js driver uses the optional `snappy` package for Snappy.

`serverStatus.network` reports logical message bytes, physical wire bytes and request counts. Per-codec counters measure payload bytes entering and leaving each compressor and decompressor. For checksummed OP_MSG requests, the server verifies CRC-32C after decompression. Plain TCP replies include the matching checksum flag. TLS connections use TLS integrity protection on replies.

### Local accounts and database roles

Pass `auth` to `startServer` to require authentication for data operations. Supply the same object as a JSON file with `--auth-file ./users.json` for the CLI. Keep this file private to the server account, with mode `0600` on Unix. By default, the server loads initial accounts at startup and keeps account changes in memory. Use [a private account store](#managing-accounts-while-the-server-runs) to keep updates across restarts. The printed URI contains the address and database name. Supply credentials separately through the driver.

```js
import { randomUUID } from "node:crypto"
import { MongoClient } from "mongodb"
import { startServer } from "@lakehouse-typescript/mongodb-typescript/server"

const password = randomUUID()
const auth = {
  users: [{
    user: "editor", pwd: password, db: "admin",
    roles: [{ role: "readWrite", db: "shop" }, { role: "read", db: "reports" }]
  }]
}
const server = await startServer({ database: "shop", auth })
const client = new MongoClient(server.uri, {
  authSource: "admin", auth: { username: "editor", password }
})
try {
  await client.db().collection("orders").insertOne({ total: 24 })
  const { authInfo } = await client.db().command({ connectionStatus: 1 })
  console.log(authInfo.authenticatedUserRoles)
} finally {
  await client.close()
  await server.close()
}
```

The account database defaults to `admin`. String roles apply to that database. Use `{ role, db }` for grants on other databases. Use `rolesInfo` to inspect the six built-in roles on each database and all 20 built-in roles on `admin`. The catalog follows MongoDB 8.0.12. Privileges govern the commands implemented by this server.

```js
const { roles } = await client.db("shop").command({
  rolesInfo: 1, showBuiltinRoles: true, showPrivileges: true
})
console.log(roles.map(({ role, privileges }) => [role, privileges]))
```

Run this example with `viewRole` on `shop`, such as through `userAdmin`. The following roles cover common local tasks.

| Role | Local access |
| --- | --- |
| `read` | Queries, change streams, collection and index listings, database and collection statistics, database checksums |
| `readWrite` | Read access plus writes, collection and index creation and removal, same-database renames, and aggregation output |
| `dbAdmin` | Manage indexes, collections, validation, statistics and the plan cache |
| `userAdmin` | Create users and roles and delegate privileges on the database |
| `dbOwner` | Combined access from `readWrite`, `dbAdmin`, and `userAdmin` |
| `readAnyDatabase`, `readWriteAnyDatabase`, `dbAdminAnyDatabase` on `admin` | Corresponding access across ordinary databases, with separate grants for system collections |
| `userAdminAnyDatabase` on `admin` | Manage users and roles across databases |
| `clusterMonitor` on `admin` | Inspect server status, running operations, sessions, sample queries and index usage |
| `clusterManager` on `admin` | Manage query settings and sampling, analyze shard keys and plan collection splits |
| `hostManager` on `admin` | Manage server parameters, flush storage, and control operations |
| `clusterAdmin` on `admin` | Combined cluster management, monitoring, and host administration |
| `backup`, `restore` on `admin` | Read data for backups or create collections and insert restored records |
| `root` on `admin` | Combined data, administration, backup and restore privileges with explicit system collection grants |

SCRAM-SHA-256 is the default. Add `allowScramSha1: true` to the auth object for legacy clients. The server supports speculative authentication during the handshake. `$$USER_ROLES` exposes the signed-in account’s roles to aggregation expressions. Sessions, cursor ownership, transactions, and retry history follow the account across pooled connections.

Keep the loopback service on a trusted machine. The default transport uses plain TCP. The embedded API and access to database files use the host process’s permissions. Local accounts apply to connections through this listener.

### Custom roles and collection privileges

Define a role on its database using a connection with `userAdmin` on that database. Each privilege pairs a resource with actions. An empty collection name grants the actions on ordinary collections throughout that database.

```js
const shop = client.db("shop")
await shop.command({
  createRole: "inventoryReader",
  roles: [],
  privileges: [{
    resource: { db: "shop", collection: "items" },
    actions: ["find"]
  }]
})
await shop.command({
  createRole: "stockClerk",
  roles: ["inventoryReader"],
  privileges: [{
    resource: { db: "shop", collection: "items" },
    actions: ["update"]
  }]
})
await shop.command({ grantRolesToUser: "reporter", roles: ["stockClerk"] })
const { roles } = await shop.command({ rolesInfo: "stockClerk", showPrivileges: true })
console.log(roles[0].inheritedPrivileges)
```

An account with just `stockClerk` can read and update existing items. Upserts also require `insert`. Use `remove` for deletes. Bulk writes check the action on each destination. Queries joining other collections also require `find` on those collections. Use `{ listCollections: 1, nameOnly: true, authorizedCollections: true }` to see the collection names available to a scoped account.

For startup configuration, put role definitions in `auth.roles` with `db`, `role`, `roles`, and `privileges`. The server resolves the complete list before assigning users, so definitions can appear in any order. Roles on `admin` can inherit across databases and grant cluster actions such as `serverStatus`. Other roles stay within their own database. When multiple roles specify `authenticationRestrictions`, the connection must satisfy each role’s policy and the account’s own policy.

Use `updateRole` to replace selected fields. Use `grantRolesToRole`, `revokeRolesFromRole`, `grantPrivilegesToRole`, and `revokePrivilegesFromRole` for individual changes. `dropRole` and `dropAllRolesFromDatabase` remove custom roles and their assignments. The account store persists definitions and assignments together. With custom roles present, the store uses format 3. This release also reads formats 1 and 2.

`usersInfo` shows direct assignments in `roles`. Add `showPrivileges: true` for inherited roles and effective actions. `connectionStatus` and `$$USER_ROLES` include inherited roles. Inspect a specific role with `{ rolesInfo: "dbOwner", showPrivileges: true }` for its resource and action pairs.

An `admin` role can use `{ db: "shop", system_buckets: "events" }` to grant access to the physical `shop.system.buckets.events` collection. Use `system_buckets: ""` for all time-series buckets on that database. The logical `shop.events` collection has its own grant. For ordinary collections, `{ db: "", collection: "" }` covers databases other than `local` and `config`. Use explicit grants for those two databases.

### Managing accounts while the server runs

Use `userAdmin` for a single database or `userAdminAnyDatabase` on `admin` for cross-database administration. Treat role delegation as administrative access. An administrator can assign themselves roles in the scope they manage. Use TLS when sending passwords in management commands. Run each command on the account’s authentication database. For X.509 accounts, use `$external` and supply the certificate subject and database roles.

```js
// Use a connected administrator client and a password supplied by your application.
const shop = client.db("shop")
await shop.command({
  createUser: "reporter",
  pwd: password,
  roles: ["read"],
  customData: { team: "sales" }
})
await shop.command({ grantRolesToUser: "reporter", roles: ["readWrite"] })
const { users } = await shop.command({ usersInfo: "reporter" })
console.log(users[0].roles)
await shop.command({ revokeRolesFromUser: "reporter", roles: ["readWrite"] })
```

Use individual grant and revoke commands for database-scoped changes. Each role assignment requires permission on the database that defines that role. Replacing a user's complete role list or updating a role with `updateRole` requires `revokeRole` across ordinary databases, such as through `userAdminAnyDatabase`.

`updateUser` replaces the supplied roles, password, or custom data. `dropUser` removes a single account. `dropAllUsersFromDatabase` removes all accounts defined in that database. Keep a working administrator account on `admin`. Role changes take effect on the next command, including on pooled connections. Removing a role closes the account’s open session cursors and aborts its active transactions. Password changes apply to new connections. Recreating a removed user gives it a fresh account ID.

Users can inspect their own record with `usersInfo`. Administrators can list a database with `{ usersInfo: 1 }`, or select across databases with `{ usersInfo: { forAllDBs: true }, filter: { "customData.team": "sales" } }`. Use `showCustomData: false` to omit metadata or `showPrivileges: true` for the implemented privileges of named accounts. The server keeps password verifiers private.

For persistent accounts, set `auth.storePath` or use `--auth-store`. The first start initializes a private BSON file from the supplied accounts. Subsequent starts use the account file, including saved mechanism settings. The application database and accounts have separate paths and independent lifetimes.

```sh
# First start with a private users.json containing an administrator
node dist/cli.js --auth-file ./users.json --auth-store ./accounts.bson --tls-certificate-key-file ./server.pem

# Start again after stopping the first process
node dist/cli.js --auth-store ./accounts.bson --tls-certificate-key-file ./server.pem
```

In the API, use `auth: { users, storePath: "./accounts.bson" }` on first start and `auth: { storePath: "./accounts.bson" }` to reopen. The file holds salted SCRAM verifiers, account IDs, roles, and custom data. Protect it and its backups with private filesystem permissions. Each change publishes an atomic, checksummed snapshot. Listeners sharing the same file check its revision before handling commands. A competing write can report code 112. Read the current account state before retrying.

### Restricting account addresses

Set `authenticationRestrictions` on a SCRAM or X.509 account. The same field works in the startup configuration, `createUser`, and `updateUser`. Each rule can contain a `clientSource` list for the connecting address, a `serverAddress` list for the listening address, or both. Use IP literals or CIDR ranges. The server reads both addresses directly from the socket.

```js
const shop = client.db("shop")
await shop.command({
  updateUser: "reporter",
  authenticationRestrictions: [
    { clientSource: ["127.0.0.0/8"], serverAddress: ["127.0.0.1"] },
    { clientSource: ["::1"], serverAddress: ["::1"] }
  ]
})
const { users } = await shop.command({
  usersInfo: "reporter",
  showAuthenticationRestrictions: true
})
console.log(users[0].authenticationRestrictions)
```

The account can connect when any rule matches. Within a rule, every supplied field must match at least one address in its list. IPv4 and IPv6 have separate ranges. An empty address list matches zero endpoints. Set `authenticationRestrictions: []` to clear the rules.

The listener defaults to `127.0.0.1`. For IPv6 loopback, use `startServer({ host: "::1", auth })` or `--host ::1`. The printed URI includes brackets around the IPv6 address. Address changes apply to pooled connections as the listener publishes or reloads the account file. Reconnect after an address gains access again.

Keep an administrator available to correct stored rules. The server checks ranges during account creation. As in MongoDB 8.0, `updateUser` can accept a malformed range and sign-in then requires a corrected rule. Account files with address rules use format 2. The listener also reads format 1 and writes it for accounts with unrestricted addresses.

### TLS and X.509 client certificates

Set `tls` to require encrypted connections on the listener. The server accepts TLS 1.2 and newer. Use a server certificate whose subject alternative names include the selected IP address, `127.0.0.1` or `::1`. The returned URI includes `tls=true`. Provide the issuing CA to the driver for server verification.

```js
import { readFile } from "node:fs/promises"
import { MongoClient } from "mongodb"
import { startServer } from "@lakehouse-typescript/mongodb-typescript/server"

const server = await startServer({
  database: "shop",
  tls: {
    cert: await readFile("server.crt"),
    key: await readFile("server.key"),
    ca: await readFile("ca.pem")
  },
  auth: {
    users: [{
      user: "CN=Reader,OU=Reports,O=Local Clients,C=DE",
      db: "$external",
      roles: [{ role: "read", db: "shop" }]
    }]
  }
})
const client = new MongoClient(server.uri, {
  tlsCAFile: "ca.pem",
  tlsCertificateKeyFile: "reader.pem",
  authMechanism: "MONGODB-X509"
})
try {
  console.log(await client.db().command({ connectionStatus: 1 }))
} finally {
  await client.close()
  await server.close()
}
```

Use the exact RFC 2253 subject from the client certificate for the `$external` username. The driver can derive it from the certificate. For the CLI, place the certificate chain and its private key in one PEM file, protect the file with mode `0600`, and save the example’s `auth` object as JSON.

```sh
openssl x509 -in reader.pem -noout -subject -nameopt RFC2253
node dist/cli.js --database shop --auth-file ./users.json \
  --tls-certificate-key-file ./server.pem --tls-ca-file ./ca.pem
```

| Connection mode | Server options | CLI |
| --- | --- | --- |
| TLS with server verification | `tls: { cert, key }` | `--tls-certificate-key-file ./server.pem` |
| Mutual TLS | Add `ca` to verify and require client certificates | Add `--tls-ca-file ./ca.pem` |
| X.509 and password clients together | Add `ca` and `requireClientCertificate: false` | Add `--tls-ca-file ./ca.pem --tls-allow-connections-without-certificates` |

TLS verifies the connection. Use `auth.users` to grant database roles. Optional client certificates still undergo verification when presented. For encrypted server keys, use `tls.passphrase` or `--tls-passphrase-file` with a private file. Restart the listener to pick up new certificate files.

### Local sharded clusters

Use a dedicated directory for a loopback router and independent shard processes. Each process maintains its own data file and indexes. The router accepts the official Node.js driver, including retryable writes, sessions and transactions.

```sh
node dist/cli.js --port 0 --database shop --shard-directory ./shop-cluster --shards 2
```

The CLI prints the router URI. Reopen the same directory to restore the saved member names and chunk boundaries. The JavaScript API also exposes each shard's process ID, storage directory, collection statistics and lifecycle controls.

```js
import { MongoClient } from "mongodb"
import { startShardedCluster } from "@lakehouse-typescript/mongodb-typescript/server"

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
mongodb-typescript --shard-member-config east-0.json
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
mongodb-typescript --port 0 --shard-directory ./router --shard-network network.json --config-servers 3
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
node dist/cli.js --port 0 --shard-directory ./replicated-shop --shards 2 --replicas-per-shard 3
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
node dist/cli.js --port 0 --shard-directory ./regional-cluster --shards 2 --replicas-per-shard 3 --config-servers 3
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
mongodb-typescript --config-member-config config-0.json
```

Add a top-level `configServers` array to the router’s `network.json` alongside `shards`. Copy each member’s `host`, `port` and `fingerprint256` in the same order. The router infers the count from this array. An explicit `--config-servers` count must match it. Start the router with a fresh directory and preserve that directory on every restart.

```sh
mongodb-typescript --port 0 --shard-directory ./network-router --shard-network network.json
```

In JavaScript, use `startConfigMember(options)` with PEM contents and pass the endpoints as `networkShards.configServers` to `startShardedCluster`. Inspect the service with `await service.status()`. On the router, `cluster.config.members[id].stop()` pauses the control connection and `restart()` restores it. The voter continues participating in elections until you call `await service.close()` on its host. The router retries interrupted configuration connections every 500 ms by default. Set `networkShards.reconnectIntervalMS` to tune both data and configuration connections.

A service with a preserved identity and missing or damaged voter state exposes `needsRepair`. Keep the service running and use `await cluster.config.members[id].repair()` from the router. It reads the committed catalog from a surviving majority, preserves the damaged files in `voter.saved-<id>` when present and waits for the replacement to catch up. Keep `config-member.bson` with the voter files to preserve ownership.

#### Multiple active routers

Use a router group when applications need several independent endpoints for the same data. Each router has its own listener, directory, driver sessions and cursors. All routers read and publish through the same configuration replica set. A new router can join with a fresh directory.

Start with the networked data and configuration services above. Choose an additional 24-character lowercase hexadecimal ID for the router group. Set the same top-level `routerGroup` value in every data service file, configuration service file and router network file before first launch. All routers in a group use the same pinned client certificate. Keep each service’s certificate and directory unique.

For example, add `"routerGroup": "67bd3dfa4f9945dc86527f02"` alongside `clusterId` in each file. Start the services, then run each command in its own terminal.

```sh
mongodb-typescript --port 27021 --shard-directory ./router-a --shard-network network.json
mongodb-typescript --port 27022 --shard-directory ./router-b --shard-network network.json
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

### Local replica sets

`startReplicaSet()` runs a primary and two electable voting secondaries in one Node.js process. The driver discovers all three from the connection string. Use the primary's embedded client and the driver together.

```ts
import { MongoClient } from "mongodb"
import { startReplicaSet } from "@lakehouse-typescript/mongodb-typescript/server"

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

Read `set.primary` to check leadership. It returns `undefined` while an election is pending or a majority is unavailable. Read `set.client` and `set.db` again after an election to get the current primary. Existing handles stay attached to their original engine. The former primary rejects writes with code 10107. A transaction interrupted by step-down can be retried from the beginning.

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
import { startProcessReplicaSet } from "@lakehouse-typescript/mongodb-typescript/server"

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

### Independent voting members

Use `startReplicaMember()` or `--peer-config` to run each voter as a separate server. This experimental mode supports up to 50 members on one machine or across hosts. Choose one to seven voters and adjust membership through the driver. The default address is IPv4 loopback. Each process owns its driver port, peer port, certificate, election state and database directory. Three data-bearing voters can keep serving majority writes while one process is offline. Each process starts and stops independently.

Give each voter a separate certificate from a common CA, with both client and server usage. Include the advertised peer name or IP address in its subject alternative names. The local example uses `127.0.0.1`. Keep private keys in the corresponding member's directory for credentials, separate from the database directories. The member list uses the SHA-256 fingerprint of each public certificate. Generate a single set ID once and use the same ordered list and set ID on every restart.

The following example starts one member per invocation. Each process can read all three public certificates and its own private key. Set `MEMBER_ID` to `0`, `1` or `2` in each terminal.

```ts
import { X509Certificate } from "node:crypto"
import { readFile } from "node:fs/promises"
import { startReplicaMember, type ReplicaPeer } from "@lakehouse-typescript/mongodb-typescript/server"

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

For the CLI, save the same settings as JSON. Use file paths for `peerTLS.cert`, `peerTLS.key` and `peerTLS.ca`, and optionally supply `peerTLS.passphraseFile`. The CLI resolves paths from the working directory. Run `mongodb-typescript --peer-config member-0.json` in one terminal and repeat for the other IDs. Each startup prints a driver URI with its current visible members. The driver discovers the primary after the election. A fresh voter reports `STARTUP2` and begins accepting reads once it has installed a committed state. The API also supplies `directUri`, `isPrimary`, `term` and `close()`.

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

Replace the example names and IPs with the deployed DNS records and interfaces. Each driver certificate covers its advertised `host`. Each peer certificate covers its `peerHost`. Driver listeners require TLS and accounts whenever the member list uses a DNS name or a non-loopback driver address, or the local driver bind address is outside IP loopback. The CLI accepts `authFile` for the static account JSON and file paths for `tls.cert`, `tls.key`, `tls.ca` and `tls.passphraseFile`. Configure the driver with the issuing CA and account credentials as described in [TLS and X.509 client certificates](#tls-and-x509-client-certificates).

#### Elections and recovery

The default election timeout is 1,500 milliseconds. Set `electionTimeoutMS` from 300 to 120,000 to suit network, disk and process latency. A voter records its term and vote before replying. The winner confirms a voting majority in the new term before taking writes. With data-bearing voters throughout the set, even `w: 1` requires majority persistence. With an arbiter, choose `w: "majority"` for data durability across elections. A larger write concern can wait for more members to apply the write. Linearizable reads check current majority contact. A lost response leaves the outcome uncertain, so use retryable writes to repeat an eligible operation with the same identifiers.

Keep each data directory with its original voter identity. Each data directory contains `identity.bson`, `peer.bson`, the live immutable segments and any private database snapshots. The accepted and committed states stay separate until a majority decision. A restarting voter verifies its local files and fetches newer changes from the primary. Each voter has one active transfer, with room for the latest decision and one outstanding proposal. A checkpoint keeps segments available while a voter is fetching them. The `checkpointInterval` setting defaults to 64 commits and accepts 1 through 4096. Use the same setting on each server. Stop the members before copying their directories for an offline backup. Use fresh directories and a fresh set ID when provisioning a different list of trusted endpoints or certificates.

### Retryable driver writes

With `transactions: true`, the server advertises a single local member named `rs0`. The Node.js driver can then retry acknowledged inserts, single-document updates and deletes, `findAndModify`, and eligible collection and client bulk writes. Choose `retryWrites: false` on the driver to send each operation once. Use `startServer({ transactions: true, retryWrites: false })` or `--transactions --no-retry-writes` to keep the standalone handshake for all clients.

Let the driver retry an eligible write when a reply is interrupted. It resends the original session ID, transaction number and statement ID. The engine returns the original counts and upsert IDs for completed statements and can finish the remaining statements in a partial batch. A fresh application call receives a new transaction number and counts as new work.

Retry history and the affected data commit together. The latest transaction number per session has a 30-minute retry window, independent of the change stream and snapshot retention limits. File and IndexedDB storage retain retry records across restarts. A retryable `findAndModify` can retain the full returned document image, including fields omitted by a projection. The MongoDB 8.0.12 replay response uses that image.

The single-member handshake enables driver features while each open embedded client owns its local data and history.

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
`@lakehouse-typescript/mongodb-typescript` or
`@lakehouse-typescript/mongodb-typescript/errors`. Use `isMongoError(error,
11000)` to narrow a caught value and its `code` in TypeScript. The guard
checks the error class and the exact code.