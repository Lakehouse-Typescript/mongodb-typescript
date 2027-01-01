# Collections, writes and transactions

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Select fields from a document](#select-fields-from-a-document) · [Update a counter and record the time](#update-a-counter-and-record-the-time) · [Store an empty BSON timestamp](#store-an-empty-bson-timestamp) · [Update selected array elements](#update-selected-array-elements) · [Add, order, and remove array values](#add-order-and-remove-array-values) · [Return a document and its write result](#return-a-document-and-its-write-result)

Use `db.collection<User>("users")` to type document inserts and read results. The engine generates an ObjectId for each new document that omits `_id`. Query filters accept BSON documents, dot paths, expressions and array conditions.

## Select fields from a document

Inclusion projections keep selected fields in source order and append computed fields in the order you specify. Dot paths and nested objects select fields inside documents and arrays. Use `$literal` for a numeric or boolean constant in a computed field.

For an order with several lines, use `orders.find({ "lines.sku": "A1" }).project({ "lines.$": 1 })` to return the first matching line. Use `{ lines: { $elemMatch: { qty: { $gte: 3 } } } }` in the projection for a separate selection condition. A find projection of `{ lines: { $slice: 2 } }` limits the array to its first two entries and keeps the other fields.

The positional `$` in a find projection or update uses one array position per matching document. To select the first line that satisfies several conditions together, use `{ lines: { $elemMatch: { sku: "A1", qty: { $gte: 3 } } } }` as the filter. The same filter works with `{ $inc: { "lines.$.qty": 1 } }` in an update.

When a query matches several arrays, MongoDB can use a position from one array in another. An update can extend the target array, while a projection reports error 51247 if the position is out of range. For independent selections, use a projection with `$elemMatch` or update with `$[line]` and `arrayFilters`.

## Update a counter and record the time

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

## Store an empty BSON timestamp

On inserts and replacements, the engine fills a top-level `new Timestamp(0n)` with the next logical timestamp. Use `bypassEmptyTsReplacement: true` to store the zero value literally.

```ts
import { Timestamp } from "mongodb-database"

await pages.insertOne(
  { _id: pageId, revision: new Timestamp(0n) },
  { bypassEmptyTsReplacement: true }
)
```

The option also applies to replacement upserts and bulk writes. The engine preserves zero timestamps in `_id`, nested documents, arrays, time-series measurements, and values assigned by `$set` or an update pipeline. For a wire command, set the option on the command itself. It is available outside strict Stable API v1.

## Update selected array elements

Use `$[]` to visit every element and `$[line]` to select elements with a named filter. This update adds one to the quantity of each matching line in every shipment.

```ts
await orders.updateOne(
  { _id: orderId },
  { $inc: { "shipments.$[].lines.$[line].qty": 1 } },
  { arrayFilters: [{ "line.sku": "A1", "line.qty": { $lt: 5 } }] }
)
```

Each filter sees the original document. When two filters select the same element, their updates can change separate fields. Overlapping assignments to the same field produce error 40 and leave that document unchanged. For an upsert, use an exact array equality in the query to supply the initial elements.

## Add, order, and remove array values

Use `$push` with `$each`, `$sort`, and `$slice` to keep the three highest scores. MongoDB inserts the new entries, sorts the array, and then takes the requested slice.

```ts
await players.updateOne(
  { _id: playerId },
  { $push: { scores: { $each: [81, 95], $sort: -1, $slice: 3 } } }
)
```

Use `$addToSet: { tags: { $each: ["sale", "new"] } }` to append distinct tags in input order. Place `$each` first in the `$addToSet` argument. A document with a different first field is a literal value.

For `a: [1, [1, 2], 3]`, the literal update `{ $pull: { a: 1 } }` leaves `[[1, 2], 3]`. The query form `{ $pull: { a: { $eq: 1 } } }` also matches the nested array containing `1` and leaves `[3]`. Use `$pullAll` to remove a list of exact values.

## Return a document and its write result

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

## Preview updates and deletes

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

## Update fields with a pipeline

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

## Validate incoming documents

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

## BSON nesting

A stored document can contain fields up to 180 levels deep by default. The root counts as level one. Each nested object or array adds a level for its fields or elements. For example, `{ items: [{ sku: "A1" }] }` reaches level three. Empty containers fit at the deepest field level.

Set `maxBSONDepth` to an integer from 21 through 250 when opening a database, client or server. The default is 200. The engine reserves 20 levels for internal BSON, including command envelopes. For example, `MongoDB.memory({ maxBSONDepth: 120 })` gives stored documents 100 levels. The CLI accepts `--max-bson-depth 120`. Read the active setting with `client.db("admin").command({ getParameter: 1, maxBSONDepth: 1 })`.

Inserts, updates and aggregation writes apply the storage limit even with `bypassDocumentValidation`. Overflow carries code `15`. For batch writes, check the statement index in `writeErrors`. The server checks the command envelope before executing its statements. The standalone BSON helpers use a fixed 200-level limit.

## Storage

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
import { EmbeddedClient } from "mongodb-database"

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

## Logical sessions

Use `db.startSession()` to group collection operations under a logical session ID. Inside `withTransaction()`, use the database passed to the callback for every read and write. Committed change events carry the session ID and transaction number.

```js
import { EmbeddedClient } from "mongodb-database"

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

## Snapshot reads and causal sessions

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

## Inspect and cancel live operations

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

## Transactions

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

## Transactions across databases

Use `EmbeddedClient.transaction()` to commit writes across databases in memory or in a durable client. The callback receives a client with `db()` and `bulkWrite()`. Every database shares the same snapshot, including a database first read late in the callback.

```ts
import { EmbeddedClient } from "mongodb-database"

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

## Change streams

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

## Read raw updates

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

## Read large change events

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

## Reading a cursor in batches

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
