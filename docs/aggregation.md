# Time series, aggregation and GridFS

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Store time-series measurements](#store-time-series-measurements) · [Calculate and round numeric fields](#calculate-and-round-numeric-fields) · [Search and slice text](#search-and-slice-text) · [Filter and update bit flags](#filter-and-update-bit-flags) · [Work with arrays and sets](#work-with-arrays-and-sets) · [Join orders to inventory](#join-orders-to-inventory)

## Store time-series measurements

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

## Calculate and round numeric fields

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

## Search and slice text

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

## Filter and update bit flags

Use `$bitsAllSet`, `$bitsAnySet`, `$bitsAllClear`, or `$bitsAnyClear` with an array of bit positions, a numeric mask, or a BSON binary mask. Bit zero is the low bit of the first byte. Positions above bit 63 repeat the sign bit for signed integers. Binary fields use zero for positions beyond their last byte.

This example stores two flags, enables a third with `$bit`, and reads the low four bits. Use `Long` for signed 64-bit flags. The embedded API exports it alongside `MongoDB`.

```js
import { Long } from "mongodb-database"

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

## Work with arrays and sets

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

## Join orders to inventory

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

For an unindexed join, the engine can build a `HashJoin` for up to 10,000 foreign records and 100 MiB of document data. Larger collections and queries with `allowDiskUse: false` use a `NestedLoopJoin` when the query needs a collection scan. If the target collection is absent, each input receives an empty result array.

A matching foreign row appears once even when several keys match. Missing fields and empty local arrays use a `null` key. The inner pipeline runs on the matches and can access the input through `let`. A nested join inherits those variables.

Use `$unwind` on the result array for one row per match. Set `preserveNullAndEmptyArrays: true` to keep unmatched orders. The `includeArrayIndex` option stores each array position as a BSON long.

## Join through a view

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

## Combine collections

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

## Follow links between documents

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

## Group results and build histograms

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

## Pipeline length and nesting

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

## Sorting large results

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

## Aggregation memory limits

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

## Convert imported fields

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

## Dates and time zones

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

## Window functions and missing values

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

## Convert an existing index to unique

Use `prepareUnique` to block new duplicate keys while you resolve conflicts already in the collection. Existing documents can keep their current keys during other updates. The prepared state persists across restarts.

```ts
import { IndexConversionError } from "mongodb-database"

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

## Automatic expiration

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

## Stream files with GridFS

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
import { NodeGridFSBucket } from "mongodb-database/server"

const files = new NodeGridFSBucket(db, { bucketName: "attachments" })
const upload = files.openUploadStream("report.pdf")
await pipeline(createReadStream("report.pdf"), upload)
await pipeline(files.openDownloadStream(upload.id), createWriteStream("copy.pdf"))
```

Set `readConcern`, `writeConcern`, `chunkSizeBytes` and `timeoutMS` on a bucket. A per-operation `timeoutMS` overrides the bucket deadline, and zero allows unlimited time. Pass an `AbortSignal` as `signal` to cancel an operation. The deadline includes time waiting for a source or destination. Storage writes already submitted can still finish.
