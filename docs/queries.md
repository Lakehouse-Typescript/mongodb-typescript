# MongoDB query plans, indexes and catalogs

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Inspect query plans](#inspect-query-plans) · [Inspect query statistics](#inspect-query-statistics) · [Manage query settings](#manage-query-settings) · [Analyze a candidate shard key](#analyze-a-candidate-shard-key) · [Sample documents](#sample-documents) · [Read through a view](#read-through-a-view)

## Inspect query plans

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

## Inspect query statistics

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
import { Binary } from "mongodb-database"

const keyBytes = crypto.getRandomValues(new Uint8Array(32))
const masked = await db.queryStats({
  transformIdentifiers: {
    algorithm: "hmac-sha-256",
    hmacKey: new Binary(keyBytes, Binary.SUBTYPE_SENSITIVE),
  },
}).toArray()
```

On the local server, use `setParameter` on `admin` with `internalQueryStatsRateLimit` and `internalQueryStatsCacheSize`. Run a collectionless aggregation on `admin` with `{ $queryStats: {} }` as the first stage. The `queryStatsRead` action permits ordinary reports and `queryStatsReadTransformed` permits masked reports. Inspect cache usage, evictions and rate limiting in `serverStatus().metrics.queryStats`.

## Manage query settings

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

Settings take priority over plan cache filters and hints. Use index names, key patterns or `{ $natural: 1 }` and `{ $natural: -1 }` for collection scans. The planner uses ordinary index selection when the requested indexes are absent. Use `reject: true` to block matching reads with code 411. Explain remains available for inspecting the shape and settings. For eligible equality joins, `queryFramework: "classic"` selects the pipeline implementation and `"sbe"` allows the embedded engine's optimized join.

An embedded client shares the settings catalog across databases and saves it with the database snapshot. On the local server, start with `transactions: true` to enable the replica set command surface. Run `setQuerySettings` and `removeQuerySettings` on `admin`. Use a collectionless aggregation with a leading `{ $querySettings: { showDebugQueryShape: true } }` to inspect the catalog.

## Analyze a candidate shard key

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

## Sample documents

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

## Read through a view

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

## Aggregations and indexes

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

## Filter nested documents with `$redact`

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

## Rank documents with a text index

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

## Search by location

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

## Check collection integrity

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

## Rebuild collection indexes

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

## Compare database contents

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

## Measure an indexed range and plan splits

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

## Inspect index use and storage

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

For a file-backed database, `fsUsedSize` and `fsTotalSize` report usage and capacity of its filesystem in the requested units. Memory stores, empty database catalogs and runtimes that omit filesystem statistics return zero. A router adds the member readings, so shards on a shared disk each contribute that disk’s capacity.

## List databases and collections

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

## Inspect the cluster catalog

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

## Protect an operation with a collection UUID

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

## Follow a collection across renames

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

## Rename or move a collection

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

## Write aggregation results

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

## Cluster a collection by _id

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

## Keep a rolling log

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
