# MongoDB TypeScript — Embedded BSON document database for Node.js

Query BSON documents in process or connect a MongoDB driver to a local server. Create indexes, combine collections in aggregation pipelines and follow updates with resumable change streams.

Node.js 24+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs)

<a id="run-from-source"></a>

## Quick start

Build the local package from the repository root.

```sh
npm ci
npm run build
```

In this checkout, `mongodb-typescript` resolves to the local build. To use it in another project, run `npm pack` here and install the archive by path with `npm install /path/to/mongodb-typescript-0.1.0.tgz`. The public npm package with the same name is a separate project.

## Embedded collections

After building, save this as `users.mjs` in the project root and run `node users.mjs`. The example opens an in-memory database in the same process, so you can run it independently of the server. The filter selects Ada and the projection returns just her name.

```js
import { MongoDB } from "mongodb-typescript"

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

## Connect a driver

Run `node dist/cli.js --port 0 --database shop --path ./shop.db` and copy the printed URI into your driver. The server starts on loopback with anonymous access. Use a trusted local machine or [configure accounts and roles](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/drivers.md#local-accounts-and-database-roles).

## Change streams

[Resume a stream](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/collections.md#change-streams) from a saved position. See also [transactions](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/collections.md#transactions), [query plans](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/queries.md#inspect-query-plans) and [aggregation pipelines](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/aggregation.md).

## Local replica sets

[Start multiple members](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/clusters.md#local-replica-sets) to try replication and elections.

## Analyze a candidate shard key

[Measure a shard key](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/queries.md#analyze-a-candidate-shard-key) against the documents in your collection.

## Local sharded clusters

[Connect shards and routers](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/clusters.md#local-sharded-clusters) or explore the [compatibility checks](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/verification.md).
