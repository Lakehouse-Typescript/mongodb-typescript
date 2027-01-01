# MongoDB TypeScript

Store and query BSON documents directly in Node.js or connect a MongoDB driver to a local server. Build indexes, combine collections in aggregation pipelines and resume change streams from a saved position.

Node.js 24+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="run-from-source"></a>

## Quick start

Build from the repository root. Here, `mongodb-typescript` resolves to your local build.

```sh
npm ci
npm run build
```

[Install from source](#install-from-source) to use this build in your app. The name `mongodb-typescript` on the public npm registry belongs to a separate project.

## Embedded collections

Save this as `users.mjs` in the repository root and run `node users.mjs`. The query selects adults from an in-memory collection. Only Ada is 18 or older, and the projection keeps just her name.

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

Start a local server with `node dist/cli.js --port 0 --database shop --path ./shop.db`. It picks a free port and prints the URI to use with your driver.

The server listens on loopback and allows anonymous access by default. Use a trusted local machine or [configure accounts and roles](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/drivers.md#local-accounts-and-database-roles).

## Change streams

[Resume a stream](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/collections.md#change-streams) from a saved position. See also [transactions](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/collections.md#transactions), [query plans](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/queries.md#inspect-query-plans) and [aggregation pipelines](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/aggregation.md).

## Local replica sets

[Start multiple members](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/clusters.md#local-replica-sets) to try replication and elections.

## Analyze a candidate shard key

[Measure a shard key](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/queries.md#analyze-a-candidate-shard-key) against the documents in your collection.

## Local sharded clusters

[Connect shards and routers](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/clusters.md#local-sharded-clusters) or explore the [compatibility checks](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/docs/verification.md).

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `mongodb`.

Use `--database` to name the database and `--path` to keep it between sessions. Choose a fresh file for each independent example so a later query sees just that example’s documents.

## Install from source

From the repository root, install this checkout in a temporary project. The last command prints the version of the installed `mongodb` CLI.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/mongodb" --version
```
