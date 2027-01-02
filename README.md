# MongoDB TypeScript - Query BSON documents and run aggregation pipelines

Store and query BSON documents directly in Node.js or connect a MongoDB driver to a local server. Build indexes, combine collections in aggregation pipelines and resume change streams from a saved position.

Node.js 24+ · [`mongodb-database` on npm](https://www.npmjs.com/package/mongodb-database) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/mongodb-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="run-from-source"></a>

## Quick start

Install the embedded database and local server in your Node.js project.

```sh
npm install mongodb-database
```

## Embedded collections

Save this as `users.mjs` in your project and run `node users.mjs`. The query selects adults from an in-memory collection. Only Ada is 18 or older, and the projection keeps just her name.

```js
import { MongoDB } from "mongodb-database"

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

Start a local server with `npx mongodb-database --port 0 --database shop --path ./shop.db`. It picks a free port and prints the URI to use with your driver.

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

Run `npx mongodb-database --help` for options or `npx mongodb-database --version` to check the installed version. The package also provides the `mongodb` command.

Use `--database` to name the database and `--path` to keep it between sessions. Choose a fresh file for each independent example so a later query sees just that example’s documents.

## Run the example locally

After installing dependencies, run `npm run demo` from the repository root to try the [local example](examples/quickstart.mjs). The projection returns Ada’s name.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `mongodb`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `mongodb` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/mongodb" --version
```
