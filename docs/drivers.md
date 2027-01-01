# MongoDB drivers, authorization and TLS

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Start a local server](#start-a-local-server) · [Use the official Node.js driver locally](#use-the-official-nodejs-driver-locally) · [Stable API version 1](#stable-api-version-1) · [Check stored definitions against the Stable API](#check-stored-definitions-against-the-stable-api) · [Wire compression](#wire-compression) · [Local accounts and database roles](#local-accounts-and-database-roles)

## Start a local server

The installed CLI is `mongodb`, also available as `mongodb-ts` and `mongodb-database`.

Use Node.js 24 or newer. Install the package in your application or [build it from source](../README.md#install-from-source). The certificate tests use the OpenSSL 3 command-line tool.

```sh
npm install mongodb-database
npx mongodb-database --port 0 --database shop --path ./shop.db
```

Copy the printed connection URI into your driver. The example uses `--port 0` to select an available port. Omit the flag to use port 27017. The server listens on IPv4 loopback by default. Use `--host ::1` for IPv6 loopback. Stop the server with Ctrl+C.

The server allows anonymous access by default. Run it on a trusted local machine. Add [local accounts](#local-accounts-and-database-roles) to require sign-in for data operations. To work entirely in one process, go straight to [embedded collections](../README.md#embedded-collections) after installation.

## Use the official Node.js driver locally

Install the driver with `npm install mongodb` alongside `mongodb-database`.

```js
import { MongoClient } from "mongodb"
import { startServer } from "mongodb-database/server"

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
npx mongodb-database --port 0 --database shop --client-path ./shop.client --transactions
```

The equivalent API is `await startServer({ database: "shop", clientPath: "./shop.client", transactions: true })`. Use the same `session` for each operation inside `session.withTransaction()`, including `client.bulkWrite()`. The server saves all participating databases and their change events together.

Use `{ client }` to share an open embedded client with the server. For one named database, use `{ db }`, `{ path: "./shop.db" }` or the CLI option `--path ./shop.db`. The caller retains ownership of a supplied database or client after server shutdown.

## Transfer exact IDs and decimals

Pass values from the Node.js driver's `BSON` namespace or the `bson` package directly to embedded inserts, `serialize` and `EJSON.stringify`. Canonical Extended JSON keeps the type of each field. Use `useBigInt64` to read signed 64-bit integers as JavaScript `bigint` values for SQL and analytics clients.

```js
import { BSON } from "mongodb"
import { EJSON, MongoDB } from "mongodb-database"

const db = MongoDB.memory()
try {
  const orders = db.collection("orders")
  const _id = BSON.Long.fromString("9007199254740993")
  await orders.insertOne({ _id, amount: BSON.Decimal128.fromString("123.450") })
  const json = EJSON.stringify(await orders.findOne({ _id }), { relaxed: false })
  const row = EJSON.parse(json, { useBigInt64: true })
  console.log(row._id, row.amount.toString()) // 9007199254740993n, "123.450"
} finally {
  await db.close()
}
```

The same `useBigInt64` option works with `EJSON.deserialize` and binary BSON `deserialize`. Dates retain their millisecond values and binary fields retain their subtype and written bytes.

## Stable API version 1

Use the driver's `serverApi` option to send version 1 with every command, including the handshake, cursor batches and transaction commands. Set `requireApiVersion: true` on a local listener or pass `--require-api-version` to the CLI to require versioned clients. The default accepts both versioned and unversioned clients.

```js
import { MongoClient, ServerApiVersion } from "mongodb"
import { startServer } from "mongodb-database/server"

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

## Check stored definitions against the Stable API

Before switching an application to strict mode, run `validateDBMetadata` to check the indexes and views it uses. The check reads the committed catalog and leaves the definitions and documents intact.

```js
import { EmbeddedClient } from "mongodb-database"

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

## Wire compression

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

## Local accounts and database roles

Pass `auth` to `startServer` to require authentication for data operations. Supply the same object as a JSON file with `--auth-file ./users.json` for the CLI. Keep this file private to the server account, with mode `0600` on Unix. By default, the server loads initial accounts at startup and keeps account changes in memory. Use [a private account store](#managing-accounts-while-the-server-runs) to keep updates across restarts. The printed URI contains the address and database name. Supply credentials separately through the driver.

```js
import { randomUUID } from "node:crypto"
import { MongoClient } from "mongodb"
import { startServer } from "mongodb-database/server"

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

## Custom roles and collection privileges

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

## Managing accounts while the server runs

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
npx mongodb-database --auth-file ./users.json --auth-store ./accounts.bson --tls-certificate-key-file ./server.pem

# Start again after stopping the first process
npx mongodb-database --auth-store ./accounts.bson --tls-certificate-key-file ./server.pem
```

In the API, use `auth: { users, storePath: "./accounts.bson" }` on first start and `auth: { storePath: "./accounts.bson" }` to reopen. The file holds salted SCRAM verifiers, account IDs, roles, and custom data. Protect it and its backups with private filesystem permissions. Each change publishes an atomic, checksummed snapshot. Listeners sharing the same file check its revision before handling commands. A competing write can report code 112. Read the current account state before retrying.

## Restricting account addresses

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

## TLS and X.509 client certificates

Set `tls` to require encrypted connections on the listener. The server accepts TLS 1.2 and newer. Use a server certificate whose subject alternative names include the selected IP address, `127.0.0.1` or `::1`. The returned URI includes `tls=true`. Provide the issuing CA to the driver for server verification.

```js
import { readFile } from "node:fs/promises"
import { MongoClient } from "mongodb"
import { startServer } from "mongodb-database/server"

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
npx mongodb-database --database shop --auth-file ./users.json \
  --tls-certificate-key-file ./server.pem --tls-ca-file ./ca.pem
```

| Connection mode | Server options | CLI |
| --- | --- | --- |
| TLS with server verification | `tls: { cert, key }` | `--tls-certificate-key-file ./server.pem` |
| Mutual TLS | Add `ca` to verify and require client certificates | Add `--tls-ca-file ./ca.pem` |
| X.509 and password clients together | Add `ca` and `requireClientCertificate: false` | Add `--tls-ca-file ./ca.pem --tls-allow-connections-without-certificates` |

TLS verifies the connection. Use `auth.users` to grant database roles. Optional client certificates still undergo verification when presented. For encrypted server keys, use `tls.passphrase` or `--tls-passphrase-file` with a private file. Restart the listener to pick up new certificate files.
