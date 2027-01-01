#!/usr/bin/env node
import { readFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { parseArgs } from 'node:util'
import {
  startServer,
  startShardedCluster,
  startShardMember,
  startConfigMember,
  startReplicaMember,
  startProcessReplicaSet,
  startReplicaSet,
  type ServerOptions,
  type ServerTLS,
} from './server.js'

const invokedName = process.argv[1]?.split(/[\\/]/).pop()
const cliName =
  invokedName === 'mongodb-ts' || invokedName === 'mongodb-database' ? invokedName : 'mongodb'

async function readAccounts(path: string) {
  const contents = await readFile(path, 'utf8')
  try {
    return JSON.parse(contents)
  } catch {
    throw new Error('Expected a JSON authentication file')
  }
}

async function readTLS(
  file?: string,
  caFile?: string,
  optional?: boolean,
  passphraseFile?: string,
): Promise<ServerTLS | undefined> {
  if (file === undefined) {
    if (caFile !== undefined || optional || passphraseFile !== undefined)
      throw new Error('Supply --tls-certificate-key-file to enable TLS')
    return
  }
  if (optional && caFile === undefined)
    throw new Error('Supply --tls-ca-file for optional client certificates')
  const pem = await readFile(file)
  const ca = caFile === undefined ? undefined : await readFile(caFile)
  const passphrase =
    passphraseFile === undefined
      ? undefined
      : (await readFile(passphraseFile, 'utf8')).replace(/\r?\n$/, '')
  return {
    cert: pem,
    key: pem,
    ca,
    passphrase,
    requireClientCertificate: ca !== undefined && !optional,
  }
}

async function pem(input: Record<string, string>) {
  return {
    cert: await readFile(input.cert),
    key: await readFile(input.key),
    ca: input.ca === undefined ? undefined : await readFile(input.ca),
    passphrase:
      input.passphraseFile === undefined
        ? undefined
        : (await readFile(input.passphraseFile, 'utf8')).replace(/\r?\n$/, ''),
  }
}

async function networkSettings(path: string) {
  const input = JSON.parse(await readFile(path, 'utf8'))
  if (!input?.tls?.ca) throw new Error('Supply tls with certificate, key and CA paths')
  return { ...input, tls: await pem(input.tls) }
}

async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string }
    console.log(version)
    return
  }
  const { values } = parseArgs({
    options: {
      host: { type: 'string', default: '127.0.0.1' },
      port: { type: 'string', default: '27017' },
      database: { type: 'string', default: 'test' },
      path: { type: 'string' },
      'require-api-version': { type: 'boolean' },
      'network-message-compressors': { type: 'string' },
      'auth-file': { type: 'string' },
      'auth-store': { type: 'string' },
      'tls-certificate-key-file': { type: 'string' },
      'tls-ca-file': { type: 'string' },
      'tls-passphrase-file': { type: 'string' },
      'tls-allow-connections-without-certificates': { type: 'boolean' },
      'client-path': { type: 'string' },
      transactions: { type: 'boolean' },
      'replica-set': { type: 'string' },
      'replica-directory': { type: 'string' },
      'shard-directory': { type: 'string' },
      'balancer-interval-ms': { type: 'string' },
      shards: { type: 'string' },
      'replicas-per-shard': { type: 'string' },
      'config-servers': { type: 'string' },
      'peer-config': { type: 'string' },
      'shard-member-config': { type: 'string' },
      'config-member-config': { type: 'string' },
      'shard-network': { type: 'string' },
      members: { type: 'string' },
      'fixed-primary': { type: 'boolean' },
      'no-retry-writes': { type: 'boolean' },
      incremental: { type: 'boolean' },
      'no-incremental': { type: 'boolean' },
      'checkpoint-interval': { type: 'string' },
      'max-bson-depth': { type: 'string' },
      'pipeline-length-limit': { type: 'string' },
      'ttl-interval-ms': { type: 'string', default: '60000' },
      help: { type: 'boolean', short: 'h' },
    },
  })
  if (values.help) {
    console.log(
      `Usage: ${cliName} [--database test] [--host 127.0.0.1|::1] [--port 27017] [--path ./data.db | --client-path ./client.db] [--require-api-version] [--network-message-compressors snappy,zlib,zstd|disabled] [--auth-file ./users.json] [--auth-store ./accounts.bson] [--tls-certificate-key-file ./server.pem] [--tls-ca-file ./ca.pem] [--tls-passphrase-file ./passphrase] [--tls-allow-connections-without-certificates] [--incremental | --no-incremental] [--checkpoint-interval 64] [--transactions] [--no-retry-writes] [--replica-set rs0 --members 3 --fixed-primary --replica-directory ./members] [--ttl-interval-ms 60000] [--pipeline-length-limit 1000] [--max-bson-depth 200]`,
    )
    console.log(
      'Runs a loopback server. Set --auth-file for SCRAM or X.509 accounts. Use port 0 for an available port.',
    )
    console.log(
      'The TLS PEM includes the certificate and private key. A client CA enables mutual TLS.',
    )
    console.log(
      'Use --auth-store to persist account changes. Supply --auth-file for the first start.',
    )
    console.log(
      'Use --shard-directory DIR with optional --shards N, --replicas-per-shard N, --config-servers N and --balancer-interval-ms N for a persistent local router.',
    )
    console.log(
      'Use --replica-set NAME for a local replica set. The primary uses --port and the other members use available ports.',
    )
    console.log(
      'Add --replica-directory DIR for separate server processes and durable member snapshots.',
    )
    console.log(
      'Use --checkpoint-interval N for incremental commits, or --no-incremental for complete snapshots.',
    )
    console.log(
      'Start a TLS shard service with --shard-member-config FILE or a configuration voter with --config-member-config FILE. Connect the router with --shard-directory DIR --shard-network FILE.',
    )
    console.log(
      'Use --peer-config FILE to start one independent voting member from JSON. Remote driver hosts require TLS and accounts.',
    )
    console.log(`\nExample:\n  ${cliName} --database orders --port 27017 --path ./orders.db`)
    console.log('\nOptions:\n  -h, --help  Show this help\n  --version   Print the installed version')
  } else {
    const memberOption =
      values['config-member-config'] !== undefined ? 'config-member-config' : 'shard-member-config'
    const memberFile = values[memberOption]
    if (memberFile !== undefined) {
      if (!(
        (process.argv.length === 4 && process.argv[2] === '--' + memberOption) ||
        (process.argv.length === 3 && process.argv[2].startsWith('--' + memberOption + '='))
      ))
        throw new Error(
          'Use --' + memberOption + ' by itself and put member settings in the JSON file',
        )
      const settings = await networkSettings(memberFile)
      const service =
        memberOption === 'config-member-config'
          ? await startConfigMember(settings)
          : await startShardMember(settings)
      console.log(service.address)
      const stop = async () => {
        await service.close()
      }
      process.once('SIGINT', stop)
      process.once('SIGTERM', stop)
      return
    }
    if (values['peer-config'] !== undefined) {
      if (!(
        (process.argv.length === 4 && process.argv[2] === '--peer-config') ||
        (process.argv.length === 3 && process.argv[2].startsWith('--peer-config='))
      ))
        throw new Error('Use --peer-config by itself and put member settings in the JSON file')
      const settings = JSON.parse(await readFile(values['peer-config'], 'utf8'))
      const { peerTLS, tls, authFile } = settings
      if (authFile !== undefined && settings.auth !== undefined)
        throw new Error('Choose auth or authFile for driver accounts')
      if (!peerTLS?.ca) throw new Error('Supply peerTLS with certificate, key and CA paths')
      const member = await startReplicaMember({
        ...settings,
        auth: authFile === undefined ? settings.auth : await readAccounts(authFile),
        peerTLS: await pem(peerTLS),
        tls:
          tls === undefined
            ? undefined
            : { ...(await pem(tls)), requireClientCertificate: tls.requireClientCertificate },
        onError(error: unknown) {
          console.error(error instanceof Error ? error.message : 'Member failed')
          process.exitCode = 1
        },
      })
      console.log(member.uri)
      const stop = async () => {
        await member.close()
      }
      process.once('SIGINT', stop)
      process.once('SIGTERM', stop)
      return
    }
    const host = values.host
    if (host !== '127.0.0.1' && host !== '::1')
      throw new Error('Choose a loopback host of 127.0.0.1 or ::1')
    const port = Number(values.port)
    if (!Number.isInteger(port) || port < 0 || port > 65535)
      throw new Error('Choose a port from 0 through 65535')
    const authFile = values['auth-file']
    const auth = authFile === undefined ? undefined : await readAccounts(authFile)
    const storePath = values['auth-store']
    const setName = values['replica-set']
    const directory = values['replica-directory']
    if (directory !== undefined && (setName === undefined || values['client-path'] !== undefined))
      throw new Error('Use --replica-directory with --replica-set and dedicated member storage')
    if (setName === undefined && values['fixed-primary'])
      throw new Error('Supply --replica-set with --fixed-primary')
    if (setName === undefined && values.members !== undefined)
      throw new Error('Supply --replica-set with --members')
    if (setName !== undefined && (values.path !== undefined || values['no-retry-writes']))
      throw new Error('Use --client-path and retryable writes for a replica set')
    const members = Number(values.members ?? 3)
    if (setName !== undefined && (!Number.isInteger(members) || members < 1 || members > 7))
      throw new Error('Expected one to seven voting members')
    const checkpointInterval = values['checkpoint-interval']
    if (values['no-incremental'] && (values.incremental || checkpointInterval !== undefined))
      throw new Error('Choose either complete snapshots or incremental storage')
    const compression = values['network-message-compressors']
    const options: ServerOptions = {
      requireApiVersion: values['require-api-version'],
      compressors:
        compression === 'disabled' ? [] : (compression?.split(',') as ServerOptions['compressors']),
      tls: await readTLS(
        values['tls-certificate-key-file'],
        values['tls-ca-file'],
        values['tls-allow-connections-without-certificates'],
        values['tls-passphrase-file'],
      ),
      auth: storePath === undefined ? auth : { ...auth, storePath },
      host,
      database: values.database,
      clientPath: values['client-path'],
      incremental: values['no-incremental']
        ? false
        : checkpointInterval === undefined
          ? values.incremental
          : { checkpointInterval: Number(checkpointInterval) },
      ttlMonitorIntervalMS: Number(values['ttl-interval-ms']),
      maxBSONDepth:
        values['max-bson-depth'] === undefined ? undefined : Number(values['max-bson-depth']),
      pipelineLengthLimit:
        values['pipeline-length-limit'] === undefined
          ? undefined
          : Number(values['pipeline-length-limit']),
    }
    const shardDirectory = values['shard-directory']
    const networkFile = values['shard-network']
    if (networkFile !== undefined && shardDirectory === undefined)
      throw new Error('Supply --shard-directory with --shard-network')
    const configs = values['config-servers']
    if (configs !== undefined && shardDirectory === undefined)
      throw new Error('Supply --shard-directory with --config-servers')
    const replicas = values['replicas-per-shard']
    if (replicas !== undefined && shardDirectory === undefined)
      throw new Error('Supply --shard-directory with --replicas-per-shard')
    const interval = values['balancer-interval-ms']
    if (interval !== undefined && shardDirectory === undefined)
      throw new Error('Supply --shard-directory with --balancer-interval-ms')
    if (shardDirectory === undefined && values.shards !== undefined)
      throw new Error('Supply --shard-directory with --shards')
    if (
      shardDirectory !== undefined &&
      (setName !== undefined ||
        values.path !== undefined ||
        options.clientPath !== undefined ||
        options.incremental !== undefined ||
        values['no-retry-writes'] ||
        process.argv
          .slice(2)
          .some((v) => v === '--ttl-interval-ms' || v.startsWith('--ttl-interval-ms=')))
    )
      throw new Error('Use dedicated shard storage and router settings with --shard-directory')
    const server =
      shardDirectory !== undefined
        ? await startShardedCluster({
            ...options,
            port,
            directory: shardDirectory,
            networkShards:
              networkFile === undefined ? undefined : await networkSettings(networkFile),
            configServers: configs === undefined ? undefined : Number(configs),
            replicasPerShard: replicas === undefined ? undefined : Number(replicas),
            balancerIntervalMS: interval === undefined ? undefined : Number(interval),
            onBalancerError: (error) =>
              console.error(error instanceof Error ? error.message : String(error)),
            shards: values.shards === undefined ? undefined : Number(values.shards),
          })
        : setName === undefined
          ? await startServer({
              ...options,
              port,
              path: values.path,
              transactions: values.transactions,
              retryWrites: values['no-retry-writes'] ? false : undefined,
            })
          : directory !== undefined
            ? await startProcessReplicaSet({
                ...options,
                directory,
                setName,
                elections: !values['fixed-primary'],
                ports: [port, ...Array(members - 1).fill(0)],
              })
            : await startReplicaSet({
                ...options,
                setName,
                elections: !values['fixed-primary'],
                ports: [port, ...Array(members - 1).fill(0)],
              })
    console.log(server.uri)
    const stop = async () => {
      await server.close()
    }
    process.once('SIGINT', stop)
    process.once('SIGTERM', stop)
  }
}

main().catch((error: unknown) => {
  console.error(
    `${cliName}: ${error instanceof Error ? error.message : String(error)}\nRun ${cliName} --help for usage.`,
  )
  process.exitCode = 1
})
