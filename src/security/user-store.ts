import {
  catalogFrom,
  parseRoles,
  roleDocument,
  validateRoles,
  resolveRoles,
  retainsAccess,
  type RoleCatalog,
} from './roles.js'
import { restrictions } from '../query/restrictions.js'
import { open, stat } from 'node:fs/promises'
import { resolve } from 'node:path'
import type { BigIntStats } from 'node:fs'
import { Binary, UUID, hex } from '../bson/bson.js'
import { fileStorage, FileCommitError } from '../storage/file.js'
import { CommitQueue } from '../storage/persistence.js'
import { readSnapshot, snapshot, type Storage } from '../storage/storage.js'
import {
  accountName,
  accounts,
  principal,
  type Account,
  type ServerAuth,
  type StoredServerAuth,
  type Verifier,
} from './scram.js'
import { check, object, type Doc } from '../values.js'

type Users = Map<string, Account>
const legacy = 'mongodb-typescript/accounts/1'
const format = 'mongodb-typescript/accounts/2'
const roleFormat = 'mongodb-typescript/accounts/3'
async function encode(users: Users, sha1: boolean, catalog: RoleCatalog) {
  return snapshot({
    // Earlier readers must reject stores with policies they cannot enforce.
    ...(catalog.size && { roles: Array.from(catalog.values(), roleDocument) }),
    format: catalog.size
      ? roleFormat
      : [...users.values()].some((a) => a.principal.restrictions.rules.length)
        ? format
        : legacy,
    sha1,
    users: Array.from(users.values(), ({ principal: p, customData, verifiers }) => ({
      user: p.user,
      db: p.db,
      userId: p.userId,
      roles: p.roles,
      ...(p.restrictions.rules.length && { authenticationRestrictions: p.restrictions.rules }),
      ...(customData && { customData }),
      verifiers: Array.from(verifiers.values(), (v) => ({
        ...v,
        stored: new Binary(v.stored),
        server: new Binary(v.server),
      })),
    })),
  })
}
async function decode(bytes: Uint8Array, clientCA: boolean) {
  const { format: version, users: rows, sha1, roles: definitions } = await readSnapshot(bytes)
  const error = 'Invalid account store'
  check(
    (version === roleFormat || version === format || version === legacy) &&
      Array.isArray(rows) &&
      typeof sha1 === 'boolean',
    error,
  )
  check(version === roleFormat || definitions === undefined, error)
  const catalog = catalogFrom(version === roleFormat ? definitions : [], true)
  const users: Users = new Map()
  for (const row of rows) {
    check(object(row), error)
    const { user, db, userId, roles, customData } = row
    check(
      typeof db === 'string' &&
        userId instanceof UUID &&
        Array.isArray(row.verifiers) &&
        (customData === undefined || object(customData)),
      error,
    )
    accountName(user, db, clientCA)
    check(version !== legacy || row.authenticationRestrictions === undefined, error)
    const policy = restrictions(row.authenticationRestrictions, true)
    const key = db + '.' + user
    check(!users.has(key), error)
    const verifiers = new Map<string, Verifier>()
    for (const v of row.verifiers) {
      check(object(v), error)
      const { algorithm, salt, iterations, stored, server } = v
      const strong = algorithm === 'sha256',
        length = strong ? 32 : 20
      const mech = strong ? 'SCRAM-SHA-256' : 'SCRAM-SHA-1'
      check(
        (strong || (sha1 && algorithm === 'sha1')) &&
          !verifiers.has(mech) &&
          typeof salt === 'string' &&
          Buffer.from(salt, 'base64').length === (strong ? 28 : 16) &&
          iterations === (strong ? 15000 : 10000) &&
          stored instanceof Binary &&
          stored.length() === length &&
          server instanceof Binary &&
          server.length() === length,
        error,
      )
      verifiers.set(mech, {
        algorithm,
        salt,
        iterations,
        stored: Buffer.from(stored.buffer),
        server: Buffer.from(server.buffer),
      })
    }
    check((db === '$external') === (verifiers.size === 0), error)
    users.set(key, {
      principal: await principal(user, db, parseRoles(roles, db, catalog), userId, policy, catalog),
      customData,
      verifiers,
    })
  }
  return { users, sha1, catalog }
}
function stamp(info: BigIntStats) {
  return [info.dev, info.ino, info.size, info.mtimeNs, info.ctimeNs].join(':')
}

export class AccountDirectory {
  staticAccounts = false
  catalog: RoleCatalog = new Map()
  readonly users: Users = new Map()
  readonly connections = new Set<(revoked: Set<string>) => void>()
  readonly #queue = new CommitQueue()
  #bytes?: Uint8Array
  #stamp?: string
  onRevoke?: (uids: Set<string>) => Promise<unknown>
  private constructor(
    readonly clientCA: boolean,
    readonly sha1: boolean,
    private readonly path?: string,
    private readonly storage?: Storage,
  ) {}
  static async open(auth: ServerAuth | StoredServerAuth, clientCA: boolean, dbPath?: string) {
    check(object(auth), 'Expected an authentication configuration')
    const { storePath, allowScramSha1 } = auth
    check(
      allowScramSha1 === undefined || typeof allowScramSha1 === 'boolean',
      'Expected a boolean allowScramSha1',
    )
    check(
      storePath === undefined || (typeof storePath === 'string' && storePath.length),
      'Expected an account store path',
    )
    const path = storePath && resolve(storePath)
    check(
      !path || !dbPath || path !== resolve(dbPath),
      'Account and data files require separate paths',
    )
    const storage = path ? await fileStorage(path) : undefined
    let bytes = await storage?.load()
    let users: Users,
      catalog: RoleCatalog,
      sha1 = allowScramSha1 ?? false
    if (bytes !== undefined) {
      const saved = await decode(bytes, clientCA)
      check(
        allowScramSha1 === undefined || allowScramSha1 === saved.sha1,
        'Account store mechanism settings differ',
      )
      users = saved.users
      catalog = saved.catalog
      sha1 = saved.sha1
    } else {
      check(auth.users !== undefined, 'Initialize the account store with users')
      catalog = catalogFrom(auth.roles === undefined ? [] : auth.roles)
      users = await accounts(auth, clientCA, catalog)
      if (storage) {
        bytes = await encode(users, sha1, catalog)
        await storage.save(bytes, undefined)
      }
    }
    const directory = new AccountDirectory(clientCA, sha1, path, storage)
    directory.#bytes = bytes
    await directory.#publish(users, catalog)
    return directory
  }
  async #publish(users: Users, catalog: RoleCatalog) {
    const revoked = new Set<string>()
    for (const [key, old] of this.users) {
      const next = users.get(key)?.principal
      const prior = old.principal
      if (next && next.userId.toString() === prior.userId.toString() && retainsAccess(prior, next))
        next.uid = prior.uid
      else revoked.add(hex(prior.uid.buffer))
    }
    this.catalog = catalog
    this.users.clear()
    for (const [key, account] of users) this.users.set(key, account)
    for (const refresh of this.connections) refresh(revoked)
    if (revoked.size) await this.onRevoke?.(revoked)
  }
  async #refresh() {
    if (!this.path) return
    if (this.#stamp === stamp(await stat(this.path, { bigint: true }))) return
    // Read the revision and bytes from a single open file across atomic renames.
    const file = await open(this.path, 'r')
    try {
      const current = stamp(await file.stat({ bigint: true }))
      const bytes = await file.readFile()
      if (!this.#bytes || !bytes.equals(this.#bytes)) {
        const next = await decode(bytes, this.clientCA)
        check(next.sha1 === this.sha1, 'Account store mechanism settings differ')
        await this.#publish(next.users, next.catalog)
        this.#bytes = bytes
      }
      this.#stamp = current
    } finally {
      await file.close()
    }
  }
  refresh() {
    return this.path ? this.#queue.run(() => this.#refresh()) : this.#queue.pending
  }
  get pending() {
    return this.#queue.pending
  }
  change(work: (users: Users, catalog: RoleCatalog) => Promise<Doc>, roleChange = false) {
    return this.#queue.run(async () => {
      await this.#refresh()
      check(!this.staticAccounts, 'Update static driver accounts in the member configuration', 115)
      const staged = new Map(this.users)
      const catalog = new Map(this.catalog)
      const result = await work(staged, catalog)
      if (roleChange) {
        validateRoles(catalog)
        for (const [key, account] of staged) {
          const p = account.principal
          staged.set(key, {
            ...account,
            principal: { ...p, uid: new Binary(p.uid.buffer), ...resolveRoles(p.roles, catalog) },
          })
        }
      }
      let publishedError: FileCommitError | undefined
      if (this.storage) {
        const bytes = await encode(staged, this.sha1, catalog)
        try {
          await this.storage.save(bytes, this.#bytes)
        } catch (error) {
          if (!(error instanceof FileCommitError)) throw error
          publishedError = error
        }
        this.#bytes = bytes
        this.#stamp = undefined
      }
      await this.#publish(staged, catalog)
      if (publishedError) throw publishedError
      return result
    })
  }
}
