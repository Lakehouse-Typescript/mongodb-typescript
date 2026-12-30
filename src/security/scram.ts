import {
  restrictions,
  type Endpoints,
  type AuthenticationRestriction,
} from '../query/restrictions.js'
import { createHash, createHmac, pbkdf2, randomBytes, timingSafeEqual } from 'node:crypto'
import { promisify } from 'node:util'
import { Binary, UUID } from '../bson/bson.js'
import { checkDatabaseName } from '../database.js'
import { userDigest } from '../write/sessions.js'
import { preparePassword } from './saslprep.js'
import { check, object, type Doc } from '../values.js'

import {
  parseRoles,
  resolveRoles,
  type RoleCatalog,
  type EffectiveRoles,
  type DatabaseRole,
  type ServerRole,
} from './roles.js'
export interface ServerUser {
  authenticationRestrictions?: readonly AuthenticationRestriction[]
  user: string
  pwd: string
  db?: string
  roles: readonly (string | DatabaseRole)[]
}
export interface X509User {
  authenticationRestrictions?: readonly AuthenticationRestriction[]
  user: string
  db: '$external'
  pwd?: never
  roles: readonly DatabaseRole[]
}
export interface ServerAuth {
  roles?: readonly ServerRole[]
  users: readonly (ServerUser | X509User)[]
  storePath?: string
  allowScramSha1?: boolean
}
export interface StoredServerAuth {
  storePath: string
  users?: never
  allowScramSha1?: boolean
}
export interface Principal extends EffectiveRoles {
  restrictions: ReturnType<typeof restrictions>
  userId: UUID
  user: string
  db: string
  uid: Binary
  roles: DatabaseRole[]
}
type Algorithm = 'sha256' | 'sha1'
export interface Verifier {
  algorithm: Algorithm
  salt: string
  iterations: number
  stored: Buffer
  server: Buffer
}
export interface Account {
  customData?: Doc
  principal: Principal
  verifiers: Map<string, Verifier>
}
const derive = promisify(pbkdf2)
function sign(algorithm: Algorithm, key: Buffer, data: string) {
  return createHmac(algorithm, key).update(data).digest()
}
async function verifier(algorithm: Algorithm, password: string): Promise<Verifier> {
  const salt = randomBytes(algorithm === 'sha256' ? 28 : 16)
  const iterations = algorithm === 'sha256' ? 15000 : 10000
  const key = await derive(password, salt, iterations, algorithm === 'sha256' ? 32 : 20, algorithm)
  const client = sign(algorithm, key, 'Client Key')
  const stored = createHash(algorithm).update(client).digest()
  const server = sign(algorithm, key, 'Server Key')
  key.fill(0)
  client.fill(0)
  return { algorithm, salt: salt.toString('base64'), iterations, stored, server }
}

export function accountName(user: unknown, db: string, clientCA: boolean): asserts user is string {
  if (db === '$external') check(clientCA, 'X.509 accounts require a TLS client CA')
  else checkDatabaseName(db)
  check(
    db !== 'local' &&
      !db.includes('@') &&
      typeof user === 'string' &&
      user.length &&
      !user.includes('\0'),
    'Invalid account',
  )
}

export function mechanisms(value: unknown, sha1: boolean) {
  const enabled = sha1 ? ['SCRAM-SHA-256', 'SCRAM-SHA-1'] : ['SCRAM-SHA-256']
  if (value === undefined) return enabled
  check(Array.isArray(value), 'Expected an array of authentication mechanisms', 14)
  check(value.length && value.every((m) => enabled.includes(m)), 'Invalid authentication mechanism')
  return enabled.filter((m) => value.includes(m))
}

export async function credentials(user: string, db: string, pwd: unknown, enabled: string[]) {
  const verifiers = new Map<string, Verifier>()
  if (db === '$external') {
    check(pwd === undefined, 'X.509 accounts use a certificate subject')
    return verifiers
  }
  check(pwd !== undefined, 'Expected a password')
  check(typeof pwd === 'string', 'Expected a password string', 14)
  check(pwd.length, 'Expected a nonempty password', 50687)
  for (const mech of enabled) {
    if (mech === 'SCRAM-SHA-256')
      verifiers.set(mech, await verifier('sha256', preparePassword(pwd)))
    else {
      const digest = createHash('md5')
        .update(user + ':mongo:' + pwd)
        .digest('hex')
      verifiers.set(mech, await verifier('sha1', digest))
    }
  }
  return verifiers
}

export async function principal(
  user: string,
  db: string,
  roles: DatabaseRole[],
  userId = new UUID(),
  policy = restrictions(undefined),
  catalog: RoleCatalog = new Map(),
): Promise<Principal> {
  return {
    user,
    db,
    userId,
    uid: await userDigest({ user, db }),
    restrictions: policy,
    roles,
    ...resolveRoles(roles, catalog),
  }
}

export async function accounts(
  auth: ServerAuth,
  clientCA = false,
  catalog: RoleCatalog = new Map(),
) {
  check(Array.isArray(auth.users) && auth.users.length, 'Expected at least one user')
  const users = new Map<string, Account>()
  for (const entry of auth.users) {
    check(object(entry), 'Expected an account')
    const { user, pwd, db = 'admin', roles } = entry
    accountName(user, db, clientCA)
    check(!users.has(db + '.' + user), 'Duplicate account')
    const grants = parseRoles(roles, db, catalog)
    const policy = restrictions(entry.authenticationRestrictions)
    const verifiers = await credentials(user, db, pwd, mechanisms(undefined, !!auth.allowScramSha1))
    users.set(db + '.' + user, {
      principal: await principal(user, db, grants, undefined, policy, catalog),
      verifiers,
    })
  }
  return users
}

function verifyPolicies(p: Principal, endpoints: Endpoints) {
  p.restrictions.verify(endpoints)
  for (const policy of p.policies) policy.verify(endpoints)
}
const failed = 'Authentication failed.'
function payload(cmd: Doc) {
  check(
    cmd.payload instanceof Binary && cmd.payload.sub_type === 0 && cmd.payload.length() <= 16384,
    failed,
    18,
  )
  return Buffer.from(cmd.payload.buffer).toString('utf8')
}
function response(data: string, done = false) {
  return { conversationId: 1, done, payload: new Binary(Buffer.from(data)) }
}
type Challenge = {
  principal: Principal
  verifier: Verifier
  nonce: string
  transcript: string
  skipEmpty: boolean
}

export class Authentication {
  #challenge?: Challenge
  #final?: Principal
  #signedIn?: Principal
  get principal() {
    const previous = this.#signedIn
    if (!previous) return
    const current = this.users.get(previous.db + '.' + previous.user)?.principal
    if (
      current?.userId.toString() === previous.userId.toString() &&
      current.restrictions.allows(this.endpoints) &&
      current.policies.every((policy) => policy.allows(this.endpoints))
    )
      return current
    this.#signedIn = undefined
  }
  constructor(
    private readonly users: Map<string, Account>,
    private readonly endpoints: Endpoints,
  ) {}
  x509(cmd: Doc, db: string, subject?: string) {
    this.#challenge = this.#final = undefined
    check(
      !this.principal &&
        cmd.mechanism === 'MONGODB-X509' &&
        db === '$external' &&
        subject &&
        (cmd.user === undefined || cmd.user === subject),
      failed,
      18,
    )
    const account = this.users.get('$external.' + subject)
    check(account, failed, 18)
    verifyPolicies(account.principal, this.endpoints)
    this.#signedIn = account.principal
    return { dbname: db, user: subject, ok: 1 }
  }
  mechanisms(name: string) {
    const account = this.users.get(name)
    return account ? [...account.verifiers.keys()] : []
  }
  start(cmd: Doc, db: string) {
    this.#challenge = this.#final = undefined
    check(!this.principal && typeof db === 'string' && !db.includes('.'), failed, 18)
    const first = payload(cmd)
    const match = /^n,,n=((?:[^,=\0]|=2C|=3D)+),r=([!-+\x2d-~]+)$/.exec(first)
    check(match, failed, 18)
    const user = match[1].replaceAll('=2C', ',').replaceAll('=3D', '=')
    const account = this.users.get(db + '.' + user)
    const verifier = account?.verifiers.get(cmd.mechanism)
    check(account && verifier, failed, 18)
    const nonce = match[2] + randomBytes(24).toString('base64')
    const reply = 'r=' + nonce + ',s=' + verifier.salt + ',i=' + verifier.iterations
    this.#challenge = {
      principal: account.principal,
      verifier,
      nonce,
      transcript: first.slice(3) + ',' + reply + ',',
      skipEmpty: cmd.options?.skipEmptyExchange === true,
    }
    return response(reply)
  }
  continue(cmd: Doc) {
    const challenge = this.#challenge,
      final = this.#final
    this.#challenge = this.#final = undefined
    check(cmd.conversationId === 1, failed, 18)
    const data = payload(cmd)
    if (final) {
      check(
        data === '' &&
          cmd.$db === final.db &&
          this.users.get(final.db + '.' + final.user)?.principal === final,
        failed,
        18,
      )
      verifyPolicies(final, this.endpoints)
      this.#signedIn = final
      return response('', true)
    }
    check(
      challenge &&
        cmd.$db === challenge.principal.db &&
        this.users.get(challenge.principal.db + '.' + challenge.principal.user)?.principal ===
          challenge.principal,
      failed,
      18,
    )
    const {
      verifier: { algorithm, stored, server },
      transcript,
      principal,
      skipEmpty,
      nonce,
    } = challenge
    const header = 'c=biws,r=' + nonce
    check(data.startsWith(header + ',p='), failed, 18)
    const encoded = data.slice(header.length + 3)
    const proof = Buffer.from(encoded, 'base64')
    check(proof.length === stored.length && proof.toString('base64') === encoded, failed, 18)
    const message = transcript + header
    const key = sign(algorithm, stored, message)
    for (let i = 0; i < key.length; i++) key[i] ^= proof[i]
    const actual = createHash(algorithm).update(key).digest()
    key.fill(0)
    check(timingSafeEqual(actual, stored), failed, 18)
    verifyPolicies(principal, this.endpoints)
    if (skipEmpty) this.#signedIn = principal
    else this.#final = principal
    return response('v=' + sign(algorithm, server, message).toString('base64'), skipEmpty)
  }
}
