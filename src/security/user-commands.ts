import { authorizeManagement } from './management-access.js'
import { parseRoles, permits, inheritedPolicies } from './roles.js'
import { restrictions } from '../query/restrictions.js'
import { calculateObjectSize } from '../bson/bson.js'
import { validateCommandOptions } from '../catalog/catalog.js'
import { validateWriteConcern } from '../commands/commands.js'
import { checkInternalSize } from '../limits.js'
import { compile } from '../query/query.js'
import {
  accountName,
  credentials,
  mechanisms,
  principal,
  type Account,
  type Principal,
} from './scram.js'
import { type AccountDirectory } from './user-store.js'
import { check, equal, object, numeric, compare, type Doc } from '../values.js'

const userFields = [
  'pwd',
  'roles',
  'customData',
  'mechanisms',
  'digestPassword',
  'authenticationRestrictions',
]
const display = [
  'showCustomData',
  'showPrivileges',
  'showAuthenticationRestrictions',
  'showCredentials',
]
const commands = new Map([
  ['createUser', userFields],
  ['updateUser', userFields],
  ['grantRolesToUser', ['roles']],
  ['revokeRolesFromUser', ['roles']],
  ['dropUser', []],
  ['dropAllUsersFromDatabase', []],
  ['usersInfo', [...display, 'filter']],
])
export function userCommand(op: string) {
  return commands.has(op)
}
function userKey(entry: unknown, db: string) {
  if (typeof entry === 'string') return db + '.' + entry
  check(
    object(entry) &&
      typeof entry.user === 'string' &&
      typeof entry.db === 'string' &&
      Object.keys(entry).length === 2,
    'Expected user and db',
  )
  return entry.db + '.' + entry.user
}
function info(cmd: Doc, caller: Principal, users: Map<string, Account>) {
  const value = cmd.usersInfo
  const all = object(value) && value.forAllDBs === true && Object.keys(value).length === 1
  const database = numeric(value) && Number(value) === 1
  const selector =
    all || database
      ? undefined
      : new Set((Array.isArray(value) ? value : [value]).map((v) => userKey(v, cmd.$db)))
  check(!selector || selector.size, 'Expected at least one user')
  check(
    (all && permits(caller, 'viewUser')) ||
      (!all &&
        (selector
          ? [...selector].every(
              (key) =>
                key === caller.db + '.' + caller.user ||
                permits(caller, 'viewUser', key.slice(0, key.indexOf('.'))),
            )
          : permits(caller, 'viewUser', cmd.$db))),
    'Not authorized to view these users',
    13,
  )
  for (const name of display)
    if (cmd[name] != null)
      check(typeof cmd[name] === 'boolean' || numeric(cmd[name]), 'Expected boolean ' + name, 14)
  check(!cmd.showCredentials, 'Credential export is unavailable', 20)
  const expanded = cmd.showPrivileges || cmd.showAuthenticationRestrictions
  check(
    !expanded || (selector && cmd.filter == null),
    'Detailed user information requires named users and no filter',
    20,
  )
  check(cmd.filter == null || object(cmd.filter), 'Expected a filter document', 14)
  const matches = compile(cmd.filter ?? {})
  const rows: Doc[] = []
  for (const [key, { principal: p, customData, verifiers }] of users) {
    if (!(all || (database && p.db === cmd.$db) || selector?.has(key))) continue
    const row: Doc = {
      _id: key,
      userId: p.userId,
      user: p.user,
      db: p.db,
      roles: p.roles,
      mechanisms: p.db === '$external' ? ['external'] : [...verifiers.keys()].sort(),
    }
    if (customData && (cmd.showCustomData == null || cmd.showCustomData))
      row.customData = customData
    if (expanded) {
      row.inheritedRoles = p.inheritedRoles
      row.inheritedPrivileges = status(p, true).authInfo.authenticatedUserPrivileges
      row.inheritedAuthenticationRestrictions = inheritedPolicies(p)
      if (cmd.showAuthenticationRestrictions) row.authenticationRestrictions = p.restrictions.rules
    }
    if (matches(row)) rows.push(row)
  }
  rows.sort((a, b) => compare(a.user, b.user) || compare(a.db, b.db))
  const result = { users: rows }
  checkInternalSize(calculateObjectSize(result))
  return result
}

async function edit(
  store: AccountDirectory,
  users: Map<string, Account>,
  cmd: Doc,
  op: string,
): Promise<Doc> {
  const db = cmd.$db,
    user = cmd[op]
  if (op === 'dropAllUsersFromDatabase') {
    let n = 0
    for (const [key, row] of users)
      if (row.principal.db === db) {
        users.delete(key)
        n++
      }
    return { n }
  }
  check(typeof user === 'string', 'Expected a user name', 14)
  accountName(user, db, store.clientCA)
  const key = db + '.' + user,
    old = users.get(key)
  if (op === 'createUser') check(!old, 'User already exists', 51003)
  else check(old, 'User not found', 11)
  if (op === 'dropUser') {
    users.delete(key)
    return {}
  }
  const existing = old?.principal
  let roles = existing?.roles ?? []
  if (op === 'grantRolesToUser' || op === 'revokeRolesFromUser') {
    const changes = parseRoles(cmd.roles, db, store.catalog)
    check(changes.length, 'Expected at least one role')
    roles =
      op === 'grantRolesToUser'
        ? parseRoles([...roles, ...changes], db)
        : roles.filter((r) => !changes.some((g) => equal(g, r)))
  } else {
    if (op === 'updateUser')
      check(
        ['roles', 'customData', 'pwd', 'mechanisms', 'authenticationRestrictions'].some(
          (k) => cmd[k] != null,
        ),
        'Expected a user change',
      )
    if (!old || cmd.roles !== undefined) roles = parseRoles(cmd.roles, db, store.catalog)
    if (cmd.customData != null) check(object(cmd.customData), 'Expected a custom data document', 14)
    if (cmd.digestPassword !== undefined)
      check(cmd.digestPassword === true, 'Password pre-digests are unavailable')
  }
  const policy =
    cmd.authenticationRestrictions == null
      ? existing?.restrictions
      : restrictions(cmd.authenticationRestrictions, op === 'updateUser')
  const external = db === '$external'
  check(!external || cmd.mechanisms === undefined, 'External accounts use client certificates')
  let verifiers = old?.verifiers
  if (!verifiers || cmd.pwd !== undefined) {
    verifiers = await credentials(user, db, cmd.pwd, mechanisms(cmd.mechanisms, store.sha1))
  } else if (cmd.mechanisms !== undefined) {
    const enabled = mechanisms(cmd.mechanisms, store.sha1)
    check(
      enabled.every((m) => verifiers!.has(m)),
      'Supply a new password to enable additional mechanisms',
    )
    verifiers = new Map([...verifiers].filter(([name]) => enabled.includes(name)))
  }
  const next = await principal(user, db, roles, existing?.userId, policy, store.catalog)
  users.set(key, { principal: next, verifiers, customData: cmd.customData ?? old?.customData })
  return {}
}
export function manageUsers(
  store: AccountDirectory,
  caller: Principal,
  cmd: Doc,
  op: string,
  active: () => Principal | undefined,
) {
  const write = op !== 'usersInfo'
  if (write) authorizeManagement(caller, cmd, op)
  check(!cmd.apiStrict, op + ' is outside API version 1', 323)
  check(
    cmd.autocommit === undefined && !cmd.startTransaction,
    'User commands are unavailable in transactions',
    263,
  )
  validateCommandOptions(cmd, commands.get(op)!, write)
  if (!write) return info(cmd, caller, store.users)
  if (Object.hasOwn(cmd, 'writeConcern')) validateWriteConcern(cmd.writeConcern)
  return store.change(async (users) => {
    // Recheck after waiting behind earlier changes, including a revocation.
    const current = active()
    check(
      current && current.userId.toString() === caller.userId.toString(),
      'Not authorized to manage users',
      13,
    )
    authorizeManagement(current, cmd, op)
    return edit(store, users, cmd, op)
  })
}

export function status(p: Principal | undefined, show: boolean) {
  const authInfo: Doc = {
    authenticatedUsers: p ? [{ user: p.user, db: p.db }] : [],
    authenticatedUserRoles: p?.inheritedRoles ?? [],
  }
  if (show) authInfo.authenticatedUserPrivileges = p?.privileges ?? []
  return { authInfo }
}
