import { authorizeManagement } from './management-access.js'
import { calculateObjectSize } from '../bson/bson.js'
import { validateCommandOptions } from '../catalog/catalog.js'
import { validateWriteConcern } from '../commands/commands.js'
import { checkDatabaseName } from '../database.js'
import { checkInternalSize } from '../limits.js'
import { restrictions } from '../query/restrictions.js'
import {
  builtIn,
  builtInNames,
  reservedRole,
  definition,
  mergePrivileges,
  parsePrivileges,
  parseRoles,
  permits,
  resolveRoles,
  roleDefinition,
  roleKey,
  inheritedPolicies,
  type RoleCatalog,
  type DatabaseRole,
} from './roles.js'
import type { Account, Principal } from './scram.js'
import type { AccountDirectory } from './user-store.js'
import { check, equal, numeric, type Doc } from '../values.js'

const fields = ['roles', 'privileges', 'authenticationRestrictions']
const commands = new Map([
  ['createRole', fields],
  ['updateRole', fields],
  ['grantRolesToRole', ['roles']],
  ['revokeRolesFromRole', ['roles']],
  ['grantPrivilegesToRole', ['privileges']],
  ['revokePrivilegesFromRole', ['privileges']],
  ['dropRole', []],
  ['dropAllRolesFromDatabase', []],
  ['rolesInfo', ['showPrivileges', 'showBuiltinRoles', 'showAuthenticationRestrictions']],
])
export function roleCommand(op: string) {
  return commands.has(op)
}

function info(cmd: Doc, caller: Principal, catalog: RoleCatalog) {
  const {
    rolesInfo: value,
    $db: db,
    showPrivileges: show,
    showAuthenticationRestrictions: policies,
  } = cmd
  const database = numeric(value) && Number(value) === 1,
    fragment = show === 'asUserFragment'
  check(
    show === undefined || fragment || typeof show === 'boolean' || numeric(show),
    'Invalid showPrivileges',
  )
  check(!database || !fragment, 'A user fragment requires named roles', 20)
  for (const field of ['showBuiltinRoles', 'showAuthenticationRestrictions'])
    if (cmd[field] !== undefined)
      check(typeof cmd[field] === 'boolean' || numeric(cmd[field]), 'Expected a boolean', 14)
  const refs: DatabaseRole[] = []
  if (database) {
    check(permits(caller, 'viewRole', db), 'Not authorized to view roles', 13)
    for (const r of catalog.values()) if (r.db === db) refs.push({ role: r.role, db })
    if (cmd.showBuiltinRoles) for (const role of builtInNames(db)) refs.push({ db, role })
  } else {
    for (const item of Array.isArray(value) ? value : [value]) {
      const [ref] = parseRoles([item], db)
      check(
        permits(caller, 'viewRole', ref.db) || caller.roles.some((r) => equal(r, ref)),
        'Not authorized to view role',
        13,
      )
      refs.push(ref)
    }
  }
  if (fragment) {
    const known = refs.filter((r) => roleDefinition(catalog, r))
    const resolved = resolveRoles(known, catalog)
    return {
      userFragment: {
        roles: refs,
        inheritedRoles: parseRoles([...refs, ...resolved.inheritedRoles], db),
        inheritedPrivileges: resolved.privileges,
        ...(policies && { inheritedAuthenticationRestrictions: inheritedPolicies(resolved) }),
      },
    }
  }
  const roles: Doc[] = []
  let bytes = 0
  for (const ref of refs) {
    const r = roleDefinition(catalog, ref)
    if (!r) continue
    const resolved = resolveRoles(r.roles, catalog)
    const isBuiltin = builtIn(ref)
    roles.push({
      ...(isBuiltin ? {} : { _id: roleKey(ref) }),
      ...ref,
      isBuiltin,
      roles: r.roles,
      inheritedRoles: resolved.inheritedRoles,
      ...(show && {
        privileges: r.privileges,
        inheritedPrivileges: [...r.privileges, ...resolved.privileges],
      }),
      ...(policies && {
        authenticationRestrictions: r.policy.rules.length ? [r.policy.rules] : [],
        inheritedAuthenticationRestrictions: [
          ...(r.policy.rules.length ? [r.policy.rules] : []),
          ...inheritedPolicies(resolved),
        ],
      }),
    })
    // Bound expanded listings while building them, including deep inheritance chains.
    bytes += calculateObjectSize(roles[roles.length - 1])
    checkInternalSize(bytes)
  }
  return { roles }
}
function remove(users: Map<string, Account>, catalog: RoleCatalog, keys: Set<string>) {
  for (const key of keys) catalog.delete(key)
  const keep = (r: DatabaseRole) => !keys.has(roleKey(r))
  for (const [key, r] of catalog)
    if (!r.roles.every(keep)) catalog.set(key, { ...r, roles: r.roles.filter(keep) })
  for (const [key, a] of users) {
    const p = a.principal
    if (!p.roles.every(keep))
      users.set(key, { ...a, principal: { ...p, roles: p.roles.filter(keep) } })
  }
}
function edit(cmd: Doc, op: string, users: Map<string, Account>, catalog: RoleCatalog): Doc {
  const db = cmd.$db,
    role = cmd[op]
  checkDatabaseName(db)
  if (op === 'dropAllRolesFromDatabase') {
    const keys = new Set<string>()
    for (const [key, r] of catalog) if (r.db === db) keys.add(key)
    remove(users, catalog, keys)
    return { n: keys.size }
  }
  check(typeof role === 'string', 'Expected a role name', 14)
  const key = roleKey({ role, db }),
    old = catalog.get(key)
  if (op === 'createRole') {
    const r = definition({ ...cmd, db, role })
    check(!old, 'Role already exists', 51002)
    catalog.set(key, r)
    return {}
  }
  if (op !== 'updateRole') check(!reservedRole({ db, role }), 'Cannot modify a built-in role')
  check(old, 'Role not found', 31)
  if (op === 'dropRole') {
    remove(users, catalog, new Set([key]))
    return {}
  }
  const r = { ...old }
  if (op === 'updateRole') {
    check(
      fields.some((k) => cmd[k] != null),
      'Expected a role change',
    )
    if (cmd.roles !== undefined) r.roles = parseRoles(cmd.roles, db)
    if (cmd.privileges !== undefined) r.privileges = parsePrivileges(cmd.privileges, db)
    if (cmd.authenticationRestrictions != null)
      r.policy = restrictions(cmd.authenticationRestrictions, true)
  } else if (op === 'grantRolesToRole' || op === 'revokeRolesFromRole') {
    const changes = parseRoles(cmd.roles, db)
    check(changes.length, 'Expected at least one role')
    r.roles =
      op === 'grantRolesToRole'
        ? parseRoles([...r.roles, ...changes], db)
        : r.roles.filter((g) => !changes.some((c) => equal(c, g)))
  } else {
    const changes = parsePrivileges(cmd.privileges, db)
    check(changes.length, 'Expected at least one privilege')
    if (op === 'grantPrivilegesToRole')
      r.privileges = mergePrivileges([...r.privileges, ...changes])
    else
      r.privileges = r.privileges
        .map(({ resource, actions }) => {
          const revoked = changes.find((p) => equal(p.resource, resource))
          return { resource, actions: actions.filter((a) => !revoked?.actions.includes(a)) }
        })
        .filter((p) => p.actions.length)
  }
  catalog.set(key, r)
  return {}
}

export function manageRoles(
  store: AccountDirectory,
  caller: Principal,
  cmd: Doc,
  op: string,
  active: () => Principal | undefined,
) {
  const write = op !== 'rolesInfo'
  if (write) authorizeManagement(caller, cmd, op)
  check(!cmd.apiStrict, op + ' is outside API version 1', 323)
  check(
    cmd.autocommit === undefined && !cmd.startTransaction,
    'Role commands are unavailable in transactions',
    263,
  )
  validateCommandOptions(cmd, commands.get(op)!, write)
  if (!write) {
    const result = info(cmd, caller, store.catalog)
    checkInternalSize(calculateObjectSize(result))
    return result
  }
  if (Object.hasOwn(cmd, 'writeConcern')) validateWriteConcern(cmd.writeConcern)
  return store.change(async (users, catalog) => {
    const current = active()
    check(
      current && current.userId.toString() === caller.userId.toString(),
      'Not authorized to manage roles',
      13,
    )
    authorizeManagement(current, cmd, op)
    return edit(cmd, op, users, catalog)
  }, true)
}
