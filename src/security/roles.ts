import { builtIn, builtInPrivileges, mergePrivileges, supportedActions } from './builtin-roles.js'
export { builtIn, builtIn as reservedRole, builtInNames, mergePrivileges } from './builtin-roles.js'
import { checkDatabaseName } from '../database.js'
import { restrictions, type AuthenticationRestriction } from '../query/restrictions.js'
import { check, object, type Doc } from '../values.js'

export interface DatabaseRole {
  role: string
  db: string
}
export type RoleResource =
  | { db: string; collection: string }
  | { db?: string; system_buckets: string }
  | { cluster: true }
  | { anyResource: true }
export interface RolePrivilege {
  resource: RoleResource
  actions: readonly string[]
}
export interface ServerRole extends DatabaseRole {
  roles: readonly (string | DatabaseRole)[]
  privileges: readonly RolePrivilege[]
  authenticationRestrictions?: readonly AuthenticationRestriction[]
}
type Policy = ReturnType<typeof restrictions>
export interface RoleDefinition extends DatabaseRole {
  roles: DatabaseRole[]
  privileges: RolePrivilege[]
  policy: Policy
}
export type RoleCatalog = Map<string, RoleDefinition>
export interface EffectiveRoles {
  root: boolean
  inheritedRoles: DatabaseRole[]
  privileges: RolePrivilege[]
  policies: Policy[]
}
export function roleKey(r: DatabaseRole) {
  return r.db + '.' + r.role
}
export function roleDefinition(
  catalog: RoleCatalog,
  ref: DatabaseRole,
): RoleDefinition | undefined {
  const privileges = builtInPrivileges(ref)
  return privileges
    ? { ...ref, privileges, roles: [], policy: restrictions(undefined) }
    : catalog.get(roleKey(ref))
}
export function parseRoles(value: unknown, db: string, catalog?: RoleCatalog) {
  check(value !== undefined, 'Missing roles', 40414)
  check(Array.isArray(value), 'Expected an array of roles', 14)
  const grants: DatabaseRole[] = []
  const seen = new Set<string>()
  for (const grant of value) {
    const scope = typeof grant === 'string' ? { role: grant, db } : grant
    check(
      object(scope) &&
        typeof scope.role === 'string' &&
        typeof scope.db === 'string' &&
        Object.keys(scope).length === 2,
      'Invalid database role',
    )
    checkDatabaseName(scope.db)
    const ref = { role: scope.role, db: scope.db }
    const key = roleKey(ref)
    if (catalog) check(builtIn(ref) || catalog.has(key), 'Role not found', 31)
    if (!seen.has(key)) grants.push(ref)
    seen.add(key)
  }
  return grants
}
function resource(value: unknown, db: string): RoleResource {
  check(object(value), 'Expected a privilege resource', 14)
  const keys = Object.keys(value)
  check(
    keys.every((k) => ['db', 'collection', 'cluster', 'anyResource', 'system_buckets'].includes(k)),
    'Unknown resource field',
    40415,
  )
  if (Object.hasOwn(value, 'system_buckets')) {
    check(
      keys.every((k) => k === 'db' || k === 'system_buckets'),
      'Conflicting bucket resource fields',
    )
    check(
      typeof value.system_buckets === 'string' &&
        (!Object.hasOwn(value, 'db') || typeof value.db === 'string'),
      'Expected string resource names',
      14,
    )
    check(db === 'admin', 'Bucket resources require an admin role', 49)
    if (value.db) checkDatabaseName(value.db)
    check(!value.system_buckets.includes('\0'), 'Invalid bucket name')
    return { ...(value.db && { db: value.db }), system_buckets: value.system_buckets }
  }
  if (keys.length === 1 && (value.cluster === true || value.anyResource === true)) {
    check(db === 'admin', 'Cluster privileges require an admin role', 49)
    return value.cluster ? { cluster: true } : { anyResource: true }
  }
  check(
    keys.length === 2 && 'db' in value && 'collection' in value,
    'Expected a database and collection',
  )
  check(
    typeof value.db === 'string' && typeof value.collection === 'string',
    'Expected string resource names',
    14,
  )
  if (value.db) checkDatabaseName(value.db)
  check(!value.collection.includes('\0'), 'Invalid collection name')
  check(db === 'admin' || value.db === db, 'Role may grant privileges only in its database', 49)
  return { db: value.db, collection: value.collection }
}
export function parsePrivileges(value: unknown, db: string): RolePrivilege[] {
  check(value !== undefined, 'Missing privileges', 40414)
  check(Array.isArray(value), 'Expected an array of privileges', 14)
  return mergePrivileges(
    value.map((p) => {
      check(object(p), 'Expected a privilege document', 14)
      check(p.resource !== undefined && p.actions !== undefined, 'Missing privilege field', 40414)
      check(Object.keys(p).length === 2, 'Unknown privilege field', 40415)
      check(
        Array.isArray(p.actions) && p.actions.every((a) => typeof a === 'string'),
        'Expected an array of actions',
        14,
      )
      check(
        p.actions.length && p.actions.every((a) => supportedActions.has(a)),
        'Invalid privilege actions',
      )
      return { resource: resource(p.resource, db), actions: p.actions }
    }),
  )
}
export function definition(value: Doc, deferred = false): RoleDefinition {
  const { role, db } = value
  checkDatabaseName(db)
  check(typeof role === 'string', 'Expected a role name', 14)
  check(
    role.length && !role.includes('\0') && db !== 'local' && !builtIn({ db, role }),
    'Invalid custom role name',
  )
  return {
    role,
    db,
    roles: parseRoles(value.roles, db),
    privileges: parsePrivileges(value.privileges, db),
    policy: restrictions(value.authenticationRestrictions, deferred),
  }
}
export function roleDocument(r: RoleDefinition) {
  return {
    role: r.role,
    db: r.db,
    roles: r.roles,
    privileges: r.privileges,
    ...(r.policy.rules.length && { authenticationRestrictions: r.policy.rules }),
  }
}
// Validate the entire proposed graph before the account snapshot is published.
// An iterative DFS also handles long chains of roles from a stored catalog.
export function validateRoles(catalog: RoleCatalog) {
  const done = new Set<string>(),
    active = new Set<string>()
  for (const [key, root] of catalog) {
    if (done.has(key)) continue
    const stack = [{ node: root, index: 0 }]
    active.add(key)
    while (stack.length) {
      const frame = stack.at(-1)!,
        r = frame.node
      if (frame.index === r.roles.length) {
        const name = roleKey(r)
        active.delete(name)
        done.add(name)
        stack.pop()
        continue
      }
      const child = r.roles[frame.index++],
        name = roleKey(child)
      check(
        (r.db === 'admin' || child.db === r.db) && !active.has(name),
        'Invalid role inheritance',
        49,
      )
      if (builtIn(child) || done.has(name)) continue
      const node = catalog.get(name)
      check(node, 'Role not found', 31)
      active.add(name)
      stack.push({ node, index: 0 })
    }
  }
}
export function catalogFrom(value: unknown, deferred = false) {
  check(Array.isArray(value), 'Expected an array of role definitions', 14)
  const catalog: RoleCatalog = new Map()
  for (const item of value) {
    check(object(item), 'Expected a role definition', 14)
    const r = definition(item, deferred)
    check(!catalog.has(roleKey(r)), 'Role already exists', 51002)
    catalog.set(roleKey(r), r)
  }
  validateRoles(catalog)
  return catalog
}
export function resolveRoles(roles: DatabaseRole[], catalog: RoleCatalog): EffectiveRoles {
  const seen = new Set<string>(),
    inheritedRoles: DatabaseRole[] = [],
    policies: Policy[] = [],
    grants: RolePrivilege[] = []
  let root = false
  const pending = roles.slice()
  for (let i = 0; i < pending.length; i++) {
    const ref = pending[i],
      key = roleKey(ref)
    if (seen.has(key)) continue
    seen.add(key)
    const def = roleDefinition(catalog, ref)
    check(def, 'Role not found', 31)
    inheritedRoles.push(ref)
    if (ref.db === 'admin' && (ref.role === 'root' || ref.role === '__system')) root = true
    if (def.policy.rules.length) policies.push(def.policy)
    for (const p of def.privileges) grants.push(p)
    for (const parent of def.roles) pending.push(parent)
  }
  return { inheritedRoles, privileges: mergePrivileges(grants), policies, root }
}
export function inheritedPolicies(p: EffectiveRoles) {
  const canonical = (addr: string) =>
    addr.includes('/') ? addr : addr + (addr.includes(':') ? '/128' : '/32')
  return p.policies.map((policy) =>
    policy.rules.map(({ clientSource, serverAddress }) => ({
      ...(clientSource && { clientSource: clientSource.map(canonical) }),
      ...(serverAddress && { serverAddress: serverAddress.map(canonical) }),
    })),
  )
}
export function retainsAccess(before: EffectiveRoles, after: EffectiveRoles) {
  if (before === after) return true
  const roles = new Set(after.inheritedRoles.map(roleKey))
  if (!before.inheritedRoles.every((r) => roles.has(roleKey(r)))) return false
  const actions = new Map(
    after.privileges.map((p) => [JSON.stringify(p.resource), new Set(p.actions)]),
  )
  return before.privileges.every((p) => {
    const next = actions.get(JSON.stringify(p.resource))
    return next && p.actions.every((action) => next.has(action))
  })
}
export function permits(p: EffectiveRoles, action: string, db?: string, collection = '') {
  return p.privileges.some(({ resource: r, actions }) => {
    if (!actions.includes(action) && !actions.includes('anyAction')) return false
    if ('anyResource' in r) return true
    if ('cluster' in r) return db === undefined
    if (db === undefined) return false
    if ('system_buckets' in r) {
      const prefix = 'system.buckets.'
      return (
        (!r.db || r.db === db) &&
        collection.startsWith(prefix) &&
        (!r.system_buckets || r.system_buckets === collection.slice(prefix.length))
      )
    }
    if (r.db && r.db !== db) return false
    if (r.collection) return r.collection === collection
    return (r.db === db || (db !== 'local' && db !== 'config')) && !collection.startsWith('system.')
  })
}
