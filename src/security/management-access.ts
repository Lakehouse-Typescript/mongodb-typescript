import { parsePrivileges, parseRoles, permits } from './roles.js'
import type { Principal } from './scram.js'
import { check, type Doc } from '../values.js'

// Validate both the target of the edit and each grant being transferred.
// Call again while holding the account directory's write queue so a preceding
// revocation takes effect before any new snapshot is published.
export function authorizeManagement(p: Principal, cmd: Doc, op: string) {
  if (p.root) return
  const db = cmd.$db
  const requireAction = (action: string, database: string = db) => {
    check(permits(p, action, database), 'Not authorized to manage users or roles', 13)
  }
  const roles = (action: string) => {
    for (const role of parseRoles(cmd.roles, db)) requireAction(action, role.db)
  }
  const privileges = (action: string) => {
    for (const { resource: r } of parsePrivileges(cmd.privileges, db)) {
      requireAction(action, 'collection' in r && r.db ? r.db : 'admin')
    }
  }
  if (cmd.authenticationRestrictions !== undefined) requireAction('setAuthenticationRestriction')
  switch (op) {
    case 'createUser':
      requireAction('createUser')
      roles('grantRole')
      return
    case 'updateUser': {
      const own = p.db === db && p.user === cmd.updateUser
      if (cmd.pwd !== undefined || cmd.mechanisms !== undefined) {
        if (!own || !permits(p, 'changeOwnPassword', db)) requireAction('changePassword')
      }
      if (cmd.customData !== undefined && (!own || !permits(p, 'changeOwnCustomData', db)))
        requireAction('changeCustomData')
      // Replacing all roles can revoke grants originating in any database.
      if (cmd.roles !== undefined) {
        requireAction('revokeRole', '')
        roles('grantRole')
      }
      return
    }
    case 'dropUser':
    case 'dropAllUsersFromDatabase':
      return requireAction('dropUser')
    case 'createRole':
      requireAction('createRole')
      roles('grantRole')
      privileges('grantRole')
      return
    case 'updateRole':
      requireAction('revokeRole', '')
      if (cmd.roles !== undefined) roles('grantRole')
      if (cmd.privileges !== undefined) privileges('grantRole')
      return
    case 'dropRole':
    case 'dropAllRolesFromDatabase':
      return requireAction('dropRole')
    case 'grantRolesToRole':
    case 'grantRolesToUser':
      return roles('grantRole')
    case 'revokeRolesFromRole':
    case 'revokeRolesFromUser':
      return roles('revokeRole')
    case 'grantPrivilegesToRole':
      return privileges('grantRole')
    case 'revokePrivilegesFromRole':
      return privileges('revokeRole')
    default:
      check(false, 'Unknown account change', 13)
  }
}
