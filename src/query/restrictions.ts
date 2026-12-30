import { BlockList, isIP } from 'node:net'
import { check, MongoError, object } from '../values.js'

export type AuthenticationRestriction =
  | { clientSource: readonly string[]; serverAddress?: readonly string[] }
  | { serverAddress: readonly string[]; clientSource?: readonly string[] }
export interface Endpoints {
  clientSource?: string
  serverAddress?: string
}
type Rule = { clientSource?: string[]; serverAddress?: string[] }

function addresses(value: unknown) {
  if (value == null) return
  check(Array.isArray(value), 'Expected a list of addresses', 14)
  const addresses: string[] = []
  for (const address of value) {
    if (address === null) continue
    check(typeof address === 'string', 'Expected an address string', 14)
    addresses.push(address)
  }
  return addresses
}

function parse(value: unknown): Rule[] {
  if (value == null) return []
  check(Array.isArray(value), 'Expected an array of authentication restrictions', 14)
  const rules: Rule[] = []
  for (const item of value) {
    if (item === null) continue
    check(object(item), 'Expected an authentication restriction document', 14)
    for (const field of Object.keys(item))
      check(
        field === 'clientSource' || field === 'serverAddress',
        'Unknown authentication restriction field',
        40415,
      )
    const clientSource = addresses(item.clientSource)
    const serverAddress = addresses(item.serverAddress)
    rules.push({ ...(clientSource && { clientSource }), ...(serverAddress && { serverAddress }) })
  }
  return rules
}

function network(values: string[] | undefined) {
  if (!values) return undefined
  // BlockList also matches IPv4-mapped IPv6 addresses. MongoDB compares
  // only networks in the same address family as the socket endpoint.
  const v4 = new BlockList(),
    v6 = new BlockList()
  for (const value of values) {
    const parts = value.split('/')
    const address = parts[0],
      family = isIP(address)
    check(family && !address.includes('%') && parts.length <= 2, 'Invalid IP address or CIDR range')
    const type = family === 4 ? 'ipv4' : 'ipv6',
      list = family === 4 ? v4 : v6
    if (parts.length === 1) list.addAddress(address, type)
    else {
      const prefix = Number(parts[1])
      check(
        /^\s*\+?[0-9]+$/.test(parts[1]) && prefix <= (family === 4 ? 32 : 128),
        'Invalid CIDR prefix',
      )
      list.addSubnet(address, prefix, type)
    }
  }
  return (address?: string) => {
    if (!address) return false
    const family = isIP(address)
    return family === 4 ? v4.check(address, 'ipv4') : family === 6 && v6.check(address, 'ipv6')
  }
}

function compile(rule: Rule) {
  const client = network(rule.clientSource),
    server = network(rule.serverAddress)
  check(client || server, 'Expected a client source or server address', 162)
  return (endpoints: Endpoints) =>
    (!client || client(endpoints.clientSource)) && (!server || server(endpoints.serverAddress))
}

export function restrictions(value: unknown, deferred = false) {
  const rules = parse(value)
  let matches: ReturnType<typeof compile>[] = []
  let invalid: MongoError | undefined
  try {
    matches = rules.map(compile)
  } catch (e) {
    // updateUser checks the BSON shape up front. A malformed address
    // prevents authentication until an administrator repairs the rule.
    if (!deferred || !(e instanceof MongoError)) throw e
    invalid = e
  }
  function allows(endpoints: Endpoints) {
    return !invalid && (!rules.length || matches.some((match) => match(endpoints)))
  }
  function verify(endpoints: Endpoints) {
    if (invalid) throw invalid
    check(allows(endpoints), 'Authentication failed.', 18)
  }
  return { rules, allows, verify }
}
