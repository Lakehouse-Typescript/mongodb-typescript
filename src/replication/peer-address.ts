import { X509Certificate } from 'node:crypto'
import { isIP } from 'node:net'
import type { ReplicaPeer } from './peer-transport.js'
import { check } from '../values.js'

export const defaultHost = '127.0.0.1'

// Canonical host names are part of the durable voting configuration.
// Bind addresses are local to a single process and may change on restart.
export function hostName(input: string, bind = false) {
  check(
    typeof input === 'string' && input.length > 0 && input.length <= 253,
    'Expected a replica host name or IP address',
  )
  let host = input
  if (input.startsWith('[') && input.endsWith(']')) {
    host = input.slice(1, -1)
    check(isIP(host) === 6, 'Expected a bracketed IPv6 address')
  }
  const family = isIP(host)
  if (family === 6) {
    check(!host.includes('%'), 'Expected an IPv6 address without a zone')
    host = new URL('http://[' + host + ']/').hostname.slice(1, -1)
  } else if (!family) {
    check(
      host.split('.').every((label) => /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/i.test(label)) &&
        !host.split('.').every((label) => /^(?:[0-9]+|0x[0-9a-f]*)$/i.test(label)),
      'Expected a DNS name or IP address without a port',
    )
    host = host.toLowerCase()
  }
  check(
    bind || !['0.0.0.0', '::', '::ffff:0:0'].includes(host),
    'Advertise a reachable replica host instead of a wildcard',
  )
  return host
}
export function loopback(host: string) {
  return host === '::1' || (isIP(host) === 4 && host.startsWith('127.'))
}
export function hostPort(host: string, port: number) {
  return (isIP(host) === 6 ? '[' + host + ']' : host) + ':' + port
}
export function endpoint(member: ReplicaPeer) {
  check(member && typeof member === 'object', 'Expected a replica member configuration')
  const host = hostName(member.host === undefined ? defaultHost : member.host)
  const peerHost = hostName(member.peerHost === undefined ? host : member.peerHost)
  return { ...member, host, peerHost }
}

export function verifyName(cert: X509Certificate, host: string, service: string) {
  const match = isIP(host) ? cert.checkIP(host) : cert.checkHost(host, { subject: 'never' })
  check(match, service + ' certificate must cover ' + host)
}
