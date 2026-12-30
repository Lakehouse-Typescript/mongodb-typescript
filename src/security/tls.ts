import { X509Certificate } from 'node:crypto'
import { createServer as plainServer, type Socket, type Server } from 'node:net'
import { createServer as secureServer } from 'node:tls'
import { check, object } from '../values.js'

type PEM = string | Buffer
export interface ServerTLS {
  cert: PEM
  key: PEM
  passphrase?: string
  ca?: PEM
  /** With a client CA, require a verified client certificate by default. */
  requireClientCertificate?: boolean
}

// Node renders the subject as one escaped relative distinguished name per line.
// MongoDB uses the reverse order and RFC 2253 separators, including multi-valued RDNs.
export function certificateSubject(certificate: X509Certificate) {
  return certificate.subject
    .split('\n')
    .reverse()
    .map((rdn) => rdn.split(' + ').reverse().join('+'))
    .join(',')
    .replace(/[^\x00-\x7f]/gu, (c) =>
      Array.from(
        Buffer.from(c),
        (byte) => '\\' + byte.toString(16).toUpperCase().padStart(2, '0'),
      ).join(''),
    )
}

function pem(value: unknown): value is PEM {
  return (typeof value === 'string' || Buffer.isBuffer(value)) && value.length > 0
}

export function transport(
  options: ServerTLS | undefined,
  accept: (socket: Socket, subject?: string) => void,
): Server {
  if (options === undefined) return plainServer(accept)
  check(
    object(options) && pem(options.cert) && pem(options.key),
    'Expected a TLS certificate and private key',
  )
  const { cert, key, passphrase, ca, requireClientCertificate = ca !== undefined } = options
  check(
    typeof requireClientCertificate === 'boolean',
    'Expected a boolean requireClientCertificate',
  )
  check(
    passphrase === undefined || typeof passphrase === 'string',
    'Expected a TLS key passphrase string',
  )
  check(!requireClientCertificate || ca !== undefined, 'A client CA is required for mutual TLS')
  if (ca !== undefined) {
    check(pem(ca), 'Expected a TLS client CA')
    // OpenSSL can accept an empty trust store for an unparseable PEM bundle.
    new X509Certificate(ca)
  }
  return secureServer(
    {
      cert,
      key,
      passphrase,
      ca,
      minVersion: 'TLSv1.2',
      requestCert: ca !== undefined,
      rejectUnauthorized: requireClientCertificate,
      handshakeTimeout: 10000,
    },
    (socket) => {
      socket.disableRenegotiation()
      const peer = socket.getPeerX509Certificate()
      // Optional client authentication also verifies every presented certificate.
      if ((peer || requireClientCertificate) && (!peer || !socket.authorized)) {
        socket.destroy()
        return
      }
      accept(socket, peer && socket.authorized ? certificateSubject(peer) : undefined)
    },
  )
}
