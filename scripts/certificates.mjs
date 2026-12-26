import { execFileSync } from 'node:child_process'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

// Each run uses a fresh local CA. Only the fixture paths enter the driver and reference server.
export async function certificates() {
  const folder = await mkdtemp(join(tmpdir(), 'mongodb-tls-'))
  const path = (name) => join(folder, name)
  const close = () => rm(folder, { force: true, recursive: true })
  const openssl = (...args) =>
    execFileSync('openssl', args, {
      cwd: folder,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    })
  const key = ['-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes']
  try {
    openssl(
      'req',
      '-x509',
      '-days',
      '2',
      ...key,
      '-subj',
      '/CN=Local test CA',
      '-keyout',
      'ca.key',
      '-out',
      'ca.pem',
      '-addext',
      'basicConstraints=critical,CA:TRUE',
      '-addext',
      'keyUsage=critical,keyCertSign,cRLSign',
    )
    async function issue(name, subject, usage) {
      openssl(
        'req',
        '-new',
        '-utf8',
        ...key,
        '-keyout',
        name + '.key',
        '-subj',
        subject,
        '-out',
        name + '.csr',
      )
      await writeFile(
        path(name + '.ext'),
        'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyAgreement\nextendedKeyUsage=' +
          usage +
          '\n',
      )
      openssl(
        'x509',
        '-req',
        '-days',
        '2',
        '-in',
        name + '.csr',
        '-CA',
        'ca.pem',
        '-CAkey',
        'ca.key',
        '-CAcreateserial',
        '-extfile',
        name + '.ext',
        '-out',
        name + '.crt',
      )
      const cert = await readFile(path(name + '.crt')),
        privateKey = await readFile(path(name + '.key'))
      const file = path(name + '.pem')
      await writeFile(file, Buffer.concat([cert, privateKey]), { mode: 0o600 })
      const user = openssl(
        'x509',
        '-in',
        name + '.crt',
        '-noout',
        '-subject',
        '-nameopt',
        'RFC2253',
      )
        .trim()
        .replace(/^subject=\s*/, '')
      return { file, cert, key: privateKey, user }
    }
    const server = await issue(
      'server',
      '/C=DE/O=Local Server/OU=Database/CN=localhost',
      'serverAuth,clientAuth\nsubjectAltName=IP:127.0.0.1,IP:::1,DNS:localhost',
    )
    const writer = await issue('writer', '/C=DE/O=Local Clients/OU=Apps/CN=Doe, Alex', 'clientAuth')
    const reader = await issue('reader', '/C=DE/O=Local Clients/OU=Reports/CN=Reader', 'clientAuth')
    const caFile = path('ca.pem'),
      ca = await readFile(caFile)
    return { folder, server, writer, reader, ca, caFile, close, issue }
  } catch (e) {
    await close()
    throw e
  }
}
