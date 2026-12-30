import { check, MongoError } from '../values.js'
import {
  decode,
  readSnapshot,
  sameRevision,
  type PartStorage,
  type Publication,
} from './storage.js'

// Resolve Node modules only when a filesystem path is opened.
async function loadModule(name: string) {
  return import(name)
}
type FS = typeof import('node:fs/promises')
type Stat = import('node:fs').BigIntStats
const uuid = '[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}'
const owner = new RegExp('^(?:writer|backup)-([1-9][0-9]{0,9})-(' + uuid + ')(?:-(' + uuid + '))?$')
const abandonedMS = 120000
const legacy = new RegExp('^' + uuid + '\\.tmp$')
function code(e: unknown) {
  return (e as NodeJS.ErrnoException)?.code
}
function conflict(): never {
  throw new MongoError(112, 'Concurrent file commit. Reopen before writing.')
}
async function stat(fs: FS, path: string) {
  try {
    return await fs.lstat(path, { bigint: true })
  } catch (e) {
    if (code(e) !== 'ENOENT') throw e
  }
}
function sameFile(a: Stat, b?: Stat) {
  return a.ino !== 0n && b?.isFile() && a.dev === b.dev && a.ino === b.ino
}
function alive(pid: number) {
  if (pid === process.pid) return true
  try {
    process.kill(pid, 0)
    return true
  } catch (e) {
    if (code(e) === 'ESRCH') return false
    // A restricted runtime may have file access and no process permissions.
    return undefined
  }
}
async function abandoned(fs: FS, path: string) {
  // A terminated worker can share a PID with a live process. The unique
  // publication path makes it safe to cancel an inactive reservation.
  const info = await stat(fs, path)
  return !info || Date.now() - Number(info.mtimeMs) >= abandonedMS
}
async function removeEmpty(fs: FS, path: string) {
  try {
    await fs.rmdir(path)
  } catch (e) {
    if (!['ENOENT', 'ENOTEMPTY', 'EEXIST'].includes(code(e) ?? '')) throw e
  }
}
async function unlink(fs: FS, path: string) {
  try {
    await fs.unlink(path)
    return true
  } catch (e) {
    if (code(e) !== 'ENOENT') throw e
    return false
  }
}

// The previous file format used a hard link to the staged BSON file as its lock.
// Only recognize a link to the published file or its exact UUID-named sibling.
async function recoverLegacy(
  fs: FS,
  lock: string,
  target: string,
  dir: string,
  base: string,
  info: Stat,
) {
  check(
    info.isFile() && info.nlink >= 2n,
    'Unrecognized file lock. Inspect the lock before writing.',
    112,
  )
  const published = sameFile(info, await stat(fs, target))
  if (!published) {
    let source: string | undefined
    const prefix = base + '.'
    for (const name of await fs.readdir(dir)) {
      if (!name.startsWith(prefix) || !legacy.test(name.slice(prefix.length))) continue
      const candidate = target + '.' + name.slice(prefix.length)
      if (sameFile(info, await stat(fs, candidate))) {
        source = candidate
        break
      }
    }
    check(source, 'Unrecognized legacy file lock. Inspect the lock before writing.', 112)
    try {
      await decode(await fs.readFile(source))
    } catch (e) {
      if (code(e) === 'ENOENT') conflict()
      throw e
    }
    // Once this name is gone the old writer can no longer publish its snapshot.
    if (!(await unlink(fs, source))) conflict()
  }
  if (sameFile(info, await stat(fs, lock))) {
    try {
      await unlink(fs, lock)
    } catch (e) {
      if (code(e) !== 'EISDIR') throw e
    }
  }
}

export async function filesystemUsage(directory: string, scale: number) {
  const fs: FS = await loadModule('node:fs/promises')
  if (typeof fs.statfs === 'function') {
    try {
      const { bsize, blocks, bfree } = await fs.statfs(directory, { bigint: true })
      return {
        fsUsedSize: Number(bsize * (blocks - bfree)) / scale,
        fsTotalSize: Number(bsize * blocks) / scale,
      }
    } catch (error) {
      // Deno grants statfs separately from read/write access to the database.
      const denied =
        error instanceof Error && ['NotCapable', 'PermissionDenied'].includes(error.name)
      if (
        !denied &&
        ![
          'ENOSYS',
          'ENOTSUP',
          'ERR_NOT_IMPLEMENTED',
          'ENOENT',
          'EACCES',
          'EPERM',
          'ERR_ACCESS_DENIED',
        ].includes(code(error) ?? '')
      )
        throw error
    }
  }
  return { fsUsedSize: 0, fsTotalSize: 0 }
}
export async function fileStorage(path: string): Promise<PartStorage> {
  const fs: FS = await loadModule('node:fs/promises')
  const paths: typeof import('node:path') = await loadModule('node:path')
  const target = paths.resolve(path)
  const dir = paths.dirname(target)
  const lock = target + '.lock'
  const active = paths.join(lock, 'active')
  const parts = target + '.parts'
  const filename = (scope: string, id: string) =>
    paths.join(parts, 'mdbts-' + scope + '-' + id + '.segment')
  const segment = new RegExp('^mdbts-(' + uuid + ')-(' + uuid + ')\\.segment$')
  // Keep a lightweight identity for each verified file. Checking immutable
  // parts on commit avoids rereading the entire database on each update.
  const stamps = new Map<string, Stat>()
  async function loadPart(id: string, scope: string) {
    try {
      const handle = await fs.open(filename(scope, id), 'r')
      try {
        stamps.set(id, await handle.stat({ bigint: true }))
        return await handle.readFile()
      } finally {
        await handle.close()
      }
    } catch (e) {
      if (code(e) !== 'ENOENT') throw e
    }
  }
  async function verifyParts(publication: Publication) {
    const prior = [
      ...publication.obsolete,
      ...publication.retained.filter((id) => id !== publication.part?.id),
    ]
    for (let offset = 0; offset < prior.length; offset += 32)
      await Promise.all(
        prior.slice(offset, offset + 32).map(async (id) => {
          const expected = stamps.get(id)
          const current = await stat(fs, filename(publication.scope, id))
          if (
            !expected ||
            !current?.isFile() ||
            expected.dev !== current.dev ||
            expected.ino !== current.ino ||
            expected.size !== current.size ||
            expected.mtimeNs !== current.mtimeNs ||
            expected.ctimeNs !== current.ctimeNs
          )
            conflict()
        }),
      )
  }
  async function flushFolder(path: string) {
    if (process.platform === 'win32') return
    const folder = await fs.open(path, 'r')
    try {
      await folder.sync()
    } finally {
      await folder.close()
    }
  }
  async function prepareParts(publication: Publication) {
    const { part, retained, scope } = publication
    await verifyParts(publication)
    let created = false
    try {
      await fs.mkdir(parts, { mode: 0o700 })
      created = true
    } catch (e) {
      if (code(e) !== 'EEXIST') throw e
    }
    check((await stat(fs, parts))?.isDirectory(), 'Expected a database segment directory', 14)
    const keep = new Set(retained)
    // Collect candidates before publication. If a delayed writer loses its
    // reservation, it cannot publish or remove any newer writer's files.
    const discard: string[] = []
    for (const name of await fs.readdir(parts)) {
      const match = segment.exec(name)
      if (match && match[1] === scope && !keep.has(match[2])) discard.push(match[2])
    }
    if (part) {
      const handle = await fs.open(filename(scope, part.id), 'wx', 0o600)
      try {
        try {
          await handle.writeFile(part.bytes)
          await handle.sync()
          stamps.set(part.id, await handle.stat({ bigint: true }))
        } finally {
          await handle.close()
        }
      } catch (error) {
        await unlink(fs, filename(scope, part.id)).catch(() => {})
        throw error
      }
      await flushFolder(parts)
      if (created) await flushFolder(dir)
    }
    return discard
  }
  async function syncDirectory(): Promise<void> {
    if (process.platform === 'win32') return
    try {
      await flushFolder(dir)
    } catch (e) {
      throw new FileCommitError(e, syncDirectory)
    }
  }
  async function load() {
    try {
      return await fs.readFile(target)
    } catch (e) {
      if (code(e) !== 'ENOENT') throw e
      return undefined
    }
  }
  async function reclaim(folder: string, token: string) {
    // A unique source path fences delayed writers. Removing a token and
    // publishing it are competing atomic operations on the same directory entry.
    const file = paths.join(folder, token)
    const revoked = await unlink(fs, file)
    const match = owner.exec(token)
    if (revoked && folder === active && match?.[3]) {
      // The first commit has no published manifest yet. Its marker names
      // the unpublished part so a new store can reclaim it after a crash.
      const [, , scope, id] = match
      const current = await load()
      const manifest = current && (await readSnapshot(current))
      if (manifest?.scope !== scope && (await stat(fs, parts))?.isDirectory())
        await unlink(fs, filename(scope, id))
    }
    await removeEmpty(fs, folder)
  }
  async function prepare(token: string) {
    const staging = paths.join(lock, token)
    for (let attempt = 0; attempt < 8; attempt++) {
      try {
        await fs.mkdir(lock, { mode: 0o700 })
      } catch (e) {
        if (code(e) !== 'EEXIST') throw e
        const info = await stat(fs, lock)
        if (!info) continue
        if (!info.isDirectory()) {
          await recoverLegacy(fs, lock, target, dir, paths.basename(target), info)
          continue
        }
      }
      try {
        await fs.mkdir(staging, { mode: 0o700 })
      } catch (e) {
        if (code(e) === 'ENOENT') continue
        throw e
      }
      try {
        await fs.writeFile(paths.join(staging, token), new Uint8Array(), {
          flag: 'wx',
          mode: 0o600,
        })
        return staging
      } catch (e) {
        await reclaim(staging, token)
        throw e
      }
    }
    conflict()
  }
  async function acquire(token: string) {
    const staging = await prepare(token)
    let installed = false
    try {
      // A crash before acquisition can leave an empty reservation behind.
      for (const entry of await fs.readdir(lock, { withFileTypes: true })) {
        check(entry.isDirectory(), 'Unrecognized file lock entry', 112)
        if (entry.name === 'active' || entry.name === token) continue
        const m = owner.exec(entry.name)
        check(m, 'Unrecognized file lock entry', 112)
        const path = paths.join(lock, entry.name)
        if (alive(Number(m[1])) === false || (await abandoned(fs, path)))
          await reclaim(path, entry.name)
      }
      let waitingFor: string | undefined
      let since = 0
      for (let attempt = 0; attempt < 120; attempt++) {
        try {
          // A nonempty directory cannot be replaced by a concurrent rename.
          await fs.rename(staging, active)
          installed = true
          return
        } catch (e) {
          if (!['EEXIST', 'ENOTEMPTY', 'EPERM', 'EACCES'].includes(code(e) ?? '')) throw e
          const info = await stat(fs, active)
          if (!info) continue
          check(info.isDirectory(), 'Unrecognized commit directory', 112)
        }
        let entries
        try {
          entries = await fs.readdir(active, { withFileTypes: true })
        } catch (e) {
          if (code(e) === 'ENOENT') continue
          throw e
        }
        if (!entries.length) {
          await removeEmpty(fs, active)
          continue
        }
        const entry = entries[0]
        const match = owner.exec(entry.name)
        check(entries.length === 1 && entry.isFile() && match, 'Unrecognized commit marker', 112)
        if (waitingFor !== entry.name) {
          waitingFor = entry.name
          since = Date.now()
        }
        const running = alive(Number(match[1]))
        if (running === false || Date.now() - since >= 250) {
          // A live backup can outlast the abandoned-writer threshold.
          if (
            running !== false &&
            (entry.name.startsWith('backup-') ||
              !(await abandoned(fs, paths.join(active, entry.name))))
          )
            conflict()
          await reclaim(active, entry.name)
          continue
        }
        await new Promise<void>((resolve) => setTimeout(resolve, 12))
      }
      conflict()
    } finally {
      if (!installed) await reclaim(staging, token)
    }
  }
  return {
    load,
    loadPart,
    filesystemUsage: (scale) => filesystemUsage(dir, scale),
    async acquireBackup(previous, manifest) {
      await fs.mkdir(dir, { recursive: true })
      const token = 'backup-' + process.pid + '-' + crypto.randomUUID()
      await acquire(token)
      const release = async () => {
        await reclaim(active, token)
        await removeEmpty(fs, lock)
      }
      try {
        sameRevision(await load(), previous)
        if (manifest)
          await verifyParts({ scope: manifest.scope, retained: [...manifest.parts], obsolete: [] })
        return release
      } catch (error) {
        await release()
        throw error
      }
    },
    async save(data, previous, publication) {
      await fs.mkdir(dir, { recursive: true })
      const first =
        publication?.part && publication.retained.length === 1 && !publication.obsolete.length
      const token =
        'writer-' +
        process.pid +
        '-' +
        (first ? publication.scope + '-' + publication.part!.id : crypto.randomUUID())
      await acquire(token)
      const source = paths.join(active, token)
      let published = false
      try {
        sameRevision(await load(), previous)
        const discard = publication ? await prepareParts(publication) : []
        // Never recreate an acquired path. Recovery may have revoked its name.
        const handle = await fs.open(source, 'r+')
        try {
          await handle.writeFile(data)
          await handle.sync()
        } finally {
          await handle.close()
        }
        await fs.rename(source, target)
        published = true
        if (publication) for (const id of publication.obsolete) stamps.delete(id)
        await syncDirectory()
        // Cleanup is best effort. A later commit also collects interrupted
        // staging writes, including those left before a manifest rename.
        for (const id of discard)
          try {
            await unlink(fs, filename(publication!.scope, id))
          } catch {}
        if (publication && !publication.part)
          try {
            await removeEmpty(fs, parts)
          } catch {}
      } catch (e) {
        if (code(e) === 'ENOENT') conflict()
        throw e
      } finally {
        // Empty directories are harmless if an OS refuses immediate cleanup.
        try {
          if (!published) {
            if (publication?.part && stamps.delete(publication.part.id))
              await unlink(fs, filename(publication.scope, publication.part.id)).catch(() => {})
            await unlink(fs, source)
          }
          await removeEmpty(fs, active)
          await removeEmpty(fs, lock)
        } catch {}
      }
    },
  }
}

export class FileCommitError extends MongoError {
  override name = 'FileCommitError'
  constructor(
    cause: unknown,
    readonly retrySync: () => Promise<void>,
  ) {
    super(64, 'Snapshot published, but directory durability could not be confirmed.', {
      published: true,
    })
    this.cause = cause
  }
}
