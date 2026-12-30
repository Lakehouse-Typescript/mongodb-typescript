import { test } from 'node:test'
import assert from 'node:assert/strict'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import {
  link,
  mkdtemp,
  mkdir,
  writeFile,
  readFile,
  readdir,
  rm,
  utimes,
  symlink,
} from 'node:fs/promises'
import { Commands } from '../dist/commands/commands.js'
import { FileCommitError, MongoDB, UUID } from '../dist/index.js'

async function open(t) {
  const dir = await mkdtemp(join(tmpdir(), 'mongodb-ts-recover-'))
  const path = join(dir, 'shop')
  const db = await MongoDB.open(path)
  t.after(async () => {
    await db.close()
    await rm(dir, { recursive: true, force: true })
  })
  const c = db.collection('items')
  await c.insertOne({ _id: 1 })
  return { db, c, path, lock: path + '.lock' }
}

for (const published of [true, false])
  test(
    'legacy hardlink recovery ' + (published ? 'after' : 'before') + ' publication',
    async (t) => {
      const { db, path, lock } = await open(t)
      await db.close()
      if (published) await link(path, lock)
      else {
        const temporary = path + '.' + crypto.randomUUID() + '.tmp'
        const other = await MongoDB.open(temporary)
        await other.collection('items').insertOne({ _id: 99 })
        await other.close()
        await link(temporary, lock)
      }
      const reopened = await MongoDB.open(path)
      const c = reopened.collection('items')
      assert.deepEqual(await c.find().toArray(), [{ _id: 1 }])
      await c.insertOne({ _id: 2 })
      await reopened.close()
      const last = await MongoDB.open(path)
      assert.deepEqual(await last.collection('items').find().toArray(), [{ _id: 1 }, { _id: 2 }])
      await last.close()
      assert.deepEqual(await readdir(dirname(path)), ['shop'])
    },
  )

test('a damaged snapshot with an intact checksum header cannot be overwritten', async (t) => {
  const { path, c } = await open(t)
  const data = await readFile(path)
  data[50] ^= 1
  await writeFile(path, data)
  await assert.rejects(c.insertOne({ _id: 2 }), { code: 112 })
  assert.deepEqual(await readFile(path), data)
  assert.equal(await c.countDocuments(), 1)
  await assert.rejects(MongoDB.open(path), { code: 14 })
  assert.deepEqual(await readdir(dirname(path)), ['shop'])
})

test('an abandoned worker reservation can be reclaimed when its process is still alive', async (t) => {
  const { c, path, lock } = await open(t)
  const active = join(lock, 'active')
  const token = 'writer-' + process.pid + '-' + crypto.randomUUID()
  await mkdir(active, { recursive: true })
  await writeFile(join(active, token), 'unpublished')
  await utimes(join(active, token), new Date(0), new Date(0))
  await c.insertOne({ _id: 2 })
  assert.deepEqual(await readdir(dirname(path)), ['shop'])
  assert.equal(await c.countDocuments(), 2)
})

for (const kind of ['file', 'directory', 'foreign-marker', 'symlink'])
  test(
    'preserves unidentified lock contents ' + kind,
    { skip: kind === 'symlink' && process.platform === 'win32' },
    async (t) => {
      const { c, path, lock } = await open(t)
      const before = await readFile(path)
      const foreign = join(dirname(path), 'foreign')
      await writeFile(foreign, 'unrelated data')
      if (kind === 'file') await writeFile(lock, 'owner')
      if (kind === 'directory') {
        await mkdir(lock)
        await writeFile(join(lock, 'owner'), 'owner')
      }
      if (kind === 'foreign-marker') {
        await mkdir(join(lock, 'active'), { recursive: true })
        await writeFile(join(lock, 'active', 'owner'), 'owner')
      }
      if (kind === 'symlink') await symlink(foreign, lock)
      await assert.rejects(c.insertOne({ _id: 2 }), { code: 112 })
      assert.deepEqual(await readFile(path), before)
      assert.equal(await readFile(foreign, 'utf8'), 'unrelated data')
      if (kind !== 'symlink') {
        const owner =
          kind === 'file'
            ? lock
            : kind === 'directory'
              ? join(lock, 'owner')
              : join(lock, 'active', 'owner')
        assert.equal(await readFile(owner, 'utf8'), 'owner')
      }
    },
  )

test('simultaneous handles agree on one committed revision', async (t) => {
  const { path, db } = await open(t)
  await db.close()
  const handles = await Promise.all(Array.from({ length: 12 }, () => MongoDB.open(path)))
  const results = await Promise.allSettled(
    handles.map((writer, i) => writer.collection('items').insertOne({ _id: i + 2 })),
  )
  await Promise.all(handles.map((writer) => writer.close()))
  const winners = results.filter((r) => r.status === 'fulfilled')
  assert.equal(winners.length, 1)
  for (const result of results)
    if (result.status === 'rejected') assert.equal(result.reason.code, 112)
  const last = await MongoDB.open(path)
  assert.deepEqual(await last.collection('items').find().toArray(), [
    { _id: 1 },
    { _id: winners[0].value.insertedId },
  ])
  await last.close()
  assert.deepEqual(await readdir(dirname(path)), ['shop'])
})

test('overlapping commit retries share one publication and one outstanding sync', async (t) => {
  let writes = 0
  let syncs = 0
  const writing = Promise.withResolvers()
  const release = Promise.withResolvers()
  const syncing = Promise.withResolvers()
  const confirm = Promise.withResolvers()
  const db = await MongoDB.open({
    storage: {
      async load() {},
      async save() {
        writes++
        writing.resolve()
        await release.promise
        throw new FileCommitError(new Error('pending'), async () => {
          syncs++
          syncing.resolve()
          await confirm.promise
        })
      },
    },
  })
  const commands = new Commands(new Map([['test', db]]), undefined, true)
  t.after(async () => {
    release.resolve()
    confirm.resolve()
    await commands.close()
    await db.close()
  })
  const options = { lsid: { id: new UUID() }, txnNumber: 1, autocommit: false }
  await commands.execute({
    insert: 'items',
    documents: [{ _id: 1 }],
    startTransaction: true,
    $db: 'test',
    ...options,
  })
  const commit = () => commands.execute({ commitTransaction: 1, $db: 'admin', ...options })
  const first = commit()
  await writing.promise
  const second = commit()
  release.resolve()
  for (const reply of await Promise.all([first, second])) {
    assert.equal(reply.writeConcernError.code, 64)
    assert.equal(reply.writeConcernError.errInfo.published, true)
  }
  const retry = commit()
  await syncing.promise
  const other = commit()
  confirm.resolve()
  assert.deepEqual(await Promise.all([retry, other]), [{}, {}])
  assert.deepEqual(await commit(), {})
  assert.equal(writes, 1)
  assert.equal(syncs, 1)
  assert.equal(await db.collection('items').countDocuments(), 1)
})
