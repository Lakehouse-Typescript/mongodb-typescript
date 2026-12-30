import { Binary, Long, ObjectId } from '../bson/bson.js'
import type { MongoDB } from '../database.js'
import type { Collection, CollectionOptions } from '../catalog/collection.js'
import { cursorGuard, type Cursor, type FindOptions } from '../query/cursor.js'
import type { ReadConcern } from '../replication/read-concern.js'
import { maxDocumentSize } from '../limits.js'
import { argument, check, clone, numeric, object, type Doc, type IndexKey } from '../values.js'

export interface GridFSFile<Id = ObjectId> {
  _id: Id
  filename?: string
  length: number | Long
  chunkSize: number
  uploadDate: Date
  metadata?: Doc
}
export interface GridFSChunk<Id = ObjectId> {
  _id: ObjectId
  files_id: Id
  n: number
  data: Binary
}
export interface GridFSOptions {
  timeoutMS?: number
  signal?: AbortSignal
}
export interface GridFSBucketOptions extends CollectionOptions {
  bucketName?: string
  chunkSizeBytes?: number
  readConcern?: ReadConcern
  timeoutMS?: number
}
export interface GridFSUploadOptions extends GridFSOptions {
  chunkSizeBytes?: number
  metadata?: Doc
}
export interface GridFSDownloadOptions extends GridFSOptions {
  start?: number
  end?: number
}
export interface GridFSRevisionOptions extends GridFSDownloadOptions {
  revision?: number
}
export type GridFSSource =
  Uint8Array | Iterable<Uint8Array> | AsyncIterable<Uint8Array> | ReadableStream<Uint8Array>
export type GridFSUploadStream<Id = ObjectId> = WritableStream<Uint8Array> & {
  readonly id: Id
  readonly gridFSFile: GridFSFile<Id> | null
}
export type GridFSDownloadStream<Id = ObjectId> = ReadableStream<Uint8Array> & {
  readonly file: Promise<GridFSFile<Id>>
}

export class GridFSError extends Error {
  override name = 'GridFSError'
  constructor(
    readonly code:
      | 'FileNotFound'
      | 'RevisionNotFound'
      | 'ChunkIsMissing'
      | 'ExtraChunk'
      | 'ChunkIsWrongSize'
      | 'InvalidFile'
      | 'Timeout',
    message: string,
  ) {
    super(message)
  }
}

function filename(value: string) {
  argument(typeof value === 'string', 'Expected a GridFS filename')
  return value
}
function chunkSize(n: number) {
  argument(
    Number.isSafeInteger(n) && n > 0 && n <= maxDocumentSize,
    'Expected a positive GridFS chunk size up to 16 MiB',
  )
  return n
}
function identifier<T>(id: T) {
  argument(id !== undefined, 'Expected a GridFS file id')
  return clone(id)
}
function deadline(options: GridFSOptions, fallback: number) {
  const ms = options.timeoutMS ?? fallback
  argument(Number.isSafeInteger(ms) && ms >= 0, 'Expected a non-negative GridFS timeout')
  const expires = ms ? Date.now() + ms : Infinity
  const signal = options.signal
  function checkTime() {
    signal?.throwIfAborted()
    if (Date.now() >= expires) throw new GridFSError('Timeout', 'GridFS operation timed out')
  }
  // One absolute deadline covers waits on a source, the database and a sink.
  function wait<T>(work: () => Promise<T>): Promise<T> {
    checkTime()
    if (!signal && !ms) return work()
    let timer: ReturnType<typeof setTimeout> | undefined
    let interrupt: () => void
    const stop = new Promise<never>((_, reject) => {
      interrupt = () => reject(signal?.reason)
      signal?.addEventListener('abort', interrupt, { once: true })
      if (ms) {
        const timeout = () => {
          const remaining = expires - Date.now()
          if (remaining <= 0) reject(new GridFSError('Timeout', 'GridFS operation timed out'))
          else timer = setTimeout(timeout, Math.min(remaining, 2147483647))
        }
        timeout()
      }
    })
    return Promise.race([stop, Promise.resolve().then(work)]).finally(() => {
      if (timer !== undefined) clearTimeout(timer)
      signal?.removeEventListener('abort', interrupt)
    })
  }
  return Object.assign(checkTime, { wait })
}
function missing() {
  return new GridFSError('FileNotFound', 'GridFS file not found')
}

async function ensureIndex(collection: Collection, key: IndexKey, unique = false) {
  const fields = Object.keys(key)
  for (const index of await collection.indexes()) {
    const names = Object.keys(index.key)
    if (
      names.length === fields.length &&
      fields.every((name, i) => names[i] === name && Number(index.key[name]) === 1) &&
      (!unique || index.unique) &&
      !index.partialFilterExpression
    )
      return
  }
  await collection.createIndex(key, unique ? { unique: true } : {})
}

async function transfer<Id>(
  source: GridFSSource,
  destination: GridFSUploadStream<Id>,
  active: ReturnType<typeof deadline>,
) {
  const writer = destination.getWriter()
  try {
    if (source instanceof Uint8Array) await writer.write(source)
    else if ('getReader' in source) {
      const reader = source.getReader()
      try {
        for (;;) {
          const part = await active.wait(() => reader.read())
          if (part.done) break
          await writer.write(part.value)
        }
      } finally {
        reader.releaseLock()
      }
    } else {
      const iterator =
        Symbol.asyncIterator in source ? source[Symbol.asyncIterator]() : source[Symbol.iterator]()
      try {
        for (;;) {
          const part = await active.wait(async () => iterator.next())
          if (part.done) break
          await writer.write(part.value)
        }
      } catch (error) {
        void Promise.resolve()
          .then(() => iterator.return?.())
          .catch(() => {})
        throw error
      }
    }
    await writer.close()
    return destination.id
  } catch (error) {
    // An errored sink keeps its orphaned chunks. A source error aborts
    // an otherwise healthy sink and preserves the source exception.
    await writer.abort(error).catch(() => {})
    throw error
  } finally {
    writer.releaseLock()
  }
}

export class GridFSBucket<Id = ObjectId> {
  readonly bucketName: string
  readonly chunkSizeBytes: number
  readonly #files: Collection
  readonly #chunks: Collection
  readonly #read?: ReadConcern
  readonly timeoutMS: number
  #indexes?: Promise<void>
  constructor(db: MongoDB, options: GridFSBucketOptions = {}) {
    this.bucketName = options.bucketName ?? 'fs'
    argument(
      typeof this.bucketName === 'string' && this.bucketName.length > 0,
      'Expected a GridFS bucket name',
    )
    this.chunkSizeBytes = chunkSize(options.chunkSizeBytes ?? 255 * 1024)
    this.timeoutMS = options.timeoutMS ?? 0
    deadline({}, this.timeoutMS)
    this.#read = clone(options.readConcern)
    this.#files = db.collection(this.bucketName + '.files', options)
    this.#chunks = db.collection(this.bucketName + '.chunks', options)
    Object.freeze(this)
  }

  async #prepare() {
    if (await this.#files.findOne({}, { projection: { _id: 1 } })) return
    await ensureIndex(this.#files, { filename: 1, uploadDate: 1 })
    await ensureIndex(this.#chunks, { files_id: 1, n: 1 }, true)
  }
  #ready() {
    return (this.#indexes ??= this.#prepare().catch((error) => {
      this.#indexes = undefined
      throw error
    }))
  }

  openUploadStream(name: string, options: GridFSUploadOptions = {}) {
    return this.openUploadStreamWithId(new ObjectId(), name, options)
  }

  openUploadStreamWithId<T>(
    fileId: T,
    name: string,
    options: GridFSUploadOptions = {},
  ): GridFSUploadStream<T> {
    const id = identifier(fileId)
    filename(name)
    const size = chunkSize(options.chunkSizeBytes ?? this.chunkSizeBytes)
    argument(
      options.metadata === undefined || object(options.metadata),
      'Expected a GridFS metadata document',
    )
    const metadata = clone(options.metadata)
    const active = deadline(options, this.timeoutMS)
    let length = 0,
      pos = 0,
      n = 0
    let pending: Uint8Array | undefined
    let file: GridFSFile<T> | null = null
    const flush = async (data: Uint8Array) => {
      active()
      check(n <= 0x7fffffff, 'Too many GridFS chunks')
      await active.wait(() => this.#chunks.insertOne({ files_id: id, n, data }))
      n++
    }
    const stream = new WritableStream<Uint8Array>({
      write: async (bytes) => {
        active()
        argument(bytes instanceof Uint8Array, 'Expected a Uint8Array for GridFS upload')
        await active.wait(() => this.#ready())
        length += bytes.length
        check(Number.isSafeInteger(length), 'GridFS file is too large')
        let offset = 0
        while (offset < bytes.length) {
          if (pos === 0 && bytes.length - offset >= size) {
            await flush(bytes.subarray(offset, offset + size))
            offset += size
          } else {
            pending ??= new Uint8Array(size)
            const count = Math.min(size - pos, bytes.length - offset)
            pending.set(bytes.subarray(offset, offset + count), pos)
            offset += count
            pos += count
            if (pos === size) {
              await flush(pending)
              pos = 0
            }
          }
        }
      },
      close: async () => {
        await active.wait(() => this.#ready())
        if (pending && pos) await flush(pending.subarray(0, pos))
        pending = undefined
        active()
        const record = {
          _id: id,
          length: Long.fromNumber(length),
          chunkSize: size,
          uploadDate: new Date(),
          filename: name,
          ...(metadata !== undefined && { metadata }),
        }
        await active.wait(() => this.#files.insertOne(record))
        file = record
      },
      abort: async () => {
        pending = undefined
        if (n) await this.#chunks.deleteMany({ files_id: { $eq: id } })
      },
    })
    return Object.defineProperties(stream, {
      id: { value: clone(id) },
      gridFSFile: { get: () => file },
    }) as GridFSUploadStream<T>
  }

  uploadFromStream(name: string, source: GridFSSource, options?: GridFSUploadOptions) {
    return transfer(
      source,
      this.openUploadStream(name, options),
      deadline(options ?? {}, this.timeoutMS),
    )
  }
  uploadFromStreamWithId<T>(
    id: T,
    name: string,
    source: GridFSSource,
    options?: GridFSUploadOptions,
  ) {
    return transfer(
      source,
      this.openUploadStreamWithId(id, name, options),
      deadline(options ?? {}, this.timeoutMS),
    )
  }

  openDownloadStream<T>(id: T, options: GridFSDownloadOptions = {}) {
    return this.#download<T>({ _id: { $eq: identifier(id) } }, options)
  }
  openDownloadStreamByName(name: string, options: GridFSRevisionOptions = {}) {
    const revision = options.revision ?? -1
    argument(
      Number.isInteger(revision) && revision >= -2147483648 && revision <= 2147483647,
      'Expected a GridFS revision number',
    )
    return this.#download<Id>({ filename: filename(name) }, options, revision)
  }
  #download<T>(
    filter: Doc,
    options: GridFSDownloadOptions,
    revision?: number,
  ): GridFSDownloadStream<T> {
    const active = deadline(options, this.timeoutMS)
    const start = options.start ?? 0
    const requestedEnd = options.end
    let end = 0,
      length = 0,
      size = 0,
      expected = 0,
      stop = 0
    let cursor: Cursor | undefined
    let cancelled = false
    const load = async () => {
      active()
      const selection: FindOptions = { readConcern: this.#read }
      if (revision !== undefined) {
        const direction = revision < 0 ? -1 : 1
        selection.sort = { uploadDate: direction, _id: direction }
        selection.skip = revision < 0 ? -revision - 1 : revision
      }
      const row = await active.wait(() => this.#files.findOne(filter, selection))
      if (!row) {
        if (
          selection.skip &&
          (await active.wait(() =>
            this.#files.findOne(filter, { projection: { _id: 1 }, readConcern: this.#read }),
          ))
        )
          throw new GridFSError('RevisionNotFound', 'GridFS revision not found')
        throw missing()
      }
      length = Number(row.length)
      size = Number(row.chunkSize)
      if (
        !numeric(row.length) ||
        !Number.isSafeInteger(length) ||
        length < 0 ||
        !numeric(row.chunkSize) ||
        !Number.isSafeInteger(size) ||
        size < 1
      )
        throw new GridFSError('InvalidFile', 'Invalid GridFS file length or chunk size')
      end = requestedEnd ?? length
      argument(
        Number.isSafeInteger(start) &&
          Number.isSafeInteger(end) &&
          start >= 0 &&
          end >= start &&
          end <= length,
        'Invalid GridFS byte range',
      )
      expected = Math.floor(start / size)
      stop = Math.ceil(end / size)
      if (!cancelled && end > start) {
        const query: Doc = { files_id: { $eq: clone(row._id) } }
        if (start || end !== length) query.n = { $gte: expected, $lt: stop }
        cursor = this.#chunks.find(query, { sort: { n: 1 }, readConcern: this.#read })
      }
      return row as GridFSFile<T>
    }
    let ready: Promise<GridFSFile<T>> | undefined
    const file = () => (ready ??= load())
    const stream = new ReadableStream<Uint8Array>(
      {
        pull: async (controller) => {
          try {
            await file()
            active()
            if (cancelled) return
            if (!cursor) {
              controller.close()
              return
            }
            const part = await active.wait(() => cursor!.next())
            if (cancelled) return
            active()
            if (!part) {
              if (expected < stop)
                throw new GridFSError('ChunkIsMissing', 'Missing GridFS chunk ' + expected)
              await cursor.close()
              controller.close()
              return
            }
            if (expected >= stop || (numeric(part.n) && Number(part.n) < expected))
              throw new GridFSError('ExtraChunk', 'Unexpected GridFS chunk ' + String(part.n))
            if (!numeric(part.n) || Number(part.n) !== expected)
              throw new GridFSError('ChunkIsMissing', 'Missing GridFS chunk ' + expected)
            const offset = expected * size
            if (
              !(part.data instanceof Binary) ||
              part.data.length() !== Math.min(size, length - offset)
            )
              throw new GridFSError(
                'ChunkIsWrongSize',
                'Incorrect size for GridFS chunk ' + expected,
              )
            expected++
            controller.enqueue(
              part.data.value().subarray(Math.max(0, start - offset), Math.min(size, end - offset)),
            )
          } catch (error) {
            await cursor?.close()
            throw error
          }
        },
        cancel: async () => {
          cancelled = true
          await cursor?.close()
        },
      },
      { highWaterMark: 0 },
    )
    return Object.defineProperty(stream, 'file', { get: file }) as GridFSDownloadStream<T>
  }

  downloadToStream<T>(
    id: T,
    destination: WritableStream<Uint8Array>,
    options?: GridFSDownloadOptions,
  ) {
    return this.#copy(this.openDownloadStream(id, options), destination, options)
  }
  downloadToStreamByName(
    name: string,
    destination: WritableStream<Uint8Array>,
    options?: GridFSRevisionOptions,
  ) {
    return this.#copy(this.openDownloadStreamByName(name, options), destination, options)
  }
  async #copy(
    source: ReadableStream<Uint8Array>,
    destination: WritableStream<Uint8Array>,
    options: GridFSOptions = {},
  ) {
    const active = deadline(options, this.timeoutMS)
    const writer = destination.getWriter()
    const reader = source.getReader()
    try {
      for (;;) {
        const item = await reader.read()
        if (item.done) break
        await active.wait(() => writer.write(item.value))
      }
    } finally {
      writer.releaseLock()
      await reader.cancel().catch(() => {})
      reader.releaseLock()
    }
  }
  find(filter: Doc = {}, options: FindOptions & GridFSOptions = {}): Cursor<GridFSFile<Id>> {
    const { signal, timeoutMS, ...find } = options
    const cursor = this.#files.find(filter, { readConcern: this.#read, ...find }) as Cursor<
      GridFSFile<Id>
    >
    if (signal || timeoutMS !== undefined || this.timeoutMS)
      cursor[cursorGuard] = deadline({ signal, timeoutMS }, this.timeoutMS)
    return cursor
  }
  async rename<T>(id: T, newName: string, options: GridFSOptions = {}) {
    const result = await deadline(options, this.timeoutMS).wait(() =>
      this.#files.updateOne(
        { _id: { $eq: identifier(id) } },
        { $set: { filename: filename(newName) } },
      ),
    )
    if (!result.matchedCount) throw missing()
  }
  async renameByName(name: string, newName: string, options: GridFSOptions = {}) {
    const result = await deadline(options, this.timeoutMS).wait(() =>
      this.#files.updateMany(
        { filename: filename(name) },
        { $set: { filename: filename(newName) } },
      ),
    )
    if (!result.matchedCount) throw missing()
  }
  async delete<T>(id: T, options: GridFSOptions = {}) {
    const active = deadline(options, this.timeoutMS)
    const key = { $eq: identifier(id) }
    active()
    const result = await active.wait(() => this.#files.deleteOne({ _id: key }))
    await active.wait(() => this.#chunks.deleteMany({ files_id: key }))
    if (!result.deletedCount) throw missing()
  }
  async deleteByName(name: string, options: GridFSOptions = {}) {
    const active = deadline(options, this.timeoutMS)
    active()
    const rows = await active.wait(() =>
      this.#files.find({ filename: filename(name) }, { projection: { _id: 1 } }).toArray(),
    )
    if (!rows.length) throw missing()
    const ids = { $in: rows.map((row) => row._id) }
    await active.wait(() => this.#files.deleteMany({ _id: ids }))
    await active.wait(() => this.#chunks.deleteMany({ files_id: ids }))
  }
  async drop(options: GridFSOptions = {}) {
    const active = deadline(options, this.timeoutMS)
    await active.wait(() => this.#files.drop())
    this.#indexes = undefined
    await active.wait(() => this.#chunks.drop())
  }
}
