import { Readable, Writable } from 'node:stream'
import type { MongoDB } from '../database.js'
import type { ObjectId } from '../bson/bson.js'
import {
  GridFSError,
  GridFSBucket,
  type GridFSBucketOptions,
  type GridFSFile,
  type GridFSUploadOptions,
  type GridFSUploadStream,
  type GridFSDownloadStream,
  type GridFSDownloadOptions,
  type GridFSRevisionOptions,
  type GridFSOptions,
} from './gridfs.js'
import type { FindOptions } from '../query/cursor.js'
import { argument, clone, type Doc } from '../values.js'

export class GridFSBucketWriteStream<Id = ObjectId> extends Writable {
  readonly id: Id
  readonly #writer: WritableStreamDefaultWriter<Uint8Array>
  readonly #upload: GridFSUploadStream<Id>
  #aborted = false
  constructor(
    upload: GridFSUploadStream<Id>,
    readonly filename: string,
    readonly chunkSizeBytes: number,
  ) {
    super()
    this.#upload = upload
    this.id = upload.id
    this.#writer = upload.getWriter()
  }
  get gridFSFile() {
    return this.#upload.gridFSFile
  }
  override _write(data: Buffer, _encoding: BufferEncoding, done: (error?: Error | null) => void) {
    this.#writer.write(data).then(() => done(), done)
  }
  override _final(done: (error?: Error | null) => void) {
    this.#writer.close().then(() => done(), done)
  }
  override _destroy(error: Error | null, done: (error: Error | null) => void) {
    const finish = (reason: Error | null) => {
      this.#writer.releaseLock()
      done(reason)
    }
    if (this.gridFSFile || this.#aborted) finish(error)
    else
      this.#writer.abort(error).then(
        () => finish(error),
        (err) => finish(error ?? err),
      )
  }
  async abort() {
    argument(
      !this.writableEnded && !this.destroyed && !this.#aborted,
      'GridFS upload already closed',
    )
    this.#aborted = true
    try {
      await this.#writer.abort()
    } finally {
      this.destroy()
    }
  }
}

export class GridFSBucketReadStream<Id = ObjectId> extends Readable {
  static readonly FILE = 'file'
  #reader?: ReadableStreamDefaultReader<Uint8Array>
  #file?: GridFSFile<Id>
  readonly #created = Date.now()
  #options: GridFSDownloadOptions
  constructor(
    private readonly open: (options: GridFSDownloadOptions) => GridFSDownloadStream<Id>,
    options: GridFSDownloadOptions = {},
  ) {
    super()
    const ms = options.timeoutMS ?? 0
    argument(Number.isSafeInteger(ms) && ms >= 0, 'Expected a non-negative GridFS timeout')
    this.#options = { ...options }
  }
  get gridFSFile() {
    return this.#file
  }
  start(position = 0) {
    argument(!this.#reader && !this.destroyed, 'GridFS download already started')
    this.#options.start = position
    return this
  }
  end(position: number) {
    argument(!this.#reader && !this.destroyed, 'GridFS download already started')
    this.#options.end = position
    return this
  }
  override _read() {
    void this.#pull().catch((error) => this.destroy(error))
  }
  async #pull() {
    if (!this.#reader) {
      this.#options.signal?.throwIfAborted()
      if (this.#options.timeoutMS) {
        this.#options.timeoutMS -= Date.now() - this.#created
        if (this.#options.timeoutMS <= 0)
          throw new GridFSError('Timeout', 'GridFS operation timed out')
      }
      const stream = this.open(this.#options)
      this.#reader = stream.getReader()
      this.#file = await stream.file
      if (this.destroyed) return
      this.emit(GridFSBucketReadStream.FILE, this.#file)
    }
    if (this.destroyed) return
    const { done, value } = await this.#reader.read()
    if (!this.destroyed)
      this.push(done ? null : Buffer.from(value.buffer, value.byteOffset, value.byteLength))
  }
  override _destroy(error: Error | null, done: (error: Error | null) => void) {
    const reader = this.#reader
    if (!reader) return done(error)
    reader.cancel().then(
      () => {
        reader.releaseLock()
        done(error)
      },
      (reason) => {
        reader.releaseLock()
        done(error ?? reason)
      },
    )
  }
  async abort() {
    if (this.closed) return
    await new Promise<void>((resolve) => {
      this.once('close', resolve)
      this.destroy()
    })
  }
}

// The portable bucket owns the chunk and metadata protocol. These adapters
// pass Node backpressure through each write callback and each read request.
export class NodeGridFSBucket<Id = ObjectId> {
  readonly #bucket: GridFSBucket<Id>
  constructor(db: MongoDB, options?: GridFSBucketOptions) {
    this.#bucket = new GridFSBucket<Id>(db, options)
  }
  get bucketName() {
    return this.#bucket.bucketName
  }
  get chunkSizeBytes() {
    return this.#bucket.chunkSizeBytes
  }
  openUploadStream(name: string, options: GridFSUploadOptions = {}) {
    return new GridFSBucketWriteStream(
      this.#bucket.openUploadStream(name, options),
      name,
      options.chunkSizeBytes ?? this.chunkSizeBytes,
    )
  }
  openUploadStreamWithId<T>(id: T, name: string, options: GridFSUploadOptions = {}) {
    return new GridFSBucketWriteStream(
      this.#bucket.openUploadStreamWithId(id, name, options),
      name,
      options.chunkSizeBytes ?? this.chunkSizeBytes,
    )
  }
  openDownloadStream<T>(id: T, options?: GridFSDownloadOptions) {
    const key = clone(id)
    return new GridFSBucketReadStream<T>((opts) => this.#bucket.openDownloadStream(key, opts), {
      ...options,
      timeoutMS: options?.timeoutMS ?? this.#bucket.timeoutMS,
    })
  }
  openDownloadStreamByName(name: string, options?: GridFSRevisionOptions) {
    return new GridFSBucketReadStream<Id>(
      (opts) => this.#bucket.openDownloadStreamByName(name, opts),
      { ...options, timeoutMS: options?.timeoutMS ?? this.#bucket.timeoutMS },
    )
  }
  find(filter?: Doc, options?: FindOptions & GridFSOptions) {
    return this.#bucket.find(filter, options)
  }
  delete<T>(id: T, options?: GridFSOptions) {
    return this.#bucket.delete(id, options)
  }
  deleteByName(name: string, options?: GridFSOptions) {
    return this.#bucket.deleteByName(name, options)
  }
  rename<T>(id: T, name: string, options?: GridFSOptions) {
    return this.#bucket.rename(id, name, options)
  }
  renameByName(name: string, newName: string, options?: GridFSOptions) {
    return this.#bucket.renameByName(name, newName, options)
  }
  drop(options?: GridFSOptions) {
    return this.#bucket.drop(options)
  }
}
