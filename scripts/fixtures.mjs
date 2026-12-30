import assert from 'node:assert/strict'
import { MongoError } from '../dist/index.js'
import { listen } from '../dist/network/listener.js'

// Faults are scoped to one test server and configured in-process by the fixture runner.
export async function fixtureServer(transactions = false, auth, start = listen) {
  let fault,
    remaining = 0
  let skip = 0,
    hits = 0
  function trigger(cmd, count) {
    if (!remaining || cmd.txnNumber == null || cmd.autocommit != null || count <= 0) return false
    if (skip >= count) {
      skip -= count
      return false
    }
    skip = 0
    hits++
    remaining--
    return true
  }
  const server = await start(
    { transactions, auth },
    {
      disconnectAfter(cmd, reply) {
        if (
          fault?.configureFailPoint !== 'onPrimaryTransactionalWrite' ||
          fault.data?.failBeforeCommitExceptionCode
        )
          return false
        // Replayed statements skip the primary write path.
        const count =
          cmd.documents?.length ??
          cmd.updates?.length ??
          cmd.deletes?.length ??
          cmd.ops?.length ??
          1
        const replayed = reply.retriedStmtIds?.length ?? (reply.retriedStmtId != null ? 1 : 0)
        return trigger(cmd, count - replayed)
      },
      beforeCommand(name, cmd, appName) {
        if (name === 'configureFailPoint' && cmd.data?.appName && appName === cmd.data.appName) {
          configure(cmd)
          return { result: { ok: 1 } }
        }
        if (
          fault?.configureFailPoint === 'onPrimaryTransactionalWrite' &&
          fault.data?.failBeforeCommitExceptionCode
        ) {
          if (
            trigger(cmd, cmd.documents?.length ?? cmd.updates?.length ?? cmd.deletes?.length ?? 1)
          )
            return { disconnect: true }
          return
        }
        if (
          !remaining ||
          fault.configureFailPoint !== 'failCommand' ||
          (fault.data.appName && fault.data.appName !== appName) ||
          !fault.data.failCommands.includes(name)
        )
          return
        remaining--
        const { closeConnection, writeConcernError, errorCode, errorLabels } = fault.data
        if (closeConnection) return { disconnect: true }
        if (writeConcernError) return { writeConcernError, errorLabels }
        throw new MongoError(errorCode, 'Injected command failure', { errorLabels })
      },
      afterCheckout() {
        if (!remaining || fault.configureFailPoint !== 'failGetMoreAfterCursorCheckout') return
        remaining--
        throw new MongoError(fault.data.errorCode, 'Injected cursor failure')
      },
    },
  )
  function configure(spec) {
    assert(
      ['failCommand', 'failGetMoreAfterCursorCheckout', 'onPrimaryTransactionalWrite'].includes(
        spec.configureFailPoint,
      ),
    )
    skip = spec.mode.skip ?? 0
    hits = 0
    if (spec.mode === 'alwaysOn' || spec.mode.skip != null) {
      fault = spec
      remaining = Infinity
      return
    }
    assert(Number.isInteger(spec.mode.times) && spec.mode.times > 0)
    fault = spec
    remaining = spec.mode.times
  }
  return {
    ...server,
    configure,
    verify() {
      if (remaining === Infinity) return assert(hits > 0, 'Expected a primary write fault')
      assert.equal(remaining, 0, 'Expected command fault was never triggered')
    },
    reset() {
      remaining = 0
    },
  }
}
