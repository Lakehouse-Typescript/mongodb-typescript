import { ObjectId } from '../bson/bson.js'
import { targetShards, type Routing } from './shard-key.js'
import type { Doc } from '../values.js'

interface Part {
  shardName: string
  local: Doc
}

function combine(stage: string, ns: string, parts: Part[], input?: Doc): Doc {
  const winningPlan = {
    stage,
    shards: parts.map(({ shardName, local }) => ({
      shardName,
      namespace: ns,
      ...local.queryPlanner,
    })),
    ...(input && { inputStage: input.queryPlanner }),
  }
  const queryPlanner = { winningPlan }
  if (!parts[0].local.executionStats) return { queryPlanner }
  const shards: Doc[] = parts.map(({ shardName, local }) => ({
    shardName,
    ...local.executionStats,
  }))
  const sum = (key: string) => shards.reduce((n, shard) => n + Number(shard[key] ?? 0), 0)
  const totals = {
    nReturned: sum('nReturned'),
    totalKeysExamined: sum('totalKeysExamined'),
    totalDocsExamined: sum('totalDocsExamined'),
  }
  return {
    queryPlanner,
    executionStats: {
      ...totals,
      executionStages: { stage, ...totals, shards },
      ...(shards[0].allPlansExecution && {
        allPlansExecution: shards.map(({ shardName, allPlansExecution }) => ({
          shardName,
          allPlans: allPlansExecution,
        })),
      }),
      ...(input && { inputStage: input.executionStats }),
    },
  }
}

export async function routedWritePlan(
  db: string,
  body: Doc,
  route: Routing | undefined,
  selected: string[],
  result: Doc,
  explain: (ids: string[], command: Doc) => Promise<Part[]>,
) {
  const op = Object.keys(body)[0]
  const name = body[op]
  const ns = db + '.' + name
  const image = op === 'findAndModify' || op === 'findandmodify'
  const statement = image ? body : (body.updates ?? body.deletes)[0]
  const filter = image ? (body.query ?? {}) : statement.q
  const many = !image && (op === 'delete' ? Number(statement.limit) === 0 : statement.multi)
  const stage = image ? 'SINGLE_SHARD' : 'SHARD_WRITE'
  // A write can move the row. Explaining it needs only the source owners.
  const ids =
    route && !route.buckets
      ? (targetShards(route, { find: name, filter, collation: statement.collation }) ?? selected)
      : selected
  if (ids.length === 1 && selected.length === 1)
    return combine(stage, ns, [{ shardName: ids[0], local: result }])
  if (many || ids.length === 1) return combine(stage, ns, await explain(ids, body))

  // Single writes without a target first look up one candidate per shard.
  // Explain never selects an actual document for the second-phase _id lookup.
  const search: Doc = { find: name, filter, projection: { _id: 1 }, limit: 1 }
  for (const key of ['sort', 'hint', 'collation'])
    if (statement[key] != null) search[key] = statement[key]
  if (body.let) search.let = body.let
  const input = combine(
    search.sort ? 'SHARD_MERGE_SORT' : 'SHARD_MERGE',
    ns,
    await explain(ids, search),
  )
  const key = { _id: new ObjectId() }
  const targeted = image
    ? { ...body, query: key }
    : {
        ...body,
        [op === 'update' ? 'updates' : 'deletes']: [{ ...statement, q: key }],
      }
  return combine('SHARD_WRITE', ns, await explain([ids[0]], targeted), input)
}
