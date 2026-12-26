function tree(node) {
  const keys = [
    'stage',
    'nReturned',
    'nMatched',
    'nWouldModify',
    'nWouldDelete',
    'nWouldUpsert',
    'keysExamined',
    'docsExamined',
    'sortPattern',
    'limitAmount',
    'indexName',
    'direction',
    'transformBy',
  ]
  return {
    ...Object.fromEntries(keys.filter((k) => k in node).map((k) => [k, node[k]])),
    ...(node.inputStage && { inputStage: tree(node.inputStage) }),
  }
}

export function summarize(r) {
  const stats = r.executionStats
  const summary = { plan: tree(r.queryPlanner.winningPlan) }
  if (stats)
    Object.assign(summary, {
      success: stats.executionSuccess,
      code: stats.errorCode,
      n: stats.nReturned,
      docs: stats.totalDocsExamined,
      keys: stats.totalKeysExamined,
      tree: tree(stats.executionStages),
    })
  return summary
}
