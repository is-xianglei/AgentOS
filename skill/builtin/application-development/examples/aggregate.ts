import type { AggregateQuery, ApplicationRuntime, Filters } from '@agentos/application-runtime'

// 共用列表的筛选条件。没有条件时省略 filters，不能写 filters: undefined。
export async function countMatches(
  api: ReturnType<ApplicationRuntime['ontology']>,
  objectTypeId: string,
  filters: Filters = {},
) {
  const query: AggregateQuery = { metrics: [{ operation: 'count' }] }
  if (Object.keys(filters).length > 0) query.filters = filters

  const result = await api.objects.aggregate(objectTypeId, query)
  const count = result.metrics.find(metric => metric.operation === 'count')
  if (!count) throw new Error('缺少计数结果')
  return count.value
}
