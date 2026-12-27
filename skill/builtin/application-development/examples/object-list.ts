import type { ApplicationRuntime, Filters, Query } from '@agentos/application-runtime'

// 字段、筛选和排序已按当前对象的 capabilities 核对。清空筛选传 {}，翻页时保留条件。
export async function loadPage(
  api: ReturnType<ApplicationRuntime['ontology']>,
  objectTypeId: string,
  fields: string[],
  page = 1,
  filters: Filters = {},
  sort: NonNullable<Query['sort']> = [],
) {
  const query: Query = { fields, page }
  if (Object.keys(filters).length > 0) query.filters = filters
  if (sort.length > 0) query.sort = sort

  const result = await api.objects.list(objectTypeId, query)
  return { rows: result.items, total: result.total, pageSize: result.pageSize }
}
