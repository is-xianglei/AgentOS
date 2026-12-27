# 本体数据契约

## 区分绑定、声明和可用能力

1. 用草稿的 `ontology_bindings` 确认绑定。主线传绑定的 `ontology_release_id` 给
   `application_ontology_releases`，核对字段名、对象与关系的 UUID 和动作参数。
   SDK 调用 `runtime.ontology(ontologyId)` 要传本体 UUID，不能传发布版 UUID。
2. V2 运行定义用蛇形命名。在 `definition.ontologies` 按 `ontology_id` 声明所需能力。
   `objects` 每项包含 `object_type_id` 和非空 `fields`。`filter_fields` 与 `sort_fields`
   只能选可读字段。`links` 声明 `link_type_id` 和 `directions`，同时声明两端对象。
3. SDK 用驼峰命名。运行时对照 `runtime.capabilities.ontologies` 的 `fields`、`filterFields`、
   `sortFields` 和 `maxPageSize`。字段失效或授权不足时说明原因，避免静默去掉过滤条件扩大结果。

## 读取业务数据

以下 `api` 来自 `runtime.ontology(ontologyId)`。

| 调用 | 要点 |
| --- | --- |
| `api.objects.list(objectTypeId, query)` | `page` 从 1 开始。`items[].id` 是实例标识，业务属性在 `items[].fields`。`total` 是匹配总数。 |
| `api.objects.detail(objectTypeId, instanceId)` | 传实例标识，读取返回的 `id` 和 `fields`。 |
| `api.links.related(linkTypeId, { instanceId, direction })` | `outgoing` 从源端查目标，`incoming` 反向查源。分页和字段权限按返回端对象确定。 |
| `api.objects.aggregate(objectTypeId, query)` | `metrics` 至少一项。计数用 `{ operation: 'count' }`，数值聚合另指定可读字段。读取 `metrics[].value`，保留空值语义。 |

查询 `filters` 的每个值是非空数组。排序项使用 `{ field, direction: 'asc' }` 或降序 `'desc'`。
清空筛选时省略相应键，切换条件后重置到第一页。列表与统计共用筛选条件。
验证初次加载、筛选、清空、翻页、无匹配记录和失败状态。不要用当前页行数计算全量指标。
