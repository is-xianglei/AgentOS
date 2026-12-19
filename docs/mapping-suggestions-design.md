# 数据映射智能建议设计

## 目标

在本体映射工作区中增加“智能建议”能力。用户提交一个或多个数据集后，服务端返回：

```text
数据集 → 对象实体 → 对象属性字段映射
```

建议用于前端画布预览和用户采纳。接口只生成一次性建议，不直接修改草稿快照、不创建关系映射、不触发对象实例灌入。用户确认后继续使用现有
`PUT /api/ontologies/{ontology_id}/versions/{version_id}/workspace/mappings` 保存。

## 请求流程

```mermaid
flowchart TD
    A[请求数据集 ID] --> B[校验草稿版本]
    B --> C[读取对象实体清单]
    C --> D[读取数据集 Schema]
    D --> E[已有映射与历史知识配对]
    E --> F[名称和类型规则]
    F --> G[LLM 概念化与属性锚定]
    G --> H[服务端二次校验]
    H --> I[返回一次性建议]
    I --> J[前端用户采纳]
    J --> K[现有 workspace mappings 保存]
```

## 第一阶段范围

第一阶段实现以下能力：

- 只允许 `draft + editing` 版本生成建议。
- 请求支持 1～50 个数据集 ID。
- 从草稿快照读取对象实体和非计算属性。
- 读取数据集当前 Schema、字段类型、主键标记和少量样例值。
- 按“已有映射 → 历史知识 → 名称和类型规则 → LLM”顺序配对对象实体。
- 按“历史知识 → 名称和类型规则 → LLM”顺序匹配对象属性。
- 对每个数据集独立返回错误，单个数据集失败不影响其他数据集。
- LLM 结果经过服务端二次校验，只允许当前对象清单中的属性。
- 建议结果只包含对象映射，不包含 `link_mappings`。
- 用户采纳后仍由前端调用现有映射保存接口。

持久化的 Agent 提案队列、确认/驳回接口和后台异步任务放在第二阶段，避免把一次性工作台建议与 Agent 运行时状态混在一起。

## API

### 生成建议

```http
POST /api/ontologies/{ontology_id}/versions/{version_id}/mapping-suggestions
```

请求体使用项目现有的 snake_case Schema 约定，同时给前端兼容 camelCase 别名：

```json
{
  "dataset_ids": ["数据集 UUID"]
}
```

响应继续使用 `ApiResponse[T]`：

```json
{
  "data": {
    "llm_available": true,
    "knowledge_hits": 2,
    "suggestions": [
      {
        "dataset_id": "数据集 UUID",
        "dataset_name": "客户表",
        "object_type_id": "对象实体 UUID",
        "pairing_verdict": "match",
        "pairing_reason": "沿用草稿中已有的对象实体绑定",
        "primary_key_column": "customer_id",
        "existing_object_type_id": "对象实体 UUID",
        "field_mappings": [
          {
            "column": "customer_name",
            "property": "customer_name",
            "verdict": "match",
            "confidence": 0.95,
            "reason": "字段名与属性名一致",
            "source": "rule"
          }
        ],
        "skipped_columns": [],
        "error": null
      }
    ]
  },
  "error": null,
  "request_id": "..."
}
```

建议字段使用 snake_case。若前端现有契约必须使用 camelCase，可在该组 Schema 上设置 `populate_by_name=True` 和字段别名，不改变内部领域对象。

### 字段契约

`pairing_verdict` 和 `verdict` 取值为 `match` 或 `unsure`。`source` 取值为 `knowledge`、`rule` 或 `llm`。被规则和 LLM 判定为跳过的列进入 `skipped_columns`，并保留原因。

数据集级错误写入该数据集的 `error` 字段，建议接口本身仍返回 200。请求参数错误、版本不可编辑和本体没有对象实体属于请求级错误，使用 `AgentException`。

## 模块落点

保持现有 `API → Service → Repository → ORM` 方向，在 ontology 域增加以下文件：

```text
ontology/mapping_suggestions/
├── __init__.py
├── schemas.py       # 请求、响应、LLM 结构化输出
├── candidates.py    # 纯规则、名称归一化、类型兼容、主键选择
├── repository.py    # 历史知识库读写
├── service.py       # 建议编排、版本守卫、LLM 二次校验
├── models.py        # MappingKnowledgeEntryRecord
└── api.py           # 路由
```

路由可以由 `ontology/api.py` 引入并挂在现有 `/api/ontologies` 前缀下。服务只能通过 `DatasetService` 读取数据集，不能直接访问 dataset repository 或 `lake` 物理表。

## 版本守卫

建议服务先读取本体和版本，并要求：

```text
version.node_kind == "draft"
version.lifecycle_status == "editing"
```

发布版返回 `version_not_editable`。试跑冻结版本和归档版本分别返回明确的业务错误码。这里可以复用 `OntologyService.get_ontology`、`OntologyService.get_version` 和 `WorkspaceService._require_editable` 的语义，但生成建议不需要对版本加写锁，也不推进 revision。

## 对象清单

从 `version.snapshot` 的 `object_types` 生成候选清单：

```json
{
  "id": "对象实体 UUID",
  "name": "Customer",
  "display_name": "客户",
  "primary_key": "customer_id",
  "properties": [
    {
      "name": "customer_id",
      "display_name": "客户编号",
      "type": "string",
      "required": true
    }
  ]
}
```

过滤 `source == "computed"` 的属性。对象清单为空时返回 `validation_failed`，提示本体需要先定义对象实体和可映射属性。

## 数据集字段读取

每个数据集通过 `dataset.actions.dataset_schema` 或一个等价的 dataset 域 Service 方法读取：

- 字段名
- 显示名称
- 逻辑类型
- 是否可空
- 是否主键
- 最多 5 个样例值

数据集不存在、没有可用版本、没有 Schema 或没有字段时，只在该数据集建议项中写入 `error`。建议生成不读取整个数据集，也不把完整行数据发给模型。

主键选择顺序如下：

1. 数据集 Schema 的主键契约。
2. `is_primary_key` 标记。
3. 名为 `id` 或以 `_id` 结尾的字段。

选择结果只返回给前端，用户保存时仍由现有映射门禁校验 `__primary_key__`。

## 对象实体配对

对每个数据集按以下优先级选择对象实体：

1. 草稿 `mappings` 中已有 `curated_dataset_id` 的对象映射，直接沿用 `target_object_type_id`。
2. 查询历史知识库，对该数据集字段的历史属性映射按 `object_name` 投票，取命中最多的对象。
3. 使用纯规则比较数据集名称、原始名称、对象名称和显示名称。
4. 前三步无法确定且模型可用时，让 LLM 从对象清单中选择 `object_type_id`。

已有映射和知识库多数票的 `pairing_verdict` 为 `match`。名称规则和 LLM 的结果为 `unsure`，因为它们仍需要用户确认。

规则使用统一归一化函数处理大小写、驼峰、空格、连字符和下划线。完全相同得 1.0，显示名称完全相同得 0.95，包含关系得 0.55～0.60。最高分低于 0.5 时不自动配对。

LLM 返回的对象 ID 必须存在于当前清单中。未知 ID、空 ID 和跨对象属性会被丢弃并回退到规则结果。

## 字段映射

### 历史知识

历史命中必须同时满足：

- 字段名或显示名命中知识库锚点。
- 对象名称和属性名称仍存在于当前对象清单。
- 字段类型与属性类型兼容。

知识命中返回 `source=knowledge`、`verdict=match`，置信度使用 `min(0.99, 0.8 + 0.02 * confirm_count)`。

### 名称和类型规则

类型不兼容时分数直接为 0。兼容时按以下规则评分：

- 归一化字段名与属性名相同，1.0。
- 字段显示名与属性显示名相同，0.95。
- 字段名与属性显示名或字段显示名与属性名相同，0.85。
- 词元 Jaccard 相似度，`0.5 + 0.3 * jaccard`。

LLM 可用且规则分数达到 0.9 的结果可以直接标记为 `match`。其余结果进入 LLM 或人工确认。

### LLM 概念化

每批最多处理 16 列，最多 4 批。提示词包含：

- 当前对象实体和属性清单。
- 数据集名称。
- 字段名、显示名、类型和少量样例。
- 当前主键字段。
- 历史知识库的少量示例。
- 当前候选对象。

结构化返回包含 `pairing`、`column_concepts`、`field_mappings` 和 `primary_key_column`。LLM 只能返回清单中的列和属性。

服务端二次校验以下内容：

- 列真实存在于当前 Schema。
- 属性属于当前配对对象。
- 属性不是计算属性。
- 字段类型兼容。
- `skip` 不进入 `field_mappings`。

LLM 的 `match` 返回 `confidence=0.85`，其他有效结论返回 `confidence=0.5`。模型不可用、超时或结构化输出无效时，规则分数达到 0.5 的结果全部降级为 `verdict=unsure`、`source=rule`。低于阈值的列进入 `skipped_columns`。

## 历史知识库

人工保存草稿映射或发布快照中的映射后，在下一次生成建议前回流知识。知识库只收已保存快照里的对象字段映射，不收 LLM 临时结果。

新增 `ontology.mapping_suggestions.MappingKnowledgeEntryRecord`，表名建议为 `ontology.mapping_knowledge_entries`，关键字段如下：

```text
id
column_key
display_name
col_type
object_name
property_name
confirm_count
last_confirmed_at
created_at / updated_at
```

唯一锚点为 `(column_key, display_name, col_type, object_name, property_name)`。`column_key`、`display_name` 建索引。`__*` 保留键、Schema 中不存在的列和计算属性不回流。

回流操作必须幂等。相同锚点再次确认时递增 `confirm_count` 并刷新 `last_confirmed_at`。这张表属于 ontology 域，新增 ORM 后同步登记 `database/registry.py` 并提供显式 Alembic upgrade/downgrade。

## LLM 接入

建议服务通过 `default_harness().model_resolver()` 获取 `ModelResolver`，调用现有 `complete_structured` 端口。建议场景第一阶段复用已有 `workflow` 场景，避免只为同步建议增加配置项。后续若需要独立的模型、token 上限或超时，再新增 `mapping_suggestion` 场景，并同步：

- `core/config.py`
- `.env`
- `.env.example`
- `harness/adapters/models/factory.py`

服务端不直接实例化 Anthropic 或 OpenAI 客户端，也不把 provider wire 消息写入快照或知识库。没有可用模型时仍返回规则建议，所有未达到自动确认阈值的结果标记为 `unsure`。

## 前端采纳与保存

前端收到建议后在画布内存中完成以下操作：

1. 检查对象实体、属性和数据字段仍存在。
2. 排除计算属性、类型不兼容属性和重复连线。
3. 已有目标属性被占用时保留原映射，并把建议列入跳过原因。
4. 补充数据集节点、对象实体节点和字段到属性的边。
5. 标记画布为未保存。
6. 用户点击保存后，把完整 `mappings` 和原有 `link_mappings` 交给现有保存接口。

后端建议接口不覆盖已有映射，不写 `link_mappings`，也不调用 `OntologyRuntimeService.apply_mapping`。

## 错误与可观测性

请求级错误统一使用 `ontology_error`：

- `version_not_editable`
- `validation_failed`
- `ontology_not_found`
- `version_not_found`

数据集级错误写在建议项中，并记录数据集 ID、版本 ID 和错误类型。LLM 失败只记录模型错误类型、批次和列数量，不记录 API key、完整提示词或样例中的敏感数据。

## 测试计划

第一阶段至少覆盖：

- 字段和对象名称归一化。
- 类型兼容和不兼容硬过滤。
- 主键选择顺序。
- 已有映射优先级。
- 知识库回流幂等和未知列过滤。
- 知识命中短路模型调用。
- 无 LLM 时规则结果全部为 `unsure`。
- LLM 返回不存在属性、计算属性和类型不兼容属性时的二次过滤。
- LLM 失败时规则回退。
- 草稿、发布版、试跑冻结版和归档版的版本守卫。
- 一个未知数据集不影响同批其他数据集。
- 空 `dataset_ids` 和空对象清单。
- 建议接口不改变版本快照、revision、`link_mappings` 和运行态实例。

## 第二阶段

如果 Agent 需要主动提交建议，再独立增加 `OntologyMappingSuggestionRecord` 队列表和确认/驳回接口。队列确认时在同一事务内锁定建议、合并草稿映射并更新状态。工作台的一次性建议继续保持无状态，避免前端刷新后出现两套待确认状态。

## Agent 数据映射连线

建议让 Agent 具备这项能力。Agent 负责理解用户意图和组织候选连线，映射服务负责读取权威 Schema、校验对象属性和提交草稿变更。工具调用通过现有工具审核器、工具账本和运行会话记录留痕。

### 工具边界

新增映射专用工具，不复用业务澄清画布的 `upsert_elements`。业务澄清画布使用整数元素 ID 和探索会话状态，正式映射使用本体版本快照、数据集 UUID 和对象属性名，两者的并发版本和保存事务不同。

建议提供以下工具：

| 工具 | 类型 | 作用 |
| --- | --- | --- |
| `read_mapping_context` | 只读 | 返回草稿 revision、对象实体、属性和现有对象映射；数据集 Schema 由建议工具按请求读取 |
| `suggest_mapping_connections` | 只读 | 复用智能建议服务，返回候选字段连线和跳过原因 |
| `apply_mapping_patch` | 修改 | 按数据集、对象实体和字段绑定合并连线到草稿映射 |
| `validate_mapping_patch` | 只读 | 后续增加，用于在写入前返回类型、属性存在性、主键和冲突问题 |

`apply_mapping_patch` 的参数应使用结构化补丁：

```json
{
  "ontology_id": "本体 UUID",
  "version_id": "草稿 UUID",
  "base_revision": "12:快照哈希",
  "changes": [
    {
      "dataset_id": "数据集 UUID",
      "object_type_id": "对象 UUID",
      "bindings": [
        {"property": "customer_id", "column": "cust_id"},
        {"property": "customer_name", "column": "cust_name"}
      ],
      "primary_key_column": "cust_id"
    }
  ],
  "overwrite": false
}
```

工具不接受模型生成的完整 snapshot。服务端根据补丁重新读取当前快照并合并，保留未涉及的数据集、关系映射和其他本体元素。

### 审核与自动化等级

默认采用三档能力：

1. 只读建议。Agent 生成候选连线并展示原因，用户确认后再调用修改工具。
2. 有界自动应用。只自动写入高置信度、目标属性未占用、类型兼容且没有现有冲突的连线。
3. 完整修改。允许 Agent 在明确授权的工作区内批量合并字段映射，仍要求 `base_revision` 和服务端校验。

`apply_mapping_patch` 应登记为 `mutation` 工具。是否自动批准由工作区权限和工具审核策略决定。每次写入返回新 revision、实际变更、跳过项和冲突项，便于 Agent 继续处理。

### 写入约束

服务端在事务内锁定草稿版本，并按顺序完成：

1. 校验版本仍为 `draft + editing`。
2. 校验 `base_revision` 与当前 revision 一致。
3. 校验数据集属于当前工作区，读取最新 Schema。
4. 校验对象实体、属性存在且属性不是计算属性。
5. 校验字段类型兼容，主键字段确实存在。
6. 检查目标属性占用、重复字段绑定和同一数据集的冲突补丁。
7. 按显式 `overwrite` 决定是否替换已有绑定。
8. 只更新 `mappings`，递增 revision 并返回结果。

默认 `overwrite=false`。已有绑定发生冲突时保留原值，将该项放入 `conflicts`，让 Agent 向用户解释并等待下一次明确操作。

### 生效边界

Agent 写入的是草稿映射配置。试跑、发布和正式数据灌入继续走现有版本流程。`apply_mapping_patch` 不直接调用运行态映射应用逻辑，也不在请求中执行物理表 DDL 或实例重建。

### 幂等与恢复

补丁必须带 `base_revision`。同一个工具调用在工具账本中已有成功结果时，重放路径直接对账，不重复写入。服务端合并逻辑按属性名和数据集 ID 幂等，重复提交相同绑定不会制造重复映射。

### 推荐实施顺序

1. 先完成一次性建议服务和知识库。
2. 抽出 `MappingPatch` 值对象与纯校验函数。
3. 已接入 `read_mapping_context` 和 `suggest_mapping_connections` 只读工具。
4. 已接入带审核策略的 `apply_mapping_patch`。
5. 后续增加 `validate_mapping_patch` 和工作区级自动批准开关。
6. 最后增加批量操作上限和持久化 Agent 提案队列。
