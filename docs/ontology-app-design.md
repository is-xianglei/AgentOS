# 本体驱动业务应用设计

状态：草稿（2026-12-07）
关联：`docs/ontology-design.html`（本体与版本）、`docs/console-api-integration-audit.md`（会话与 SSE）

## 1. 目标

用户在本体发布版本上创建业务应用：输入框 `@本体名` 选定本体与版本，系统从该版本的快照
推导出一套可独立访问的业务界面，并自动创建一个只服务于该应用的客服 Agent。应用有独立 URL、
独立页面、独立权限，数据来自本体的正式实例投影。

参考项目：HugAgentOS 的 sites / hosted_apps；baby-lovable；ontology-driven-dev。
本设计与它们最大的分歧：**页面由本体快照确定性推导，不由 LLM 自由写代码**。

## 2. 非目标

- LLM 生成任意前端代码、沙箱内起 dev server 预览（baby-lovable 路线）；
- 应用商店（后续复用 `market` 域）；
- 应用内自定义脚本、插件；
- 应用级独立数据库（数据一律是本体实例，不另建业务表）；
- 钉住历史数据版本（实例只跟当前发布，历史走事实流时态回放）。

## 3. 关键约束

这些来自现有代码，不是设计偏好。

| 约束 | 依据 | 后果 |
|---|---|---|
| 运行时只认 `ontologies.current_release_id`，正式实例只有一套 | `ontology_runtime/`，本体设计 D5 | 应用钉住**结构版本**，数据永远跟当前发布 |
| 快照元素 ID 是跨版本稳定的 UUID | 本体设计 D2 | 升版后页面引用大多可解析，被删元素需在升级时显式提示 |
| 全仓没有静态托管，沙箱不允许入站端口 | `main.py` 无 `StaticFiles`；`docs/sandbox-design.md` 明确为非目标 | 独立页面必须新增托管路由，不能靠沙箱预览 |
| 鉴权只有 JWT Bearer，CORS 全开，无匿名会话 | `api/deps.py`、`main.py` | 工作区成员用 JWT 即可；外部访客需应用级分享令牌 |
| 已有 `OntologyQuery` / `OntologyRunAction` 等事务型工具 | `harness/adapters/tools/builtin/ontology.py` | 应用客服复用，不另造工具 |
| 投影未就绪时运行态接口返回 503 | 本体设计 D13 | 应用页面要有降级状态 |

## 4. 参考项目对照

| 方面 | HugAgentOS | 本设计 |
|---|---|---|
| 页面来源 | LLM 在沙箱写站点，再打包发布 | 本体快照确定性推导 `AppDefinition`，固定渲染器 |
| 托管 | 对象存储 + `/site/{slug}`，版本目录不可变 | 数据库存定义，按请求渲染，`/app/{slug}` |
| 数据面 | 独立应用库，表级 `public_*`，另有 MCP | 本体实例投影，应用级只读数据 API |
| 客服 | 无内嵌；侧边对话与项目提示词近似 | 应用绑定专属 Agent，页面内浮窗 |
| 输入框 @ | 只有 `@agent` | `@本体` + 版本，请求体传 ID |
| 公开访问 | `CSP: sandbox`，页面拿不到平台登录态 | 确定性页面同源渲染，JWT 可用；匿名走应用令牌 |

HugAgentOS 社区版的本体注册表是空壳，实际没有本体内容进提示词；本项目的本体是真实语义源，
这是应用内客服能力的立足点。

## 5. 领域与库表

新增 feature 包 `app/`（`models.py`、`schemas.py`、`repository.py`、`service.py`、
`actions.py`、`api.py`，渲染器放 `app/web/app.html`）。表都继承审计与软删除字段。

### apps 业务应用

| 列 | 说明 |
|---|---|
| workspace_id | 所属工作区，外键 CASCADE |
| name / description / icon | 展示字段 |
| slug | 工作区内唯一（部分唯一索引，条件 `is_deleted = false`），用于 `/app/{slug}` |
| ontology_id | 绑定的本体，外键 RESTRICT |
| base_version_id | 生成时依据的发布版本，外键 `ontology_versions` SET NULL |
| source_hash | 生成时快照的 `snapshot_hash`，用于判断是否过期 |
| definition | `AppDefinition` JSONB，当前生效配置 |
| agent_id | 应用客服 Agent，外键 `agents` SET NULL |
| assistant_config | 客服配置 JSONB：问候语、建议问题、可见对象类型与动作白名单 |
| status | `draft` / `ready` / `outdated` / `archived` |
| visibility | `workspace` / `public` |
| created_by_user_id | 创建者 |

### app_versions 应用版本

| 列 | 说明 |
|---|---|
| app_id | 外键 CASCADE |
| version_number | 应用内递增，唯一 |
| definition | 该版本的完整 `AppDefinition` 快照 |
| source_version_id | 依据的本体发布版本 |
| source_hash | 该版本对应的本体快照哈希 |
| diff | 相对上一应用版本的差异，升级时另存与本体新版的结构差异 |
| created_by_user_id | 操作人 |

### app_shares 匿名访问

| 列 | 说明 |
|---|---|
| app_id | 外键 CASCADE |
| token_hash | 令牌只存哈希 |
| permission | 目前只有 `read` |
| expires_at / revoked_at | 过期与吊销 |

## 6. AppDefinition

Pydantic 定义（`extra="forbid"`），存 JSONB，版本号写在 `schema_version`。

```json
{
  "schema_version": 1,
  "title": "客户 360",
  "description": "...",
  "theme": {"accent": "#0b766e", "logo": null},
  "navigation": [{"page_id": "p1", "label": "客户", "icon": "users"}],
  "pages": [
    {
      "id": "p1",
      "kind": "list",
      "object_type_id": "<uuid>",
      "title": "客户列表",
      "columns": [{"property": "name", "label": "名称"}, {"property": "level", "label": "等级"}],
      "filters": [{"property": "level", "control": "select"}],
      "default_sort": {"property": "updated_at", "direction": "desc"}
    },
    {
      "id": "p2",
      "kind": "detail",
      "object_type_id": "<uuid>",
      "title": "客户详情",
      "sections": [{"title": "基本信息", "properties": ["name", "level", "owner"]}],
      "relation_blocks": [{"link_type_id": "<uuid>", "title": "订单", "target_object_type_id": "<uuid>"}],
      "actions": [{"action_id": "<uuid>", "label": "升级等级"}]
    },
    {"id": "p3", "kind": "action", "action_id": "<uuid>", "title": "升级等级", "fields": [...]},
    {"id": "p4", "kind": "dashboard", "title": "概览", "cards": [{"function_id": "<uuid>", "label": "客户总数"}]}
  ],
  "assistant": {
    "enabled": true,
    "greeting": "我是客户 360 的助手",
    "suggested_questions": ["最近有哪些高价值客户？"],
    "scope_object_type_ids": ["<uuid>"],
    "scope_action_ids": ["<uuid>"]
  }
}
```

### 推导规则（确定性，无 LLM）

| 快照元素 | 产出 |
|---|---|
| `object_types` | 每个类型一个列表页 + 详情页；列取 `display_name` 非空属性，最多 6 列；必填与枚举属性成为筛选项 |
| `link_types` | 详情页的关联区块；列表页可加关联计数列（M3） |
| `actions` | 详情页操作按钮 + 动作表单；`requires_approval` 在页面上标注需审批 |
| `functions` | 聚合类函数成为看板指标卡 |
| `sentinels` | 告警条/通知页（M3） |
| `mappings` / `link_mappings` | 详情页的「数据来源」只读区块 |
| 版本 `semantic` | 页面标题、分组顺序、文案；缺失时回落到 `display_name` |

推导结果按快照哈希可复现：同一版本 + 同一推导器版本产出一致的 `AppDefinition`。

## 7. 页面托管

### 路由

- `GET /app/{slug}`：返回单个 HTML，配置以 JSON 内联；支持 `?t=<应用令牌>` 匿名访问。
- `GET /app/assets/{name}`：渲染器静态资源（拆文件时才有）。
- 管理接口在 `/api/apps` 下。

放在 `/api` 之外，与 HugAgentOS 的 `/site/{slug}` 对齐；`main.py` 单独注册，不挂在
`/api` 路由前缀下。

### 渲染器

`app/web/app.html` 是单文件：HTML + CSS + 原生 JS，无构建链、无 npm。服务端只做
`__APP_CONFIG__` 占位替换，不做模板引擎。渲染器负责：

- 读配置生成导航、列表、详情、表单、看板；
- 调应用级数据 API 拉实例，分页、筛选、排序；
- 右下角客服浮窗，对接 SSE；
- 未就绪/无权限/令牌失效的统一状态页。

所有来自本体的展示文本（对象名、属性名、实例值）在渲染器里按文本节点插入，不拼 HTML，
避免存储型 XSS。

### 安全

- 响应头：`Content-Security-Policy: default-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'`
- 页面本身可公开读取，但数据接口必须带凭据；公开页面不含任何实例数据。
- 匿名访问一律走应用令牌，令牌只授权 `app_shares.permission` 声明的只读范围，且只能
  访问应用声明过的对象类型与列。

## 8. 数据面

新增应用级只读接口，不直接把运行态接口暴露给页面：

- `GET /api/apps/{slug}/data/{object_type_id}`：分页、筛选、排序；返回投影后的列。
- `GET /api/apps/{slug}/data/{object_type_id}/{instance_id}`：详情与一跳关联。
- `GET /api/apps/{slug}/metrics/{function_id}`：聚合指标。

鉴权两种：工作区成员的 JWT；匿名请求的 `X-App-Token`。两者都在同一服务方法里校验
应用可见性、对象类型是否在 `definition` 范围内、列是否在页面声明里，越界返回业务错误。
底层查询复用 `OntologyRuntimeService.object_page` / 实例读取，不写第二套 SQL。

写操作 M1 不开放；M2 由应用声明允许的动作走 `OntologyRunAction`，审批规则不变。

## 9. 应用客服 Agent

创建应用时在同一个事务里创建 `AgentRecord`：

- `system_prompt`：本体业务语义（对象、关系、动作说明）+ 本应用页面范围 + 回答边界
  （不越界查其他对象类型、不编造实例）；
- 工具绑定：`OntologyQuery`、`OntologyDescribe`、`OntologyRunAction`（按配置）；
- `assistant_config.scope_object_type_ids` 同时写进工具入参校验，提示词之外再加一道边界；
- 会话复用现有 `POST /api/sessions/messages`，`agent_id` 固定为该应用客服；
- 页面浮窗用 `fetch` 流读 SSE（现有 CORS 已允许），事件类型不变。

不新建会话表、不复制 Agent 运行时。应用删除时客服 Agent 软删，绑定置空。

## 10. 输入框 @ 的契约

前端候选菜单：

- `GET /api/ontologies?status=published` 取本体；
- `GET /api/ontologies/{id}/versions?lifecycle=released` 取可选版本。

选中后请求体只传 ID，后端展开：

```json
POST /api/apps
{
  "ontology_id": 12,
  "ontology_version_id": 345,
  "name": "客户 360",
  "description": "可选",
  "instruction": "可选的自然语言调整"
}
```

`instruction` 只影响展示文案/看板排列，不改变推导出的数据范围。客户端不传快照内容，
避免前后端各存一份。

## 11. 版本与升级

- `apps.base_version_id` + `source_hash` 记录生成依据；
- 本体发布新版后，应用列表与详情显示「有新版可用」；判断方式是
  `current_release_id` 的 `snapshot_hash` 与 `source_hash` 不一致；
- 升级流程：读新快照 → 重新推导 `AppDefinition` → 与当前定义 diff →
  返回页面增删改、失效引用 → 用户确认 → 写 `app_versions` 并切换 `apps.definition`；
- 被删除的对象类型/动作不静默丢弃：对应页面标记 `degraded`，页面显示「该对象已从本体移除」；
- 应用自己的历史版本可回滚，回滚只切 `definition`，不碰本体。

## 12. 接口清单

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/apps` | 应用列表，含是否过期 |
| POST | `/api/apps` | 从 `@本体版本` 创建 |
| GET | `/api/apps/{id}` | 应用详情 |
| PUT | `/api/apps/{id}` | 改名称、描述、图标、可见性 |
| DELETE | `/api/apps/{id}` | 软删 |
| POST | `/api/apps/{id}/preview` | 按当前本体重新推导，返回 diff，不落库 |
| POST | `/api/apps/{id}/upgrade` | 应用 diff 并生成新版本 |
| GET | `/api/apps/{id}/versions` | 应用版本列表 |
| POST | `/api/apps/{id}/versions/{version_id}/rollback` | 回滚 |
| POST | `/api/apps/{id}/shares` | 生成匿名只读令牌 |
| DELETE | `/api/apps/{id}/shares/{share_id}` | 吊销 |
| GET | `/app/{slug}` | 业务页面 |
| GET | `/api/apps/{slug}/data/...` | 应用数据面 |
| GET | `/api/apps/{slug}/metrics/...` | 聚合指标 |

## 13. 实施分期

**M1 可用闭环**

- `app` 域、库表、迁移、registry 登记；
- 确定性推导器 + `AppDefinition` 校验；
- 创建/列表/详情接口；
- `/app/{slug}` 渲染器：列表、详情、导航；
- 应用级只读数据接口；
- 客服 Agent 创建与页面浮窗（只读）。

**M2 权限与写**

- 匿名分享令牌；
- 动作表单与 `OntologyRunAction`，沿用审批；
- 页面微调（列、筛选、排序、导航顺序）写回 `AppDefinition`。

**M3 治理与运营**

- 升级 diff、批量升级、版本回滚；
- 看板与聚合指标；
- 多本体组合应用；
- 应用市场接入。

## 14. 待拍板

1. 使用者范围：只给工作区成员，还是外部访客也要能打开（决定是否本期做 `app_shares`）。
2. 客服写能力：M1 只读，还是允许执行动作并走审批。
3. 页面定制度：接受统一渲染器 + 配置微调，还是要求每个应用可自定义布局/主题。
4. 应用边界：一个应用绑一个本体，还是允许组合多个本体。
5. 渲染器归属：放在 AgentOS 仓库的 `app/web/`，还是由 console 提供渲染组件、
   后端只存定义（前者独立 URL，后者复用前端工程）。

## 15. 风险

- **结构与数据的版本错位**：应用钉旧结构、数据跟新发布，页面字段可能对不上。缓解：
  过期提示、失效引用降级、升级 diff。
- **投影未就绪**：`projection_status != ready` 时数据面 503，页面显示维护状态。
- **渲染器体积与缓存**：单文件可缓存，版本号用 `snapshot_hash` 做 ETag。
- **匿名令牌外泄**：只读、可吊销、可设过期；不在页面里内联令牌，由用户带在 URL 或手动输入。
