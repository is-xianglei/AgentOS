# 会话上下文窗口前端对接

上下文窗口显示会话主 Agent 的用量。后端通过聊天 SSE 发送最近一次模型调用的 `context_usage`。一个轮次可能有多次模型调用，例如先调用工具，再根据工具结果继续生成。手动压缩接口也可以返回一份估算，让面板在下一次模型调用前刷新。

## 接入接口

请求使用当前工作区的访问令牌，携带 `Authorization: Bearer <access_token>`。复用聊天页携带认证头的流式请求。两条流式接口的响应类型为 `text/event-stream`。从每条 `data:` 帧解析 JSON，按 `type` 分发。`: heartbeat` 是心跳注释，跳过即可。

| 场景 | 请求 | 用量数据 |
| --- | --- | --- |
| 发送消息 | `POST /api/sessions/messages` | 在聊天 SSE 中读取 `context_usage`。新会话提交 `content`，已有会话同时提交 `session_id`。 |
| 打开会话或刷新页面 | `GET /api/sessions/{session_id}/active-turn` | 从 `data` 读取最新的 `turn_id`、`status`、`executing`、`context_window` 和 `context_compacted`。没有轮次时 `data` 为 `null`。 |
| 订阅或断线重连 | `GET /api/sessions/{session_id}/turns/{turn_id}/subscription` | 用 `run_snapshot.state.context_usage` 初始化面板，再处理后续 `context_usage`。 |

以下使用 UUID 字符串作为示例会话 ID。联调时设置实际的 `SESSION_ID` 和 `TOKEN`。订阅命令里的 `TURN_ID` 取自 `active-turn` 响应的 `data.turn_id`。

```bash
BASE_URL=http://127.0.0.1:8000
SESSION_ID=019b1122-3344-7556-8abc-123456789abc

curl -fsS -N "$BASE_URL/api/sessions/messages" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Accept: text/event-stream' \
  --data "{\"session_id\":\"$SESSION_ID\",\"content\":\"继续刚才的话题\"}"

curl -fsS "$BASE_URL/api/sessions/$SESSION_ID/active-turn" \
  -H "Authorization: Bearer $TOKEN"

curl -fsS -N "$BASE_URL/api/sessions/$SESSION_ID/turns/$TURN_ID/subscription" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Accept: text/event-stream'
```

## `context_usage` 事件

以下是 `data:` 帧解析后的 JSON。示例容量来自模型服务返回的元数据。

```json
{
  "type": "context_usage",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 17,
  "context_window": {
    "model_id": "example-model",
    "capacity_tokens": 200000,
    "compact_threshold_tokens": 150000,
    "capacity_source": "endpoint_metadata",
    "input_tokens": 175600,
    "output_tokens_so_far": 120,
    "total_tokens": 175720,
    "is_estimated": false,
    "phase": "completed",
    "categories": [
      { "key": "system_prompt", "tokens": 4200, "is_estimated": true },
      { "key": "tools", "tokens": 12800, "is_estimated": true },
      { "key": "skills", "tokens": 6100, "is_estimated": true },
      { "key": "mcp", "tokens": 40000, "is_estimated": true },
      { "key": "conversation", "tokens": 108720, "is_estimated": true },
      { "key": "memory", "tokens": 3900, "is_estimated": true }
    ],
    "updated_at": "2026-12-12T03:00:00+00:00"
  }
}
```

`session_id` 是 UUID 字符串，`sequence` 是该轮次内的整数事件序号。`context_usage` 自身的轮次由所在的流确定。

| `context_window` 字段 | 类型 | 取值 |
| --- | --- | --- |
| `model_id` | 字符串 | 本次调用的模型 ID，直接用于面板的模型标签。 |
| `capacity_tokens` | 整数或 `null` | 后端解析出的容量，未知时为 `null`。 |
| `compact_threshold_tokens` | 正整数 | 主模型自动压缩的输入阈值。容量已知时取其 75% 向下取整，最小值为 1。容量未知时取 50,000，仍然隐藏容量和百分比。 |
| `capacity_source` | 字符串或 `null` | `official_api` 表示官方模型接口，`endpoint_metadata` 表示兼容端点的模型元数据。容量未知时为 `null`。 |
| `input_tokens` | 整数或 `null` | 本次请求的输入 token。Anthropic 的缓存读取和写入 token 也计入。 |
| `output_tokens_so_far` | 整数或 `null` | 当前已取得的输出 token。从 0 开始，生成期间随增量更新，结束时优先采用可靠的供应商计数。 |
| `total_tokens` | 整数或 `null` | 输入和已取得的输出之和。只有输入时等于 `input_tokens`，输入未知时为 `null`。 |
| `is_estimated` | 布尔值 | 当前总量是否按估算口径计算。收到供应商用量后可为 `false`，即使当前调用仍在生成。 |
| `phase` | 字符串 | `assembling`、`generating`、`tool_running`、`completed`。 |
| `categories` | 数组 | 分项用量。每项包含 `key`、整数 `tokens`、布尔值 `is_estimated`。分项可用时合计等于 `total_tokens`。等待输入总量时返回 `[]`。 |
| `updated_at` | ISO 8601 字符串 | 服务端生成快照的时间，带时区偏移。排序使用 `sequence`。 |

## 容量来源

主模型和压缩模型各自按本次请求的模型 ID 查询模型详情。详情接口未提供有效窗口或不支持该接口时，再从模型列表中匹配同名模型。按顺序读取 `context_length`、`context_window`、`max_model_len`、`max_context_length` 中的正整数。上游仅提供 `max_input_tokens` 时，按该输入窗口保守地预留输出空间。单次输出限制 `max_tokens` 和 `max_output_tokens` 不参与窗口计算。

运行时查询详情和列表合计最多等待 1 秒。按协议、服务地址、凭据和模型 ID 隔离缓存，相同查询并发时只发起一次。已取得的容量缓存 10 分钟，未声明容量或探测失败时缓存 30 秒，过期后在下一次调用时重新查询。模型管理探测直接查询上游，不依赖已保存的容量配置。

容量未知时仍展示已知用量，隐藏百分比和剩余量。50,000 只用于触发压缩。恢复历史窗口时保留用量和压缩标记，来自手填配置或静态规格表的旧容量按未知处理，后续真实调用会更新窗口。

## 计算和刷新时机

1. 主 Agent 对历史中的旧工具结果做微压缩，保留最近三条工具结果及 `Read`、`read_artifact` 的参考内容。将系统提示、Skill、记忆、工具定义、历史、附件和当前轮消息一起计入输入。文本以 UTF-8 字节数除以 4 估算，并计入消息格式开销。工具结果不再重复计算审计用的名称和参数。
2. 本地估算达到压缩阈值的 80% 或含内联图片时，先尝试对完整输入计数，等待上限为 1 秒。普通短文本可随生成异步校准。图片计数不可用时，输入和总量保持 `null`，等供应商上报用量后再展示。
3. 完整输入严格超过阈值且有新增历史时，尝试摘要当前轮之前的历史。当前轮原文和工具轨迹完整保留。对同一份历史，每次执行至多尝试一次。摘要必须正常结束且短于微压缩后的历史。重新计数后若实测无收益，或把能发送的请求变成超限请求，则保留原历史。阈值用于调用前的输入判断，面板总量还包含本次输出。
4. 主模型和压缩模型分别按自身容量限制输出。容量已知时，`max_tokens` 取配置上限与剩余容量的较小值。输入已占满窗口时停止发起请求。容量未知时沿用配置的输出上限。
5. `assembling` 首帧显示已组装的输入。进入 `generating` 后，文本和思考增量按至少 250 毫秒的间隔更新输出估算。模型返回工具调用时进入 `tool_running`，否则进入 `completed`。终局分别校准输入和输出，只有两项都可靠时才标为精确。输出缺失时估算还会计入工具参数。
6. 工具执行后再次调用模型，或纠错重试改变了提示词，都会重新计算输入并整帧替换面板。数值可能下降。轮次结束或挂起以 `run_end` 为准。

## 用量分类与展示

| `key` | 面板名称 | 统计内容 |
| --- | --- | --- |
| `system_prompt` | 系统提示词 | 本次注入的系统提示词。 |
| `tools` | 工具 | 随本次请求发送的其他工具定义。 |
| `skills` | Skill | 注入本次请求的 Skill 列表及说明。读取到消息里的 Skill 正文归入对话。 |
| `mcp` | MCP | 随本次请求发送的 MCP 工具名称、说明和入参定义。MCP 调用的结果进入历史时归入对话。 |
| `conversation` | 对话 | 对话历史、工具结果、已进入模型输入的附件内容、请求格式开销和本次已取得的输出。 |
| `memory` | 记忆 | 仅统计本次实际注入的记忆正文，未命中为 0。选择器读取的候选摘要不计入主模型用量。 |

分项只按本次组装的输入在本地估算，无需向供应商逐项发送请求。估算合计超过输入总量时按比例缩小。未归类的输入、取整余量和输出都计入 `conversation`。分项合计等于已知的 `total_tokens`。各分项始终标记 `is_estimated: true`，总量可以同时为精确值。

- 用 `total_tokens` 显示已用量，用 `capacity_tokens` 显示容量。两项都有值且容量大于零时，百分比为 `Math.round(total_tokens / capacity_tokens * 100)`，剩余量为 `Math.max(0, capacity_tokens - total_tokens)`。先用整数计算，再格式化为 K。上面的例子显示 `175.7K / 200.0K`、`88%`、剩余 `24.3K`。
- `total_tokens` 为 `null` 时显示「正在统计」或「暂无数据」，按当前是否仍在执行区分。`capacity_tokens` 为 `null` 时可照常显示已用量，显示「容量未知」并隐藏百分比和剩余量。用量为 `0` 时按零展示。
- `categories: []` 时保留已知的总量和容量，分项显示「暂无数据」。有总量和容量时可将占用格显示为单色。分项可用时，按 `key` 绑定名称和颜色，容量已知时，占用格按每个分项的 `tokens / capacity_tokens` 分配，格子填满后结束绘制。
- `is_estimated: true` 时在用量旁显示「约」或「估算」。分项使用各行自己的 `is_estimated`。
- 正数四舍五入为零时显示 `<1%`，未占满却舍入为 100 时显示 `>99%`，超限时显示 `>100%` 和超出量。面板同时显示输入、输出、阶段、更新时间、容量来源和压缩阈值。
- 空闲时切换模型或已知的供应商后，面板显示「下次调用后更新」，等新调用产生用量再展示。

## 断线恢复与轮次切换

1. 打开已有会话时先读取 `active-turn`。最新轮次有自己的持久化窗口，新轮次初始为空。排队中、执行中和等待交互的轮次都要订阅。发送消息的流从 `run_started` 或 `input_queued` 得到当前 `turn_id`。收到 `run_switched` 后切到新轮次。面板按会话和轮次隔离，每个轮次独立比较 `sequence`。
2. 接受当前订阅的 `run_snapshot` 时，用 `state.context_usage` 覆盖面板，其结构与事件中的 `context_window` 一致。该字段为 `null` 时清空这一轮的面板数据。外层 `sequence` 是整个快照已覆盖的序号，`state.context_usage_sequence` 是用量快照本身的原始序号，二者可能不同。
3. 后续 `context_usage` 的 `sequence` 大于当前轮次快照覆盖的序号和已处理的用量序号时，整体替换 `context_window`。连续两帧用量的序号可以有间隔。同一轮次再次收到 `run_started` 时继续使用该轮次的序号。会话切换后仅接受当前订阅的回调。
4. 遇到 `run_resumed` 时，取最近的 `run_started.sequence`，或从 `run_snapshot.state.execution_start_offset` 恢复该值。如果用量快照的原始序号严格位于 `watermark` 与这个起始序号之间，清空该次用量，等新的快照。
5. 流中断后最多尝试五次恢复，每次通过 GET 重查 `active-turn` 并按需订阅。已受理的发言和交互决定不重发 POST。请求被新操作取代后，丢弃原请求迟到的响应和事件。连续失败时显示重连入口。
6. 已结束轮次优先展示 `active-turn.context_window`（响应中的 `data.context_window`）。它和助手消息在同一事务中提交，失败或取消时保留同轮最后一次成功调用。持久值为空且未手动压缩时，可从该轮仍有效的事件快照补充。收到 `run_end.expired: true` 后从 `messages` 恢复正文，保留同轮持久值。旧轮次没有持久值且事件已过期时显示「暂无数据」。
7. `data.context_compacted: true` 表示手动压缩已使旧窗口失效，优先使用该响应的 `context_window`。即使它是 `null`，也不能用压缩前的快照补回。

## 手动压缩

主 Agent 会话的创建者可以通过 `POST /api/sessions/{session_id}/compact` 压缩历史。请求携带同一个 Bearer 令牌，请求体留空。接口返回时摘要处理已完成，请求期间将「压缩」按钮设为加载中。

```bash
curl -fsS -X POST "$BASE_URL/api/sessions/$SESSION_ID/compact" \
  -H "Authorization: Bearer $TOKEN"
```

压缩成功并取得用量估算时，响应形状如下。

```json
{
  "data": {
    "compacted": true,
    "history_tokens_before": 18000,
    "history_tokens_after": 3400,
    "context_window": {
      "model_id": "example-model",
      "capacity_tokens": 200000,
      "compact_threshold_tokens": 150000,
      "capacity_source": "endpoint_metadata",
      "input_tokens": 70500,
      "output_tokens_so_far": 0,
      "total_tokens": 70500,
      "is_estimated": true,
      "phase": "completed",
      "categories": [
        { "key": "system_prompt", "tokens": 4200, "is_estimated": true },
        { "key": "tools", "tokens": 12800, "is_estimated": true },
        { "key": "skills", "tokens": 6100, "is_estimated": true },
        { "key": "mcp", "tokens": 40000, "is_estimated": true },
        { "key": "conversation", "tokens": 3500, "is_estimated": true },
        { "key": "memory", "tokens": 3900, "is_estimated": true }
      ],
      "updated_at": "2026-12-12T03:00:00Z"
    }
  },
  "error": null,
  "request_id": "example-request-id"
}
```

`history_tokens_before` 是旧工具结果经过微压缩后的历史估算，`history_tokens_after` 是替换为摘要后的历史估算。两者的差值只描述历史节省量。没有新增历史或摘要无法进一步缩短历史时，`compacted` 为 `false`，两个估算值相同。

`context_window` 与 SSE 内的同名对象使用相同结构。后端按压缩后的历史、当前系统提示词、Skill 目录、工具和 MCP 定义重新组装主 Agent 输入，记忆采用最近一轮已冻结的召回。下一条发言和该轮重新召回的记忆会计入实际调用。预览使用 `phase: "completed"`，输出为 `0`。预览与生成共用主模型的元数据查询和缓存，压缩模型的窗口不会带入主模型预览。

- `compacted: false` 时保留原面板。压缩生效后，后端先提交新摘要并使旧用量失效，再单独估算预览。若轮次、消息或快照已经更新，丢弃过期预览。
- `compacted: true` 时用响应里的 `context_window` 整体替换面板，SSE 的 `sequence` 不变。预览超时、不可用或失效时返回 `null`，面板清空旧值并显示「压缩后待校准」。预览失败不撤销已提交的压缩。
- 下一轮收到带用量的 SSE `context_usage` 后整体覆盖估算。若新轮次的用量已先到，继续展示该轮的 SSE 数据。旧轮次因重连重放的快照也应保留在旧轮次中。

| HTTP 状态 | 处理提示 |
| --- | --- |
| `403` | 当前用户无会话写权限。 |
| `404` | 会话不存在。 |
| `409` | 可以用 `error.error_code` 区分冲突。`session_busy` 表示轮次活跃（含等待人工交互），结束后可再压缩。`session_compaction_stale` 表示处理期间历史或快照已更新，可重新发起请求。`session_archived` 对应已归档会话，`session_compaction_unsupported` 对应工作流会话。 |
| `422` | `compact_context_exhausted` 表示历史超出压缩模型容量，需调整压缩模型。 |
| `502` | 压缩模型调用失败、缺失终局、摘要为空、被截断或未正常结束，后端保留原有历史。 |

## 联调验收

- 发送一条消息，确认用量和回复通过同一个 SSE 流到达。带工具调用的轮次中，每次模型调用都整体覆盖面板，用量可以回落。
- 在生成中刷新页面，确认从 `run_snapshot` 恢复用量，后续事件继续更新。切换轮次时，即使新轮次从较小的 `sequence` 开始也能显示。
- 在容量未知、分项为空、用量为零的情况下分别检查展示。确认 Skill 和 MCP 的用量使用后端返回的分项。
- 手动压缩成功后，用 `data.context_window` 更新面板，接着发送新消息，确认 SSE 覆盖预览。估算为空时仍可用 `compacted` 和两项历史 token 数展示压缩结果。
- 打开事件流已过期的会话，确认可恢复该轮持久化的用量。压缩成功但预览为空时刷新页面，确认旧快照不会重新出现。
