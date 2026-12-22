# 会话上下文窗口前端对接

上下文窗口显示会话主 Agent 的用量。后端通过聊天 SSE 发送最近一次模型调用的 `context_usage`。一个轮次可能有多次模型调用，例如先调用工具，再根据工具结果继续生成。手动压缩接口也可以返回一份估算，让面板在下一次模型调用前刷新。

## 接入接口

请求使用当前工作区的访问令牌，携带 `Authorization: Bearer <access_token>`。复用聊天页携带认证头的流式请求。两条流式接口的响应类型为 `text/event-stream`。从每条 `data:` 帧解析 JSON，按 `type` 分发。`: heartbeat` 是心跳注释，跳过即可。

| 场景 | 请求 | 用量数据 |
| --- | --- | --- |
| 发送消息 | `POST /api/sessions/messages` | 在聊天 SSE 中读取 `context_usage`。新会话提交 `content`，已有会话同时提交 `session_id`。 |
| 打开会话或刷新页面 | `GET /api/sessions/{session_id}/active-turn` | 从 `data.turn_id` 取得最近一轮的 ID。`data` 为 `null` 时表示会话还没有轮次。即使 `executing` 为 `false`，也可订阅该轮次读取尚未过期的快照。 |
| 订阅或断线重连 | `GET /api/sessions/{session_id}/turns/{turn_id}/subscription` | 用 `run_snapshot.state.context_usage` 初始化面板，再处理后续 `context_usage`。 |

以下使用 UUID 字符串作为示例会话 ID。联调时设置实际的 `SESSION_ID` 和 `TOKEN`。订阅命令里的 `TURN_ID` 取自 `active-turn` 响应的 `data.turn_id`。

```bash
BASE_URL=http://127.0.0.1:8000
SESSION_ID=019b1122-3344-7556-8abc-123456789abc

curl -fsS -N "$BASE_URL/api/sessions/messages" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Accept: text/event-stream' \
  --data "{\"session_id\":$SESSION_ID,\"content\":\"继续刚才的话题\"}"

curl -fsS "$BASE_URL/api/sessions/$SESSION_ID/active-turn" \
  -H "Authorization: Bearer $TOKEN"

curl -fsS -N "$BASE_URL/api/sessions/$SESSION_ID/turns/$TURN_ID/subscription" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Accept: text/event-stream'
```

## `context_usage` 事件

以下是 `data:` 帧解析后的 JSON。示例模型的容量由端点配置提供。

```json
{
  "type": "context_usage",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 17,
  "context_window": {
    "model_id": "example-model",
    "capacity_tokens": 200000,
    "capacity_source": "endpoint_config",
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
| `capacity_source` | 字符串或 `null` | `endpoint_config` 为端点配置的 `extra_config.context_length`，优先采用。`official_docs` 为后端根据 OpenAI 官方模型文档记录的容量，`official_api` 为 Anthropic 官方模型接口的 `max_input_tokens`，`endpoint_metadata` 为兼容端点提供的模型元数据。容量未知时为 `null`。 |
| `input_tokens` | 整数或 `null` | 本次请求的输入 token。Anthropic 的缓存读取和写入 token 也计入。 |
| `output_tokens_so_far` | 整数或 `null` | 当前已取得的输出 token。生成中可以为 `null`，结束后使用供应商返回的用量。 |
| `total_tokens` | 整数或 `null` | 输入和已取得的输出之和。只有输入时等于 `input_tokens`，输入未知时为 `null`。 |
| `is_estimated` | 布尔值 | 当前总量是否按估算口径计算。收到供应商用量后可为 `false`，即使当前调用仍在生成。 |
| `phase` | 字符串 | `assembling`、`generating`、`tool_running`、`completed`。 |
| `categories` | 数组 | 分项用量。每项包含 `key`、整数 `tokens`、布尔值 `is_estimated`。分项可用时合计等于 `total_tokens`。等待输入总量时返回 `[]`。 |
| `updated_at` | ISO 8601 字符串 | 服务端生成快照的时间，带时区偏移。排序使用 `sequence`。 |

`assembling` 表示调用开始准备上下文，`generating` 表示模型正在生成。模型返回工具调用时，该次快照进入 `tool_running`。模型完成且没有工具调用时为 `completed`。工具结果可能触发下一次模型调用，届时接收新的 `assembling` 快照。用 `run_end` 判断轮次的结束或挂起。

## 用量分类与展示

| `key` | 面板名称 | 统计内容 |
| --- | --- | --- |
| `system_prompt` | 系统提示词 | 本次注入的系统提示词。 |
| `tools` | 工具 | 随本次请求发送的其他工具定义。 |
| `skills` | Skill | 注入本次请求的 Skill 列表及说明。读取到消息里的 Skill 正文归入对话。 |
| `mcp` | MCP | 随本次请求发送的 MCP 工具名称、说明和入参定义。MCP 调用的结果进入历史时归入对话。 |
| `conversation` | 对话 | 对话历史、工具结果、已进入模型输入的附件内容、请求格式开销和本次已取得的输出。 |
| `memory` | 记忆 | 注入本次请求的记忆目录与召回内容。 |

SSE 优先使用供应商计数接口对请求片段的估算。计数接口未返回可用分项，或分项合计超过本次输入总量时，后端按实际组装的输入在本地估算。估算超过已取得的输入总量时按比例缩小。未归类的输入、取整余量和已取得的输出都计入 `conversation`。SSE 和手动压缩响应的各分项 `is_estimated` 均为 `true`，供应商报告的总量可同时为 `is_estimated: false`。

- 用 `total_tokens` 显示已用量，用 `capacity_tokens` 显示容量。两项都有值且容量大于零时，百分比为 `Math.round(total_tokens / capacity_tokens * 100)`，剩余量为 `Math.max(0, capacity_tokens - total_tokens)`。先用整数计算，再格式化为 K。上面的例子显示 `175.7K / 200.0K`、`88%`、剩余 `24.3K`。
- `total_tokens` 为 `null` 时显示「正在统计」或「暂无数据」，按当前是否仍在执行区分。`capacity_tokens` 为 `null` 时可照常显示已用量，百分比和剩余量显示「暂无数据」。数值 `0` 按零展示。
- `categories: []` 时保留已知的总量和容量，分项显示「暂无数据」。有总量和容量时可将占用格显示为单色。分项可用时，按 `key` 绑定名称和颜色，容量已知时，占用格按每个分项的 `tokens / capacity_tokens` 分配，格子填满后结束绘制。
- `is_estimated: true` 时在用量旁显示「约」或「估算」。分项使用各行自己的 `is_estimated`。

## 断线恢复与轮次切换

1. 打开已有会话时查询 `active-turn`，用 `data.turn_id` 建立订阅。发送消息的流从 `run_started` 或 `input_queued` 得到当前 `turn_id`。收到 `run_switched` 就切到帧内新的 `turn_id`。面板状态按 `session_id` 和 `turn_id` 隔离，每个轮次独立比较 `sequence`。
2. 接受当前订阅的 `run_snapshot` 时，用 `state.context_usage` 覆盖面板，其结构与事件中的 `context_window` 一致。该字段为 `null` 时清空这一轮的面板数据。外层 `sequence` 是整个快照已覆盖的序号，`state.context_usage_sequence` 是用量快照本身的原始序号，二者可能不同。
3. 后续 `context_usage` 的 `sequence` 大于当前轮次快照覆盖的序号和已处理的用量序号时，整体替换 `context_window`。连续两帧用量的序号可以有间隔。同一轮次再次收到 `run_started` 时继续使用该轮次的序号。会话切换后仅接受当前订阅的回调。
4. 遇到 `run_resumed` 时，取最近的 `run_started.sequence`，或从 `run_snapshot.state.execution_start_offset` 恢复该值。如果用量快照的原始序号严格位于 `watermark` 与这个起始序号之间，清空该次用量，等新的快照。
5. 断线后重新查询 `active-turn` 并订阅最新轮次，服务端从快照尾部推送后续事件。订阅已结束的轮次时，服务端可返回快照和 `run_end` 后关闭连接。若直接收到 `run_end` 且 `expired: true`，事件流已过期，消息区可用 `GET /api/sessions/{session_id}/messages` 恢复，面板显示「暂无数据」并等下一轮用量。收到正常的 `run_end` 后保留最后有效的用量。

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
      "capacity_source": "endpoint_config",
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

`history_tokens_before` 和 `history_tokens_after` 是历史上下文的估算值，可用于显示本次节省量。没有新增历史或摘要无法进一步缩短历史时，`compacted` 为 `false`，两个估算值相同。

`context_window` 与 SSE 内的同名对象使用相同结构。后端按压缩后的历史、当前系统提示词、Skill 目录、工具和 MCP 定义重新组装主 Agent 输入，记忆采用最近一轮已冻结的召回。下一条发言和该轮重新召回的记忆会计入实际调用。预览使用 `phase: "completed"`，输出为 `0`。容量优先用端点配置，也可使用已知的官方规格或近期计数获得的容量。

- 当前会话收到非 `null` 的估算时，直接替换面板用量和格子。它是 HTTP 响应中的快照，轮次的 SSE `sequence` 仍按原规则记录。
- `context_window` 为 `null` 时保留面板。没有写入新快照、组装估算超时，或内联图片的计数接口不可用时都可能返回 `null`。用 `compacted` 判断压缩是否生效。
- 下一轮收到带用量的 SSE `context_usage` 后整体覆盖估算。若新轮次的用量已先到，继续展示该轮的 SSE 数据。旧轮次因重连重放的快照也应保留在旧轮次中。

| HTTP 状态 | 处理提示 |
| --- | --- |
| `403` | 当前用户无会话写权限。 |
| `404` | 会话不存在。 |
| `409` | 可以用 `error.error_code` 区分冲突。`session_busy` 表示轮次活跃（含等待人工交互），结束后可再压缩。`session_compaction_stale` 表示处理期间历史或快照已更新，可重新发起请求。`session_archived` 对应已归档会话，`session_compaction_unsupported` 对应工作流会话。 |
| `502` | 压缩模型返回空摘要，后端保留原有历史上下文。 |

## 联调验收

- 发送一条消息，确认用量和回复通过同一个 SSE 流到达。带工具调用的轮次中，每次模型调用都整体覆盖面板，用量可以回落。
- 在生成中刷新页面，确认从 `run_snapshot` 恢复用量，后续事件继续更新。切换轮次时，即使新轮次从较小的 `sequence` 开始也能显示。
- 在容量未知、分项为空、用量为零的情况下分别检查展示。确认 Skill 和 MCP 的用量使用后端返回的分项。
- 手动压缩成功后，用 `data.context_window` 更新面板，接着发送新消息，确认 SSE 覆盖预览。估算为空时仍可用 `compacted` 和两项历史 token 数展示压缩结果。
- 打开事件流已过期的历史会话，确认聊天记录可加载，用量不会沿用其他会话的数据。
