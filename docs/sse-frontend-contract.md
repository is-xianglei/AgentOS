# SSE 前端对接契约

本文是后端当前 SSE 线路格式和前端状态处理规则的对接契约。覆盖会话轮次、队友通知与激活、应用构建日志三类 SSE 接口。普通 JSON API 的请求和响应仍以各自的 Pydantic Schema 与 OpenAPI 为准。

本文中的事件字段以当前后端序列化结果为准。字段的新增、删除或语义变化都属于对接契约变化，应同步更新本文和对应前端实现。页面可以自行决定视觉样式，但事件处理应遵循本文给出的状态和恢复语义。

## 传输格式

所有 SSE 响应由 `core/sse.py` 输出，响应媒体类型为 `text/event-stream; charset=utf-8`，并带有 `Cache-Control: no-cache` 与 `X-Accel-Buffering: no`。

普通事件帧的 `data` 是一个 JSON 对象，事件名放在 JSON 的 `type` 字段。后端不写 SSE 的 `event:` 字段，客户端应解析 `data` 后按 `type` 分发。

```text
data: {"type":"text_delta","session_id":"019b1122-3344-7556-8abc-123456789abc","sequence":5,"block":{"index":0},"text":"你好"}

```

静默超过 15 秒时，后端发送 SSE 注释帧保活。注释帧不包含 `data`，客户端忽略即可。

```text
: heartbeat

```

只有应用构建日志的已存储日志帧会带 SSE `id:`。轮次事件使用 JSON 中的 `sequence`，团队通知使用 JSON 中的 `cursor`。这三种标识属于不同的流，不能相互比较。

后端每个普通事件只写一行 `data:`，但网络读取块可能在任意字节位置截断或合并帧。使用 `fetch` 读取响应时，客户端应按 SSE 规则缓存不完整内容，以空行作为事件边界，再解析 `data` 行。不能把一次网络读取当作一帧。

当前接口使用 Bearer 访问令牌，且发送消息和提交交互决定的接口是 `POST`。浏览器原生 `EventSource` 不能发起 `POST`，也不能设置任意 `Authorization` 请求头。前端应使用支持认证头的流式 `fetch` 与 SSE 解析器。

流建立前发生的鉴权、参数或业务错误仍是普通 HTTP 错误响应，格式为 `{data, error, request_id}`。流建立后读取事件流发生异常时，SSE 层会发送 `stream_error` 并结束连接。运行自身产生的 `error` 是另一种业务事件，不等同于传输错误。

`stream_error` 不带 `sequence`，格式如下。收到后停止解析当前连接，并按对应接口的续订方式恢复。

```json
{
  "type": "stream_error",
  "message": "事件流读取失败，请通过订阅接口重新连接"
}
```

## 接口与恢复方式

所有路径均包含 `/api` 前缀。轮次流、团队流和构建日志流的续订游标语义不同，应使用对应列出的机制。

| 用途 | 接口 | 初始内容与结束条件 | 续订方式 |
| --- | --- | --- | --- |
| 发送消息并跟随运行 | `POST /api/sessions/messages` | 新运行从 `run_started` 开始跟随。发言排入已有运行时先发 `input_queued`，随后跟随当前运行或之后认领该发言的运行。 | 消息流本身不提供 `Last-Event-ID`。断线恢复排队发言时，按下文查询排队项和消息记录。 |
| 查询当前轮次 | `GET /api/sessions/{session_id}/active-turn` | 普通 JSON API，`data` 可能为 `null`。非空时读取 `turn_id`、`status`、`executing`、`context_window` 和 `context_compacted`。 | 打开会话或断线后确定订阅的轮次，恢复已持久化的用量。 |
| 订阅或恢复轮次 | `GET /api/sessions/{session_id}/turns/{turn_id}/subscription` | 通常先发 `run_snapshot`，之后发送快照序号之后的事件。运行结束后以 `run_end` 收尾并关闭。 | 再次请求时服务端重新发送当前快照。若事件头部被裁剪，流中会再发一份快照。 |
| 提交人工交互决定并跟随恢复 | `POST /api/interactions/sessions/{session_id}/requests/{request_id}/resolve` | 决定提交成功后返回 SSE，跟随决定之后的执行。请求体按 `interaction_request.interaction.kind` 选择对应 Schema。 | 断线后通过 active-turn 和轮次订阅接口恢复。重复提交同一决定具有幂等语义。 |
| 订阅队友激活 | `GET /api/teams/activations/{activation_id}/subscription?session_id={session_id}` | 与轮次订阅相同，先发 `run_snapshot` 再推事件。此流中 `turn_id` 的值是 `activation_id`。 | 再次请求时由快照恢复。 |
| 订阅会话团队通知 | `GET /api/teams/stream?session_id={session_id}&after={cursor}` | 发送 `team_activation` 或 `team_lead_turn` 通知。流持续打开，不推送正文，也不会因单次激活结束而关闭。 | 保存事件 JSON 中的 `cursor`，重连时作为 `after` 查询参数传回。未提供时从当前保留的最早通知开始。通知流没有快照或裁剪提示，详见团队通知事件。 |
| 订阅应用构建日志 | `GET /api/applications/{application_id}/builds/{build_id}/logs` | 重放可用的构建日志并继续等待。收到 `build_finished` 后关闭。 | 保存 SSE `id:`，重连时由客户端发送 `Last-Event-ID`。缺省起点为 `0-0`。 |

发送消息的请求字段由 `session/schemas.py` 中的 `SessionSendMessageRequest` 定义。最小示例如下。

```json
{
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "content": "继续刚才的话题",
  "client_input_id": "019b1122-3345-7667-babc-123456789abc"
}
```

### 执行对象与会话设置

普通聊天、应用开发、正式应用运行和本体在线配置使用相同的请求字段。
在输入框中通过 `@` 选择执行对象，使用 `type` 和资源 `id` 标识。类型为 `agent`、`team` 或 `workflow`，
ID 为相应资源的 UUID，Team 使用团队定义 ID。显示名称只在界面展示，服务端不会从正文解析选择。

以下 `POST /api/sessions/messages` 请求只把首条消息交给指定团队。下一条未指定对象的消息
由系统默认 Agent 处理。使用已预建的空会话时，需带上 `session_id`，已有的默认设置保持不变。

```json
{
  "content": "帮我开发订单页面",
  "execution_target": {
    "type": "team",
    "id": "019b1122-3344-7556-8abc-123456789abc"
  }
}
```

| 操作 | 请求与效果 |
| --- | --- |
| 通过 `@` 指定本条执行对象 | 发送 `execution_target`，仅本条使用所选对象。新会话和预建空会话的首条发言也遵循这一规则。 |
| 未指定本条执行对象 | 使用会话默认对象。未设置时使用系统默认 Agent。 |
| 新建会话时点击“设为会话默认” | 在不带 `session_id` 的发言中传 `default_execution_target`。若同时传入 `execution_target`，本次优先按它执行，保留指定的默认值。 |
| 已有会话点击“设为会话默认” | 使用 `PATCH /api/sessions/{session_id}` 修改 `default_execution_target`，包括预建的空会话。省略字段保留原设置。 |
| 点击默认对象标签上的 `×` | 将 `default_execution_target` 设为 `null`，恢复系统默认 Agent。 |

以下 PATCH 请求体将同一会话从开发团队切回系统默认 Agent。

```json
{
  "default_execution_target": null
}
```

读取 `GET /api/sessions/{session_id}` 时，`data.agent_id`、`data.team_definition_id` 和
`data.workflow_id` 至多一个非空，全部为空表示系统默认 Agent。客户端根据这三个字段
回显会话默认对象，不能从最近一次发言的 `execution_target` 推断默认值。
历史通过 `GET /api/sessions/{session_id}/turns` 获取，按 `turn_id` 关联
`data[].execution_target`，其中 `null` 表示当时使用了系统默认 Agent。切换默认对象不会重写历史。

活跃轮次、等待审批、排队输入、正在工作的团队成员或相关后台命令会阻止切换，接口返回 `409`。
发言时资源不存在、不可用或无权访问会返回错误。服务端在实际执行和审批恢复时复核权限。
客户端遇到明确拒绝时保留草稿、附件和选择，提示用户处理错误。
旧字段 `agent_id`、`team_definition_id`、`workflow_id` 仍可三选一创建会话，
已有会话只能沿用原默认对象。请勿将旧字段与新选择字段混用。

### 发言重试与排队

`client_input_id` 是可选的字符串幂等键。建议发送前生成并持久化唯一值，例如 UUID。
同一用户以原请求重试时，服务端返回原发言的跟随流。复用同一 ID 时更改正文、附件、页面快照、
显式执行对象或手动默认选择会返回 `409`。原请求未指定对象时，即使默认值已修改，重试仍跟随原任务。
若未提交 `client_input_id` 且断线前未收到 `input_id`，仅凭 active-turn 无法确认具体发言。

排队按提交时的执行对象处理。相同对象的普通发言可在下一次模型调用前合并。
显式 `@`（即使与当前默认相同）、Team 和 Workflow 任务各自使用独立轮次，后面的普通发言不会越过它们合并。
`input_queued.turn_id` 表示当前跟随的轮次，最终归属以认领记录为准。
若遇到 `awaiting_interaction`，提交决定后需继续核对队列中的独立任务。
交互决定请求体和运行时校验由 `interaction/schemas.py` 定义。

消息流断开后，先请求 `GET /api/sessions/{session_id}/pending-inputs`，在 `data` 数组中按 `client_input_id` 找仍排队的发言并读取其 `turn_id`。若发言已被认领，则请求 `GET /api/sessions/{session_id}/messages`，在用户消息的 `input_ids` 或 `client_input_ids` 中定位对应项，再用该消息的 `turn_id` 订阅轮次。若请求时没有提供 `client_input_id`，或发言事件已收到，则用后端 `input_id` 对账。`GET /api/sessions/{session_id}/active-turn` 只提供当前最新轮次，适合恢复通用页面订阅，不能单独确定某条排队发言归属的轮次。

## 轮次事件的公共字段

轮次事件由主 Agent、Workflow 编排者、子运行和队友激活共同使用。持久化轮次事件与 `run_snapshot` 使用单调递增的整数 `sequence`。跟随层直接构造的 `input_queued` 和 `run_switched` 不带 `sequence`。`sequence` 是本次运行事件流的 offset，也是快照覆盖位置，不是 SSE `id:`。

UUID 在线路上均为字符串。可选字段的省略规则依具体事件而定，空字符串、空对象、`false` 和空数组都可能作为实际值出现。`run_snapshot.state` 始终输出固定字段，未知或未设置的值使用 `null` 或空数组。

主线事件的载荷直接放在事件对象上。主线包括主 Agent、Workflow 编排者和单次队友激活的产出者。

子代理和 Workflow 成员事件使用统一外层格式。原事件名放在 `sub_type`，事件载荷仍平铺在同一对象中。

```json
{
  "type": "subagent_event",
  "sub_type": "text_delta",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 9,
  "parent_id": "toolu_01A",
  "sub_run_id": "run-019b1122-3345-7667-babc-123456789abc",
  "agent_id": null,
  "agent_name": "Explore",
  "block": {"index": 0},
  "text": "共 12 处"
}
```

子运行外层字段如下。

| 字段 | 含义 |
| --- | --- |
| `parent_id` | 父级关联键。Agent 子代理对应父工具调用的 `tool.id`，Workflow 成员对应 `member:{agent_id}`。 |
| `sub_run_id` | 子运行记录 ID 的 `run-{UUID}` 形式。 |
| `agent_id` | 自建 Agent 的 UUID。内置子代理为显式 `null`。 |
| `agent_name` | 子代理或成员显示名。 |
| `task` | 仅子运行的 `sub_type: "turn_start"` 携带。Workflow 为用户原文前 512 字，不附加业务材料、历史或上一步报告。普通 Agent 工具仍传原任务。 |

子运行的 `sub_type` 当前为 `turn_start`、`turn_end`、`block_start`、`block_stop`、`thinking_delta`、`text_delta`、`tool_use`、`tool_result` 或 `error`。子运行不发送 `interaction_request`、`workflow_progress` 或 `context_usage`。

## 轮次边界与恢复事件

### `run_started`

一次执行尝试的开始。它是本次运行事件流写入的第一条边界事件。前端收到后将轮次设为 `running`，清除 `cancelled`、旧的 `run_end`、待处理交互和应用页面命令，将尝试次数加一，并把事件的 `sequence` 记为 `execution_start_offset`。尝试次数不在此事件中发送，当前值可从快照的 `state.attempt` 读取。

```json
{
  "type": "run_started",
  "turn_id": "019b1122-3344-7556-8abc-123456789abc",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 1
}
```

### `run_resumed`

运行重试或恢复时，紧跟 `run_started` 写入。前端应清理上次尝试中没有落库、将由本次尝试重新生成的部分。

```json
{
  "type": "run_resumed",
  "turn_id": "019b1122-3344-7556-8abc-123456789abc",
  "attempt": 2,
  "watermark": 12,
  "sub_run_watermarks": {"run-019b1122-3345-7667-babc-123456789abc": 18},
  "sequence": 20
}
```

`sub_run_watermarks` 在没有子运行水位时省略。主线按 `watermark` 处理，子运行优先使用自己在 `sub_run_watermarks` 中的水位，未提供时回落到 `watermark`。对最近一次 `run_started.sequence` 之后、对应水位之前的块事件和工具结果进行回滚。判断区间时，移除满足 `watermark < sequence < run_started.sequence` 的块；工具块的结果按 `result_sequence` 单独判断。对同一序号区间内的上下文用量也清空。已有子运行项保留并设为非运行状态，错误、Workflow 进度、已认领输入、任务和其他会话控制状态也保留。

### `run_end`

本次执行的终止或挂起边界。该帧写出后轮次订阅关闭。

```json
{
  "type": "run_end",
  "turn_id": "019b1122-3344-7556-8abc-123456789abc",
  "status": "completed",
  "sequence": 42
}
```

`status` 取 `completed`、`awaiting_interaction`、`failed`、`interrupted` 或 `needs_attention`。`cancelled` 与 `expired` 仅在为 `true` 时出现。`expired: true` 表示事件流已不存在或已过期，服务端可能只返回带 `expired` 的 `run_end`，此时没有可恢复的事件快照。可调用 `GET /api/sessions/{session_id}/messages` 恢复历史内容，用 `active-turn` 恢复最新轮次的持久化窗口。

`awaiting_interaction` 表示轮次暂停等待人工响应。其他状态表示本次执行已结束。子运行收到 `run_end` 时会统一收口，但已展示的块、工具结果和错误仍保留。

整体执行终态以顶层 `status` 和 `run_end` 为准。`run_end` 不会修改 `main.in_turn`，所以异常结束时该字段可能仍为 `true`；它只表示主线模型调用是否收到 `turn_end`。

`model_attempt_discarded` 是事件存储内部使用的撤回标记，不会以该 `type` 发给 SSE 客户端。轮次订阅端会在该位置发出更新后的 `run_snapshot`，前端按快照替换状态即可。

### `run_snapshot`

轮次订阅的状态快照。初次订阅通常先收到它。事件流被裁剪或模型尝试撤回未落库输出时，服务端会发送更新后的快照。快照取代本地对应轮次的完整渲染状态，随后只应用 `sequence` 大于快照序号的事件。已结束轮次的快照会在 `state.run_end` 中包含终态，服务端之后可能再次发送同一条 `run_end` 并关闭连接。该重复帧可按旧序号忽略，快照中的 `state.status` 和 `state.run_end` 已足以恢复终态。

```json
{
  "type": "run_snapshot",
  "turn_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 8,
  "state": {
    "turn_id": "019b1122-3344-7556-8abc-123456789abc",
    "session_id": "019b1122-3344-7556-8abc-123456789abc",
    "status": "running",
    "cancelled": false,
    "attempt": 1,
    "execution_start_offset": 1,
    "run_end": null,
    "last_offset": 8,
    "truncated": false,
    "session": {"session_id": "019b1122-3344-7556-8abc-123456789abc", "title": "会话标题", "status": "running"},
    "application_development_ready": null,
    "application_ui_command": null,
    "tasks": [],
    "interaction": null,
    "workflow": [],
    "collaboration": null,
    "errors": [],
    "main": {
      "segment": 1,
      "in_turn": true,
      "usage": null,
      "stop_reason": null,
      "blocks": []
    },
    "sub_runs": [],
    "inputs": [],
    "context_usage": null,
    "context_usage_sequence": null
  }
}
```

`state` 的字段固定输出。

| 字段 | 形状与处理 |
| --- | --- |
| `turn_id`, `session_id` | UUID 字符串或 `null`。外层 `turn_id` 是该帧所属轮次。 |
| `status` | `null`、`running`、`awaiting_interaction`、`completed`、`failed`、`interrupted` 或 `needs_attention`。 |
| `cancelled` | 布尔值，表示最近一次执行是否被用户取消。 |
| `attempt` | 已开始的执行尝试数。 |
| `execution_start_offset` | 最近一条 `run_started` 的 `sequence`。 |
| `run_end` | 最近的 `run_end` 对象，执行未结束时为 `null`。 |
| `last_offset` | 此状态已折叠的最大事件序号。等于外层快照 `sequence`。 |
| `truncated` | 布尔值。为 `true` 时表示事件流头部有内容不可恢复，应通过消息历史接口补齐较早内容。 |
| `session` | 最近的 `session_ready.data`，或 `null`。 |
| `application_development_ready` | 最近的应用开发会话入口数据，或 `null`。 |
| `application_ui_command` | 等待页面回执的应用命令数据，或 `null`。 |
| `tasks` | 最新任务数组，或尚无任务快照时的 `null`。 |
| `interaction` | 待处理交互对象，或 `null`。只有 `awaiting_interaction` 的 `run_end` 会保留它。 |
| `workflow` | 当前 Workflow 进度节点数组。 |
| `collaboration` | 本轮最近一次团队协作进度，未收到时为 `null`。 |
| `errors` | 主线错误数组，每项为 `{error, sequence}`。 |
| `main` | 主线块状态，见下方。 |
| `sub_runs` | 子运行状态数组，按首次出现顺序排列。 |
| `inputs` | 此轮已认领入史的排队发言数组，见下方。 |
| `context_usage` | 最近一次主 Agent 模型调用的上下文窗口完整快照，或 `null`。 |
| `context_usage_sequence` | 上述上下文用量快照自身的序号，未收到时为 `null`。 |

`main` 包含 `segment`、`in_turn`、`usage`、`stop_reason` 和 `blocks`。主线块按 `(segment, index)` 定位，块对象固定包含以下字段。

```json
{
  "segment": 1,
  "index": 0,
  "kind": "text",
  "text": "你好",
  "closed": true,
  "tool": null,
  "result": null,
  "sequence": 4,
  "result_sequence": null
}
```

`kind` 取 `text`、`thinking` 或 `tool_use`。`tool` 在工具块上保存 `{id, name, input?}`。`result` 保存对应 `tool_result` 的工具对象。`sequence` 是建块序号，旧快照可能为 `null`。`result_sequence` 是结果事件序号，没有结果时为 `null`。

每项 `sub_runs` 包含 `sub_run_id`、`parent_id`、`agent_id`、`agent_name`、`task`、`in_turn`、`usage`、`stop_reason`、`errors` 和 `blocks`。`agent_id`、`task`、`usage`、`stop_reason` 可以为 `null`。首次收到某个子运行事件时，前端先按 `in_turn: true` 建立状态，即使该帧不是 `turn_start`，例如事件头部已被裁剪；若首帧本身是 `error`，处理该帧后应立即设为 `false`。子运行块字段与主线块相同，但不含 `segment`，用 `(sub_run_id, index)` 定位。子运行错误项与主线相同，为 `{error, sequence}`。

每项 `inputs` 的形状如下。`input_ids` 和 `client_input_ids` 位于事件的 `data` 中，快照展开后分别成为 `input_ids` 和 `client_input_ids` 数组。`client_input_ids` 与 `input_ids` 按位置对应，未提供客户端 ID 的位置为 `null`。

```json
{
  "message_id": "019b1122-3346-7777-8abc-123456789abc",
  "input_ids": ["019b1122-3347-7777-8abc-123456789abc"],
  "client_input_ids": ["019b1122-3345-7667-babc-123456789abc"],
  "sequence": 6
}
```

`truncated: true` 时可以恢复当前快照携带的块和状态，但快照不会重建已裁掉的旧对话正文。旧正文应从消息历史接口读取。

### 输入队列跳转帧

持久化轮次事件与 `run_snapshot` 使用 `sequence`。`input_queued` 和 `run_switched` 是跟随接口直接构造的无 `sequence` 帧。两者始终包含 `client_input_id` 字段，未提供客户端 ID 时值为 `null`。

```json
{
  "type": "input_queued",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "turn_id": "019b1122-3348-7777-8abc-123456789abc",
  "input_id": "019b1122-3345-7667-babc-123456789abc",
  "client_input_id": "019b1122-3345-7667-babc-123456789abc"
}
```

```json
{
  "type": "run_switched",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "turn_id": "019b1122-3349-7777-8abc-123456789abc",
  "input_id": "019b1122-3345-7667-babc-123456789abc",
  "client_input_id": "019b1122-3345-7667-babc-123456789abc",
  "previous_turn_id": "019b1122-3348-7777-8abc-123456789abc"
}
```

`input_queued` 将发言标记为等待认领。`input_claimed` 才表示发言已经入史。`input_id` 是后端发言的标识，`client_input_id` 是可选的客户端关联键。当前轮次以终态结束且该发言由后继轮次认领时，会发 `run_switched`，之后事件属于新 `turn_id`。若轮次以 `awaiting_interaction` 结束，跟随不会切换到后继轮次。

## 产出者事件

以下事件均带 `type`、`session_id` 和运行流中的 `sequence`。`subagent_event` 使用相同载荷字段，但事件名放在 `sub_type`。

| 事件 | 载荷字段 | 含义与页面处理 |
| --- | --- | --- |
| `turn_start` | 子运行帧额外带 `task` | 开始一个主线或子运行生成段。主线 `segment` 加一，设为进行中并清空最近的 `usage`、`stop_reason`。保留已有块。 |
| `turn_end` | `usage?`, `stop_reason?` | 结束当前产出者的生成段并更新用量和停止原因。`usage` 或 `stop_reason` 为 `None` 时省略。它不代替外层 `run_end`。 |
| `block_start` | `block: {index, block_type}` | 建立内容块。`block_type` 为 `thinking`、`text` 或 `tool_use`。 |
| `block_stop` | `block: {index}` | 将对应块标记为已关闭。 |
| `text_delta` | `block: {index}`, `text` | 将文本追加到同一产出者和块索引对应的文本块。 |
| `thinking_delta` | `block: {index}`, `text` | 将增量追加到对应的思考块。 |
| `tool_use` | `block: {index}`, `tool` | 工具调用已生成。创建或更新工具卡。该事件后会紧接 `block_stop`，工具执行结果稍后通过 `tool_result` 到达。 |
| `tool_result` | `tool` | 更新相同产出者 lane 内、工具 `id` 匹配的工具卡结果。 |
| `interaction_request` | `interaction` | 设置待处理人工交互，按 `interaction.kind` 展示对应表单。该事件仅出现在主线。 |
| `error` | `error` | 记录运行错误。主线错误追加到 `state.errors`。子运行错误追加到对应子运行并关闭该子运行。 |
| `workflow_progress` | `progress` | 更新 Workflow 编排阶段或成员节点。该事件仅出现在主线。 |
| `context_usage` | `context_window` | 整体替换当前主 Agent 最近一次模型调用的上下文用量。该事件仅出现在主线。 |

块与工具对象的线路结构如下。

```json
{
  "type": "tool_use",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 10,
  "block": {"index": 1},
  "tool": {
    "id": "toolu_01A",
    "name": "Read",
    "input": {"file_path": "README.md"},
    "source": "mcp:example-server"
  }
}
```

`tool` 的 `id` 和 `name` 必有。`input`、`source`、`output` 和 `is_error` 只在值为 `None` 时省略，因此空对象、空字符串和 `false` 仍会输出。`source` 常见于作用域工具。`tool_result` 的 `tool` 对象包含 `id`、`name`、`output?`、`is_error?` 和 `source?`。

```json
{
  "type": "tool_result",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 15,
  "tool": {
    "id": "toolu_01A",
    "name": "Read",
    "output": "文件内容",
    "is_error": false
  }
}
```

工具结果按同一 lane 中的 `tool.id` 回挂。主线、不同子运行和兄弟子运行之间不能交叉匹配。若流头部被裁剪，结果可能没有对应的可见 `tool_use`，前端仍应把结果保留为独立的已结束工具块。

`turn_end.usage` 的完整形状如下，缺省计数为 `0`。

```json
{
  "input_tokens": 100,
  "output_tokens": 20,
  "cache_creation_input_tokens": 0,
  "cache_read_input_tokens": 0
}
```

`turn_end.stop_reason` 是字符串或省略，只有值为 `None` 时省略。客户端应按不透明字符串保留，不应将其当作一个固定枚举。

### 错误事件

```json
{
  "type": "error",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 18,
  "error": {
    "code": "TURN_FAILED",
    "message": "本轮处理失败，请稍后重试",
    "retriable": true,
    "fatal": true
  }
}
```

`error` 包含稳定错误码、可展示消息、是否可重试和是否终止该产出者事件流。不要期待堆栈或底层异常详情。错误帧之后仍以 `run_end` 作为运行边界。

### 人工交互事件

```json
{
  "type": "interaction_request",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 24,
  "interaction": {
    "request_id": "019b1122-3350-7777-8abc-123456789abc",
    "suspension_id": "019b1122-3351-7777-8abc-123456789abc",
    "kind": "tool_approval",
    "schema_version": 1,
    "request_payload": {
      "tool": {"id": "toolu_01A", "name": "Write", "input": {"file_path": "x.py"}},
      "reason": "危险工具默认需审批",
      "allowed_decisions": ["allow_once", "always_allow", "deny"],
      "can_update_input": true
    },
    "tool_use_id": "toolu_01A"
  }
}
```

`interaction` 固定包含 `request_id`、`suspension_id`、`kind`、`schema_version` 和 `request_payload`。`tool_use_id` 可省略。当前 `kind` 及其 `request_payload` 形状如下。

| `kind` | `request_payload` |
| --- | --- |
| `tool_approval` | `{tool: {id, name, input, source?}, reason, allowed_decisions, can_update_input}`。`allowed_decisions` 当前包含 `allow_once`、`always_allow`、`deny`。MCP 等作用域工具可能带 `source`，且 `can_update_input` 为 `false`。 |
| `user_question` | `{questions, metadata?}`。每个问题含 `question`、`header`、`options`、`multiSelect`。选项含 `label`、`description` 和可选 `preview`。 |
| `enter_plan_mode` | `{message}`。 |
| `exit_plan_mode` | `{plan_id, plan, plan_version, allowedPrompts}`。 |

前端应使用 `kind` 和 `schema_version` 选择交互视图。未知类型不应阻塞事件流，可显示无法识别的交互提示。响应字段及校验规则见 `interaction/schemas.py`。交互决定通过 resolve 接口提交，恢复后新执行会先发新的 `run_started`。`run_end.status` 为 `awaiting_interaction` 时，快照继续保留 `interaction`。

### 团队协作进度

协作进度属于会话控制事件。帧包含 `type: "collaboration_progress"`、`sequence` 和 `data`。
`data` 是服务端提交后发送的完整记录。按当前订阅的会话和轮次归属，只接受更新的 `sequence`，
整体替换协作记录，包括 `members`、`history` 和 `mailbox`，不向上一帧的数组追加。
事件本身不另带 `session_id` 或 `turn_id`。
断线后从 `run_snapshot.state.collaboration` 恢复，轮次结束或事件流过期后按 `turn_id`
读取 `GET /api/sessions/{session_id}/turns` 返回的 `data[].collaboration`。

选择 Team 时保留执行对象名称。负责人先处理本轮请求，可直接答复、澄清、使用获授权的工具或按需委派。
实时、断线恢复和历史回放都按以下规则展示 Team 协作。

- `lead_only` 是负责人独自处理的内部标记。此时保留正常对话和工具记录，隐藏协作卡。
- 仅当 `mailbox[]` 中有 `message_type = "assignment"` 的邮件，或 `members`、`history` 中
  至少一项分工的 `attempts > 0` 时展示协作卡。`TeamDelegate`、`TeamWait` 工具调用、
  分工计划或待执行名单均不能单独证明邮件已投递。
  未实际派发时不显示“等待分派”或空协作卡。
- 合并当前和此前分工，筛选 `attempts > 0` 且状态不为 `idle`、`pending` 的记录，
  按本轮 `agent_id` 和 `name` 的组合去重统计参与席位，分母为 `members.length`。
  同一席位多次接单只计一次，同一 Agent 担任多个席位分别计数。已投递但尚未执行时可显示零人参与。
  Workflow 沿用原有进度展示规则。

| 字段 | 含义 |
| --- | --- |
| `team_name`、`phase`、`note` | 团队名、阶段和说明。阶段包括 `preparing`、`working`、`integrating`、`reviewing`、`completed`、`blocked`、`lead_only`。 |
| `members[]` | 按冻结名单排列的席位，每个席位保留当前或最近的分工，含 `assignment_id`、`agent_id`、`name`、`role`、`stage`、`task`、`acceptance`、`paths`。执行阶段为 `work` 或 `review`。 |
| `history[]` | 同轮已被后续分工替换的旧任务，元素与 `members[]` 同结构，保留原分工 ID、尝试次数、交付和采纳记录。缺省按空数组处理。 |
| `members[].status`、`attempts` | 空闲、待执行、运行、成功、失败、中断分别为 `idle`、`pending`、`running`、`succeeded`、`failed`、`interrupted`。尝试次数按正式分工投递统计，周期交接和追问不增加次数。 |
| `members[].report`、`decision`、`reason` | 成果摘要、采纳决定和依据。决定为 `accepted`、`partial` 或 `rejected`，未确认时为 `null`。 |
| `members[].review_build_id`、`history[].review_build_id` | 审查实际关联的构建 UUID。无关联时为 `null`，旧快照可能缺省。 |
| `mailbox[]` | 本轮真实邮件的投递记录，按写入顺序排列。旧数据可能缺少此字段。 |
| `clarification_id` | 已处理的澄清标识，尚无澄清时可为空。 |
| `requires_changes`、`edit_sequence`、`build_id`、`build_status`、`review_round` | 草稿变更要求、编辑序号、对应构建和累计审查次数。构建成功不表示功能测试已执行。 |

负责人可多次调用 `TeamDelegate`，投递后继续工作。用 `assignment_id` 区分每项任务，
重试保留分工 ID 并创建新的激活。按各席位的 `stage` 和 `status` 展示并行的工作和审查。
`TeamWait` 等候下一次回信或在途激活全部结束，返回时仍可能有其他任务在执行。
挂起前收齐在途回执，保留尚未满足投递条件的审查。收到用户澄清后由负责人判断下一步，
不自动重派原任务。失败和取消会结束未交付的任务。

独立审查按需安排。再次保存不会自动创建复审。仅在非空的 `review_build_id` 与 `build_id`
完整匹配时将审查关联到当前构建。可显示 UUID 末八位帮助用户区分版本。缺少关联时不推断版本。
负责人采纳审查意见不等于审查通过。前端不从摘要措辞或 `review_round` 推断通过结论。
`requires_changes` 只表示草稿变更要求，不授予写入权限。
已派发的轮次先发出 `completed` 或 `blocked` 的 `collaboration_progress`，再发送最终答复块。
验收期间可以暂时没有正文增量。进入 `blocked` 时保留已完成的交付，最终答复只说明受阻原因。
实时事件、重连快照与历史使用同一份最终正文，不展示被丢弃的候选。`turn_end` 表示本轮生成结束，
业务验收结果以协作状态和对应回执为准。负责人独答不产生协作进度。

#### 团队邮箱

以下是 `data.mailbox` 中的一条正式回信。同一结构也用于快照和历史。

```json
{
  "id": "019b1122-3362-7777-8abc-123456789abc",
  "sender": "前端开发",
  "recipient": "lead",
  "message_type": "idle_notification",
  "read": true,
  "assignment_id": "019b1122-3359-7777-8abc-123456789abc",
  "activation_id": "019b1122-3360-7777-8abc-123456789abc",
  "follow_up": false
}
```

| 字段 | 显示与关联规则 |
| --- | --- |
| `id` | 邮件 UUID，作为列表项键。顺序沿用数组顺序，不能按 UUID 排序或拼接前一帧。 |
| `sender`、`recipient` | 收发双方的名称，`lead` 显示为负责人。广播按实际收件人分别投递。 |
| `message_type` | `assignment` 表示派发，`message` 表示留言，`broadcast` 表示广播，`idle_notification` 和 `assignment_failed` 结合 `follow_up` 判断结果。未知类型可显示为消息。 |
| `read` | 对方是否已认领该信。已读仅反映收件状态，采纳结果看对应分工的 `decision`。 |
| `assignment_id`、`activation_id` | 可空。寄给成员时关联收件方分工和激活，寄给负责人时关联发件方分工和激活。同一分工可能有多次激活。 |
| `follow_up` | 可选，缺省为 `false`。为 `true` 时，成功与失败回信分别显示为追问回复、追问未获回复。其余分工回信分别表示正式交付和任务失败。 |

成员名单以 `members` 为准。用邮件的 `assignment_id` 在 `members` 和 `history` 中查找对应任务，
避免将同一成员的旧回信关联到新任务。追问不覆盖正式交付或采纳结果。只在有邮件时显示邮箱，
可默认折叠。邮箱条目没有正文和 `private_payload`，不从工具输入或成员流拼接内部指令、源码或完整报告。
协作卡使用负责人的轮次流，无需轮询邮箱或等待 `subagent_event`。

历史接口的 `data[].unknown_tool_calls` 按开始时间汇总结果未知的工具调用。Team 成员的调用
归入所属轮次，`activation_id` 指向实际激活。其他调用的 `activation_id` 为空，
子代理和 Workflow 成员仍使用 `sub_run_id`。`SendMessage` 的 `input_summary` 固定显示
“团队邮件正文已隐藏”。

#### 历史协作记录

Team 只读取已保存的协作快照。缺少快照时 `collaboration` 为 `null`，不展示协作卡。
快照缺少 `mailbox` 或数组为空时，按当前和此前分工的尝试次数判断是否已派发，保留实际执行和验收记录，
不推测邮件和已读状态。即使历史快照含 `lead_only`，也不展示协作卡。
Workflow 缺少快照时，可根据该轮真实的 Workflow 子运行还原成员、尝试次数和交付摘要。
此时 `assignment_id` 是 `member:{agent_id}` 形式的父调用键。没有成员记录时返回 `null`。

### Workflow 进度事件

```json
{
  "type": "workflow_progress",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 30,
  "progress": {
    "phase": "member",
    "status": "running",
    "agent_id": "019b1122-3352-7777-8abc-123456789abc",
    "member_name": "Researcher",
    "ordinal": 1,
    "total": 3,
    "member_id": "member:019b1122-3352-7777-8abc-123456789abc"
  }
}
```

`phase` 为 `member`、`routing` 或 `merging`。`status` 为 `running`、`done` 或 `failed`。`member` 阶段必须包含 `agent_id` 与 `member_id`，`member_name` 可省略。顺序 Workflow 的成员节点可带从 1 开始的 `ordinal` 和 `total`。非 `member` 阶段不带 `member_id`、`ordinal` 或 `total`。按 `member_id` 更新成员节点，其它阶段按 `phase` 更新。`member_id` 与对应 Workflow 子运行的 `parent_id` 相同。

### 上下文用量事件

```json
{
  "type": "context_usage",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 32,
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
      {"key": "system_prompt", "tokens": 4200, "is_estimated": true},
      {"key": "tools", "tokens": 12800, "is_estimated": true},
      {"key": "skills", "tokens": 6100, "is_estimated": true},
      {"key": "mcp", "tokens": 40000, "is_estimated": true},
      {"key": "conversation", "tokens": 108720, "is_estimated": true},
      {"key": "memory", "tokens": 3900, "is_estimated": true}
    ],
    "updated_at": "2026-12-12T03:00:00+00:00"
  }
}
```

`context_window` 是最近一次主 Agent 模型调用的完整快照。字段和值如下。

| 字段 | 形状与含义 |
| --- | --- |
| `model_id` | 模型名称字符串。 |
| `capacity_tokens` | 整数或 `null`。未知时为 `null`。 |
| `compact_threshold_tokens` | 完整输入超过该值时尝试压缩历史。取容量的 75% 向下取整，至少为 1，容量未知时为 50,000。 |
| `capacity_source` | 容量来自本次实际模型的元数据，官方接口为 `official_api`，兼容端点为 `endpoint_metadata`。未取得容量时为 `null`。 |
| `input_tokens`、`output_tokens_so_far`、`total_tokens` | 非负整数或 `null`。未知的数值为 `null`。已知输入时 `total_tokens` 是输入加已取得的输出。 |
| `is_estimated` | 布尔值，表示当前总量是否为估算值。 |
| `phase` | `assembling`、`generating`、`tool_running` 或 `completed`。 |
| `categories` | 分项数组。可为空数组。每项为 `{key, tokens, is_estimated}`，当前各分项的 `is_estimated` 固定为 `true`。 |
| `updated_at` | 带时区的 ISO 8601 时间字符串。顺序判断使用 `sequence`。 |

分项 `key` 当前为 `system_prompt`、`tools`、`skills`、`mcp`、`conversation`、`memory`。如果 `categories` 为空，仍可显示已知总量和容量，分项显示为暂无数据。快照恢复时从 `state.context_usage` 读取，并记录 `state.context_usage_sequence`。用量事件以完整快照覆盖，不是 delta。更多容量来源和展示约定见 [`context-window-frontend.md`](context-window-frontend.md)。

主 Agent 在组装完输入后发出初始窗口，生成时按至少 250 毫秒的间隔推送文本和思考的增量估算。供应商计数可单独校准输入。终局输入和输出都可靠时才标记 `is_estimated: false`，缺失的部分保留估算。分项按实际请求在本地估算，分项可用时合计等于 `total_tokens`。

前端按会话、轮次、请求和序号隔离快照。执行中以当前流为准，撤销后的空快照清空临时用量。断流后最多通过 GET 重连五次，已受理的 POST 不重发。已结束轮次优先采用 `active-turn` 的 `data.context_window`。当 `data.context_compacted` 为 `true` 时，即使窗口为空也不回放手动压缩前的用量。

## 会话控制事件

会话控制事件的业务字段放在 `data` 对象内。事件本身还带有运行流的 `sequence`。
`collaboration_progress` 的字段、邮件读取状态和旧数据兼容规则见[团队协作进度](#团队协作进度)。

### `session_ready`

```json
{
  "type": "session_ready",
  "sequence": 2,
  "data": {
    "session_id": "019b1122-3344-7556-8abc-123456789abc",
    "title": "会话标题",
    "status": "running"
  }
}
```

快照中的 `state.session` 保存最近的整个 `data` 对象。

### `task_snapshot`

```json
{
  "type": "task_snapshot",
  "sequence": 3,
  "data": {
    "session_id": "019b1122-3344-7556-8abc-123456789abc",
    "reason": "baseline",
    "tasks": [
      {
        "id": "019b1122-3353-7777-8abc-123456789abc",
        "session_id": "019b1122-3344-7556-8abc-123456789abc",
        "subject": "整理资料",
        "description": "",
        "status": "pending",
        "owner": "agent",
        "blocked_by": [],
        "created_at": "2026-12-12T03:00:00+00:00",
        "updated_at": "2026-12-12T03:00:00+00:00"
      }
    ]
  }
}
```

`tasks` 是当前会话的全量任务列表。收到后整体替换页面任务状态，不做增量合并。`reason` 可省略，当前常见值为 `baseline`、`created`、`updated`、`claimed`。任务字段由 `task/schemas.py` 的 `TaskResponse` 定义。

### `tool_sources`

```json
{
  "type": "tool_sources",
  "sequence": 4,
  "data": {
    "session_id": "019b1122-3344-7556-8abc-123456789abc",
    "faults": [
      {
        "source": "mcp:example-server",
        "server_id": "019b1122-3354-7777-8abc-123456789abc",
        "kind": "unavailable",
        "message": "MCP server 暂时不可用"
      }
    ]
  }
}
```

`faults` 中每项包含 `source`、`server_id`、`kind` 和 `message`。`server_id` 可以为 `null`。`kind` 为 `unavailable`、`auth_required`、`timeout` 或 `invalid`。没有故障时整帧不发送。`message` 是可展示文本，事件不含授权地址、请求头或异常堆栈。

### `input_claimed`

```json
{
  "type": "input_claimed",
  "sequence": 6,
  "data": {
    "session_id": "019b1122-3344-7556-8abc-123456789abc",
    "turn_id": "019b1122-3348-7777-8abc-123456789abc",
    "message_id": "019b1122-3346-7777-8abc-123456789abc",
    "input_ids": ["019b1122-3345-7667-babc-123456789abc"],
    "client_input_ids": ["019b1122-3345-7667-babc-123456789abc"]
  }
}
```

在轮次边界认领入史的排队发言会产生此事件。`input_ids` 和 `client_input_ids` 长度相同且按位置一一对应。`client_input_ids` 的元素可以是 `null`。初始创建轮次时认领的第一条发言不产生此事件。

### 应用页面事件

`application_development_ready` 用于创建应用开发会话后通知客户端切换或打开对应页面。

```json
{
  "type": "application_development_ready",
  "sequence": 7,
  "data": {
    "session_id": "019b1122-3344-7556-8abc-123456789abc",
    "application_id": "019b1122-3355-7777-8abc-123456789abc",
    "application_version_id": "019b1122-3356-7777-8abc-123456789abc",
    "name": "客户管理"
  }
}
```

`application_ui_command` 要求绑定了应用页面的主 Agent 会话。前端根据 `command` 和应用 Bootstrap 返回的 `capabilities.ui_commands` 识别命令，并按对应 `input_schema` 校验或执行 `payload`。事件字段如下。

```json
{
  "type": "application_ui_command",
  "sequence": 11,
  "data": {
    "session_id": "019b1122-3344-7556-8abc-123456789abc",
    "application_id": "019b1122-3355-7777-8abc-123456789abc",
    "application_version_id": "019b1122-3356-7777-8abc-123456789abc",
    "build_id": "019b1122-3357-7777-8abc-123456789abc",
    "source_input_id": "019b1122-3345-7667-babc-123456789abc",
    "page_instance_id": "019b1122-3358-7777-8abc-123456789abc",
    "command_id": "019b1122-3359-7777-8abc-123456789abc",
    "expected_state_version": 4,
    "command": "refresh_page",
    "payload": {},
    "expires_at": "2026-12-12T03:00:15+00:00"
  }
}
```

`command` 的名字和 `payload` 结构由当前应用的能力定义决定，不是 AgentOS 固定枚举。页面处理后将 `{page_instance_id, state_version, handled, error?}` 回传至 `POST /api/applications/{application_id}/runtime/{session_id}/commands/{command_id}/result`。主线 `tool_result` 的 `tool.name` 为 `application_ui_command`、收到 `run_end` 或新的 `run_started` 时，会清除快照中的等待命令状态。命令回执的完整字段和能力定义见 `application/commands.py` 与 `application/definition.py`。

## 团队通知事件

团队通知流只用于发现需要打开的轮次或激活。每条已存储通知在 JSON 对象中附加 `cursor`，不带 `sequence`，也不使用 SSE `id:`。

```json
{
  "type": "team_activation",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "member": "前端开发",
  "activation_id": "019b1122-3360-7777-8abc-123456789abc",
  "turn_id": "019b1122-3358-7777-8abc-123456789abc",
  "assignment_id": "019b1122-3359-7777-8abc-123456789abc",
  "cursor": "1733972400000-0"
}
```

| `type` | 字段 | 前端处理 |
| --- | --- | --- |
| `team_activation` | `session_id`、`member`、`activation_id`、`cursor`。协作激活还带 `turn_id`、`assignment_id` | 需要成员详情时按 `activation_id` 订阅独立激活流。 |
| `team_lead_turn` | `session_id`、`turn_id`、`cursor` | 普通队友邮件触发负责人的自动回合时，订阅该轮次流。 |

上例的 `turn_id` 是负责人的协作轮次 ID。进入激活订阅后，运行边界和快照的 `turn_id` 取值为
`activation_id`，事件序号也独立计算。请分别保存两种 ID。普通激活通知省略 `turn_id` 和
`assignment_id`。协作回信由原轮次领取，不为每份回信另开 `team_lead_turn`。

团队流不包含事件正文。可用 `after` 从指定游标后续读。前端应持久化最新处理的 `cursor`，每个会话的通知状态独立维护。若游标所指通知已被裁剪，服务端不会发送裁剪提示或快照，流会从现存游标继续，缺失通知无法由该流补回。恢复现状时可查询 `GET /api/teams/activations?session_id={session_id}`、会话的 active-turn 和 turns，再订阅仍需展示的激活或轮次。

## 应用构建日志事件

构建日志事件是独立于 Agent 轮次流的协议，没有 `sequence`。Redis Stream 中的已存储日志事件会在 JSON 对象中附加 `cursor`，并由 SSE 层将同一游标写入 `id:`。合成的 `logs_trimmed` 和数据库状态补发的 `build_finished` 没有 SSE ID。

所有 Worker 持久化事件都带 `build_id` 和不透明的 `attempt_id`。构建日志事件格式如下。

| `type` | 字段 | 说明 |
| --- | --- | --- |
| `build_started` | `build_id`, `attempt_id`, `application_version_id`, `edit_sequence`, `cursor` | 一次构建开始。重试可再次出现。 |
| `build_phase` | `build_id`, `attempt_id`, `phase`, `cursor` | 构建阶段变化。当前阶段包括 `creating_sandbox`、`initializing`、`starting_dev_server`、`installing_dependencies`、`checking`、`building_frontend`、`packaging`、`uploading_preview`。 |
| `command_output` | `build_id`, `attempt_id`, `phase`, `command_id`, `stream`, `text`, `cursor` | 命令输出片段。`stream` 为 `stdout` 或 `stderr`。按同一命令和输出流顺序追加 `text`。 |
| `output_truncated` | `build_id`, `attempt_id`, `phase`, `command_id`, `omitted_bytes`, `cursor` | 有输出被截断时发送，`omitted_bytes` 为未保留的字节数。 |
| `build_finished` | `build_id`, `attempt_id?`, `status`, `error_code?`, `error_message?`, `cursor?` | 构建结束。`status` 为 `succeeded` 或 `failed`。若服务端根据数据库状态补发，`attempt_id` 和 `cursor` 省略，`error_code`、`error_message` 会存在且可能为 `null`。 |
| `logs_trimmed` | `build_id`, `first_available_cursor` | 旧日志已被裁剪。提示前端较早输出不完整，并从 `first_available_cursor` 起继续展示可用日志。该帧不带 `cursor` 或 SSE `id:`。 |

示例日志输出帧如下。

```text
id: 1733972400000-3
data: {"type":"command_output","build_id":"019b1122-3357-7777-8abc-123456789abc","attempt_id":"ab12cd34ef56ab78","phase":"checking","command_id":"019b1122-3361-7777-8abc-123456789abc","stream":"stdout","text":"检查通过\n","cursor":"1733972400000-3"}

```

前端以 `Last-Event-ID` 恢复日志位置。JSON `cursor` 与 SSE `id` 相同，遇到 `logs_trimmed` 后则参考 `first_available_cursor`。构建事件的 `phase` 是字符串，消费端应允许出现未知阶段。

## 页面状态处理规则

以下规则是实现前端状态归并器时应遵循的行为。可以使用不同的组件和状态管理方式，但同一组输入事件应得到等价的状态。

### 轮次状态归并

1. **按会话和轮次隔离状态。** 使用 `(session_id, turn_id)` 作为轮次状态的作用域。不要跨轮次比较 `sequence`，因为每个轮次都有自己的 offset。
2. **先应用快照。** 收到 `run_snapshot` 时，以 `state` 整体替换该轮次的本地运行状态，并将已处理位置设为外层 `sequence`。不要把快照字段合并到旧轮次状态。`input_queued`、`run_switched` 是跟随请求的临时状态，不包含在 `TurnState` 快照内，应由会话发送状态独立保存，应用轮次快照时不要清掉未完成对账的排队项。
3. **丢弃重复或迟到事件。** 对带 `sequence` 的轮次事件，`sequence <= last_offset` 时忽略。已结束轮次快照后重发的 `run_end` 属于终态重复帧，可忽略，快照里的 `state.status` 和 `state.run_end` 已恢复终态，连接关闭也表示订阅已结束。接受新事件后推进 `last_offset`。未知 `type` 保持兼容，忽略其载荷并推进已处理序号。
4. **处理尝试恢复。** `run_resumed` 到达时，按事件说明中的 `watermark`、本次 `run_started.sequence` 和可选子运行水位移除未落库的旧块、工具结果及上下文快照。不要把已认领的输入或任务快照当作模型增量回滚。
5. **按 lane 归并块。** 主线块用 `(segment, index)`，子运行块用 `(sub_run_id, index)`。主线和各子运行是独立 lane。
6. **按块生命周期展示内容。** `block_start` 建块，`text_delta` 和 `thinking_delta` 追加 `text`，`block_stop` 设置 `closed: true`。如果裁剪造成 delta 先于 `block_start` 到达，应补建块并保留 delta。
7. **工具卡按 ID 关联。** `tool_use` 创建工具调用卡，收到 `tool_result` 后在同 lane 内按 `tool.id` 更新结果。工具调用块会在 `tool_use` 后马上关闭，工具执行状态由是否收到 `tool_result` 表示。
8. **区分生成段和整个执行。** `turn_end` 更新产出者的 `usage` 与 `stop_reason`。`run_end` 才更新整个执行状态并关闭流。用顶层 `status` 和 `run_end` 判断执行终态，不用 `main.in_turn`，因为后者只记录主线模型调用是否收到 `turn_end`。等待人工响应时状态为 `awaiting_interaction`。
9. **关联子运行和 Workflow 节点。** 子运行以 `sub_run_id` 独立维护，使用 `parent_id` 挂接父工具卡或 Workflow 成员卡。`workflow_progress` 中成员 `member_id` 与子运行 `parent_id` 相同。
10. **使用全量快照覆盖控制状态。** `task_snapshot.data.tasks` 整体替换任务列表。`context_usage.context_window` 整体替换最近一次模型调用用量。`interaction_request.interaction` 整体替换待处理交互。
11. **处理错误和结束。** `error` 更新错误展示，但仍等待 `run_end` 作为执行边界。`run_end` 除 `awaiting_interaction` 外清空待处理交互，并将仍在执行的子运行收口。已渲染内容和工具结果保留。
12. **恢复旧消息。** `state.truncated` 为 `true`，或收到 `run_end.expired: true` 时，通过 `GET /api/sessions/{session_id}/messages` 补充历史正文。快照不保证包含已经裁剪的旧正文。

主线 `turn_start` 会增加 `segment`、设 `in_turn: true`，并清空最近的 `usage` 和 `stop_reason`，已生成的块仍保留。主线的块索引在同次执行的多次模型调用间递增，但新的执行尝试会重新从 0 编号，因此 `segment` 是块 ID 的一部分。子运行块索引在单个子运行内定位。

主线 `error` 以 `{error, sequence}` 追加到 `state.errors`。子运行 `error` 追加到对应子运行的 `errors` 并将其 `in_turn` 设为 `false`。`run_end` 也会把尚未收口的子运行设为 `false`，但不删除其内容。

`input_queued` 可以按 `input_id` 或 `client_input_id` 显示排队状态。已收到后端 `input_id` 时以它作为后端发言标识；断线发生在收到该帧之前时，可用请求中的 `client_input_id` 查询待认领发言或消息记录。匹配的 `input_claimed` 将这些发言标记为已认领，并提供最终消息 ID。`run_switched` 表示接下来应把跟随目标切到帧中的新 `turn_id`。

### 团队页面归并

团队通知只负责发现激活和自动回合。需要详情时分别订阅激活流或轮次流。每个 `cursor` 只用于
团队通知流的续订。按 `activation_id` 关联成员详情，避免将队友输出合并到负责人的答复中。

### 构建日志页面归并

按 `build_id` 隔离构建日志。`build_started` 可以开始一个新的 `attempt_id` 分组，`build_phase` 更新阶段，`command_output` 按 `command_id` 与 `stream` 追加文本，`output_truncated` 显示输出截断提示，`build_finished` 结束构建展示。`logs_trimmed` 表示日志缺段，不应伪造缺失输出。

## 前端分发清单

建议先按 `type` 分类，再根据页面需要更新不同状态。

| 事件类型 | 页面状态 |
| --- | --- |
| `run_snapshot` | 整体恢复当前轮次、块、子运行、任务、交互和用量状态。 |
| `run_started`, `run_resumed`, `run_end` | 更新尝试、回滚未落库输出、结束或挂起运行。 |
| `input_queued`, `input_claimed`, `run_switched` | 更新发言的排队、入史和当前跟随轮次。 |
| `turn_start`, `turn_end` | 更新主线或子运行生成段状态、停止原因和 token 用量。 |
| `block_start`, `text_delta`, `thinking_delta`, `tool_use`, `block_stop`, `tool_result` | 组成主线或子运行消息块与工具卡。 |
| `subagent_event` | 按 `sub_type` 分发，并按 `sub_run_id` 维护子运行。 |
| `interaction_request` | 显示由 `kind` 和 `schema_version` 决定的等待交互。 |
| `error` | 展示事件内的业务错误。 |
| `collaboration_progress` | 整体替换本轮当前及此前分工、成员进度、邮箱和验收记录。 |
| `workflow_progress` | 更新 Workflow 路由阶段和成员节点。 |
| `context_usage` | 整体更新主 Agent 上下文用量面板。 |
| `session_ready`, `task_snapshot`, `tool_sources` | 更新会话信息、任务全量列表和作用域工具可用性提示。 |
| `application_development_ready`, `application_ui_command` | 打开开发会话或执行与当前应用能力匹配的页面命令。 |
| `team_activation`, `team_lead_turn` | 创建团队通知入口并转订阅对应运行流。 |
| `build_started`, `build_phase`, `command_output`, `output_truncated`, `build_finished`, `logs_trimmed` | 更新构建阶段、终端输出、截断提示和终态。 |
| `stream_error` | 显示连接错误，结束当前解析并按对应接口恢复。 |

## 代码依据

本文对应的主要实现位置如下。协议变更时应复核这些文件及其事件生产调用点。

- SSE 编码和心跳在 [`core/sse.py`](../core/sse.py)
- 事件类型和线路序列化在 [`core/events.py`](../core/events.py)
- 轮次快照与页面状态 reducer 在 [`core/run_state.py`](../core/run_state.py)
- 轮次跟随、裁剪恢复和输入切换在 [`runtime/turn_follow.py`](../runtime/turn_follow.py)
- 运行事件持久化与序号分配在 [`core/event_bus.py`](../core/event_bus.py)
- 会话与轮次路由在 [`session/api.py`](../session/api.py)
- 交互路由与 Schema 在 [`interaction/api.py`](../interaction/api.py) 和 [`interaction/schemas.py`](../interaction/schemas.py)
- 团队事件生成和路由在 [`runtime/team.py`](../runtime/team.py) 与 [`team/api.py`](../team/api.py)
- 团队协作快照与邮箱投递见 [`harness/domain/collaboration.py`](../harness/domain/collaboration.py)、[`team/service.py`](../team/service.py) 和[团队邮箱设计](team-mailbox-design.md)
- 构建日志生成、续读和路由在 [`application/worker.py`](../application/worker.py)、[`application/build_logs.py`](../application/build_logs.py) 和 [`application/api.py`](../application/api.py)
