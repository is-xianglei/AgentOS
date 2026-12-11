# AgentOS 附件与消息接口对接文档

本文档面向调用 AgentOS 会话接口的前端，说明附件上传、携带附件发送消息、消息历史展示和排队输入展示的接口契约。

文档以当前后端代码为准。所有接口都需要当前工作区的 Bearer Token。

## 1. 完整对接流程

前端按下面的顺序处理带附件的消息：

1. 对每个文件计算原始字节的 SHA-256 和字节数，调用 `POST /api/artifacts/lookup`。
2. 如果 `data` 有附件对象，直接复用 `data.id`，跳过上传；如果 `data` 为 `null`，调用 `POST /api/artifacts` 上传文件。
3. 从查重或上传响应的 `data.id` 收集附件 ID。
4. 调用 `POST /api/sessions/messages`，把附件 ID 放入 `artifact_ids`，把用户输入放入 `content`。
5. 按 SSE 读取执行事件。发送接口返回的是 `text/event-stream`，不是普通 JSON。
6. 展示历史消息时调用 `GET /api/sessions/{session_id}/messages`。附件消息的 `content` 可能是中立块数组。
7. 如果发送时会话仍有活跃回合，先通过 `input_queued` 展示排队状态。输入被认领后，通过 `input_claimed` 或消息列表中的 `input_ids` 结束排队状态。

上传附件只保存文件和元数据，不在上传请求中返回解析后的文档正文。文档解析由 Agent 内部的 `read_artifact` 工具按需完成，前端不需要也不能直接调用该工具。

## 2. 公共约定

### 2.1 认证与工作区

请求头：

```http
Authorization: Bearer <access-token>
```

Token 中包含当前工作区。附件只能被上传用户在同一工作区的会话中引用。

### 2.2 普通 JSON 响应外壳

普通 JSON 接口使用统一响应外壳：

```json
{
  "data": {},
  "error": null,
  "request_id": "请求ID"
}
```

错误响应仍使用同一外壳：

```json
{
  "data": null,
  "error": {
    "message": "参数校验失败",
    "details": {}
  },
  "request_id": "请求ID"
}
```

`error.details` 可能包含校验详情。前端应优先展示 `error.message`，并保留 `request_id` 供排查问题。

`POST /api/sessions/messages` 和轮次订阅接口是 SSE 例外，不使用上述 JSON 响应体。

## 3. 新增接口：上传前查重

### 3.1 请求

前端对文件原始字节计算 SHA-256，并使用文件的字节数作为 `size`。下面的示例对应内容为 `abc` 的 3 字节文件。

```http
POST /api/artifacts/lookup
Content-Type: application/json
```

请求体：

```json
{
  "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
  "size": 3
}
```

`sha256` 必须是 64 位十六进制字符串，大小写均可。`size` 是大于 0 且不超过 104,857,600 字节（100 MiB）的整数。接口只在当前用户和当前工作区范围内查找附件。

### 3.2 响应

找到相同 SHA-256 和字节数的附件时，`data` 返回可直接用于 `artifact_ids` 的附件对象：

```json
{
  "data": {
    "id": "b3656d49-9df4-49e7-9a9b-02df191a415a",
    "filename": "example.txt",
    "content_type": "text/plain",
    "size": 3,
    "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    "created_at": "2026-12-11T10:20:30.000000+00:00"
  },
  "error": null,
  "request_id": "请求ID"
}
```

命中和未命中都返回 HTTP `200`。命中时沿用已有附件的文件名、媒体类型和上传时间。未命中时，前端收到以下响应后再上传文件。

```json
{
  "data": null,
  "error": null,
  "request_id": "请求ID"
}
```

## 4. 新增接口：上传附件

### 4.1 请求

```http
POST /api/artifacts
Content-Type: multipart/form-data
```

表单字段只有一个：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `file` | 文件 | 是 | 要上传的附件 |

示例：

```bash
curl -X POST http://127.0.0.1:8000/api/artifacts \
  -H "Authorization: Bearer $TOKEN" \
  -F "file=@/path/to/report.pdf"
```

### 4.2 成功响应

HTTP 状态码为 `200`，响应体：

```json
{
  "data": {
    "id": "b3656d49-9df4-49e7-9a9b-02df191a415a",
    "filename": "report.pdf",
    "content_type": "application/pdf",
    "size": 123456,
    "sha256": "内容的SHA-256十六进制摘要",
    "created_at": "2026-12-11T10:20:30.000000+00:00"
  },
  "error": null,
  "request_id": "请求ID"
}
```

字段说明：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `string` | 附件 UUID。发送消息时放入 `artifact_ids`。 |
| `filename` | `string` | 服务端清理路径后的原始文件名。 |
| `content_type` | `string` | 服务端根据文件名后缀推断的媒体类型。 |
| `size` | `number` | 文件大小，单位为字节。 |
| `sha256` | `string` | 文件内容 SHA-256。 |
| `created_at` | `string` | ISO 8601 时间。 |

前端应保存整个附件对象或至少保存 `id`、`filename`、`content_type`，发送消息时只提交 `id`。

上传接口根据实际收到的文件字节计算 SHA-256 并再次查重。同一用户在同一工作区重复上传相同内容时，响应返回已有附件。

### 4.3 当前支持的文件格式和限制

服务端按文件名最后一个后缀判断格式，后缀不区分大小写。

支持的后缀：

```text
csv docx gif jpeg jpg md pdf png pptx txt webp xls xlsx
```

限制：

- 文件不能为空。
- 普通附件最大 100 MiB。
- 单张图片最大 7,500,000 字节，约 7.15 MiB。
- 文件名最多 500 个字符。

上传成功不代表已经提取出文档正文。解析发生在 Agent 执行期间，使用 MarkItDown 按需读取。

## 5. 修改接口：发送消息

### 5.1 请求

```http
POST /api/sessions/messages
Content-Type: application/json
Accept: text/event-stream
```

请求字段：

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `session_id` | `number \| null` | 否 | `null` | 不传时自动创建会话。继续已有会话时传会话 ID。 |
| `agent_id` | `number \| null` | 否 | `null` | 新会话使用的 Agent。与 `workflow_id`、`team_definition_id` 互斥。 |
| `workflow_id` | `number \| null` | 否 | `null` | 新会话使用的 Workflow。与 `agent_id`、`team_definition_id` 互斥。 |
| `team_definition_id` | `number \| null` | 否 | `null` | 新会话使用的 Team。与 `agent_id`、`workflow_id` 互斥。 |
| `content` | `string` | 是 | 无 | 用户正文。可以是空字符串，用于纯附件消息。 |
| `artifact_ids` | `string[]` | 否 | `[]` | 已上传附件的 UUID 列表，单条消息最多 10 个。 |
| `client_input_id` | `string \| null` | 否 | `null` | 客户端生成的幂等 ID，建议使用 UUID。 |
| `model_provider_id` | `string \| null` | 否 | `null` | 指定模型供应商。已有会话不传时沿用会话配置。 |
| `thinking_effort` | `string` | 否 | `fast` | 可选值：`fast`、`low`、`medium`、`high`、`xhigh`、`max`。 |

最小的带附件请求：

```json
{
  "session_id": 1,
  "content": "请分析这个文件",
  "artifact_ids": [
    "b3656d49-9df4-49e7-9a9b-02df191a415a"
  ]
}
```

纯附件消息：

```json
{
  "session_id": 1,
  "content": "",
  "artifact_ids": [
    "b3656d49-9df4-49e7-9a9b-02df191a415a"
  ]
}
```

带多个附件的请求：

```json
{
  "session_id": 1,
  "content": "请比较这三份材料",
  "artifact_ids": [
    "附件UUID-1",
    "附件UUID-2",
    "附件UUID-3"
  ],
  "client_input_id": "6b8f8c8e-5279-4d8c-9d41-9c9ab3b4f8f9"
}
```

### 5.2 附件引用校验

后端会校验以下规则：

- `artifact_ids` 最多 10 项。
- 同一消息中不能重复出现同一个附件 ID。
- 每个附件 ID 必须是查重或上传接口返回的 UUID。
- 附件必须属于当前用户和当前工作区。
- 图片还要满足模型单张图片大小限制。
- `agent_id`、`workflow_id`、`team_definition_id` 只能选择一个。

`client_input_id` 是幂等键。同一用户重复提交相同的 `client_input_id` 时，正文和 `artifact_ids` 必须完全一致，后端不会重复入队。正文或附件列表不同会返回冲突错误。

请求体是严格校验的，未知字段不会被静默忽略。

### 5.3 响应类型

该接口返回 SSE，不返回 `{"data": ...}` JSON。

响应头：

```http
Content-Type: text/event-stream; charset=utf-8
Cache-Control: no-cache
X-Accel-Buffering: no
```

每个事件帧的格式：

```text
data: {"type":"事件类型", "...":"事件数据"}

```

长时间没有事件时会收到心跳注释：

```text
: heartbeat

```

### 5.4 与排队输入相关的事件

当消息直接启动新回合时，前端继续按原有 `run_started`、模型输出事件和 `run_end` 处理。

当会话已有活跃回合，消息会先排队。发送接口返回的第一帧通常是：

```json
{
  "type": "input_queued",
  "session_id": 1,
  "turn_id": "当前活跃回合UUID",
  "input_id": 123,
  "client_input_id": "6b8f8c8e-5279-4d8c-9d41-9c9ab3b4f8f9"
}
```

`input_queued` 只确认输入已进入队列，不表示附件已经进入 user 消息历史。

输入被后续回合认领后，事件流会出现：

```json
{
  "type": "input_claimed",
  "data": {
    "session_id": 1,
    "turn_id": "认领该输入的回合UUID",
    "message_id": 456,
    "input_ids": [123],
    "client_input_ids": ["6b8f8c8e-5279-4d8c-9d41-9c9ab3b4f8f9"]
  }
}
```

附件 ID 不单独放在 `input_queued` 或 `input_claimed` 事件中。前端需要在 `input_claimed` 后调用消息列表接口，读取对应 user 消息的 `content` 和附件块。

如果当前回合结束后由后继回合认领输入，事件流会出现：

```json
{
  "type": "run_switched",
  "session_id": 1,
  "turn_id": "后继回合UUID",
  "previous_turn_id": "原回合UUID",
  "input_id": 123,
  "client_input_id": "6b8f8c8e-5279-4d8c-9d41-9c9ab3b4f8f9"
}
```

前端应继续跟随新的 `turn_id`，直到收到该执行链的 `run_end`。

## 6. 修改接口：查询会话消息

### 6.1 请求

```http
GET /api/sessions/{session_id}/messages
```

### 6.2 响应

```json
{
  "data": [
    {
      "id": 456,
      "session_id": 1,
      "turn_id": "回合UUID",
      "role": "user",
      "content": [
        {
          "kind": "text",
          "text": "请分析这份报告"
        },
        {
          "kind": "artifact",
          "artifact_id": "b3656d49-9df4-49e7-9a9b-02df191a415a",
          "filename": "report.pdf",
          "content_type": "application/pdf"
        }
      ],
      "token_estimate": 0,
      "created_at": "2026-12-11T10:20:30.000000+00:00",
      "stream_offset": null,
      "in_flight": false,
      "input_ids": [123],
      "client_input_ids": ["6b8f8c8e-5279-4d8c-9d41-9c9ab3b4f8f9"]
    }
  ],
  "error": null,
  "request_id": "请求ID"
}
```

消息对象字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `number` | 消息 ID。 |
| `session_id` | `number` | 会话 ID。 |
| `turn_id` | `string \| null` | 所属交互回合 UUID。 |
| `role` | `string` | `user`、`assistant` 或 `tool`。 |
| `content` | `string \| object[]` | 消息正文。带附件的 user 消息为中立块数组。 |
| `token_estimate` | `number` | 预估 token 数。 |
| `created_at` | `string` | ISO 8601 时间。 |
| `stream_offset` | `number \| null` | 消息写入时的事件流水位。 |
| `in_flight` | `boolean` | 是否属于当前仍在执行的回合。 |
| `input_ids` | `number[]` | 该 user 消息认领的排队输入 ID。 |
| `client_input_ids` | `(string \| null)[]` | 与 `input_ids` 按下标一一对应。 |

### 6.3 `content` 的中立块格式

没有附件的消息保持原有字符串格式：

```json
{
  "role": "user",
  "content": "普通文字消息"
}
```

有附件时，`content` 是块数组。正文存在时文字块排在附件块之前：

```json
[
  {
    "kind": "text",
    "text": "请分析这份报告"
  },
  {
    "kind": "artifact",
    "artifact_id": "附件UUID",
    "filename": "report.pdf",
    "content_type": "application/pdf"
  }
]
```

纯附件消息只有附件块：

```json
[
  {
    "kind": "artifact",
    "artifact_id": "附件UUID",
    "filename": "体检报告.png",
    "content_type": "image/png"
  }
]
```

前端判断历史消息块时使用 `kind`。不要把模型供应商的 `type`、`image_url`、`source` 等出站格式写回消息历史，也不要用 `type` 解析 AgentOS 的 user 消息块。

## 7. 修改接口：查询排队中的输入

### 7.1 请求

```http
GET /api/sessions/{session_id}/pending-inputs
```

### 7.2 响应

```json
{
  "data": [
    {
      "input_id": 123,
      "client_input_id": "6b8f8c8e-5279-4d8c-9d41-9c9ab3b4f8f9",
      "session_id": 1,
      "turn_id": "当前负责认领的回合UUID",
      "content": "请分析这份报告",
      "artifact_ids": [
        "b3656d49-9df4-49e7-9a9b-02df191a415a"
      ],
      "created_at": "2026-12-11T10:20:30.000000+00:00"
    }
  ],
  "error": null,
  "request_id": "请求ID"
}
```

`artifact_ids` 是本次改动新增字段。输入被认领后就不会继续出现在该接口中，改由消息列表中的 user 消息和 `input_ids` 关联。

## 8. Agent 内部工具：`read_artifact`

`read_artifact` 是 Agent 工具，不是前端 HTTP 接口。前端只负责上传和传递 `artifact_ids`。

Agent 需要读取附件时按以下方式调用：

| 参数 | 类型 | 说明 |
| --- | --- | --- |
| `file_id` | `string` | 附件 ID。 |
| `offset` | `number` | 普通文档的字符偏移，默认 `0`。 |
| `limit` | `number` | 最多读取字符数，默认 `4000`，最大 `20000`。 |
| `sheet` | `string \| null` | Excel 工作表名称，只适用于 `.xls`、`.xlsx`。 |
| `slide` | `number \| null` | PPT 页码，从 `1` 开始，只适用于 `.pptx`。 |

读取规则：

- PDF、Word、Markdown、TXT、CSV 等普通文档使用 `offset + limit`。
- Excel 先不传 `sheet` 查看工作表目录，再传具体工作表名称读取。
- PPT 先不传 `slide` 查看页码目录，再传具体页码读取。
- Excel 的 `sheet` 与 PPT 的 `slide` 不能同时传。
- 文件解析使用 MarkItDown，Agent 工具只调用解析能力，不实现 PDF、Word、Excel 或 PPT 的格式解析算法。
- 图片不通过 `read_artifact` 转成文本。模型调用前，运行时会临时读取图片字节并编码成对应模型供应商的图片输入。

## 9. 错误处理

常见鉴权和会话错误的状态码如下：

| 场景 | HTTP 状态码 | 前端处理 |
| --- | --- | --- |
| 缺少或无效 Token | `401` | 引导重新登录或刷新 Token。 |
| 没有当前工作区权限 | `403` | 停止本次请求并刷新工作区权限。 |
| 附件不存在、附件不属于当前用户或工作区 | `404` | 移除本地失效引用，必要时重新上传。 |
| 同一个 `client_input_id` 对应了不同正文或附件列表，或已有会话不能切换目标 | `409` | 保留原请求状态，不要自动改写请求后重试。 |
| 请求字段不符合 Schema | `422` | 根据 `error.details.errors` 修正字段。 |
| 对象存储暂时不可用或数据库锁等待超时 | `503` | 提示稍后重试，保留本地待发送附件。 |

附件格式、空文件、文件大小、消息附件数量和重复附件引用等校验信息通过 `error.message` 与 `error.details` 返回。当前实现中这些校验路径部分没有显式设置业务状态码，实际 HTTP 状态码可能是 `500`。前端不能只按 `500` 判断为不可恢复的系统错误，应同时读取统一错误外壳中的消息和详情。

## 10. 前端类型参考

以下类型只描述接口契约，前端可以映射成自己的语言或数据模型：

```ts
type ApiResponse<T> = {
  data: T | null
  error: {
    error_code?: string
    message: string
    details: Record<string, unknown>
  } | null
  request_id: string | null
}

type ArtifactResponse = {
  id: string
  filename: string
  content_type: string
  size: number
  sha256: string
  created_at: string
}

type ArtifactLookupRequest = {
  sha256: string
  size: number
}

type SessionSendMessageRequest = {
  session_id?: number | null
  agent_id?: number | null
  workflow_id?: number | null
  team_definition_id?: number | null
  content: string
  artifact_ids?: string[]
  client_input_id?: string | null
  model_provider_id?: string | null
  thinking_effort?: 'fast' | 'low' | 'medium' | 'high' | 'xhigh' | 'max'
}

type UserMessageBlock =
  | { kind: 'text'; text: string }
  | {
      kind: 'artifact'
      artifact_id: string
      filename: string
      content_type: string
    }

type SessionMessage = {
  id: number
  session_id: number
  turn_id: string | null
  role: string
  content: string | UserMessageBlock[]
  token_estimate: number
  created_at: string
  stream_offset: number | null
  in_flight: boolean
  input_ids: number[]
  client_input_ids: Array<string | null>
}

type PendingInput = {
  input_id: number
  client_input_id: string | null
  session_id: number
  turn_id: string | null
  content: string
  artifact_ids: string[]
  created_at: string
}
```

## 11. 前端接入检查清单

- 上传前用原始文件字节计算 SHA-256 和字节数，先调用查重接口。
- 查重命中时直接复用返回附件对象的 `id`，不要再上传。
- 查重未命中时使用 `multipart/form-data` 上传，字段名必须是 `file`。
- 上传接口会重新计算收到文件的 SHA-256 并再次查重，避免旧客户端绕过查重和并发重复上传。
- 上传成功后保存响应中的 `data.id`，发送消息只传附件 ID。
- 发送消息使用 JSON，`content` 字段始终存在，纯附件消息传空字符串。
- 一条消息最多传 10 个附件，不能重复传同一个附件 ID。
- 不要把文件二进制、Base64 或供应商图片消息格式放进 `content`。
- 历史消息中有附件时，按 `content[].kind` 解析 `text` 和 `artifact` 块。
- `input_queued` 只代表排队，`input_claimed` 或消息列表中的 `input_ids` 才代表已经入史。
- SSE 客户端要忽略 `: heartbeat` 注释帧，并解析每个 `data:` JSON 帧。
- 断线后使用 `GET /api/sessions/{session_id}/turns/{turn_id}/subscription` 续播当前回合事件。
- 前端不调用 `read_artifact`，也不依赖附件上传接口返回文档正文。
