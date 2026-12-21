# 工作区资源管理接口

## 列表分页

下列接口统一接收 `limit` 和 `offset`。`offset` 默认为 `0`，最小为 `0`。

| 列表接口 | `limit` 默认值 | `limit` 范围 |
| --- | ---: | ---: |
| `GET /api/agents` | 20 | 1–100 |
| `GET /api/skills` | 50 | 1–200 |
| `GET /api/mcp/servers` | 50 | 1–200 |
| `GET /api/workspaces/{workspace_id}/departments` | 50 | 1–200 |
| `GET /api/workspaces/{workspace_id}/groups` | 50 | 1–200 |
| `GET /api/workspaces/{workspace_id}/members` | 50 | 1–200 |
| `GET /api/workspaces/{workspace_id}/roles` | 50 | 1–200 |

列表条目在 `data.items`，`data.total` 是应用可见性和筛选条件之后、分页之前的总数。超过末页时，`items` 为空，`total` 保持为匹配总数。

```json
{
  "data": {"items": [], "total": 23, "limit": 10, "offset": 30},
  "error": null,
  "request_id": "..."
}
```

Agent 和工作区成员原有的分页响应保持一致。Skill、MCP、平面部门、群组、角色列表原先在 `data` 返回数组，接入时改读 `data.items`。部门树、群组成员列表、角色成员列表等详情子列表维持原契约。Skill 列表还支持 `keyword` 和 `is_enabled`。

## 按创建时间筛选群组

`GET /api/workspaces/{workspace_id}/groups` 支持两个独立可选的参数。`created_from` 包含起点，`created_to` 排除终点。参数为带时区的 ISO 8601 日期时间，格式错误返回 `422`。若起点等于或晚于终点，返回 `400`，错误码为 `GROUP_CREATED_RANGE_INVALID`。

例如，要查询 UTC+8 时区 2026 年 12 月 1 日全天创建的群组，传 `created_from=2026-12-01T00:00:00+08:00` 和 `created_to=2026-12-02T00:00:00+08:00`。使用查询参数编码时，正号应编码为 `%2B`。

## 批量启停部门

`POST /api/workspaces/{workspace_id}/departments/batch-status` 需要 `department.manage` 权限。请求体为 `{"ids": ["部门 UUID"], "is_active": false}`。`ids` 接受 1–500 项，重复 ID 只处理一次。只处理选中的部门，子部门保持各自的状态。如果有 ID 不存在、已删除或不属于当前工作区，整批返回 `404`。成功时，`data.updated_count` 是状态实际变化的数量。

## 批量邀请群组成员

`POST /api/workspaces/{workspace_id}/groups/{group_id}/members/invite` 继续支持原有的 `{"user_id": "用户 UUID"}` 请求，返回单人结果。

批量请求使用 `{"user_ids": ["用户 UUID"], "role": "member"}`。`user_ids` 接受 1–100 项，重复 ID 只处理一次，结果按首次出现的顺序返回。`role` 对整批生效，可以为 `member` 或 `admin`，默认 `member`。两种 ID 字段不可同时传入。

批量请求通过整体校验后返回 `200`，逐项读取 `data.results`。每项均有 `user_id`。成功项的 `member` 含已加入的成员记录，`error` 为 `null`。失败项的 `member` 为 `null`，`error` 含 `error_code`、`message`、`details`。已有成员或待审批申请保持原状，单项业务失败不影响同批其它有效邀请。权限不足、目标群组不可用和请求格式错误仍通过请求级错误响应返回。
