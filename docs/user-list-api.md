# 查询用户列表 API

`GET /api/users`

本次新增 `department_id`、`group_id`、`username`、`phone` 四个可选查询参数。

## 鉴权

请求头使用 `Authorization: Bearer <access_token>`。当前工作区由 Access Token 确定，调用者须为该工作区已正式加入的 `owner` 或 `admin`。

## 查询参数

| 参数 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `department_id` | 整数 | 省略 | 正整数。匹配当前工作区内直属于该部门的正式成员。 |
| `group_id` | 整数 | 省略 | 正整数。匹配已加入当前工作区内指定群组的正式成员，群组须启用且对调用者可见。 |
| `username` | 字符串 | 省略 | 1–64 个字符。按用户名子串匹配，忽略大小写，`%` 和 `_` 按普通字符处理。 |
| `phone` | 字符串 | 省略 | 1–32 个字符。按完整手机号逐字符匹配，包括前导零、区号和分隔符。 |
| `limit` | 整数 | `100` | 当前页最多返回的用户数，范围为 1–1000。 |
| `offset` | 整数 | `0` | 分页前跳过的匹配用户数，最小为 0。 |

- 所有已传入的筛选条件取交集。匹配结果按用户 `id` 倒序排列，再应用 `offset` 和 `limit`。
- 同时省略 `department_id` 和 `group_id` 时，查询范围为全局未软删除的用户。传入任一组织参数时，范围缩小为当前工作区内匹配的正式成员，并排除已软删除的用户。
- 当前工作区的 `owner` 和 `admin` 均可按可见性为 `workspace` 或 `public` 的群组筛选。私有群组对 `owner` 以及已正式加入该群组的 `admin` 可见。
- 部门或群组 ID 格式合法，但对应对象不存在、已删除或属于其他工作区时，返回 `200` 和空列表。群组已停用或对调用者不可见时同样返回空列表。

## 请求示例

查询部门 `12` 和群组 `8` 的共同成员，且用户名包含 `alice`、手机号等于 `2025550123`，取第一页的 20 条。

```http
GET /api/users?department_id=12&group_id=8&username=alice&phone=2025550123&limit=20&offset=0
Authorization: Bearer <access_token>
```

## 成功响应 `200`

`data` 是本页用户数组，`error` 为 `null`，`request_id` 是请求跟踪 ID。

```json
{
  "data": [
    {
      "id": 42,
      "username": "Alice_chen",
      "email": "alice@example.test",
      "full_name": "陈小艾",
      "avatar_url": null,
      "phone": "2025550123",
      "email_verified": true,
      "suspended": false,
      "is_platform_admin": false,
      "auth_provider": "local",
      "preferences": {},
      "last_login_at": null,
      "created_at": "2026-12-10T08:00:00Z",
      "updated_at": "2026-12-12T08:00:00Z"
    }
  ],
  "error": null,
  "request_id": "4f8189cf-bfb7-49f5-9f54-18fa590e8ce5"
}
```

| 用户字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | 整数 | 用户 ID。 |
| `username`、`email` | 字符串 | 用户名、邮箱。 |
| `full_name`、`avatar_url`、`phone` | 字符串或 `null` | 真实姓名、头像地址、手机号。 |
| `email_verified`、`suspended`、`is_platform_admin` | 布尔值 | 邮箱是否验证、账号是否停用、用户是否为平台管理员。 |
| `auth_provider` | 字符串 | 认证提供商，如 `local`。 |
| `preferences` | 对象 | 用户偏好设置。 |
| `last_login_at` | 日期时间字符串或 `null` | 最后登录时间。 |
| `created_at`、`updated_at` | 日期时间字符串 | 创建时间、更新时间。 |

筛选无匹配结果或 `offset` 超出结果范围时，`data` 为 `[]`。

```json
{
  "data": [],
  "error": null,
  "request_id": "602b2a5c-adfe-48ea-a870-860055898e7f"
}
```

## 错误响应

| HTTP 状态码 | 触发情况 |
| --- | --- |
| `401` | 缺少 Bearer Access Token、Token 无效或已过期，或 Token 中缺少有效的工作区。 |
| `403` | 调用者已失去当前工作区的有效成员资格，或角色不满足接口要求。 |
| `422` | 查询参数校验失败，例如传入 `department_id=0`、空手机号或 `limit=1001`。 |
| `500` | 服务端内部错误。 |
| `503` | 数据库超时或锁冲突导致请求失败。 |

错误时 `data` 为 `null`。`error.message` 为错误信息，`error.details` 为详情对象。服务端提供业务错误码时，响应包含 `error.error_code`。

传入 `department_id=0` 时的 `422` 响应示例。

```json
{
  "data": null,
  "error": {
    "message": "参数校验失败",
    "details": {
      "errors": [
        {
          "type": "greater_than",
          "loc": ["query", "department_id"],
          "msg": "Input should be greater than 0",
          "ctx": {"gt": 0}
        }
      ]
    }
  },
  "request_id": "7b877c65-7301-4728-ae05-37fcec346047"
}
```
