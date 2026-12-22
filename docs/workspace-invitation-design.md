# 工作区邀请注册链接需求与技术方案

## 目标

工作区管理员可以创建多条带失效时间的注册链接。持有有效链接的人可以创建账号并提交加入申请。申请经工作区管理员审核通过后，用户才成为该工作区的正式成员并获得工作区访问资格。

本方案保留现有按邮箱邀请流程。该流程仍用于已注册用户，成员接受邀请后加入工作区。注册链接走独立的申请和审核流程。

## 当前实现核对

- 前端工作区管理页的邀请链接是本地原型。页面用 `crypto.randomUUID()` 生成链接并存入本地状态，每个工作区只保留一条。链接没有失效设置、删除、人数统计，也没有对应的注册链接路由。相关代码在 [workspaces-page.tsx](/Users/xianglei/Documents/develop/code/hyperreal-frontend/src/features/platform/workspaces/workspaces-page.tsx:114) 和 [workspaces.ts](/Users/xianglei/Documents/develop/code/hyperreal-frontend/src/features/platform/workspaces/workspaces.ts:32)。
- 前端生产成员列表只支持 `joined` 和 `pending`，其中 `pending` 表示等待本人接受邀请。当前没有注册链接申请和审核接口。相关契约在 [directory-api.ts](/Users/xianglei/Documents/develop/code/hyperreal-frontend/src/features/platform/directory/directory-api.ts:35)。
- 后端已经公开 `POST /api/auth/register`。首位用户会创建个人工作区，后续用户也能创建账号，只是没有绑定工作区。接口和逻辑见 [auth/api.py](/Users/xianglei/Documents/develop/code/python/AgentOS/auth/api.py:70) 与 [auth/service.py](/Users/xianglei/Documents/develop/code/python/AgentOS/auth/service.py:62)。这与“只允许通过邀请注册”的产品目标不一致，需要在后端注册服务中强制校验邀请凭证。
- 现有 `workspace_members.joined_at is None` 表示成员等待接受邀请，成员列表把它显示为 `pending`。`POST /members/accept` 会将其加入工作区。见 [workspace/models.py](/Users/xianglei/Documents/develop/code/python/AgentOS/workspace/models.py:89)、[workspace/service.py](/Users/xianglei/Documents/develop/code/python/AgentOS/workspace/service.py:364) 和 [workspace/api.py](/Users/xianglei/Documents/develop/code/python/AgentOS/workspace/api.py:164)。它不能单独表达管理员审核申请。
- 现有按邮箱邀请要求用户已经注册，并使用 `member.invite` 权限。见 [workspace/api.py](/Users/xianglei/Documents/develop/code/python/AgentOS/workspace/api.py:141) 和 [workspace/service.py](/Users/xianglei/Documents/develop/code/python/AgentOS/workspace/service.py:325)。

## 建议产品规则

### 创建和使用链接

- 有 `member.invite` 权限的工作区成员可以创建、查看和删除邀请链接。有 `member.read` 权限的成员可以查看加入申请。权限按工作区校验。
- 同一工作区允许同时存在多条链接。每条链接独立设置失效时间，建议默认 7 天，并提供 7 天、30 天和 90 天选项。后端限制有效期为 7 至 90 天，失效时间必填，暂不提供永久有效链接。
- 一条链接可被多人使用，直到失效或被管理员删除。V1 不设置使用人数上限。
- 管理列表显示创建时间、失效时间、创建人、状态、注册链接和申请人数。状态由当前时间计算为可用或已过期。
- 每次点击生成或发送邀请时设置失效时间。后端限制有效期为 7 至 90 天。
- 删除会软删除邀请链接，使其从管理列表中消失并立即阻止后续申请。已有申请保留，申请记录仍可供审核和审计。
- 申请人数定义为通过该链接创建的不同用户数。待审核、已批准和已拒绝的申请都计入历史人数，拒绝不会扣减计数。

### 申请和审核

- 新用户从链接进入注册页，注册成功后自动创建该工作区的加入申请。
- 已有账号打开链接时，先登录，再提交加入申请，不重复创建账号。
- 同一个用户在同一工作区最多只能有一条待审核申请。已有有效成员或待审核申请时，再次申请返回清晰的冲突提示。
- 审核状态为待审核、已批准、已拒绝。审核人可填写拒绝原因。拒绝保留账号和申请记录，用户之后可凭仍有效的邀请链接重新申请。
- 批准时创建正式工作区成员关系。批准前，申请人没有该工作区的成员身份和访问权限。已有登录会话需要切换或重新登录工作区，使用现有的工作区切换流程。
- 批准后沿用当前权限模型，不自动分配角色。工作区管理员再通过现有成员角色管理功能授权。若产品希望批准即获得基础权限，应另行定义默认成员角色。
- 待审核申请放在独立的申请列表中。现有成员 `pending` 继续表示等待本人接受按邮箱发出的邀请。

### 注册限制

- 保留“数据库中还没有用户时，首位用户无邀请凭证完成平台初始化”的流程。
- 其余注册必须提供有效邀请 token。缺失、错误、过期和撤销的 token 均拒绝注册。
- 已注册账号不走新用户注册分支，登录后使用邀请 token 提交申请。

## 状态流转

```text
邀请链接
可用 ──到期──> 已过期
可用 ──管理员删除──> 已删除

加入申请
待审核 ──批准──> 已批准 ──创建正式成员关系
待审核 ──拒绝──> 已拒绝
已拒绝 ──通过有效链接重新申请──> 新的待审核申请
```

## 数据模型

### `WorkspaceInvitationLinkRecord`

归属 `workspace` 域，表位于 `organization` schema。

建议字段包括：

- `id`：UUID 主键。
- `workspace_id`：工作区外键。
- `created_by_user_id`：创建人外键。
- `token`：高熵注册链接 token，供有邀请查看权限的工作区成员持续查看并复制。
- `token_hash`：高熵 token 的 SHA-256 摘要，唯一索引，用于公开入口校验。
- `expires_at`：带时区的失效时间。
- `revoked_at`：旧版本撤销状态的兼容字段；新删除操作使用 Base 软删除字段。
- Base 审计与软删除字段。

邀请管理列表持续返回注册链接 token，管理员可随时查看和复制。创建响应也返回 token，便于创建后立即分享。删除链接使用 Base 软删除字段，保留申请记录的来源关联。
迁移前创建的邀请只保存了 token 摘要，原 token 无法从摘要恢复；升级后这些旧记录的 token 为空，旧链接仍可按原规则使用。新建链接会持续回显 token。

### `WorkspaceJoinRequestRecord`

归属 `workspace` 域，独立保存注册链接申请，避免复用 `joined_at is None` 的待接受邀请语义。

建议字段包括：

- `id`、`workspace_id`、`user_id`、`invitation_link_id`。
- `status`：`pending`、`approved` 或 `rejected`。
- `reviewed_by_user_id`、`reviewed_at`、`review_note`。
- Base 审计与软删除字段。

数据库增加“每个工作区、每个用户最多一条待审核申请”的部分唯一索引，以及按工作区和状态查询的索引。申请记录保留终态，供列表、审计和链接人数统计使用。

批准申请时在同一事务创建 `WorkspaceMemberRecord`，设置 `joined_at`，并将邀请链接创建人写入现有邀请来源字段。原有成员表不增加审批状态字段。

新模型登记到 [database/registry.py](/Users/xianglei/Documents/develop/code/python/AgentOS/database/registry.py:1)，新增显式 Alembic upgrade/downgrade。删除使用软删除，不物理删除邀请历史。

## API 草案

新建的 JSON 接口沿用 `{data, error, request_id}` 响应外壳。现有 `POST /api/auth/register` 保持 `AuthResponse` 响应形状，只扩展注册请求中的邀请 token 字段，避免改动现有认证响应契约。

| 方法与路径 | 权限 | 用途 |
| --- | --- | --- |
| `POST /api/workspaces/{workspace_id}/invitation-links` | `member.invite` | 创建链接，传入 `expires_at`，返回注册链接 token |
| `GET /api/workspaces/{workspace_id}/invitation-links` | `member.invite` | 分页读取链接、token、状态和申请人数 |
| `DELETE /api/workspaces/{workspace_id}/invitation-links/{link_id}` | `member.invite` | 软删除链接并使其失效 |
| `POST /api/workspace-invitations/preview` | 公开 | 传入 token，返回工作区展示名和失效时间 |
| `POST /api/auth/register` | 公开 | 普通新用户注册必须携带 `invitation_token`，注册并创建待审核申请 |
| `POST /api/workspace-invitations/apply` | 登录用户 | 已有账号传入 token，创建待审核申请 |
| `GET /api/workspaces/{workspace_id}/join-requests` | `member.read` | 分页读取申请，支持按审核状态筛选 |
| `POST /api/workspaces/{workspace_id}/join-requests/{request_id}/approve` | `member.review` | 批准并创建正式成员关系 |
| `POST /api/workspaces/{workspace_id}/join-requests/{request_id}/reject` | `member.review` | 拒绝申请并记录可选原因 |
| `GET /api/users/me/workspace-join-requests` | 登录用户 | 让申请人查询自己的申请状态和拒绝原因 |

创建链接的请求仅接收失效时间。链接申请数由后端统计，不能由前端维护或传入。

## 权限和安全

- 新增 `member.review` 权限用于审核申请，写入 `authorization/catalog.py`，由显式迁移同步已有数据库权限目录。管理员系统角色拥有该权限，普通自定义角色按权限目录授权。
- 创建、列表和删除沿用 `member.invite`。加入申请列表沿用 `member.read`。新增工作区 API 函数在 `authorization/endpoints.py` 登记权限映射。
- token 使用 `secrets.token_urlsafe(32)` 生成，数据库保存原始 token 和 SHA-256 摘要。只有具备 `member.invite` 权限的成员可从管理列表获取 token。公开接口通过 JSON 请求体接收 token，应用日志不记录请求体或完整注册链接。
- 每次预览、注册和申请都重新校验 token、工作区状态和失效时间。预览成功不代表后续提交仍有效。
- 公开预览仅返回工作区显示名称和失效时间。token 无效或已过期时返回统一业务错误，不返回数据库标识或内部记录。
- 所有截止时间使用 UTC 带时区 datetime。前端按本地时区显示。

## 事务和并发

- 注册用户和创建加入申请放在同一数据库事务中。用户唯一约束冲突沿用现有注册错误处理，事务失败时不留下孤立用户或申请。
- 提交申请前按 token 摘要锁定邀请链接行，再校验链接状态。撤销链接也锁定同一行，确保并发撤销和申请按事务顺序生效。
- 检查同工作区成员、待审核申请的重复情况时依赖唯一索引兜底，并把并发冲突转换为明确的 409 业务错误。
- 审核时锁定工作区和申请记录，验证申请仍为待审核状态。批准、成员创建和审核结果更新在同一事务提交，避免重复批准或产生半完成成员。
- 申请人数按 `invitation_link_id` 聚合不同 `user_id`，不维护易与申请记录失配的独立计数器。

## 前端改造

- 将工作区管理页的本地 `inviteLinks` 状态替换为链接列表 API。每次创建或发送邀请时设置失效时间，提供创建、持续查看、复制和删除操作，并展示链接状态与申请人数。
- 新增公开 HashRouter 路由 `/workspace-invite/:token`。页面先预览链接，再按新用户注册或已有用户登录分流。提交后显示“申请已提交，等待工作区审核”。
- 增加工作区申请审核列表，展示申请人、邮箱、提交时间和来源链接，支持批准、拒绝及填写拒绝原因。
- 申请列表的数据源独立于成员列表。现有 `pending` 成员仍显示为等待接受邀请。
- 增加个人申请状态入口，展示待审核、已批准和已拒绝结果。
- 清除工作区管理页中仅供演示的本地邀请与审批状态，避免生产 API 和本地状态同时作为真相来源。

## 验收标准

1. 具备 `member.invite` 的用户可连续生成多条链接，每条可设置不同失效时间。
2. 管理列表显示每条链接的可用或已过期状态，以及准确申请人数。
3. 删除链接后，新用户注册和已有用户申请均失败，已创建申请不受影响。
4. 有效链接可注册新账号并产生一条待审核申请。无 token 的非首位用户注册失败。
5. 有效链接可供已有账号申请加入，不会产生重复用户或重复待审核申请。
6. 申请审核前，申请人不能访问该工作区资源；批准后成为正式成员；拒绝后仍不能访问。
7. 只有具备 `member.review` 权限的用户可以批准或拒绝。非当前工作区申请、已处理申请和已停用工作区均被正确拒绝。
8. 重复提交、并发注册、并发撤销和并发审核不会产生重复申请、重复成员或计数错误。
9. 现有按邮箱邀请及 `pending` 接受流程保持原语义。

## 需要产品确认的规则

- 当前用户模型有 `email_verified` 标记，仓库中尚未找到注册链接的邮箱验证流程。建议确认申请审核是否接受未验证邮箱，或将邮箱验证纳入本期。
- 批准后是否保持“无角色、由管理员另行授权”的现有模式，或创建并自动分配一个最小权限的默认成员角色。
- 是否需要申请通过/拒绝的邮件通知。当前方案提供站内查询状态，不包含邮件发送。
