# Hyperreal 注册邀请邮件

拥有 `member.invite` 权限的成员可以通过「邀请成员」填写姓名和邮箱，生成注册链接并通过 SMTP 发送。
「邀请链接与加入审核」也支持只生成链接。

收件人打开链接后可注册并提交加入申请，已有账号也可登录后申请。管理员审核通过后，申请人才会加入工作区。
链接沿用工作区邀请的规则，可以转发，邮件发送本身不会验证申请账号的邮箱。

HTML 样式维护在 [注册邀请模板](../workspace/templates/registration_invitation.html)。邮件同时提供纯文本版本，
主要按钮、失效时间和可复制的注册链接在关闭邮件图片时仍可读取。

## SMTP 配置

使用部署环境提供的 SMTP 服务。在本地开发时，可在 `.env` 填写如下配置并重启后端。

| 配置键 | 用途 |
| --- | --- |
| `AGENTOS_PUBLIC_BASE_URL` | 收件人能够访问的 Hyperreal 前端地址。邮件会在此地址下生成 `/#/workspace-invite/{token}`。 |
| `AGENTOS_SMTP_HOST` | SMTP 服务的主机名。 |
| `AGENTOS_SMTP_PORT` | 服务端口。STARTTLS 常用 587，隐式 TLS 常用 465。 |
| `AGENTOS_SMTP_SECURITY` | `starttls` 或 `tls`，按服务商配置选择。 |
| `AGENTOS_SMTP_FROM_EMAIL` | SMTP 服务允许使用的发件邮箱。 |
| `AGENTOS_SMTP_USERNAME`、`AGENTOS_SMTP_PASSWORD` | 使用认证时两项均填写。无需认证的中继可同时留空。 |
| `AGENTOS_SMTP_TIMEOUT_SECONDS` | SMTP 客户端操作的超时时间，默认 10 秒。 |

本地无 SMTP 配置时仍可使用只生成链接的流程。请仅将真实凭证保存到本地配置或部署环境。

使用 163 邮箱时，主机填 `smtp.163.com`，端口填 `465`，加密方式填 `tls`。
SMTP 用户名填完整邮箱地址，密码填邮箱设置中生成的客户端授权码。

## 发信结果

`POST /api/workspaces/{workspace_id}/invitation-links/email` 接收 `email` 和带时区的
`expires_at`，以及用于邮件称呼的可选 `recipient_name`。姓名去除首尾空白后最长 128 字符。
有效期沿用注册链接的 7 至 90 天限制。链接先提交到数据库，之后才联系 SMTP 服务。

- `email_status=sent` 表示 SMTP 发送调用成功，收件结果取决于后续投递。
- `email_status=failed` 表示发送未确认成功。链接已保存，管理员可复制 `registration_url` 手动分享。
- `INVITATION_EMAIL_NOT_CONFIGURED` 表示发信所需配置缺失或不完整，本次不会创建注册链接。
- `WORKSPACE_MEMBER_EXISTS` 表示收件人已加入当前工作区或已有待接受的成员邀请，本次不会创建注册链接。

该流程有明确的前台发信结果，不做后台重试。每次提交都会创建新链接，若需要使旧链接失效，可在工作区撤销。
