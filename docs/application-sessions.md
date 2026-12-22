# 应用会话列表

- `GET /api/sessions` 只返回普通会话，沿用现有的会话读权限。
- `GET /api/applications/{application_id}/sessions` 返回该应用下当前用户可读的会话。开发会话仅应用开发者可见。正式运行会话保留创建时关联的发布版本，也可以查看仍可访问的历史发布版对话。
- `GET /api/applications/session-groups` 一次返回当前工作区内有可读会话的应用分组。每组包含 `application`、全部 `sessions` 和 `session_count`。每组会话按最近活跃时间倒序排列。没有可读会话的应用不会出现在分组响应中，仍可从应用列表选择并新建会话。
- 分组内每条会话的 `metadata.application_version_id` 和 `metadata.application_version_number` 指向该会话关联的版本。关联版本还未编号时，版本号为 `null`。应用对象的 `current_version_id` 则指向应用当前的发布版本。
- 应用会话响应的 `metadata.mode` 表示会话用途，`development` 用于开发，`production` 用于正式运行。`metadata.application_version_type` 表示会话关联的版本是 `draft` 还是 `release`。
