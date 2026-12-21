# 应用会话列表

- `GET /api/sessions` 只返回普通会话，沿用现有的会话读权限。
- `GET /api/applications/{application_id}/sessions` 返回该应用下当前用户可读的会话。开发会话仅应用开发者可见。正式运行会话保留创建时关联的发布版本，也可以查看仍可访问的历史发布版对话。
- 侧栏按应用的 `current_version_id` 判断应用状态。值为空时显示“开发中”，有正式版本时显示“已发布”。已发布的应用可以同时有开发中的新草稿。
- 应用会话响应里的 `metadata.mode` 表示会话用途，`development` 用于开发，`production` 用于正式运行。`metadata.application_version_type` 表示会话关联版本当前是 `draft` 还是 `release`。草稿发布后，原开发会话保留 `development`，版本状态更新为 `release`。
