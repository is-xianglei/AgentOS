# 业务动作

在 V2 运行定义的相应本体下声明 `actions: [{ action_id }]`。按绑定的发布版契约核对目标实例、
参数名称和类型。动作 ID 和对象类型 ID 不可互换。参数名以实际动作契约为准。

检查动作签名的 `execution_rule_error`。有错误时说明哪个动作需要修复，避免将它加入可提交的
动作声明。审批只决定是否允许执行，创建对象还需要启用创建规则并配置属性映射。

仅在正式环境、当前动作出现在该本体的 `capabilities` 且用户明确提交后调用
`api.actions.run(actionId, { clientRequestId, parameters })`。需要作用于某个实例时传
`targetInstanceId`。不从组件挂载、数据刷新或页面命令中自动触发写操作。

- 每次新操作生成一个 UUID 作为 `clientRequestId`。提交期间禁用按钮，保留请求参数和 ID。
- 同一会话对同一操作重试，复用原 ID 和原参数。更改参数属于新操作，重新确认。
  超时不代表失败，结果不明时先核实，避免跨会话或跨版本盲目重提。
- 收到 `logId` 后用同一会话的 `api.actions.getStatus(actionId, logId)` 查状态。
  `pending` 待审批，`executing` 执行中，`rejected` 已拒绝，`failed` 失败。
  只有 `success` 可显示动作成功，随后刷新相关数据。外部送达需另有凭据。

验收时用模拟回执检查各状态、重复点击、审批后刷新和异常恢复，不对真实对象试写。
