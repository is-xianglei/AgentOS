import type { ActionInput, ApplicationRuntime, Payload } from '@agentos/application-runtime'

// 由用户提交事件调用。新操作生成 UUID，同一操作重试时沿用已保存的 ID 与参数。
export async function submitAction(
  runtime: ApplicationRuntime,
  ontologyId: string,
  actionId: string,
  clientRequestId: string,
  parameters: Payload,
  targetInstanceId?: string,
) {
  if (runtime.identity.mode !== 'production') {
    throw new Error('开发预览仅可检查表单，不能提交业务动作')
  }
  const scope = runtime.capabilities.ontologies.find(item => item.ontologyId === ontologyId)
  if (!scope?.actions.some(item => item.actionId === actionId)) {
    throw new Error('当前应用无法执行该动作')
  }

  const input: ActionInput = { clientRequestId, parameters }
  if (targetInstanceId !== undefined) input.targetInstanceId = targetInstanceId
  const api = runtime.ontology(ontologyId)
  const result = await api.actions.run(actionId, input)
  // 保存 logId，后续查询用 api.actions.getStatus(actionId, result.logId)。
  return result
}
