import type { ApplicationRuntime } from '@agentos/application-runtime'

// 在 React effect 中注册并返回注销函数。切换视图时清空原筛选与选择。
export function registerNavigation(
  runtime: ApplicationRuntime,
  navigate: (view: 'overview' | 'list') => Promise<void>,
) {
  const name = 'app.navigate'
  if (!runtime.capabilities.uiCommands.some(item => item.name === name)) return

  return runtime.ui.onCommand(name, async ({ view }) => {
    if (view !== 'overview' && view !== 'list') {
      return { handled: false, error: '不支持该视图' }
    }
    await navigate(view)
    const page = { route: '/' + view, selected: [], filters: {} }
    await runtime.context.update(page)
    return { handled: true }
  })
}
