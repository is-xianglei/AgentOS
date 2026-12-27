# Runtime SDK

## 建立连接

用 `import { connectApplicationRuntime } from '@agentos/application-runtime'`。
保留模板入口的端口监听。宿主在 iframe 加载后握手，避免在模块顶层等待连接。
在 React effect 内处理连接、异常和组件卸载，页面明确显示连接失败。

```tsx
useEffect(() => {
  let active = true
  connectApplicationRuntime().then(
    runtime => { if (active) setRuntime(runtime) },
    () => { if (active) setError('应用连接失败，请刷新重试') },
  )
  return () => { active = false }
}, [])
```

同一页面的组件共享连接。卸载时取消自己的订阅、忽略过期结果，避免关闭其他组件正在用的连接。
按 `runtime.identity.mode` 区分预览和正式环境，按 `runtime.capabilities` 核对可用范围。
出现 `issues` 时保留仍可用的功能，说明具体受限项。

## “应用请求格式或大小不正确”

SDK 1.0.0、1.0.1、1.1.0、1.2.0 会在发往宿主前检查整个请求。
若报 `invalid_payload` 且没有相应网络请求，优先核对首次加载或清空筛选后的参数。

- 可选字段没有值时省略键。`{ filters: undefined }` 会被拒绝，嵌套对象和数组也要检查。
- 用普通 JSON 对象、数组和有限数值。按契约转换日期，保留有意义的 `false`、`0` 和允许的 `null`。
  不要用真假值过滤或把未设置的参数统一改为 `null`。
- `signal`、`timeoutMs` 放在 SDK 调用的可选请求选项中，不能混进查询或动作参数。
- 普通消息含外层协议字段，最大 4 MiB，嵌套深度最多 24 层。超限时缩减字段、拆分请求。

若已收到服务端错误，核对返回的错误码、当前应用能力和发布版契约。排查时隐藏凭据、预览票据和业务数据。
