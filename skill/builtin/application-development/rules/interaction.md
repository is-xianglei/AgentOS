# 页面上下文与命令

## 上报当前页面

页面切换、选中对象或应用筛选后，调用 `runtime.context.update({ route, selected, filters })`。
`route` 是当前应用内路径。`selected` 每项传 `ontologyId`、`objectTypeId`、`instanceId`。
这是一次完整更新，省略选择和筛选会清空对应状态。只传必要标识和筛选，避免发送整行对象。
不要在每次渲染或动画帧上报。

## 注册 Agent 可调用的命令

在 V2 运行定义的 `ui_commands` 中增加命令。以下声明配套 `examples/ui-command.ts`。

```json
{
  "name": "app.navigate",
  "description": "切换概览或列表页面，清空原有筛选和选择",
  "input_schema": {
    "type": "object",
    "properties": { "view": { "type": "string", "enum": ["overview", "list"] } },
    "required": ["view"],
    "additionalProperties": false
  }
}
```

命令名在应用内唯一，`input_schema` 使用自包含的对象结构，不引用外部或本地 `$ref`。
仅对 `runtime.capabilities.uiCommands` 中的名称注册同名 `runtime.ui.onCommand` 处理器。
在 effect 清理时调用注册返回的注销函数，避免重挂后重复注册。

校验输入，完成页面操作并等待状态上报后再返回 `{ handled: true }`。
无法处理时返回 `{ handled: false, error }`。回执仅证明页面处理情况。
验证合法导航、非法参数和重复挂载，并检查用户下次发言携带的页面状态。
