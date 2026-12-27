# 表单与沙箱

工坊预览和发布页的 iframe 与响应头 CSP 都包含 `allow-forms`，允许浏览器派发
`submit` 事件。CSP 的 `form-action 'none'` 禁止向任何地址原生提交，业务动作必须通过 SDK。

- 复用模板的字段、输入和按钮组件。使用 `<form>` 时在 `onSubmit` 开头同步调用
  `event.preventDefault()`，在异步操作前读取表单并校验。提交按钮用 `type="submit"`，
  其他按钮明确写 `type="button"`。不要嵌套表单，不要调用 `form.submit()`。
  模板的 `edit-form` 和 `Questionnaire` 都可用这种方式处理提交。
- 也可使用带可访问名称的 `role="form"` 容器和 `type="button"` 按钮。
  保存前显式校验，名称、必填项和错误要能被辅助技术读取。
- 需要回车确认时，只处理适用的单行输入，跳过输入法组合和多行编辑。
  点击和回车共用同一逻辑，见 `examples/filter-form.tsx`。清空筛选要通知列表和聚合一同刷新。

验证空值和格式错误、键盘访问、取消、重复点击以及失败后保留输入的行为。
预览仅验证输入及待提交参数，明确提示业务动作需在正式环境操作。
