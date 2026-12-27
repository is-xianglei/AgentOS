# 保存与验证

## 开发主线

- 修改前核对编辑序号和 `has_unsaved_changes`。保存冲突时重新描述草稿、读取受影响文件，
  合并已有改动。中断后先核实结果，不盲目重复写入或保存。
- 一批修改完成后调用 `application_save_draft`。仅源码修改传 `{}`。需要更新
  `definition` 或 `ontology_release_ids` 时分别提交完整值，保留未修改的声明、命令和绑定。
- 核对 `changed_paths`、`deleted_paths` 和 `expected_edit_sequence`。下一批调用
  `application_wait_for_build` 并传回执的 `build_id`。排查已有失败时从草稿取
  `latest_build_id`。按 `next_action` 处理，匹配本次构建和编辑序号，只有 `succeeded`
  表示构建通过。预览可能仍显示上次成功的版本。

## 独立验收

需要派发 `verification` 时，确认已保存且无未保存改动。说明原始需求、变更路径、
构建信息和已知风险。验收代理仅检查分配的只读副本，不能接管开发卷或提交业务数据。
依赖已由平台准备。按需在副本运行 `deno task check`，需要核实打包时用
`deno task build --configLoader native`。记录实际退出码及证据。

## 页面检查

根据改动选取关键路径，区分源码审查、构建、预览交互和发布。检查初始加载、空数据、
无权限、失败重试、窄屏操作，按需核实清空筛选、键盘提交和页面状态同步。
确认错误对应的脚本来源和触发动作，`chrome-extension://` 指向浏览器扩展。
涉及业务动作时核对执行规则错误和运行时授权。用模拟回执验证表单时，明确说明没有验证实际写入。
无法检查浏览器或缺少相应权限时，列出未覆盖项，不把构建通过等同于业务验证通过。
