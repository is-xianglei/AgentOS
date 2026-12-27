---
name: application-development
description: 在应用工坊规划、开发、排查或验收自定义应用草稿。涵盖页面设计、本体查询、表单动作、Agent 交互、预览和构建。不用于操作正式应用。
---

# 应用工坊开发规范

开发主线以 `application_describe_draft` 返回的草稿、绑定和版本为准。
规划只读，独立验收只查已保存的副本。预览禁止执行业务动作。
SDK 请求省略未设置的可选字段，显式传 `undefined` 会导致发送前校验失败。
开发提交、检索或问卷功能时先查 `rules/forms.md`。宿主沙箱限制优先于模板中的原生提交示例。

按任务选读，例如 `SkillResource(skill_name="application-development", relative_path="rules/runtime.md")`。
独立读取可同批发起，复用已核实且未变化的内容。

| 任务 | 规则 | 示例 |
| --- | --- | --- |
| 建站、首页、数据看板 | [页面设计](rules/website.md) | |
| SDK 连接、请求格式错误 | [运行时](rules/runtime.md) | |
| 本体绑定、筛选、关系、指标 | [数据契约](rules/ontology.md) | [列表](examples/object-list.ts)、[聚合](examples/aggregate.ts) |
| 检索、问卷、校验、回车、提交无响应 | [表单](rules/forms.md) | [筛选表单](examples/filter-form.tsx) |
| 创建、更新、审批与重试 | [业务动作](rules/actions.md) | [提交](examples/action-submit.ts) |
| Agent 导航、选中对象 | [页面命令](rules/interaction.md) | [注册命令](examples/ui-command.ts) |
| 新增或修改页面区块 | [增量预览](rules/preview.md) | |
| 依赖变动或安装失败 | [依赖](rules/dependencies.md) | |
| 保存、排查构建、独立验收 | [验证](rules/verification.md) | |

涉及组件时用 `Read` 读取草稿的 `ui_skill.entry`，按需查模板示例和导出。旧工程没有该入口时沿用原组件约定。
