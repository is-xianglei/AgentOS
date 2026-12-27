# 交付与验收

只推进到用户要求的阶段。

## 判定就绪

查看当前快照的质量检查结果。需要确认最新结果时，可用 `get_exploration_questions`
核对 `canvas_version`、`ready` 和 `blocking_count`。阻塞项为零时 `ready=true`。
即使未解决问题列表为空，缺少主体、同时缺少流程和场景等问题仍会阻塞交付。

检查覆盖业务边界、对象齐备、关系闭合、行为落位、状态闭环、规则定量、事件可追溯、
流程编排、疑问清零及场景验收。先处理会影响下游判断的阻塞项，建议项单独列出。
对已回答仍阻塞的问题，核对具体字段、规则文本和作用目标。

例如用户确认“单笔金额超过 5000 元且跨部门，需财务复核”。核对同一条规则同时保留
金额单位、严格大于、跨部门条件和复核要求。用等于 5000 元、超过但未跨部门、
超过且跨部门三个案例检查该条规则是否触发。其他审批规则另行核对。

## 文档和草稿

1. 质量门通过后按需调用 `generate_document`。仅在用户明确要求先出带缺陷文档时用
   `force=true`，列出遗留项。该选项不能跳过后续检查。
2. 用户确认文档版本且质量门通过后，将该文档回执的 `id` 作为 `generate_draft` 的
   `document_id`。重新生成会废弃旧的待应用草稿。用 `get_draft_detail` 分页核对
   created_items、skipped_items、warnings、conflicts，向用户说明影响。
3. 只应用 `status=pending` 且 `stale=false` 的草稿。部分应用只选择 created_items 中逐个核实的
   `target_id`。`dependency_ids` 只含直接依赖，逐层核对，缺少依赖时先确认范围。
   `conflicts` 记录生成时的全量冲突，核实所选范围是否仍有冲突。选择不明或范围内冲突未解决时停止。
4. `selected_ids` 省略或为空表示全选，不能用空数组表达“一个都不选”。部分应用只筛选结构，
   仍会保存完整画布和文档，整份草稿会标为 applied，余项不能再从该草稿追加应用。
   用户明确确认范围后才可请求 `apply_draft`，携带 `draft_id` 和 `confirm=true`，
   仍须通过工具审批。用 `applied_ids` 和 `applied_count` 核实实际变更。
   目标是本体编辑中的草稿版本，试跑与发布另外核实。

## 核实哪些内容可执行

场景、流程、role / system 主体及 approval / derivation 规则保留为业务说明。
constraint / validation 规则转换为禁用的函数，alert 规则和事件转换为静默的哨兵。
实际配置、启用和运行效果需另行核实，不能从生成成功推断审批、校验或告警已生效。
