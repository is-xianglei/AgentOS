# 建模与澄清

## 从一个实际场景开始

先找谁在什么条件下做什么、处理哪个对象，以及完成和失败各留下什么证据。
用 `get_canvas_elements` 按 `kind` 和 `element_name` 或 `element_id` 精确查询。
收到 `unchanged` 表示同轮已读且内容不变，复用前文。仅在原结果截断时使用 `include_unchanged=true`。
用 `get_canvas_diagnostics` 定位具体问题和候选引用。结果不全时按 `offset`、`limit`
和 `total` 取余页。比如只查对象关系，传 `{"kind":"objects","nested_field":"relations"}`。

| 画布类别 | 检查重点 |
| --- | --- |
| 主体 actors | 用 `kind` 区分人员、组织、角色和系统。将身份与业务定义写入 `description`，职责逐项写入 `responsibilities`。 |
| 对象 objects | 区分对象类型和实例。对象及 person、org 主体的 key_attribute 要指向已有属性的英文 name。字段有业务显示名和类型。 |
| 关系 relations（对象子项） | 从两端分别问“一个可以对应几个”。target 精确引用对象的 name。核对方向、基数和关系名，不因缺反向关系就自动补边。 |
| 行为 behaviors | 写清 `trigger`、`actor`、`object`。在 `inputs` 列出参数名、显示名、类型、必填性和约束。用 `constraints` 记录前置条件，`outcome` 说明字段赋值、状态和关系变化。 |
| 事件 events | 已知来源行为时 `source` 填行为技术名。时间和外部触发使用 `time`、`external`。历史 `behavior` 仅表示来源类别。用 `description` 说明监听对象、条件和扫描周期，`payload` 列出携带字段，`consequences` 写清后续影响和参数来源。 |
| 规则 rules | 约束、校验与审批的 applies_to 指向触发规则的行为名。只展示判断结果时用对象的布尔派生属性。statement 保留比较边界、单位、条件分组和结果。校验写明失败提示，计算写明目标属性和公式，审批区分条件审批与全部送审。 |
| 流程 processes | 明确业务目标 `goal`、触发条件 `trigger`、涉及对象 `objects` 和验收结果 `expected_outcome`。梳理步骤、正常与异常路径、产出度量。 |
| 场景 scenarios | 用一个具体情境验证业务目标。核对参与主体、对象、行为、步骤和预期结果，可通过 `process_ref` 引用流程的技术名。 |

所有模型用稳定技术名 `name` 相互引用，业务名称放入 `display_name`。只写有依据的定义。
先按类别分批写入对象、主体，再让行为、事件和规则引用已有模型。最后核对流程与场景。
只有现有业务确实包含可复用的多步过程才建流程，不要求每类都有内容。

## 流程和场景验收

- 流程至少包含起点和终点两个步骤。正整数 `seq` 唯一并决定顺序，`id` 用于后续修改。
  步骤写 `name`，必要时补充 `description`、`inputs` 和 `outputs`。有绑定的
  `actor`、`behavior` 必须存在且相符。没有系统行为的线下步骤按事实记录。
- 场景用 `goal` 写明本次验收目的。沿用流程主路径时只需挂接流程，步骤和分支留空，
  可继承流程结果。独立路径用字符串列表 `steps`，列全 `actors`、`objects`、`behaviors`
  和 `expected_outcome`，确保每个行为的主体和对象都在场景内。历史行为清单可逐步补齐。
- `branches` 每项明确 `from_step`、`condition` 和 `to_step`。流程端点用步骤序号或唯一名称，
  流程分支的 `kind` 可为 `normal` 或 `exception`。场景端点用从 1 开始的本场景步骤位置。
  结束用 `null`。单条条件分支保留顺序主路，多条则写全去向。检查每步能到达且存在结束路径。
- 有明确验收指标才写 `metrics`。每项给出 `name`、`display_name`、`formula` 和
  `source_objects`，已确认的目标值写入 `target`，统计范围和单位可在 `description` 中说明。

例如“员工归属部门”可能指当前归属，也可能包含历次调岗记录。若需保留历史，
先核对是否允许兼岗、按什么标识一次任职、如何判断生效期，再评估独立的任职记录对象。
不能仅根据“归属”一词决定关系基数。

例如用户要求“请假待审批超过 24 小时就提醒审批人”。核对计时起点、如何找到该单的
审批人、扫描频率和是否重复提醒。用已确认的状态值、时间字段和收件人字段描述条件与响应。
时限不等于扫描频率。用户只说明要监测时，不自行增加发送通知或修改数据的动作。

## 绑定业务含义

- 一个实体承担多个角色时，用主体的 `object_ref` 指向对象技术名，主体仅补充职责。
- 已确认两端描述的是同一事实时，在反向关系填写 `inverse_of`，引用对端原关系名并核对相反基数。多个不同事实可以共享相同端点。
- 迁移用 `state_property` 绑定对象上实际承载该业务状态的属性。多个枚举匹配时核实含义。不要靠改名、移位、删除属性试错。
- 规则的 `applies_to` 使用技术名，动作校验绑定行为，派生绑定对象。派生结果明确写入 `computed_property`。保留业务原文及错误提示，确认过的执行表达式填 `expression`，当前对象使用 `object.属性`，行为输入使用 `params.参数`。无依据时留待澄清。
- 同一风险的预警规则用 `event_ref` 关联事件，事件的 `response_actions` 列出需要响应的行为技术名。仅监控时显式传空数组。不确定是否响应时先澄清。持续满足的首次触发由 on_enter 处理。
- 需要验证改动时用 `preview=true` 预览增删，核对阻塞变化后再提交。预览不会推进版本。

## 核对决定

- 授权建模后，先查当前快照。历史指代或账本截断时用 `get_exploration_questions` 核对原问题、候选顺序、目标和答案。
- `raise_questions` 只登记问题。需要跟踪的新问题指定目标及字段，影响正确性时列为 blocking，改进建议列为 advisory。只向用户询问材料无法确定的关键决定。
- 用户明确更正时，先查账本，再按原题、级别和目标重新登记。这会重开问题并清除原答案，核实回执中的原 ID 后再记录新答案。
- `resolve_questions` 按原 ID 记录答复，画布仍需另行更新。用 `get_exploration_questions` 按 `question_id` 复查 `gate_issue`，已回答的题目也可能阻塞交付。

## 增量更新画布

先读取目标，用 `upsert_elements` 按类别批量提交改动。保留原 `id`，去掉投影字段
`canvas_kind`、`element_id`、`element_name`。省略未改字段。

- `objects.attributes`、`objects.relations`、`actors.attributes`、`behaviors.inputs`、
  `processes.steps` 和流程、场景中的结构化 `branches`、`metrics` 按子项合并。
  改名、修改步骤编号或分支起点与条件时带上子项 `id`。删除单项传 `{"id":1,"_delete":true}`。
  显式 `[]` 清空整个列表。场景的旧文本分支和指标只在收到新文本列表时整体替换文本部分。
  只提交结构化增量不会移除旧文本。需要全部转换时，核对完整内容后在同一批中先清空再写入。
- 其他数组整体替换。例如给状态 `enum` 增加选项、修改 `scenarios.steps` 或 `events.payload`，
  先读原列表，再提交包含保留项的完整列表。
- 删除整个元素用 `remove_elements`，先检查引用和授权范围。写入和删除均传最新
  `expected_canvas_version`。冲突后重读再合并，按回执复核实际字段和相连对象。
