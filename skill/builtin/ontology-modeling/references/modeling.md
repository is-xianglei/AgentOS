# 建模与澄清

## 从一个实际场景开始

先找谁在什么条件下做什么、处理哪个对象，以及完成和失败各留下什么证据。
用 `get_canvas_elements` 按相关 `kind` 读取现有定义。结果不全时按 `offset`、`limit`
和 `total` 取余页。比如只查对象关系，传 `{"kind":"objects","nested_field":"relations"}`。

| 画布类别 | 检查重点 |
| --- | --- |
| 主体 actors、场景 scenarios | 谁参与、目标是什么、实际结果怎么验收。核对场景引用的主体、对象和行为。 |
| 对象 objects | 区分对象类型和实例。对象及 person、org 主体的 key_attribute 要指向已有属性的英文 name。字段有业务显示名和类型。 |
| 关系 relations（对象子项） | 从两端分别问“一个可以对应几个”。target 精确引用对象的 name。核对方向、基数和关系名，不因缺反向关系就自动补边。 |
| 行为 behaviors、事件 events | 行为核对主体、作用对象、触发和结果。事件 source 填 behavior、external、time 或已有行为名，核对携带字段及后续影响。 |
| 规则 rules、流程 processes | 明确适用目标、字段、单位、比较边界、条件分组和结果。核对步骤编号、分支起止与度量公式。 |

例如“员工归属部门”可能指当前归属，也可能包含历次调岗记录。若需保留历史，
先核对是否允许兼岗、按什么标识一次任职、如何判断生效期，再评估独立的任职记录对象。
不能仅根据“归属”一词决定关系基数。

## 核对决定

- 授权建模后，先查当前快照。历史指代或账本截断时用 `get_exploration_questions` 核对原问题、候选顺序、目标和答案。
- `raise_questions` 只登记问题。需要跟踪的新问题指定目标及字段，影响正确性时列为 blocking，改进建议列为 advisory。只向用户询问材料无法确定的关键决定。
- 用户明确更正时，先查账本，再按原题、级别和目标重新登记。这会重开问题并清除原答案，核实回执中的原 ID 后再记录新答案。
- `resolve_questions` 按原 ID 记录答复，画布仍需另行更新。用 `get_exploration_questions` 按 `question_id` 复查 `gate_issue`，已回答的题目也可能阻塞交付。

## 增量更新画布

先读取目标，用 `upsert_elements` 按类别批量提交改动。保留原 `id`，去掉投影字段
`canvas_kind`、`element_id`、`element_name`。省略未改字段。

- 只有 `objects.attributes`、`objects.relations`、`actors.attributes`、`behaviors.inputs`
  和 `processes.steps`、`processes.branches`、`processes.metrics` 按子项合并。
  改名或修改步骤编号时带上子项 `id`。删除单个子项传 `{"id":1,"_delete":true}`，传 `[]` 会清空整个列表。
- 其他数组整体替换。例如给状态 `enum` 增加选项、修改 `scenarios.steps` 或 `events.payload`，
  先读原列表，再提交包含保留项的完整列表。
- 删除整个元素用 `remove_elements`，先检查引用和授权范围。写入和删除均传最新
  `expected_canvas_version`。冲突后重读再合并，按回执复核实际字段和相连对象。
