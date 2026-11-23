# SSE 产出者归属设计（删除 actor）

> 状态：已实现（76c2386、5a6350b、331898e）。
> 基线：分支 feature/unify-llm-client，HEAD 4a505a1。文中关于现有代码的 file:line 都以这个基线为准；
> 实现后与原稿的差异已回写正文，逐条见第 16 节「实施记录」。
> 决定 D1～D14 已拍板，正文据此展开；第 15 节各项已于 2026-11-23 确认并实施。
> 前端指 console 仓库，路径相对其根目录。

## 1. 背景与结论

现状：11 种事件（turn_start、turn_end、block_start、block_stop、thinking_delta、text_delta、tool_use、
tool_result、interaction_request、error、workflow_progress）每帧平铺 `actor = {role, name, run_id?, agent_id?}`，
turn_start 另带 task、team（core/events.py:23-28、68-109、305-466）。问题：

- 主线帧每帧重复 `{"role":"orchestrator","name":"orchestrator"}`。主 Agent 与 Workflow 编排者共用
  ORCHESTRATOR_ACTOR（core/events.py:113）。
- 子运行和发起它的工具调用之间没有链接。前端按 actor 作用域找工具卡，缺 actor 时退回「全局唯一候选」
  （src/utils/sse-reducer.ts:220-251）。
- reducer 与增量合并器的定位键是四元组 (role, name, run_id, agent_id)（core/run_state.py:56-58、
  core/delta_coalescer.py:26-32）。其中 name 带 wf- / delegate- 前缀且会截断（runtime/workflow.py:116-128、
  harness/adapters/tools/builtin/agent.py:29-31），不适合当显示名。
- 队友激活流只有一个产出者，actor 纯属冗余；TeamRef 只构造一处，is_lead 恒为 false。

结论：

- 主线帧不带归属（D1）。
- 子运行帧统一包进 `subagent_event` 外层，外层带 parent_id、sub_run_id、agent_id、agent_name（D2、D5）。
- 父卡：Agent 子代理挂主线 tool_use，Workflow 成员挂 workflow_progress 成员节点（D3）。
- 事件名、块、sequence、边界帧、续播都不变，只换归属规则（D4）。
- 内部 Actor 保留给 Hook 与工具网关；StreamEvent 改持有归属值，线路包装只在 to_dict 一处完成（D11）。

### 业界对照

| 项目 | Workflow 有无主入口 | 成员/子代理在流里 | 挂父工具调用的字段 |
|---|---|---|---|
| HugAgentOS | Workflow 不进流 | 子代理装进 subagent_event，主 Agent 不带归属 | parent_tool_id |
| DeerFlow 2.x | 有，就是主 Agent | 子代理是工具附属（不能嵌套、不能提问） | task_id（= 父 tool_call_id） |
| LangGraph 新协议 | 图即根 | 子图节点，每帧 namespace | cause.tool_call_id |
| Google ADK | Workflow 即根 | 平级节点，每帧 author/branch | branch 末段 @call_id |
| Microsoft Agent Framework | Workflow 即根 | executor，每帧 executor_id | 无 |
| Agno | Workflow 即根 | 步骤内独立 run | 只到 run 级 parent_run_id |
| Dify / Coze / FastGPT / Flowise | 无 | 节点卡，开始/结束两端标注 | Dify parent_id、FastGPT parentId |
| LobeHub | 群组有 supervisor | 成员经工具调用接活 | parentToolCallId |

三条共识：

1. 子代理挂父工具调用是成熟做法。DeerFlow 2.x 的前提（不能嵌套、不能提问）与本项目一致。
2. 固定流程的 Workflow 在业界一般没有主入口 Agent。本项目按已定决策把编排者当主线、成员挂成员卡，
   形状接近 Dify / FastGPT 的「节点卡 + parent_id」。
3. 多个产出者并发时，帧要能逐帧区分，这由外层父键承担。

## 2. 术语

| 术语 | 含义 |
|---|---|
| 主线 | 本条流的主产出者：主 Agent 回合里是主 Agent，Workflow 回合里是编排者，队友激活流里是该队友（D1） |
| 子运行 | `SubAgentRunner.run` 的一次执行（runtime/subagent.py:570-760），包括 Agent 工具派的内置子代理、委派的自建 Agent 和 Workflow 成员。一次执行对应一条 subagent_runs 记录 |
| sub_run_id | 子运行标识 `run-{subagent_runs.id}`，由 `subagent_run_key` 生成（core/events.py:116-118）。续跑重跑会建新记录，所以是新的 sub_run_id |
| 父卡 | 子运行挂靠的主线帧。Agent 子代理挂主线 tool_use，Workflow 成员挂 workflow_progress 成员节点 |
| 成员卡 | Workflow 成员的父卡，即 phase=member 的 workflow_progress 节点。不为成员合成工具卡（D3） |
| 父键 | 外层字段 `parent_id`。Agent 子代理取父调用的 tool_use id，Workflow 成员取 `member:{agent_id}`，两者都等于 subagent_runs.tool_use_id |
| 归属值 | StreamEvent 持有的内部和类型：主线 `MAIN`（单值枚举 `MainLine` 的唯一取值），或 `SubRun(parent_id, sub_run_id, agent_id, agent_name)`（D11） |
| 收口 | reducer 把子运行置为 in_turn=false。子运行自己的 turn_end / error，或 D8 规定的 run_end / run_resumed 触发 |

## 3. 线路格式

帧的外壳不变：`data: <JSON>\n\n`，心跳 `: heartbeat`（core/sse.py）。下面只写 JSON 本体。

### 3.1 主线帧

主线帧删掉 actor 键，其余字段与键序不变（D1）。turn_start 不再带 task、team。

| 流 | 改前 actor | 改后 |
|---|---|---|
| 主 Agent 回合 | `{"role":"orchestrator","name":"orchestrator"}` | 无 |
| Workflow 回合的编排者 | 同上（runtime/workflow.py:365、405-421、630、954、964） | 无 |
| 队友激活流 | `{"role":"teammate","name":<成员名>,"run_id":…}`，turn_start 另带 task、team（runtime/teammate.py:329-335） | 无。身份从 team_activation 的 member 取（runtime/team.py:146-153） |

改前：

```json
{"type":"text_delta","session_id":7,"actor":{"role":"orchestrator","name":"orchestrator"},"sequence":12,"block":{"index":0},"text":"我先查一下"}
```

改后（示意）：

```json
{"type":"text_delta","session_id":7,"sequence":12,"block":{"index":0},"text":"我先查一下"}
```

没有 actor 的帧本来就不变：session_ready、task_snapshot、tool_sources、input_claimed、run_started、run_end、
run_snapshot、input_queued、run_switched、stream_error、team_activation、team_lead_turn。run_resumed 只改水位字段名（3.4）。

### 3.2 subagent_event 外层

子运行的每一帧都换成同一个外层，原载荷平铺在外层字段之后（D2）。键序在 `StreamEvent.to_dict` 里固定，
就是下表的顺序。

| 字段 | 类型 | 说明 |
|---|---|---|
| type | `"subagent_event"` | 固定值 |
| sub_type | string | 原事件名，取值见下 |
| session_id | int | 与主线帧相同 |
| sequence | int | 由事件总线注入，与主线共用一套编号 |
| parent_id | string | 父键（第 2 节）。每帧都带 |
| sub_run_id | string | `run-{subagent_runs.id}`。每帧都带 |
| agent_id | int \| null | 数据库 Agent 主键。内置子代理为 null，键照样输出 |
| agent_name | string | 显示名：数据库 Agent 取 agents.name 原文，内置子代理取 agent_type 值（15.1 第 4 条） |
| task | string | 只有 sub_type=turn_start 带，值是子运行收到的完整 prompt |
| block / tool / usage / error / text / stop_reason | 同主线 | 原载荷，字段名、形状与键序与主线同名事件逐字相同 |

sub_type 全集：turn_start、turn_end、block_start、block_stop、thinking_delta、text_delta、tool_use、tool_result、error。

不允许出现在子运行里的类型：

| 类型 | 为什么不会出现 | 构造期拦截 |
|---|---|---|
| interaction_request | 子代理与成员不能发起人工交互（harness/adapters/reviewers/policy_reviewer.py:73-91） | `StreamEvent.__post_init__` 遇到 SubRun 抛 ValueError |
| workflow_progress | 只由编排者产出（runtime/workflow.py:331-377） | 同上 |
| 会话级帧、边界帧、合成帧 | RuntimeEvent、RunEvent 和跟随方拼的 dict 都没有归属参数 | 接口形状本身做不到 |

子运行的 error 恒为终止帧：唯一的发出点是 SUBAGENT_RUN_FAILED，fatal=true（runtime/subagent.py:728-735）。
`__post_init__` 同时规定 SubRun 搭配 error 时 fatal 必须为 true，SubRun 的 turn_start 必须带 task、其他 sub_type
不得带，主线帧不得带 task；origin 不是 MainLine / SubRun（如误传内部 Actor）时抛 TypeError（15.1 第 9 条）。

示意（内置 Explore 子代理开场、正文、结束）：

```json
{"type":"subagent_event","sub_type":"turn_start","session_id":7,"sequence":15,"parent_id":"toolu_01A","sub_run_id":"run-31","agent_id":null,"agent_name":"Explore","task":"找出所有读取 actor 的模块"}
{"type":"subagent_event","sub_type":"text_delta","session_id":7,"sequence":17,"parent_id":"toolu_01A","sub_run_id":"run-31","agent_id":null,"agent_name":"Explore","block":{"index":0},"text":"正在检索"}
{"type":"subagent_event","sub_type":"turn_end","session_id":7,"sequence":30,"parent_id":"toolu_01A","sub_run_id":"run-31","agent_id":null,"agent_name":"Explore","usage":{"input_tokens":812,"output_tokens":95,"cache_creation_input_tokens":0,"cache_read_input_tokens":0},"stop_reason":"end_turn"}
```

示意（Workflow 成员「审稿人」的工具调用）：

```json
{"type":"subagent_event","sub_type":"tool_use","session_id":7,"sequence":44,"parent_id":"member:12","sub_run_id":"run-102","agent_id":12,"agent_name":"审稿人","block":{"index":1},"tool":{"id":"toolu_9","name":"Read","input":{"path":"README.md"}}}
```

### 3.3 父卡

| 子运行来源 | 父卡帧 | 父卡上的键 | parent_id 取值 | 父卡收尾帧 |
|---|---|---|---|---|
| Agent 工具（内置或委派） | 主线 tool_use | `tool.id` | 同一个字符串 | 主线 tool_result（同 tool.id） |
| Workflow 成员 | workflow_progress phase=member status=running | 新增 `member_id` | `member:{agent_id}` | 同一节点的 status=done / failed |

Agent 工具：tool.id 是装配器唯一化之后的 ID（runtime/stream_assembler.py:178-187），同一个值落进 assistant
消息（runtime/step.py:41-48、runtime/lead_loop.py:272-287），作为 tool_use_id 交给网关（runtime/tool_execution.py:212-226），
经 `ToolContext.call` 传给 Agent 工具（tools/actions.py:663、harness/adapters/tools/builtin/agent.py:297-305），
最后写进 subagent_runs.tool_use_id（team/service.py:1155-1163）。`SubAgentRunner.run` 里的 `parent.tool_use_id`
就是 parent_id。主 Agent 续跑时，本回合已落库的 tool_use id 先登记（runtime/lead_loop.py:238-242），新调用不会与
历史 ID 重复；重跑的悬空调用沿用原 ID，父卡是上一次执行发出的那一帧。

Workflow 成员：成员不经工具调用、不进账本，也不在消息历史里，所以不合成工具卡（D3）。父卡是成员节点，
`member_id` 取 `member_call(turn_id, agent_id).tool_use_id`（runtime/workflow.py:131-133），与 subagent_runs.tool_use_id
同源。`WorkflowProgressInfo.__post_init__` 规定 member 阶段必须带 member_id，其他阶段不得带（core/events.py:283-290 加一条）。
配置期失败的成员（runtime/workflow.py:255）只有 agent_id，同样算得出 member_id。routing done 带被选成员的 agent_id，
但它不是 member 阶段，不带 member_id。

示意：

```json
{"type":"workflow_progress","session_id":7,"sequence":5,"progress":{"phase":"member","status":"running","agent_id":11,"member_name":"撰稿人","ordinal":1,"total":2,"member_id":"member:11"}}
```

### 3.4 sub_run_watermarks

run_resumed 的 `actor_watermarks` 改名 `sub_run_watermarks`，键是 sub_run_id，值是该子运行自己的落库水位（D6）。
取值规则不变（team/service.py:1225-1237）：已结束的取结束时记下的 stream_offset，running / interrupted 的为 0。
只有 Workflow 续跑带（runtime/workflow.py:1023-1034）；主 Agent 续跑仍不带（runtime/lead.py:231-235）。

示意：

```json
{"type":"run_resumed","turn_id":"5f0c…","attempt":2,"watermark":57,"sub_run_watermarks":{"run-101":57,"run-102":0},"sequence":80}
```

### 3.5 不变量

| 不变量 | 内容 | 由什么保证 |
|---|---|---|
| 块唯一范围 | 主线内 (segment, index) 唯一；子运行内 (sub_run_id, index) 唯一（D4） | 主线：每次执行新建装配器、index 从 0 编（runtime/stream_assembler.py:76-92），每次执行先发主线 turn_start 让 segment 加 1（runtime/lead_loop.py:355、runtime/workflow.py:954、runtime/teammate.py:405）。子运行：一次 `run` 只建一个装配器（runtime/subagent.py:687）、只发一次 turn_start（:690，不在循环里），sub_run_id 是新插入记录的主键（:647-657） |
| 工具 ID 范围 | 子运行内 tool.id 唯一，tool_result 按 (sub_run_id, tool.id) 匹配（D13） | 装配器的 `claim` 在单个装配器内唯一化（runtime/stream_assembler.py:19-50、178-187） |
| 外层字段齐全 | parent_id、sub_run_id、agent_id、agent_name 每帧都有 | SubRun 四个字段都是必填构造参数，`__post_init__` 拒绝空串；to_dict 无条件输出四个键 |
| parent_id 正确 | Agent 子代理的 parent_id 等于主线 tool_use 的 tool.id；成员的等于 member_id | SubRun 只在 `SubAgentRunner.run` 构造一处，取 `parent.tool_use_id`；链路见 3.3 |
| 禁止的子类型 | 子运行里没有 interaction_request、workflow_progress 及会话级、边界、合成帧（D2） | 见 3.2 的拦截表 |
| 顺序（起） | 父卡帧的 sequence 小于任何挂它的 subagent_event（D9） | Agent：tool_use 是非增量事件，立即写出（core/delta_coalescer.py:49-51），工具在 assistant 消息落库之后才执行（runtime/lead_loop.py:166-222）。成员：顺序和路由模式 running 先于 `_execute_member`（runtime/workflow.py:391-393），并行模式全部 running 在 gather 之前（:563-568） |
| 顺序（止） | 父卡收尾帧存在时，子运行的 turn_end 或 error 先于它（D9） | `SubAgentRunner.run` 在返回或上抛之前发出子运行终止帧；父卡收尾帧在它返回或上抛之后发出（tools/actions.py:353、374；runtime/workflow.py:397、399、609、611）。finish 写失败的违例路径由提交 1 堵上（15.1 第 2 条） |
| 收口 | 所有子运行最终都会收口 | 正常路径靠自己的 turn_end / error；取消、失租、进程中断靠 run_end / run_resumed 的 reducer 规则（D8，第 6 节） |
| 增量不串路 | 增量合并只合并同路 | 合并键改为 (type, sub_run_id 或主线, index)（D12）；非增量事件先刷出缓冲，合并后与原序列同序（core/delta_coalescer.py:1-9、49-52） |

D8 与 D9 不冲突：D9 只约束「父卡收尾帧存在时」的先后。取消、失租、进程中断时父卡也没有收尾帧（见 4.7），
子运行由 D8 收口；turn_start 之前失败的子运行只有父卡、没有子运行帧，无需收口（15.1 第 3 条）。

## 4. 各形态逐帧序列（示意）

主线帧省略 session_id、sequence；子运行帧写作 `sub:<sub_type>`，外层字段只在 turn_start 写全。每行开头的数字表示 sequence 的相对先后。

### 4.1 主 Agent 回合里调 Agent 工具

新回合，主 Agent 先说一句话再派 Explore，子代理调一次 Grep 后汇报，主 Agent 收尾。

```
1   run_started
2   session_ready
3   turn_start                                    主线，segment=1
4   [tool_sources]                                仅有故障时（runtime/lead_loop.py:358-362）
5   block_start index=0 block_type=text
6   text_delta index=0 text=我派一个子代理去查
7   block_stop index=0
8   block_start index=1 block_type=tool_use
9   tool_use index=1 tool={id:toolu_01A, name:Agent, input:{…}}     父卡
10  block_stop index=1                            装配器紧随 tool_use 补发（runtime/stream_assembler.py:186-189）
    —— assistant 消息落库，开始执行工具 ——
11  sub:turn_start   parent_id=toolu_01A sub_run_id=run-31 agent_id=null agent_name=Explore task=<prompt>
12  sub:block_start  index=0 block_type=tool_use   子运行内从 0 编号
13  sub:tool_use     index=0 tool={id:toolu_S1, name:Grep, …}
14  sub:block_stop   index=0
15  sub:tool_result  tool={id:toolu_S1, output:…}  按 (run-31, toolu_S1) 匹配
16  sub:block_start  index=1 block_type=text
17  sub:text_delta   index=1 text=…
18  sub:block_stop   index=1
19  sub:turn_end     usage={…} stop_reason=end_turn
20  tool_result tool={id:toolu_01A, name:Agent, output:<报告>}        父卡收尾，结果写提交之后发出
21  block_start index=2 block_type=text           主线第二次调模型，index 在回合内接着编
22  text_delta index=2 …
23  block_stop index=2
24  turn_end stop_reason=end_turn
25  run_end status=completed
```

失败分支：子运行抛出普通异常时，19 换成 `sub:error code=SUBAGENT_RUN_FAILED fatal=true`；20 是 ledger.fail 发出的
`tool_result is_error=true`（tools/actions.py:353）；异常继续上抛，主线发 `error`（runtime/lead.py:621-627），
之后 run_end status=failed，没有主线 turn_end。

模型给出重复的工具 ID 时，9 的 tool.id 是装配器改写后的值，11 的 parent_id 跟着它走（parent_id 取自账本键，
账本键取自对齐后的结果，见 3.3）。

### 4.2 Workflow 顺序模式

成员 A（agent_id=11，撰稿人）、B（agent_id=12，审稿人），新回合，全部成功。

```
1   run_started
2   session_ready
3   turn_start                                    主线（编排者），segment=1
4   [tool_sources]                                仅有故障时（runtime/workflow.py:956-961）
5   workflow_progress member running agent_id=11 member_name=撰稿人 ordinal=1 total=2 member_id=member:11
6   sub:turn_start   parent_id=member:11 sub_run_id=run-101 agent_id=11 agent_name=撰稿人 task=<用户提问>
7   sub:block_start / thinking_delta / text_delta / tool_use / block_stop / tool_result …
    [task_snapshot]                               成员调 TaskCreate / TaskUpdate 时出现，顶层会话级帧，不带归属
8   sub:turn_end
9   workflow_progress member done agent_id=11 ordinal=1 total=2 member_id=member:11
10  workflow_progress member running agent_id=12 member_name=审稿人 ordinal=2 total=2 member_id=member:12
11  sub:turn_start   parent_id=member:12 sub_run_id=run-102 agent_id=12 agent_name=审稿人 task=<交接模板>
12  sub:…
13  sub:turn_end
14  workflow_progress member done agent_id=12 ordinal=2 total=2 member_id=member:12
15  block_start index=0 block_type=text           主线，_emit_final_text（runtime/workflow.py:402-422）
16  text_delta index=0 text=<B 的输出>
17  block_stop index=0
18  turn_end stop_reason=end_turn
19  run_end status=completed
```

失败分支：第 n 个成员的子运行帧 → `sub:error SUBAGENT_RUN_FAILED fatal=true` → member failed → 主线 error
WORKFLOW_RUN_FAILED（runtime/workflow.py:998-1020）→ run_end，后续成员不再运行，没有主线 turn_end。
配置期失败：member failed（只带 agent_id 和 member_id，没有 running 和 member_name）→ 主线 error → run_end。

### 4.3 Workflow 并行模式

成员 A=11、B=12、C=13。

```
1-4  同顺序模式
5    workflow_progress member running agent_id=11 member_name=撰稿人 member_id=member:11     无 ordinal / total
6    workflow_progress member running agent_id=12 member_name=审稿人 member_id=member:12
7    workflow_progress member running agent_id=13 member_name=校对 member_id=member:13      5-7 都在 gather 之前
8…   三个子运行的 subagent_event 交错出现，parent_id 分别为 member:11/12/13，sub_run_id 各不相同；
     三个子运行都有 index=0 的块，靠 sub_run_id 区分（块唯一范围，3.5）；
     每个成员的 member done / failed 在它自己的 sub:turn_end / sub:error 之后（中间可能夹着别的成员的帧），成员之间按完成先后
k    workflow_progress phase=merging status=running                  不带 agent_id、member_id
k+1  block_start index=0 block_type=thinking                         主线，汇总装配器（runtime/workflow.py:630）
k+2  thinking_delta index=0 … / block_stop index=0
k+3  block_start index=1 block_type=text / text_delta index=1 … / block_stop index=1
k+4  workflow_progress merging done
k+5  turn_end stop_reason=end_turn
k+6  run_end status=completed
```

部分成员失败时其余成员照常汇总；全部失败时最后一个 member failed → 主线 error → run_end，不发 merging；
汇总失败：merging failed → 主线 error。汇总模型不带思考时只有 index=0 的 text 块。

### 4.4 Workflow 路由模式

候选 11、12，选中 12。

```
1-4  同上
5    workflow_progress phase=routing status=running
6    workflow_progress routing done agent_id=12 member_name=审稿人            不带 member_id
7    workflow_progress member running agent_id=12 member_name=审稿人 member_id=member:12
8    sub:turn_start   parent_id=member:12 sub_run_id=run-201 agent_id=12 agent_name=审稿人 task=<用户提问>
9    sub:…
10   sub:turn_end
11   workflow_progress member done agent_id=12 member_id=member:12
12   block_start index=0 block_type=text / text_delta index=0 / block_stop index=0   主线，_emit_final_text
13   turn_end stop_reason=end_turn
14   run_end status=completed
```

路由失败：routing failed → 主线 error。主线的两个 index=0 不会同段出现：`_emit_final_text` 只在顺序和路由模式调用，
并行模式只有汇总装配器，一次执行只走一种模式（runtime/workflow.py:466、683、630-638）。

### 4.5 队友激活流

每次激活一条流，key 是 activation_id（runtime/execution.py:237），只有该队友一个产出者，全部是主线帧。
Agent 工具的可调档位只有 lead（harness/adapters/tools/builtin/agent.py:110-117），队友调不到，所以激活流里没有 subagent_event。

```
团队流：team_activation member=writer activation_id=a1b2…        身份从这里取（runtime/team.py:146-153）
激活流：
1   run_started
2   turn_start                                    主线，无 task / team
3   block_start index=0 block_type=text / text_delta … / block_stop index=0
4   block_start index=1 block_type=tool_use / tool_use index=1 tool={name:SendMessage,…} / block_stop index=1
5   tool_result tool={id:…}
6   turn_end
    （同一激活的后续工作周期再发 turn_start，segment 加 1）
n   run_end
```

### 4.6 续跑

主 Agent 续跑（阶段 tools，悬空的 Agent 调用重跑）。上一次执行走到 4.1 的第 17 帧时进程中断，assistant 消息的
落库水位是 10。

```
40  run_started
41  run_resumed attempt=2 watermark=10            主 Agent 续跑不带 sub_run_watermarks（runtime/lead.py:231-235）
    reducer：主线丢掉 (10, 40) 内的块与结果；run-31 按回合水位丢掉全部块，收口（D8）
42  session_ready                                 runtime/lead.py:573
43  sub:turn_start   parent_id=toolu_01A sub_run_id=run-32 …     新记录，run-31 被改 interrupted（team/service.py:1150-1154）
44  sub:… / sub:turn_end
45  tool_result tool={id:toolu_01A}               父卡仍是上一次执行的第 9 帧（≤ 水位，保留）
46  turn_start                                    主线 segment=2（runtime/lead_loop.py:355），重跑在它之前（runtime/lead.py:260-265）
47  block_start index=0 …                         新装配器从 0 编，靠 segment 与上一段区分
…   turn_end / run_end
```

对账判定子运行已成功（runtime/lead.py:420-437 → harness/adapters/tools/builtin/agent.py:135-160）时没有 43-44，
45 直接带取回的报告。run-31 上次流出的块都在水位之后，被丢掉；它的项保留，stop_reason 仍是 end_turn。
卡片正文由 45 的 tool_result（刷新后由 REST 的 report）补齐（15.1 第 6 条）。

Workflow 续跑：A（run-101）已成功，结束水位 57；B（run-102）中断。

```
1   run_started
2   session_ready
3   run_resumed attempt=2 watermark=57 sub_run_watermarks={run-101:57, run-102:0}
    reducer：主线按 57 丢；run-101 保留 ≤57 的块；run-102 全丢、收口
4   turn_start                                    主线 segment=2
5   workflow_progress member running agent_id=12 member_id=member:12    A 不重跑也不再发帧（runtime/workflow.py:223-240）
6   sub:turn_start   parent_id=member:12 sub_run_id=run-103 …          同一成员卡下的第二个子运行
…   sub:turn_end / member done / 主线最终文本 / turn_end / run_end
```

### 4.7 取消、失租、进程中断

用户在 4.1 的第 17 帧之后点停止：

```
18  run_end status=interrupted cancelled=true
```

- 子运行收到 CancelledError，不发 turn_end / error（runtime/subagent.py:715 只捕获 Exception）。
- 主线不发 tool_result：终态脚本把配对的「已取消」结果只落库、不发事件（session/service.py:2072-2112）。
- reducer 在 run_end 上把 run-31 收口（D8）。取消补写只读 state.main（runtime/cancel_partial.py），子运行的内容
  照旧不进消息历史；run-31 由终态脚本改 interrupted（session/service.py:1905）。
- Workflow 回合取消时成员同样不发 failed（runtime/workflow.py:394-395、595-596）。成员节点停在 running，
  reducer 不改它（现状如此），前端按 run_end 的状态显示。

| 情形 | 子运行帧 | 父卡收尾帧 | 怎么收口 |
|---|---|---|---|
| 取消 | 不发 | 不发 | run_end（D8） |
| 失租 | 不发，bus 已停止写入（core/event_bus.py:145-146） | 不发 | 续跑时的 run_resumed，或孤儿回收补写的 run_end |
| 进程中断（崩溃、关停交还租约） | 不发 | 不发 | 续跑时的 run_resumed |
| turn_start 之前失败（runtime/subagent.py:636-657） | 没有任何子运行帧 | 照发 | 没有子运行，无需收口 |
| finish 写失败 | 发 error（15.1 第 2 条） | 照发 | 自己的 error |
| finish 写失败且补写 failed 时失租 | 不发，上抛 LeaseLostError | 不发 | 同失租 |

## 5. 快照新结构

`run_snapshot.state` 的 actors 换成 main 与 sub_runs，errors 只放主线错误，workflow 成员节点带 member_id（D7）。
其余字段不变（core/run_state.py:3-37）。键序：turn_id、session_id、status、cancelled、execution_start_offset、
run_end、last_offset、truncated、session、tasks、interaction、workflow、errors、main、sub_runs、inputs。

| 字段 | 内容 |
|---|---|
| main | `{segment, in_turn, usage, stop_reason, blocks}`。blocks 每项 `{segment, index, kind, text, closed, tool, result, sequence, result_sequence}`，与改前一致 |
| sub_runs | 平铺列表，按首次出现的先后。每项 `{sub_run_id, parent_id, agent_id, agent_name, task, in_turn, usage, stop_reason, errors, blocks}` |
| sub_runs[].task | 来自 sub:turn_start；没见到 turn_start（头部被裁剪）时为 null |
| sub_runs[].errors | `[{error, sequence}]`，只放该子运行的 error |
| sub_runs[].blocks | 每项 `{index, kind, text, closed, tool, result, sequence, result_sequence}`，不带 segment（15.1 第 1 条） |
| errors | `[{error, sequence}]`，只放主线 error，项里去掉 actor |
| workflow | 成员节点多一个 member_id，按 member_id 去重；routing / merging 仍按 phase 去重 |

示意（4.1 走到第 17 帧时的快照，省略 session、tasks 等不变字段）：

```json
{
  "status": "running", "execution_start_offset": 1, "run_end": null, "last_offset": 17, "truncated": false,
  "workflow": [],
  "errors": [],
  "main": {
    "segment": 1, "in_turn": true, "usage": null, "stop_reason": null,
    "blocks": [
      {"segment": 1, "index": 0, "kind": "text", "text": "我派一个子代理去查", "closed": true,
       "tool": null, "result": null, "sequence": 5, "result_sequence": null},
      {"segment": 1, "index": 1, "kind": "tool_use", "text": "", "closed": true,
       "tool": {"id": "toolu_01A", "name": "Agent", "input": {"prompt": "…"}},
       "result": null, "sequence": 8, "result_sequence": null}
    ]
  },
  "sub_runs": [
    {
      "sub_run_id": "run-31", "parent_id": "toolu_01A", "agent_id": null, "agent_name": "Explore",
      "task": "找出所有读取 actor 的模块", "in_turn": true, "usage": null, "stop_reason": null, "errors": [],
      "blocks": [
        {"index": 0, "kind": "tool_use", "text": "", "closed": true,
         "tool": {"id": "toolu_S1", "name": "Grep", "input": {"pattern": "actor"}},
         "result": {"id": "toolu_S1", "name": "Grep", "output": "…", "is_error": false},
         "sequence": 12, "result_sequence": 15},
        {"index": 1, "kind": "text", "text": "共 12 处", "closed": false,
         "tool": null, "result": null, "sequence": 16, "result_sequence": null}
      ]
    }
  ],
  "inputs": []
}
```

示意（Workflow 顺序模式第 9 帧之后的 workflow 字段）：

```json
[
  {"phase": "member", "status": "done", "agent_id": 11, "member_name": "撰稿人", "ordinal": 1, "total": 2, "member_id": "member:11"}
]
```

前端按 (parent_id = 主线 tool_use 的 tool.id) 把 sub_runs 挂到工具卡，按 (parent_id = 节点 member_id) 挂到成员卡。

## 6. reducer 规则

后端 core/run_state.py 与前端 src/utils/sse-reducer.ts 按同一套规则折叠，「快照 + 其后事件」与「从头折叠」结果一致。
没有列出的规则（run_started、session_ready、task_snapshot、input_claimed、interaction_request 等）不变。

| # | 规则 | 主线 | 子运行 |
|---|---|---|---|
| R1 | 去重 | sequence ≤ last_offset 的帧忽略；从空状态开始且首帧 sequence > 1 时 truncated=true（不变，core/run_state.py:205-217） | 同左 |
| R2 | 分派 | 原 11 种 type 按现有处理函数折叠到 main | `type=subagent_event` 按 sub_type 分派到同一组块处理函数，作用对象换成子运行 |
| R3 | 定位 | 只有一个 main | 按 sub_run_id 查找；没有就用外层字段新建，追加到 sub_runs 末尾。parent_id、agent_id、agent_name 以首帧为准 |
| R4 | 头部裁剪 | 现有：缺 block_start 时补建块 | 首帧不是 turn_start 时也建项：task=null，in_turn=true（首帧是 turn_end / error 时按 R8 / R7 处理）（15.1 第 12 条） |
| R5 | turn_start | segment+1，in_turn=true，清空 usage、stop_reason | in_turn=true，记 task；不清 usage、stop_reason（一次子运行只有一个 turn_start） |
| R6 | 块定位 | 当前 segment 内按 index 倒序找最新块；缺块时补建 | 本子运行内按 index 倒序找最新块；缺块时补建；块不带 segment |
| R7 | error | 追加到 state.errors：`{error, sequence}` | 追加到本子运行的 errors，并收口（子运行的 error 恒为 fatal） |
| R8 | turn_end | in_turn=false，记 usage、stop_reason | 同左 |
| R9 | tool_result | 跨 segment 按 tool.id 倒序回溯（交互恢复后结果可能落在后续 segment）；找不到建孤儿块 index=-1 | 只在本子运行内按 tool.id 回溯；找不到在本子运行里建孤儿块。主线与子运行之间、兄弟子运行之间都不互相匹配（D13） |
| R10 | workflow_progress | member 阶段按 member_id 去重，其余按 phase；已有节点新字段覆盖旧字段、位置不变 | 不会出现 |
| R11 | run_end | 不改 main（与现状一致） | 所有 in_turn 的子运行收口（D8） |
| R12 | run_resumed | 丢弃 sequence 落在 (watermark, execution_start_offset) 内的块；结果落在区间内的块只清掉 result | 水位取 `sub_run_watermarks[sub_run_id]`，没有时取 watermark，区间规则同左；丢完之后所有 in_turn 的子运行收口（D8）。子运行项本身保留（15.1 第 8 条） |

收口只把 in_turn 置为 false，不改 usage、stop_reason、块的 closed。前端据此区分：

| 状态 | 判定 |
|---|---|
| 进行中 | in_turn=true |
| 正常结束 | in_turn=false 且 stop_reason 非空 |
| 失败 | in_turn=false 且 errors 非空 |
| 中断（被 D8 收口） | in_turn=false、stop_reason 为空、errors 为空 |

前端额外的规则：

- 子运行帧找不到父卡（父卡帧在裁剪掉的头部里）时，子运行照常折叠进 sub_runs，挂卡延后到父卡出现或刷新后由
  REST 还原。不按「最近的 Agent 卡」猜测，删掉现有的唯一候选兼容路径（src/utils/sse-reducer.ts:220-251，D14）。
- 父卡下有多个子运行（续跑重跑）时按出现顺序展示，最后一个是当前的。
- 回放快照（src/utils/sse-reducer.ts:662-753）改为读 state.main、state.sub_runs、state.errors，不再按 role 过滤。

## 7. REST 变化

### 7.1 GET /teams/subagent-runs

接口与 response_model 不变（team/api.py:55-70），SubAgentRunResponse（team/schemas.py:77-92）每项新增：

| 字段 | 类型 | 来源 | 说明 |
|---|---|---|---|
| parent_id | string \| null | subagent_runs.tool_use_id | Agent 工具为父调用 tool_use id，成员为 `member:{agent_id}` |
| turn_id | UUID \| null | subagent_runs.run_id | 父回合 |
| agent_name | string | subagent_runs.agent_name（新列） | 与流里的 agent_name 同源（15.1 第 4 条） |
| sub_run_id | string | `subagent_run_key(id)` | 与流里的 sub_run_id 同一个函数生成，格式只定义在一处；computed_field，序列化排在最后 |

实现：parent_id、turn_id 在 Schema 上用 `validation_alias` 从 tool_use_id、run_id 取，sub_run_id 用 `computed_field`
调 `subagent_run_key`，脚本 `list_subagent_runs`（team/service.py:1256-1260）仍是 `model_validate`，不改。team/schemas.py 属数据层，
导入 core.events 不违反 R3（禁的是 core.event_bus），runtime/scripts/calls.py:18 已有先例。

示意：

```json
{"id":31,"session_id":7,"member_name":"Explore","agent_id":null,"status":"succeeded","prompt":"找出所有读取 actor 的模块",
 "report":"共 12 处…","error_message":null,"started_at":"2026-11-23T08:00:00Z","finished_at":"2026-11-23T08:00:21Z",
 "parent_id":"toolu_01A","turn_id":"5f0c…","agent_name":"Explore","sub_run_id":"run-31"}
```

刷新后挂回父卡：

- 消息列表每条带 turn_id（session/schemas.py:158），assistant 消息里 tool_use 块的 id 与流里 tool_use 的 tool.id、
  subagent_runs.tool_use_id 是同一个值（链路见 3.3）。tool_use id 只在单个运行内唯一（runtime/stream_assembler.py:19-24），
  所以按 (turn_id, parent_id) 匹配，不能只用 parent_id（D10）。
- Workflow 成员按 (turn_id, parent_id=member:{agent_id}) 挂到该回合的成员卡（15.1 第 11 条）。
- 子运行的过程消息不落库（只落报告），刷新后卡片显示 prompt、report、error_message，与现在一致。

历史行为空：迁移 0040 只加列、没回填，CHECK 允许 run_id、caller_key、tool_use_id 三列同时为空
（alembic/versions/0040_subagent_workflow_turns.py:131-135）。这些行的 parent_id、turn_id 返回 null，Schema 声明可空；
前端只按会话列出，挂不回父卡，也不猜。

同一父调用有多条记录（续跑重跑建新记录，部分唯一索引只限 running 至多一条，0040:140-142）时，列表按 id 升序
（team/subagent_run_repository.py:103-109），前端全部展示，最后一条是当前的，与快照的 sub_runs 一致。

### 7.2 结果未知的调用（attention）

UnknownToolCallResponse.actor_run_id 改名 sub_run_id（session/schemas.py:195-198），取值不变：子运行发起的调用为
`run-{子运行ID}`，lead 自己的调用为 null。list_session_turns 的 `_actor_run_id` 改名 `_sub_run_id`
（session/service.py:2343、2360、2369-2374），docstring 一并改。

## 8. 后端改动清单

「提交」列对应第 13 节的划分。

### 8.1 core

| 文件 | 改动 | 提交 |
|---|---|---|
| core/events.py | 新增归属和类型：`MainLine`（单值枚举，唯一取值 `MAIN`，单例由语言保证）与 `SubRun(parent_id, sub_run_id, agent_id, agent_name)`（frozen），`type Attribution = MainLine \| SubRun`。放这里是因为数据层脚本本来就从这里导入（runtime/scripts/calls.py:18） | 3 |
| | StreamEvent（:305-466）：actor 字段换成 `origin: Attribution`，新增 `task`；11 个工厂的第一个参数换成归属值，turn_start 加 `task` 关键字参数；`__post_init__` 拦下 origin 不是 MainLine / SubRun（TypeError）、SubRun + interaction_request / workflow_progress、SubRun + 非 fatal error、SubRun 的 turn_start 缺 task 或非 turn_start 带 task、主线带 task | 3 |
| | `to_dict`（:437-466）是唯一的包装点：主线输出 type、session_id、sequence、载荷；SubRun 输出 3.2 的外层与键序（type 取常量 `SUBAGENT_EVENT_TYPE`，run_state 分派共用） | 3 |
| | WorkflowProgressInfo（:267-302）加 member_id，member 阶段必带、其他阶段不得带，to_dict 末尾输出 | 3 |
| | RunEvent（:558-639）：actor_watermarks 改名 sub_run_watermarks（字段、run_resumed 参数、to_dict） | 3 |
| | 删除 TeamRef（:57-65）、`Actor.to_dict_full` / `to_dict_compact`（:86-109）；Actor 收窄为 role、name（15.1 第 7 条），subagent_actor / teammate_actor 只收 name。保留 ActorRole、ORCHESTRATOR_ACTOR、subagent_run_key（docstring 改指 sub_run_id）；模块 docstring 去掉不存在的 docs/streaming-protocol.md，改指本文 | 3 |
| core/run_state.py | TurnState 的 actors 换成 `main: MainState` 与 `sub_runs: tuple[SubRunState, ...]`，errors 项去掉 actor；块拆成 `Block`（无 segment，子运行用）与它的子类 `MainBlock`（segment 为 kw_only 字段，to_dict 放第一位）；to_dict / from_dict 同步 | 3 |
| | 删 actor_key（:56-58）、ActorState（:103-137）、_update_actor（:384-398），换成主线更新器与「按 sub_run_id 查找、找不到就追加」的子运行更新器（`SubRunState.first_seen` 按外层字段建项）；块处理函数靠 `_Lane` 协议（blocks / find_block / new_block）两种 lane 共用 | 3 |
| | _HANDLERS（:554-572）加 subagent_event；_on_run_end（:304-318）、_on_run_resumed（:262-300）加收口与 sub_run_watermarks；_progress_key（:361-365）改按 member_id；规则见第 6 节；模块 docstring（:3-44）重写 | 3 |
| core/delta_coalescer.py | `_delta_key`（:26-32）改为 (type, sub_run_id 或 MAIN, index)；docstring :7 | 3 |
| core/run_events.py | 新增 `STREAM_FORMAT = "v2"`，events_key / projection_key（:115-119）拼成 `{prefix}:run:v2:{key}:…`；布局说明（:3-7）同步（15.1 第 5 条） | 3 |

### 8.2 runtime

| 文件 | 改动 | 提交 |
|---|---|---|
| runtime/subagent.py | `run`（:570-760）：turn_start 之后的失败收尾抽成 `_fail`（先尝试 finish(failed)：这次写抛 LeaseLostError 直接上抛、不发 error，抛其他异常只记日志；再无条件发 error；原异常由调用处上抛），循环抛出的异常与成功路径 finish 写抛出的异常都走它（15.1 第 2 条） | 1 |
| | `run`：显示名 `spec.public_name` 传进 open_subagent_run | 2 |
| | `run`：建记录后构造 `SubRun(parent.tool_use_id, subagent_run_key(run_id), spec.agent_id, spec.public_name)`，交给装配器（:687-689）、turn_start（:690，带 task=prompt）、`_fail`（收 origin 与 member_name）、turn_end（:742-744）；内部 actor 只用于 principal_name（:678）、网关与 Hook | 3 |
| | SubAgentLoopRun（:177-192）、ReviewedCalls（:296-309）、execute_tools（:239-256）加 `origin`；emit_tool_result（:431-454）的 actor 参数换成归属值；_execute_tool_calls（:819-855）、_run_react_loop（:859-908）加必填关键字参数 `origin`（与 actor 同为身份值，按位置易传反）；注释 :441、458、658-659、816 | 3 |
| runtime/teammate.py | 删 TeamRef 与 team_ref（:19、329-331）；teammate_actor 只收 name（:333-335）；装配器（:358-360）、turn_start（:405）、turn_end（:429）、两处 error（:285、522）用 MAIN；SubAgentLoopRun 与 reviewed()（:122-136、363-365）传 MAIN；MemberResults 不再带 actor（:340） | 3 |
| runtime/workflow.py | progress（:365-377）、最终文本（:405-421）、汇总装配器（:630）、turn_start / turn_end（:954、964）、error（:1015-1016、1081-1082）用 MAIN；_emit_progress（:331-377）在 member 阶段带 member_id，配置期失败那条（:255）也带；_announce_resume（:1023-1034）用 sub_run_watermarks；OrchestrationContext.actor（:203-209）保留；注释 :105、1024-1026 | 3 |
| runtime/stream_assembler.py | TurnEventAssembler.__init__（:74-92）收归属值，7 处 StreamEvent 构造（:154-232）照传；docstring :52-72 | 3 |
| runtime/cancel_partial.py | 删 ActorRole / ActorState 导入与 _orchestrator（:21-22、47-51），extract_unsaved_messages 直接读 state.main（:29-44，D12）。队友激活流改成主线后 extract 会读到队友的块，但激活收尾忽略 partial（runtime/execution.py:190-200），行为不变 | 3 |
| runtime/lead.py | :626、657-658、744 三处 error_event 用 MAIN；:215（Stop hook）、325、510、542（交给网关与 Hook 的内部 actor）保留 ORCHESTRATOR_ACTOR | 3 |
| runtime/lead_loop.py | turn_end（:319-325）、装配器与 turn_start（:342-355）用 MAIN；注释 :354 | 3 |
| runtime/scripts/calls.py | 删 TurnResults.actor 与 MemberResults.actor（:27-48）；result_events（:69-85）一律 MAIN（lead 与队友的结果都在各自的主线上） | 3 |
| runtime/scripts/turn.py | interaction_request（:42-52）、tool_result（:266-275）用 MAIN | 3 |
| runtime/scripts/interaction.py | turn_end（:528-534）用 MAIN | 3 |
| runtime/scripts/workflow.py | lanes（:21-35、61）按 sub_run_id 理解，字段名不改，docstring :24-27 | 3 |
| runtime/scripts/subagent.py | SubAgentRunStart 加 agent_name，open_subagent_run 透传（:34-43） | 2 |

### 8.3 harness、业务域与迁移

| 文件 | 改动 | 提交 |
|---|---|---|
| harness/domain/roles/subagent.py | SubAgentSpec 加 `agent_name: str = ""`（数据库 Agent 的 agents.name 原文）与属性 `public_name`（agent_name，空时取 agent_type 值）；`__post_init__` 规定 agent_id 非空当且仅当 agent_name 非空。display_name / runtime_name 照旧是带前缀的内部运行标识 | 2 |
| harness/app/subagent_catalog.py | build_agent_spec（:114-134）与 build_teammate_spec（:150-165）填 `agent_name=config.name`，调用方不加参数。队友不写 subagent_runs，build_teammate_spec 填它只为满足同有同无约束 | 2 |
| harness/app/ports.py、harness/app/loop.py | 只改 docstring（:56、:35） | 3 |
| team/models.py | SubAgentRunRecord 加 `agent_name: Mapped[str] = mapped_column(String(128), comment="子运行显示名：数据库Agent为agents.name原文，内置子代理为agent_type值")`；agent_id 列注释改正（委派也填）。注释也受 tests/test_migration_drift_pg.py 比较，随 0043 迁移 | 2 |
| alembic/versions/0043_subagent_run_agent_name.py | 加列（先可空）→ 回填 → 改 NOT NULL，同时改 agent_id 的列注释；downgrade 删列、恢复注释。回填：agent_id 非空的取 agents.name（软删的行仍在）；agent_id 为空且 member_name 以 `wf-` / `delegate-` 开头的（Agent 已被物理删除，外键 SET NULL）去掉前缀；其余（内置）取 member_name | 2 |
| team/subagent_run_repository.py、team/service.py | create（team/subagent_run_repository.py:17）与 open_subagent_run（team/service.py:1136-1163）收 agent_name 落列；lane_watermarks 的 docstring（:1226） | 2 / 3 |
| team/service.py | MemberView（:203-211）删 team_id、prompt：只有 runtime/teammate.py:329-334 读它们拼 TeamRef 与 Actor.task，删后无人读 | 3 |
| team/schemas.py | SubAgentRunResponse 加 sub_run_id、parent_id、turn_id、agent_name（7.1）；agent_id 描述已正确 | 2 |
| session/schemas.py、session/service.py | actor_run_id 改名 sub_run_id（7.2） | 3 |

### 8.4 不改（已核实）

- runtime/tool_execution.py：actor 只交给网关做 Hook 与身份（:96-105、198-220）。
- harness/bootstrap.py：IsolatedSubAgentLauncher 已把 parent 透传给运行器（:514-550）。
- team/api.py、runtime/orchestrator.py、runtime/agent.py:547、runtime/execution.py、runtime/turn_follow.py：
  键名版本放在 core/run_events.py，这些读写路径不用改。
- tools/actions.py、hooks/：用的是内部 Actor，只读 role、name（tools/actions.py:152-167、hooks/builtin.py:62）。
- core/event_bus.py：:254 只在日志里取 type。
- database/registry.py：没有新实体，只是已有实体加列。

## 9. 测试

### 9.1 要改的测试

tests 下有 29 个文件引用 actor（按 `[a-z_]*actor[a-z_]*` 统计，已排除 factory、extractor、compactor、actor_user_id 等）。
「改期望」指期望值有变化（通常也要改构造），「改构造」指期望不变、只换构造参数。带 _pg 的是真实 PostgreSQL 测试。
标「提交 2」的是 agent_name 新约束带来的改动，在提交 2 完成；其余在提交 3。

| 分类 | 文件 | 要点 |
|---|---|---|
| 重新生成 | tests/fixtures/react_loop_golden.py、memory_port_golden.py、tool_review_golden.py | 见 9.3、9.4 |
| 改期望 | tests/test_run_state.py | 全部场景改成 main / sub_runs；:208、309-321 的水位改 sub_run_watermarks；「旧事件没有 actor_watermarks」改写成「没有 sub_run_watermarks 时按回合水位」（15.1 第 10 条） |
| 改期望 | tests/test_cancel_partial.py | 脚本助手的 actor 参数换成归属值（:42-50）；:256 子代理换 SubRun；:277 data["actors"] 改 data["main"]；:275 旧投影缺 sequence 的用例保留（块级缺省值，与本次无关） |
| 改期望 | tests/test_delta_coalescer.py | 合并键换成 sub_run_id（:55-80） |
| 改期望 | tests/test_stream_assembler.py、test_stream_baseline.py、test_llm_openai_client.py | 期望 dict 去掉 actor（:23、68；:31-36；:33-38）；装配器构造；「中立事件无 actor 属性」改查归属属性（:342-346；:189-196）；并发装配器改断言外层字段（test_stream_assembler.py:261-275） |
| 改期望 | tests/test_run_stream_bus.py | :98 改 SubRun；:270 state.actors[0] 改 state.main |
| 改期望 | tests/test_agent_delegation_runner.py | :224-231 turn_start 的 actor 改成外层字段加 task，agent_id=7、agent_name=被委派 Agent 的名字；:177-183 直接构造带 agent_id 的 SubAgentSpec，补 agent_name（提交 2） |
| 改期望 | tests/test_turn_failure_error_event.py | :216 改成断言主线 error 帧的键序为 type、session_id、sequence、error（不含 actor） |
| 改期望 | tests/test_turn_stream_http.py | :38 _LEAD；:377、384、413、442 actors[0] 改 main |
| 改期望 | tests/test_workflow_orchestration.py | :862-885 进度帧去掉 actor、加 member_id；SubAgentRunStart 构造补显示名（提交 2） |
| 改期望 | tests/test_mcp_bindings_runtime.py | test_subagent_events_and_tool_calls_carry_source（:295）按 `type == "tool_use"` 取子运行帧，改为先断言全是 subagent_event、再按 sub_type 取（原稿漏列：不含 actor 字样） |
| 改期望（PG） | tests/test_stream_watermark_pg.py | :89-94、145 按 actor.name 取块，改 state.main / sub_runs |
| 改期望（PG） | tests/test_subagent_workflow_pg.py | :674-678 按 sub_run_id 取 sub_runs；:725 event["actor"]["name"] 改 agent_name；:735；:739 字段改名 |
| 改期望（PG） | tests/test_turn_attention_pg.py | :69 actor_run_id 改 sub_run_id |
| 改期望（PG） | tests/test_turn_cancel_pg.py | :56 _LEAD；:709 state["actors"] 改 state["main"]；:662 用 events_key 查 PTTL，随实现自动带上 v2 |
| 改构造 | tests/fixtures/in_memory_uow.py | :18、387 ORCHESTRATOR_ACTOR 换 MAIN（tool_result） |
| 改构造 | tests/test_agent_runtime_start.py、test_agent_step.py、test_model_request_golden.py | 装配器与 turn_end 改用 MAIN（:269；:59、98；:35、782）；model_request 夹具里 14 处 "actor" 都是 "Extractor" 的子串，EXPECTED 不变 |
| 改构造 | tests/test_policy_reviewer.py | :431-433 `_execute_tool_calls` 补 `origin=`，actor 换成子代理身份（原先误把 ORCHESTRATOR_ACTOR 传给子代理运行器） |
| 改构造 | tests/test_tool_review_golden.py | `_runner_identity`（:371-392）补归属值，`_jsonable`（:416-417）不再调 to_dict_full，两处都在「不许改」区（15.2 第 1 条）；驱动里 :754 `_execute_tool_calls` 补 `origin=` |
| 改构造 | tests/test_tool_identity.py | :162 Actor 收窄后的构造 |
| 改构造 | tests/test_subagent_spec.py | :38-45 带 agent_id 的规格补 agent_name（提交 2） |
| 删除 | tests/test_events_actor.py | :40-77 四个 Actor 线路形状用例删除；:79-150 progress 用例（加 member_id）与 :204-250 运行器用例（断言外层字段）迁进 tests/test_events_attribution.py；:208 的 agent_name 提交 2 已补 |
| 改构造 | tests/test_react_loop_golden.py、test_role_context_golden.py、test_memory_port_golden.py | 替身构造 MemberView 删 team_id、prompt 两行 kwargs（:1365-1366；:804-805；:977-978，随 8.3 的 MemberView 收窄）；react_loop 驱动只读内部 ctx.actor.name（:1471），delegate 规格经 build_agent_spec（:1572-1584）自动带 agent_name。role_context 的 EXPECTED 不变，另两份按 9.3 重生 |
| 不变 | tests/test_orchestrator_context.py、test_tool_gateway.py | 内部 OrchestrationContext.actor；网关的内部 actor（:78） |
| 加字段 | tests/test_subagent_runs_api.py | 现有用例（:80-102）的期望加新字段（提交 2） |

### 9.2 新增的测试

| 文件 | 测试 | 覆盖点 |
|---|---|---|
| tests/test_subagent_runner_closing.py（提交 1） | test_error_path_finish_write_failure_still_emits_error | 失败路径 finish 写抛 DatabaseTimeoutError：仍发子运行 error，再抛原异常 |
| | test_success_path_finish_write_failure_emits_error_not_turn_end | 成功路径 finish 写失败：发 error、不发 turn_end，异常上抛 |
| | test_lease_lost_emits_no_terminal_frame | 失租不发任何收尾帧 |
| | test_cancel_emits_no_terminal_frame | CancelledError 不发收尾帧 |
| tests/test_subagent_spec.py（提交 2） | test_db_agent_spec_requires_agent_name | agent_id 与 agent_name 必须同时有或同时无，构造时抛错 |
| | test_build_agent_spec_takes_agent_name_from_config | agent_name 等于 config.name，不带前缀、不截断；display_name 仍带前缀 |
| | test_build_teammate_spec_takes_agent_name_from_config | 队友规格同样带 agent_name（同有同无约束） |
| | test_builtin_spec_public_name_is_agent_type | 内置规格 public_name 为枚举值 |
| tests/test_subagent_runs_api.py（提交 2） | test_subagent_run_carries_sub_run_id_parent_id_turn_id | 三个新字段的取值 |
| | test_workflow_member_run_parent_id_is_member_key | 成员行 parent_id=member:{agent_id} |
| | test_legacy_run_without_parent_returns_null_parent_and_turn | 0040 之前的行返回 null |
| | test_subagent_run_carries_agent_name | agent_name 取自新列 |
| tests/test_subagent_workflow_pg.py（提交 2） | test_open_subagent_run_persists_agent_name_pg | 委派与成员落 agents.name，内置落枚举值；迁移一致性由 tests/test_migration_drift_pg.py 覆盖 |
| tests/test_events_attribution.py（提交 3，替代 test_events_actor.py） | test_main_frames_carry_no_attribution | 主线帧没有 actor、sub_type、parent_id |
| | test_subrun_frame_outer_fields_present_and_ordered | 四个外层字段每帧都带、键序固定；内置子代理 agent_id 为 null 且键存在；载荷平铺 |
| | test_subrun_turn_start_carries_task_only_there | task 只在子运行 turn_start；缺 task 抛错；主线带 task 抛错 |
| | test_subrun_rejects_forbidden_sub_types | SubRun + interaction_request / workflow_progress 构造即抛错 |
| | test_subrun_error_must_be_fatal | SubRun + 非 fatal error 抛错 |
| | test_subrun_rejects_empty_keys | parent_id、sub_run_id、agent_name 为空串抛错 |
| | test_stream_event_rejects_internal_actor_as_origin | 把内部 Actor 当归属传入抛 TypeError |
| | test_internal_actor_keeps_only_role_and_name | 内部 Actor 只剩 role、name |
| | test_member_progress_requires_member_id | member 阶段必带，routing / merging 不得带 |
| | test_run_resumed_serializes_sub_run_watermarks | 字段名与取值 |
| | test_runner_frames_carry_parent_run_record_and_agent_name、test_runner_builtin_spec_frames_have_null_agent_id | 迁自 test_events_actor.py 的运行器用例：外层字段取父调用、运行记录与显示名，内置子代理 agent_id 为 null |
| tests/test_run_state.py（提交 3，新场景加进 split-point 参数化） | test_parallel_members_same_index_do_not_collide | 并行成员 index 相同互不串文本 |
| | test_sibling_subruns_duplicate_tool_ids_attach_within_own_run | 兄弟子运行 tool id 重复时结果只挂自己 |
| | test_subrun_tool_id_equal_to_main_tool_id_not_cross_attached | 子运行与主线 tool id 相同不串挂 |
| | test_subrun_blocks_carry_no_segment | 子运行块序列化不含 segment |
| | test_subrun_first_seen_without_turn_start_builds_entry | 头部裁剪：按外层字段建项，task=null，in_turn=true |
| | test_subrun_error_closes_subrun_and_stays_out_of_main_errors | 子运行 error 进自己的 errors 并收口，state.errors 只有主线 |
| | test_run_end_closes_open_subruns | D8：run_end 收口，主线不动 |
| | test_run_resumed_closes_open_subruns_and_folds_sub_run_watermarks | D8 + D6：按 sub_run_id 取水位，丢完收口，项保留 |
| | test_lead_resume_without_sub_run_watermarks_drops_by_turn_watermark | 主 Agent 续跑按回合水位丢子运行块（空壳场景） |
| | test_workflow_member_node_carries_member_id | 成员节点带 member_id，按它去重 |
| | test_snapshot_round_trip_main_and_sub_runs | to_dict / from_dict 往返一致 |
| tests/test_delta_coalescer.py（提交 3） | test_merge_key_is_type_subrun_and_index | 主线与子运行 index 相同不合并；两个子运行 index 相同不合并；text 与 thinking 不合并 |
| tests/test_subrun_ordering.py（提交 3，跑真实的 lead 执行体与 WorkflowRuntime._produce，子运行经组装根的启动器与运行器；Harness 换掉 models、memory，事务脚本由内存工作单元解释，录帧的 bus 替身，不连库） | test_agent_tool_card_precedes_subagent_events_and_result_follows_turn_end | D9；同时断言 parent_id 等于主线 tool_use 的 tool.id，含模型给出重复 ID、被改写的情形 |
| | test_subagent_failure_error_precedes_parent_tool_result | D9 失败路径 |
| | test_sequential_member_running_precedes_events_and_terminal_follows_turn_end | 顺序模式 |
| | test_parallel_members_all_running_before_any_event_and_failed_after_error | 并行模式 |
| | test_config_failed_member_has_member_id_and_no_subagent_events | 配置期失败 |
| tests/test_run_event_store.py（提交 3） | test_run_event_keys_carry_stream_format、test_redis_writes_under_stream_format_keys | 事件与投影的 key 都带 v2（含 Redis 参数化） |
| tests/test_turn_attention_pg.py（提交 3，本用例不连库） | test_sub_run_id_of_unknown_call | 经 list_session_turns 走响应 Schema：lead 的调用为 null，子运行的为 run-{id} |

### 9.3 黄金夹具

重生的理由（CLAUDE.md 黄金测试第 12 条要求先说明）：三份夹具记录的是事件总线替身收到的 `event.to_dict()`
（tests/test_react_loop_golden.py:711-714、tests/test_memory_port_golden.py:524、tests/test_tool_review_golden.py:480），
线路形状按 D1、D2 改了，这是本次改造带来的对外行为变化；tool_review 的 executions 另随内部 Actor 收窄而变（15.2 第 1 条）。
三份测试的替身随 MemberView 收窄删两行 kwargs（9.1），不影响观测。

| 夹具 / 位置 | 数量 | 变化 |
|---|---|---|
| react_loop events，主线（orchestrator） | 169 | 删 actor 键 |
| react_loop events，子代理（general-purpose 44 条，另 5 条 turn_start；delegate-天气 16 条，另 1 条 turn_start） | 66 | 改成 subagent_event 外层：parent_id=toolu_agent_1（驱动 `_drive_sub` 以 `agent_call(_TURN_ID, _AGENT_CALL_ID)` 发起，tests/test_react_loop_golden.py:142、1797，与 journal 里 run.create 的 tool_use_id 一致），sub_run_id=run-31；general-purpose 的 agent_id=null、agent_name=general-purpose；委派的 agent_id=7、agent_name=天气（不再是 delegate-天气）；turn_start 带 task |
| react_loop events，队友 writer | 115 | 删 actor 键；turn_start 不再带 task、team |
| react_loop journal `bus.emit` 的 type（子代理、委派情况） | 66 | 变成 subagent_event（驱动只记 type） |
| memory_port events（16 个 main 情况，全是 orchestrator） | 80 | 删 actor 键 |
| tool_review events：main 37 条 tool_result、8 条 interaction_request；队友 alice 3 条 | 48 | 删 actor 键 |
| tool_review events：子代理 19 条 tool_result（Explore / general-purpose / delegate-审稿人 / wf-审稿人） | 19 | 改成 subagent_event 外层；parent_id 由 `_runner_identity` 给出：驱动直接调 `_execute_tool_calls`、不经 run()，取组装根测试工厂的默认父调用 `agent_call(_TURN_ID).tool_use_id`（agent-call）与成员键 `member_call(_TURN_ID, 7).tool_use_id`（member:7）；agent_name 为 Explore、general-purpose、审稿人 |
| tool_review executions[].actor | 23 | 从 {role, name, run_id?, agent_id?} 变成 {role, name}（15.2 第 1 条） |

不该变的，重生脚本逐项断言：

- react_loop：requests、tool_records、logs、result，journal 里 bus.emit 以外的条目（含 10 条 `hook.stop`，它读的是内部 Actor 的 name）。
- memory_port：events 之外的全部观测。
- tool_review：executions 除 actor 之外的字段、permission_queries、done_ids、挂起与续跑状态、日志、预算计数。
- 每条事件除归属以外的字段与键序：主线帧只少 actor 键；子运行帧的载荷与改前同名事件逐字相同。
- 其余五份黄金测试（model_request、tool_spec、role_context、agent_service、mcp_tool）的 EXPECTED 与 SHA-256 不变
  （role_context 只改替身，model_request 驱动里的装配器改收 MAIN）。

subagent_event 外层的键序在 to_dict 里集中固定，测试按键序比对（`_ordered`、`_assert_matches`），重生后即锁定。

实际重生：react_loop 30/30、memory_port 16/26（子代理与队友 10 个情况不观测事件，逐字不变）、tool_review 49/49，
各类条数与上表一致。

### 9.4 重生方式

仓库里没有生成脚本。以往每次都用仓库外的 /tmp/agentos_impl/step12/regen：fixture_writer.py 原样保留文件头，每条赋值按
`pprint.pformat(值, width=100, sort_dicts=False)` 渲染，SHA-256 用与测试相同的公式；regen_loop_role.py 先
`import tests.conftest`，再调用黄金测试自己的 `_drive_main` / `_drive_sub` 与 MAIN_CASES / SUB_CASES，每个情况一个
`pytest.MonkeyPatch`。tool_review 当时的脚本没有留下。

这次照旧放在仓库外、不提交（/tmp/agentos_impl/attr/c3/regen/regen_c3.py，复用 fixture_writer.py；提交 2 的在 c2/regen/），一个脚本覆盖三份夹具；
tool_review 的驱动签名同样是 (case, monkeypatch)（tests/test_tool_review_golden.py:855-867），可以并进来。步骤：

1. 在提交 3 的父提交上运行，确认渲染器能逐字节复现三份现有夹具。
2. 脚本里写一个独立的「旧格式 → 新格式」换算，规则就是 9.3 的表。它只用来核对，不用来写文件。
3. 在改动后的代码上收集实际产出，逐情况断言「现有夹具经换算」与「实际产出」完全相同（含键序），
   并逐项断言 9.3「不该变」的部分相等。任何一处不符就停下查原因，不写文件。
4. 核对通过后，用实际产出渲染写回并更新 EXPECTED_SHA256，不手改字面量。
5. 运行三份黄金测试与全量测试。提交信息写明重生原因、脚本做了哪些核对、重生的情况数。

## 10. 升级与在途数据

### 10.1 Redis：键名带格式版本

`STREAM_FORMAT = "v2"`，事件流与投影的 key 变成 `agentos:run:v2:{key}:events|projection`（core/run_events.py:31、115-119）。
一处改动同时隔离投影与事件；LocalRunEventStore 在进程内，重启即清空，不用处理。

为什么不只在快照里带版本：Stream 里的事件本身没有版本，续跑后同一个 key 里新旧事件会混在一起，丢掉旧投影之后仍要
逐条判断事件是不是旧格式，这就是 D14 不允许的双格式解析。不隔离的后果见下表的「不隔离时」列。

| 场景 | 不隔离时 | 带版本后 |
|---|---|---|
| 已结束、还在 TTL 内的旧回合 | 新 reducer 把旧子运行帧折进主线（静默串线），旧帧经跟随路径原样发给新前端（runtime/turn_follow.py:132-150） | 新 key 不存在、回合也不在执行，订阅直接回 run_end(expired=true)（runtime/turn_follow.py:265-276），前端改走消息历史 |
| 升级后才被决定的等人回合；关停交还、被新进程认领的 running 回合 | 旧投影缺 main / sub_runs，静默得到空快照，前端用空内容替换这一轮 | restore 得到空状态，从 last_event_offset+1 接着写，首个事件 sequence>1，truncated=true（core/run_state.py:211-213），前端保留消息历史、只叠加新内容 |
| 新旧进程并存的窗口 | 跨进程取消读到旧执行的帧，串进主线的子代理块被当成半截回答补写进 session_messages（runtime/execution.py:578-580、620-621） | 旧进程写旧 key，新进程读不到；探测到执行结束后补发 run_end（runtime/turn_follow.py:108-123），前端刷新即可 |
| 旧 run_resumed 的 actor_watermarks | 读不到，并行成员的半截内容可能留下 | 不会读到旧事件 |

### 10.2 部署步骤

1. 提交 1、2 可以先单独发布：提交 2 带迁移 0043（`uv run alembic upgrade head`），只加列与 REST 字段，线路不变。
2. 提交 3 与前端改动同一次发布（D14，无兼容层）。已打开的旧页签需要刷新。
3. 发布后做一次 Redis 清理（运维动作，不是代码兼容）。关停时交还租约的 running 回合不写 run_end、不设 EXPIRE
   （runtime/execution.py:393、502-505），旧前缀下这类 key 没有 TTL，切到 v2 后没人再碰，会一直留着。只给它们补过期，
   不直接删除，给回滚留窗口：

```sh
# 示意：连接串从环境变量取，不写进命令与日志；9000 换成 AGENTOS_RUN_STREAM_TTL_SECONDS 的实际值
redis-cli -u "$AGENTOS_REDIS_URL" --scan --pattern 'agentos:run:*' \
  | grep -v '^agentos:run:v2:' \
  | while read -r key; do
      if [ "$(redis-cli -u "$AGENTOS_REDIS_URL" TTL "$key")" = "-1" ]; then
        redis-cli -u "$AGENTOS_REDIS_URL" EXPIRE "$key" 9000 > /dev/null
      fi
    done
```

团队流 key `team:{session_id}`（runtime/team.py:33-35）也随前缀迁移。旧 key 每次通知都会刷新 TTL
（runtime/team.py:192-197），会自然过期；前端经列表接口补齐（runtime/team.py:190）。

### 10.3 回滚

回滚到提交 3 之前的版本时，旧代码读旧前缀，新格式的 v2 key 不会被它读到，隔离是对称的。v2 下同样可能有关停交还、
没有 TTL 的 key，回滚后对 `agentos:run:v2:*` 做一次同样的补过期。只回滚提交 3 时迁移 0043 保留；回滚到提交 2 之前
要先 downgrade 0043，否则旧代码建子运行记录时不写 agent_name，违反 NOT NULL。

### 10.4 数据库与历史数据

| 数据 | 处理 |
|---|---|
| subagent_runs.agent_name | 迁移 0043 回填（8.3），之后 NOT NULL |
| 0040 之前的 subagent_runs（run_id 为空） | parent_id、turn_id 返回 null，前端不挂卡 |
| session_messages、session_snapshots | 不含 actor，不受影响 |
| 子运行的过程消息 | 本来就不落库，不受影响 |

## 11. 前端影响

前端与提交 3 同一次发布（D14）。行号基于 console 仓库当前工作区（含用户未提交改动），实施时以届时代码为准。

| 文件 | 改动 |
|---|---|
| src/interfaces/console/model.ts | 删 SseActor（:139-147）；SseEvent 删 actor（:276），加 sub_type、parent_id、sub_run_id、agent_id、agent_name、task；actor_watermarks（:265-266）改 sub_run_watermarks；attention 的 actor_run_id（:113）改 sub_run_id；事件分类注释（:218-219、253）；workflow 进度类型（:350-364）加 member_id；快照类型改 main / sub_runs |
| src/interfaces/console/runtime.ts | SubAgentRunResponse（:2-15）加 sub_run_id、parent_id、turn_id、agent_name |
| src/utils/sse-reducer.ts | :39-53 作用域键由 role + 名字改为 sub_run_id（主线一个固定作用域） |
| | :75-89 建子代理面板：id 用 sub_run_id，标题用 agent_name，task 取 turn_start 的 task，agentId 取外层 agent_id |
| | :120、143-170 块映射与 runId 改按 (sub_run_id, index) |
| | :220-251 findTool：子运行按 (sub_run_id, tool.id)，主线按 tool.id；删「缺 actor 时全局唯一候选」兼容路径 |
| | :274 按 role 分流改为按 `type === 'subagent_event'` 分流 |
| | :302-315 workflow_progress 仍在分流前早退，成员按 member_id 归并；子运行挂成员卡按 parent_id = member_id |
| | :528-534 fold 读 sub_run_watermarks；run_end、run_resumed 时收口全部子运行（D8） |
| | :662-753 回放快照改读 state.main、state.sub_runs、state.errors，不再按 role 过滤 |
| src/stores/console.ts | :889-891 已在快照里的子运行改取 state.sub_runs[].sub_run_id |
| | :948、960、1849、2107 「是否主线」的判定改为 `type !== 'subagent_event'` |
| | :2087 sub_run_watermarks |
| | :2111 删除 `ev.actor?.role === 'teammate'` 分支：lead 回合的流里不会有队友帧 |
| src/stores/team-runtime.ts | :234 回放快照只读 state.main（激活流只有该队友） |
| | :239 sub_run_watermarks（激活流实际不会带） |
| | :242 删除按 role 过滤，激活流的帧全部处理；身份沿用 team_activation 的 member（:266-272） |
| src/utils/session-runtime.ts | :4-12 mapSubAgentRuns：id 直接用 REST 的 sub_run_id，不再自己拼 `run-${id}`；名字用 agent_name；按 (turn_id, parent_id) 挂回父卡，parent_id 为空的只按会话列出 |
| src/components/workflow-graph/runtime.ts、types.ts | runtime.ts:37-51 由 agentId 反查面板改为按 member_id 找挂在成员卡下的子运行；types.ts:21 注释改 sub_run_id |
| src/routes/chat/components/workflow-graph/index.vue | :190 面板键改为 sub_run_id |
| 测试 | src/utils/sse-reducer.test.ts（76 处）、src/stores/console-turns.test.ts（38）、console.test.ts（15）、team-runtime.test.ts（16）、session-runtime.test.ts（9） |

不在本次范围：src/utils/sse-reducer.ts:383-387、src/stores/console.ts:81 的 permission_request 分支（后端早已不产出），
建议前端另行清理。

## 12. 与 HugAgentOS 的差异及理由

HugAgentOS 路径相对其 src/backend。前五行是 D13 逐条，后四行是其余差异。

| 方面 | HugAgentOS | 本设计 | 理由 |
|---|---|---|---|
| 子运行内工具匹配 | 子步骤挂在父工具卡下，按 tool_id 合并（core/chat/projection/reducer.py:57-82、core/chat/tool_log.py:361-373），同一父卡下的多次子运行共用一个命名空间 | 按 (sub_run_id, tool.id) 匹配 | tool_use id 只在单个运行内唯一（runtime/stream_assembler.py:19-24）；续跑重跑时同一父卡下会有多个子运行 |
| 块标识 | 自有子类型（start / content / thinking / tool_call / tool_result / end / error），不带块 index，正文追加到同类的最后一步（reducer.py:61-65） | sub_type 沿用原事件名，保留 block_start / block_stop / index | 子运行与主线共用一组块处理函数；index 分得开思考块与正文块；D4 只换归属 |
| 子运行描述 | start 子帧带 task，截断到 200 字（core/llm/subagents/tool.py:192） | 只在 turn_start 带完整 task | task 是完整 prompt，卡片要展示；只在开场帧带，不随高频增量帧重复 |
| 收口 | 子运行以自身的 end / error 子帧结束（tool.py:234、367） | 另由 run_end / run_resumed 兜底（D8） | 取消、失租、进程中断时子运行不发收尾帧（4.7） |
| 主线表达 | 主 Agent 帧不带归属，内部也靠「没有归属」表达 | 线路同样不带；内部用和类型 `MAIN \| SubRun` 显式区分 | 构造期就能拦下非法组合（3.2），不用 None 表示主线 |
| 父键字段名 | parent_tool_id | parent_id（D5） | Workflow 成员的父键是成员键 `member:{agent_id}`，不是工具 ID |
| sub_run_id | 每次调用现生成 12 位随机串（tool.py:176） | `run-{subagent_runs.id}` | 与运行记录一一对应，REST 与续跑水位都按它关联 |
| Workflow | 不进流 | 编排者是主线，成员挂成员卡（D1、D3） | 已定决策，见业界共识第 2 条 |
| 子步骤持久化 | 子步骤累积进父调用的 tool_calls_log，刷新后回放（tool_log.py:383-430） | 子运行过程不落库，刷新后卡片显示 REST 的 prompt、report、error_message | 现状如此，本次不改；快照在 TTL 内仍有完整过程 |

## 13. 实施步骤与提交划分

每个提交都先跑 tests/test_import_isolation.py，再跑相关测试与全量测试（PG 测试连 AGENTOS_TEST_DATABASE_URL），
全部通过才提交。线路格式的后端改动集中在提交 3，一次落地。

| 提交 | 内容 | 线路 | 黄金夹具 | 前置条件 |
|---|---|---|---|---|
| 1 `fix(subagent): 子运行异常上抛前必发 error` | runtime/subagent.py 的失败收尾（15.1 第 2 条）；tests/test_subagent_runner_closing.py | 不变 | 不变（只动异常路径） | 无 |
| 2 `feat(subagent): 子运行显示名与运行记录的父键字段` | SubAgentSpec.agent_name / public_name；build_agent_spec 与 build_teammate_spec；subagent_runs.agent_name 与迁移 0043；open_subagent_run 落列；SubAgentRunResponse 加 sub_run_id、parent_id、turn_id、agent_name；9.1、9.2 中标提交 2 的测试 | 不变（actor.name 仍是内部运行标识） | 重生三份：react_loop 6/30、memory_port 7/26（run_create 替身替换 SubAgentRunRepository.create、签名固定，多收 agent_name 并记进 run.create）；role_context 16/80（另有 6 个 spec/ 情况用 dataclasses.fields 观测规格全部字段；「不许改」输入区 dynamic/tmp_writable 带 agent_id 而无名字，补 agent_name="验收"）。其余五份不变 | 无（15.1 第 4 条已确认） |
| 3 `feat(stream): 删除 SSE 线路上的 actor，改用归属规则` | 第 8 节标 3 的全部改动：归属和类型、StreamEvent 包装、member_id、sub_run_watermarks、run_state 新结构与 D8 收口、合并键、Redis 键名版本、Actor 与 MemberView 收窄、attention 改名；9.1 的测试改动与 9.2 中标提交 3 的测试；三份夹具按 9.4 重生 | 按第 3 节 | 重生三份 | 前端同版本就绪（15.2 第 1 条已拍板） |
| 4 `docs: 同步 SSE 归属规则` | 第 14 节的文档与 README.md；本稿状态改为已实现，实施偏差回写正文并记入第 16 节 | 不变 | 不变 | 提交 3 |

提交 3 内部的落地顺序（同一个提交里，便于自查）：

1. core/events.py：归属和类型、StreamEvent、WorkflowProgressInfo、RunEvent；删 TeamRef 与线路序列化，收窄 Actor。
2. core/run_state.py、core/delta_coalescer.py、core/run_events.py。
3. runtime：stream_assembler → subagent → teammate → workflow → lead / lead_loop → cancel_partial → scripts。
4. session / team 的 attention 改名与 docstring。
5. 测试：先改单元测试与构造，再重生三份夹具，最后跑 PG 测试与全量测试。

前端（console 仓库）按第 11 节改，与提交 3 同一次发布；发布后按 10.2 做 Redis 清理。

## 14. 文档同步

| 文档 | 位置 | 改法 |
|---|---|---|
| docs/short-transaction-design.md | :507-509 | Workflow 续跑按成员子运行给出各自水位：`actor_watermarks` 改 `sub_run_watermarks` |
| | :1127-1131 | 「按 `actor.run_id` 给出」改「按 sub_run_id 给出」；「覆盖这些 actor」「留下内容的成员 actor」改称子运行 |
| | :1465 | 前端契约「run_resumed（含 actor_watermarks）」改名 |
| | :1481、1483 | 回合列表的 `actor_run_id` 改 `sub_run_id`；「事件里的 `actor.run_id`」改「subagent_event 的 sub_run_id」 |
| | :1447 | 原稿漏列。第 10B 步「与初稿的出入」是历史记录，只注明 `actor_watermarks` 后改名 `sub_run_watermarks` |
| docs/console-api-integration-audit.md | :92、141、145、235 | actor 事件、快照恢复 actors / errors / Workflow 的描述改成第 3、5 节的格式 |
| | :119、209 | /teams/subagent-runs 的用法补新字段与 (turn_id, parent_id) 挂回 |
| docs/multi-agent-orchestration-design.md | :148-149、346、471-476 | 早期设计稿，不逐句改；在这几处加一句「已由 docs/stream-attribution-design.md 的归属规则取代」 |
| README.md | :110、112、115、118、120 | 原稿漏列。SSE 一节的 actor_watermarks、带 actor 的帧示例、`actor.role`、`actor.agent_id` 改成主线帧与 subagent_event 的说明，示例取 to_dict 实际产出 |
| docs/agentos-tool-governance-refactor-plan.md | :334、439、484、550 | 讲内部 Actor 与 actor_role，属内部身份（D11 保留），不改 |
| docs/mcp-design.md | :421-430、525、1203-1261 | `actor_user_id` 与 create_server 的 actor 指操作用户，不是线路字段，不改 |
| CLAUDE.md、AGENTS.md、docs/agent-architecture.md、docs/model-service-and-chat-options.md | — | 不描述 actor 线路字段、actor_watermarks 或 state.actors（后两份只有 compactor、memory_extractor 等子串），不改 |

代码内的说明随代码在提交 3 一起改：core/events.py:1-13、23-34、68-76、116-118、307-311、438、564-567；
core/run_state.py:3-44；core/delta_coalescer.py:7；harness/app/ports.py:56；harness/app/loop.py:35；
runtime/stream_assembler.py:52-72；runtime/subagent.py:441、458、658-659、816；runtime/workflow.py:105、1024-1026；
runtime/scripts/workflow.py:24-27；runtime/lead_loop.py:354；team/service.py:1226；session/service.py:2343、2370；
session/schemas.py:197。core/events.py:83、128 关于 agent_id「仅 workflow 成员携带」的注释已与代码不符（委派也带），
随 Actor 收窄一并删除。hooks/__init__.py:43 说的是内部 Actor，不改。

## 15. 已确认并实施的事项

### 15.1 实施项

2026-11-23 确认，已在提交 1～3 实施，正文按实现写。

**1. 子运行的块不带 segment（提交 3）。**
- 做法：sub_runs[].blocks 不带 segment。run_state 拆成两种块：`Block`（子运行用）与它的子类 `MainBlock`（主线用，多一个 segment）。
- 证据：一次 `SubAgentRunner.run` 只建一个装配器（runtime/subagent.py:687）、只发一次 turn_start（:690，不在循环里）；
  sub_run_id 是新插入记录的主键（:647-657）；续跑重跑建新记录（team/service.py:1150-1163）。(sub_run_id, index) 已经唯一，
  segment 在子运行里恒为 1。
- 理由：留一个恒为 1 的字段，前后端都要各写一段「子运行的 segment」逻辑；拆类型后由类型保证，也与 D7 的 sub_runs 字段表一致。

**2. 子代理异常退出时的收尾（D9 违例路径，提交 1）。**
- 做法：`SubAgentRunner.run` 在 turn_start 之后的失败收尾抽成 `_fail`，循环抛出的异常和成功路径 finish 写抛出的异常都走它：

```python
# runtime/subagent.py（context 为 session_id、turn_id、agent_type=member_name、duration_ms）
async def _fail(
    self, origin: SubRun, member_name: str, session_id: int, run_id: int,
    fence: RunFence, exc: Exception, started_at: float,
) -> None:
    logger.exception("子代理运行失败", extra=context)
    try:
        await self.uow.write(fence, finish_subagent_run, run_id, None, str(exc), self.bus.folded_offset)
    except LeaseLostError:
        raise
    except Exception:
        logger.exception(
            "子代理失败收尾写入失败，仍发出子运行 error，子运行记录 ID=%s",
            run_id,
            extra={**context, "subagent_run_id": run_id},
        )
    await self._emit_event(
        StreamEvent.error_event(
            origin, session_id, ErrorInfo(code="SUBAGENT_RUN_FAILED", message=str(exc), fatal=True)
        )
    )
```

  调用处：`except LeaseLostError: raise` 在前，`except Exception as exc: await self._fail(...); raise` 在后。
  - member_name 是 spec 的运行标识（如 delegate-天气）。黄金 react_loop 的 subagent/run_model_error 固定了「子代理运行失败」日志的
    消息与 extra，这条日志保持原样，子运行记录 ID 只放在新增的「子代理失败收尾写入失败…」日志里。
  - 成功路径 finish 写失败时同样记「子代理运行失败」，日志里的异常是写异常本身。
  - 补写 failed 时失租：上抛的是 LeaseLostError（原异常在 `__context__`），不发 error，按失租由 D8 收口。
- 证据：改前失败路径先写 finish 再发 error（runtime/subagent.py:724-735），成功路径先写再发 turn_end（:738-744）。写抛出
  非失租异常（如 DatabaseTimeoutError）时子运行收尾帧不发，父卡收尾帧却照发（tools/actions.py:353；runtime/workflow.py:397、609）。
- 理由：error 的发出不再依赖任何可失败的写，D9 第二句由代码结构保证。finish 是「只在仍 running 时写」的条件写
  （team/subagent_run_repository.py:43-55），成功写的提交结果不明时再补一次 failed 也不会覆盖 succeeded；这种极端情况下
  REST 可能显示 succeeded，父调用按失败收尾，以父调用为准。失租与取消不发：失租时 bus 已停止写入，CancelledError 不是 Exception，
  都由 D8 收口。

**3. 取消、失租、进程中断由 D8 收口，不加「父卡收尾即收口」规则（提交 3）。**
- 做法：reducer 只按 D8 在 run_end / run_resumed 上收口，不另加「父卡收尾帧到达时收口挂在它下面的子运行」。
- 证据：4.7 的表。父卡有收尾帧而子运行没有终止帧的路径只有 finish 写失败，由第 2 条修掉；turn_start 之前失败的没有子运行。
- 理由：D9 只约束父卡收尾帧存在时的先后，取消、失租、进程中断时父卡也没有收尾帧，两者不冲突。修掉违例后不变量由发出端保证，
  reducer 再加补偿规则会掩盖发出端的回归，前后端还要多维护一条规则。由 tests/test_subrun_ordering.py 守住。

**4. agent_name 取 Agent 显示名，REST 落列（提交 2）。**
- 做法：数据库 Agent 取 agents.name 原文，内置子代理取 agent_type 值。SubAgentSpec 加 `agent_name` 与属性 `public_name`，
  build_agent_spec 与 build_teammate_spec 填 config.name，`__post_init__` 规定 agent_id 与 agent_name 同有同无。
  `SubAgentRunner.run` 只算一次 public_name，同时交给 SubRun 与运行记录。REST 的 agent_name 读 subagent_runs 新列（迁移 0043 回填）。
- 证据：runtime_name 带 wf- / delegate- 前缀并截断到 120（runtime/workflow.py:116-128、harness/adapters/tools/builtin/agent.py:29-31），
  还兼作网关 principal_name、审核的 agent_type、member_name、SubAgentRunReport.agent（runtime/subagent.py:333、347、678；
  team/service.py:1157；agent.py:235），不能改。SubAgentSpec 没有不带前缀的名字（harness/domain/roles/subagent.py:84-97）。
  两个 build_agent_spec 调用点都有 config.name（runtime/workflow.py:275、agent.py:212），与 workflow_progress.member_name 同源
  （runtime/workflow.py:358-360），成员卡与子运行卡的名字一致。
- 理由：剥前缀还原不了截断的名字。REST 按 agent_id 现查 agents.name 有两个问题：Agent 改名或软删后与当时的流不一致；
  内置子代理没有 Agent 行。落列让流与 REST 同源，记下的是运行当时的名字。

**5. Redis 键名带格式版本，部署后补 TTL（提交 3）。**
- 做法：`agentos:run:v2:{key}:events|projection`；发布后按 10.2 给旧前缀下无 TTL 的 key 补过期。
- 证据与理由：见 10.1。一处改动隔离投影与事件，各场景都走现有路径；只在快照里带版本做不到不解析双格式。

**6. 续跑对账判定子运行已成功时，卡片正文由 tool_result 与 REST 的 report 补齐（方案 A，不改代码）。**
- 现象：上一次执行里子运行已 succeeded，父调用的结果还没提交就中断。续跑时对账直接补 tool_result、不重跑
  （harness/adapters/tools/builtin/agent.py:135-160）；主 Agent 续跑不带子运行水位（runtime/lead.py:231-235），该子运行流出的块都在
  回合水位之后，被 run_resumed 丢掉（core/run_state.py:262-300），卡片只剩空壳。

| 方案 | 做法 | 优点 | 代价 |
|---|---|---|---|
| A（已采用） | 不改 D6。卡片正文用续跑里补发的主线 tool_result（带报告），刷新后用 REST 的 report | 不加机制；与快照过期后刷新的显示一致 | 这次子运行的过程块看不到 |
| B | 主 Agent 续跑也带 sub_run_watermarks（取 `lane_watermarks(turn_id, "lead")`，team/service.py:1225-1237） | 与 Workflow 规则统一，过程块保留 | 改动已拍板的 D6 |

- 理由：只在「finish 已提交、父调用结果未提交」之间中断才出现，窗口很窄；A 的显示与「刷新后只剩 report」这条已有路径相同，
  子运行过程本来也不落库。

**7. 内部 Actor 收窄到 role、name（提交 3）。**
- 做法：删 run_id、agent_id、task、team；subagent_actor / teammate_actor 只收 name。
- 证据：task、team 只有 to_dict_full 读（core/events.py:86-97）；run_id、agent_id 改造后只剩 delta_coalescer 读
  （core/delta_coalescer.py:30-32），改键后无人读；Hook 只读 role（hooks/builtin.py:62），网关只读 role、name（tools/actions.py:152-167）。
- 理由：D11「只为线路服务的字段一并删」，CLAUDE.md「功能删除」不留无调用的字段。代价是 tool_review 的 executions 重生（15.2 第 1 条）。
  同一理由删了 MemberView 的 team_id、prompt（8.3）。

**8. 父卡下多条子运行全部保留（提交 3）。**
- 做法：快照的 sub_runs 与 REST 都保留同一父卡下的全部尝试，按出现顺序（REST 按 id 升序），最后一条是当前的。
- 证据：续跑重跑建新记录，旧记录改 interrupted（team/service.py:1150-1154）；REST 已返回 interrupted 记录，前端已映射这个状态
  （src/utils/session-runtime.ts:7-8）。
- 理由：reducer 不需要判断哪条被取代（快照项里没有 turn_start 的 sequence，D7 的字段表也不含）；快照与 REST 口径一致。

**9. 构造期的附加约束（提交 3）。**
- 做法：`StreamEvent.__post_init__` 另外规定：SubRun 的 error 必须 fatal=true；SubRun 的 turn_start 必须带 task、其他 sub_type
  不得带，主线帧不得带 task；origin 不是 MainLine / SubRun 时抛 TypeError。`SubRun.__post_init__` 规定 parent_id、sub_run_id、
  agent_name 必须是非空字符串。
- 证据：子运行唯一的 error 发出点是 fatal=true（runtime/subagent.py:728-735）；D2 要求 turn_start 带 task、四个外层字段每帧都有。
- 理由：reducer 的「子运行 error 即收口」（第 6 节 R7）依赖它；靠构造时抛错保证，不靠约定。TypeError 拦下漏改的调用点
  把内部 Actor 当归属传入，否则它会被静默序列化成主线帧。

**10. 「没有 sub_run_watermarks」的用例改写（提交 3）。**
- 做法：tests/test_run_state.py:318-321、tests/test_subagent_workflow_pg.py:739 改写成「没有 sub_run_watermarks 时按回合水位」，
  不再表述成旧事件兼容。
- 理由：主 Agent 续跑本来就不带这个字段（D6）；D14 不做兼容层。

**11. 刷新后 Workflow 成员卡的还原不新增接口。**
- 做法：成员卡的状态与内容从 /teams/subagent-runs 按 (turn_id, parent_id=member:{agent_id}) 还原；没运行过的成员没有记录，按「未开始」显示。
- 证据：没有回合级 Workflow 计划的 REST 接口（workflow/api.py 只有定义的增删改查）；冻结的计划在 workflow_turns（workflow/models.py:165-176 一带）。
- 理由：D10 只定了 subagent-runs 的字段。节点列表若要以冻结计划为准（定义可能已改），需要另行设计「回合计划」接口，不在本次范围。

**12. 头部裁剪时的子运行建项（提交 3）。**
- 做法：子运行首帧不是 turn_start 时照样建项：task=null，in_turn=true（首帧是 turn_end / error 时按 R8 / R7）。
- 理由：外层字段每帧都有，建项不缺信息；见到非终止帧说明子运行在跑，置 false 会被前端显示成已结束；最终由 turn_end、error
  或 D8 收口。改前 actors 首次出现时 in_turn 取默认值 false（core/run_state.py:384-398），这里有意不同。

### 15.2 已拍板并实施

**1. tool_review 黄金测试的「不许改」区必须改（提交 3）。**
- 位置：
  - `_jsonable`（tests/test_tool_review_golden.py:404-418）在「观测（不许改）」区（:395 起），对内部 Actor 调 `to_dict_full()`。
  - `_runner_identity`（:371-392）在「情况：子代理（字面量的输入，不许改）」区（:283-394），用 subagent_actor / teammate_actor 构造事件来源。
  - 文件头规定只允许改「驱动」一节（:8-9、:659）。
- 为什么必须改：D11 删除 to_dict_full，`_jsonable` 不改就跑不起来；D2 要求子代理情况的事件带 SubRun（parent_id、sub_run_id、
  agent_name），队友情况在主线上，`_runner_identity` 不改就给不出归属值。
- 改法：`_runner_identity` 多返回一个归属值：子代理与委派 `SubRun(agent_call(_TURN_ID).tool_use_id, "run-11", spec.agent_id, spec.public_name)`
  （parent_id 为 agent-call），Workflow 成员 `SubRun(member_call(_TURN_ID, 7).tool_use_id, "run-11", …)`（member:7），队友 `MAIN`；
  内部 Actor 只收 name（subagent_actor / teammate_actor）。`_jsonable` 对 Actor 显式输出 `{"role", "name"}`。驱动给 `_execute_tool_calls` 补 `origin=`。
  文件头补一段：改了哪两处、为什么、按 CLAUDE.md 黄金测试第 12 条用实际产出重生。
- 实际变化：events 67 条按 9.3 变；executions[].actor 23 处只剩 role、name；其余观测逐字不变，按 9.4 核对后重生。
- 结论（2026-11-23）：同意改这两处「不许改」区，并按 15.1 第 7 条收窄 Actor；executions 随之变化，按 9.4 用实际产出重生。

## 16. 实施记录

正文已按实现改正，这里按提交列出与原稿的差异及理由。

### 提交 1（76c2386）

- 补写 failed 时失租，上抛 LeaseLostError、不发 error，原稿写「抛原异常」（15.1 第 2 条）。
- 「子代理运行失败」日志的消息与 extra 不变（黄金固定了它），子运行记录 ID 只进新增日志；成功路径 finish 写失败也记这条日志（15.1 第 2 条）。

### 提交 2（5a6350b）

- 原稿说黄金不变，实际重生 react_loop、memory_port、role_context 三份：run_create 替身签名固定要收 agent_name，role_context 的
  spec/ 情况观测规格全部字段，「不许改」输入区 dynamic/tmp_writable 违反新约束、补 agent_name（第 13 节）。
- build_teammate_spec 同样填 agent_name，原稿 8.3 漏列：它也带 agent_id，不填即违反同有同无约束（8.3、15.1 第 4 条）。
- agent_name 新约束带来的测试改动在本提交完成，原稿记在提交 3（9.1）。
- REST 的 sub_run_id 是 computed_field，序列化排在最后（7.1）。
- 迁移 0043 在测试库与开发库都做过往返；开发库存量 4 行按 8.3 的规则回填。

### 提交 3（331898e）

- MemberView 删 team_id、prompt，原稿未列：只用来拼 TeamRef 与 Actor.task，删后无人读；三份黄金的替身随之删两行 kwargs（8.3、9.1）。
- `_run_react_loop` / `_execute_tool_calls` 的 origin 是必填关键字参数，原稿只说「签名加归属」：actor 与 origin 同为身份值，
  按位置易传反（8.2）；`_fail` 另收 member_name，保持日志的 agent_type（15.1 第 2 条）。
- MainLine 用单值枚举，单例由语言保证；`__post_init__` 多拦两种组合（第 2 节、3.2、8.1、15.1 第 9 条）。
- turn_end 载荷沿用旧顺序，usage 在 stop_reason 之前，原稿示意相反（3.2、4.1）。
- MainBlock 是 Block 的子类，块处理函数靠 `_Lane` 协议共用（8.1）。
- 子运行 turn_start 不清 usage、stop_reason（R5）。
- react_loop 子运行的 parent_id 是 toolu_agent_1，原稿写 harness_factory 的默认 agent-call；tool_review 不经 run()，
  取 agent-call 与 member:7（9.3、15.2）。
- 测试归属：9.1 漏列 tests/test_mcp_bindings_runtime.py，test_react_loop_golden.py 不是「不变」；test_subrun_ordering 跑真实执行体，
  回合列表单测放在 tests/test_turn_attention_pg.py（9.1、9.2）。
- 第 14 节之外还改了几处 docstring：core/events.py 的 EventType / ActorRole / RuntimeEvent，runtime/subagent.py 的 SubAgentLoopRun，
  runtime/workflow.py 的 `_emit_progress`，runtime/cancel_partial.py 模块，runtime/scripts/calls.py 的 TurnResults / MemberResults / result_events。

### 提交 4

- 第 14 节漏列 README.md 的 SSE 一节与 docs/short-transaction-design.md:1447，本提交一并改。
