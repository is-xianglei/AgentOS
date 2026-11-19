# 队友回信唤醒 lead 时死锁

队友在一个工作周期里用 `SendMessage` 回复 lead，工具调用会同步等 `wake_lead` 返回。`wake_lead` 新开一个事务去锁会话行，而这一行已经被队友自己还没提交的周期事务锁住。等待环里有一条边在 Python 里，PostgreSQL 的死锁检测看不到，库里也没配锁等待超时，于是会话一直卡在执行中，相关连接一直不释放。

| 项 | 内容 |
| --- | --- |
| 状态 | 已修复（未提交），见第 8 节；现场仍在 |
| 引入提交 | 357d9a4（Team 改为邮箱机制） |
| 发现 | 2026-11-15 13:55，前端联调 Team 会话时 |
| 现场 | 会话 4255，数据库连接 73571 / 73573 / 73595 |

时间均为北京时间（数据库里是 UTC，减 8 小时）。第 1～7 节的代码行号是修复前的工作区，第 8 节是修复后的；这条链路在已提交的 357d9a4 里就存在，和 Team 定义那批未提交改动无关。

## 1. 现象

- 会话 4255 的状态一直是 `running`，`active-turn` 返回 `executing: true`，`last_event_offset` 从 13:55 起停在 129。15:24 再查，三个连接仍在等待。
- lead 已经把最终回答流式输出完了，但回合没有收尾。
- reviewer 的激活 `219e7581-a83f-4d1f-b64f-e4e6ce0e3fb0` 一直是 `running`。它收取的消息 304 的 `read_at` 仍为空（周期事务没提交）；它发给 lead 的消息 305 已经提交。
- 前端这个会话一直显示执行中，用户再发消息会被拒。

## 2. 怎么触发的

1. 建一个 Team，名单是 writer、reviewer 两个成员，都绑定自建 Agent。
2. 用这个 Team 新建会话，让 lead 先派 writer 写一句问候语，再派 reviewer 检查，最后汇总。
3. lead 等回复时调用了需要审批的 `Bash`（`sleep 3`），用户拒绝，回合恢复执行。这一步只是让 lead 回合在 reviewer 回信时仍在执行，和死锁本身无关。
4. lead 用 `SendMessage` 把检查任务派给 reviewer，reviewer 被唤醒。
5. reviewer 在工作周期里调用 `SendMessage` 回复 lead「得体」，随即卡住。

## 3. 等待环

卡住后从 `pg_stat_activity` 和 `pg_locks` 读到的实际情况：

| 连接 | 是谁 | 事务开始 | 已持有 | 在等 |
| --- | --- | --- | --- | --- |
| 73571 | reviewer 激活的工作周期 | 13:55:01 | 会话行的 `FOR KEY SHARE`：13:55:03 为这次 `SendMessage` 插入 `tool_calls` 时，外键检查加上的。另有消息 304 的已读标记，未提交 | `idle in transaction`：连接空闲，Python 在等 `SendMessage` 工具里的 `wake_lead` 返回 |
| 73595 | `wake_lead` → `lock_for_team_turn` | 13:55:03 | 会话行的元组锁，排在等待队列第一位 | `SELECT … FOR UPDATE` 会话行，等 73573 的事务（xid 96793）；它结束后还要等 73571 |
| 73573 | lead 回合（审批拒绝后恢复） | 13:54:59 | 会话行的 `FOR KEY SHARE`，同样来自本回合插入 `tool_calls` 的外键检查 | 13:55:05 回合收尾时 `SELECT … FOR UPDATE` 会话行，等 73571 的事务（xid 96797） |

```text
              Python 里 await wake_lead（数据库看不到这条边）
  ┌────────────────────────┐ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─▶ ┌────────────────────────┐
  │ reviewer 的工作周期    │                                │ wake_lead 的新事务     │
  │ 73571 持有 KEY SHARE   │                                │ 73595 请求 FOR UPDATE  │
  └────────────────────────┘                                └────────────────────────┘
               ▲                                                         │
               │ FOR UPDATE，等 73571 提交                               │ FOR UPDATE，等 73573 提交
               │                                                         ▼
               │                                            ┌────────────────────────┐
               └─────────────────────────────────────────── │ lead 回合              │
                                                            │ 73573 持有 KEY SHARE   │
                                                            └────────────────────────┘
```

去掉 lead 回合，73595 照样要等 73571，环仍然成立。

**为什么没有被自动打断**：PostgreSQL 只能看到 73595 → 73573 → 73571 这条链，链尾 73571 是空闲事务，不在等任何锁，所以 `deadlock_timeout`（1s）之后的检测不会判定为死锁。库里 `lock_timeout` 和 `idle_in_transaction_session_timeout` 都是 0，代码里也没有设，三个连接会一直挂到进程重启。

## 4. 代码路径

1. `runtime/subagent.py:996` `_run_cycle`：一个工作周期从收件、ReAct 到 `finish_cycle` 是同一个事务，第 1030 行才提交。周期里的工具调用都在这个事务里执行。
2. `tools/service.py:260` `start_call` → `tools/repository.py:137` `ToolRepository.start`：执行工具前先插入 `tool_calls` 并 flush。`tool_calls.session_id` 有外键 `tool_calls_session_id_fkey` 指向 `sessions`，外键检查会对这一行会话加 `FOR KEY SHARE`，持有到事务结束。
3. `harness/adapters/tools/builtin/team.py:206` `SendMessageTool.run` → `runtime/team.py:145` `TeamRuntime.send`：消息在独立的短事务里提交，这一步没有问题。但提交后在工具调用内部直接 `await self._after_delivery(...)`（第 173 行），收件人是 lead 时进入 `wake_lead`（第 176 行）。`spawn` 在第 142 行有同样的写法。
4. `runtime/agent.py:299` `start_team_turn` → `session/service.py:428` `lock_for_team_turn` → `session/repository.py:217` `get_for_update`：新事务对会话行 `SELECT … FOR UPDATE`。它先加锁再判断 `status != "idle"`，所以 lead 正在执行时也会去抢这把锁。
5. `runtime/agent.py:745` `_complete_turn` → `:407` `_fence_lease` → `session/service.py:803` `lock_owned_turn`：lead 回合收尾时同样对会话行 `FOR UPDATE`。本次现场里它被 reviewer 周期事务的 `FOR KEY SHARE` 挡住。

## 5. 影响范围

除标为「实测」的条目，其余是按代码和 PostgreSQL 行锁规则推断的，没有单独复现。

- **实测**：lead 回合执行中，队友在工作周期里用 `SendMessage` 回复 lead，会话卡死。
- **推断**：lead 空闲时同样会卡。`wake_lead` 的 `FOR UPDATE` 直接和队友周期事务自己的 `FOR KEY SHARE` 冲突，环里不需要 lead 回合。
- **推断**：关停握手每次都会触发。队友回 `shutdown_response` 时收件人必然是 lead。发给 lead 的 `plan_approval_response` 同理。
- **推断**：每发生一次占住 2～3 个数据库连接直到进程重启。`database/engine.py:20` 没有设置连接池大小，用的是 SQLAlchemy 默认的 5 个加 10 个溢出，发生几次之后整个后端会拿不到连接。
- **推断**：卡住的会话里，取消接口也要对同一行加锁，预计会挂住，没有试。
- **实测正常**：队友不调 `SendMessage`，靠周期结束时的 `idle_notification` 回结论。`_run_activation` 在 `async with` 退出后才调 `wake_lead`（`runtime/team.py:286`），自动回合正常发起。
- **实测正常**：lead 用 `SendMessage` 给队友派活。`wake_members` 只锁 `team_members`，不碰会话行。

## 6. 修复建议

按优先级排列，供后端取舍。

1. **不要在还开着事务的调用里同步等唤醒。** 这是根因。`TeamRuntime.send` 和 `spawn` 的 `_after_delivery` 改到调用方事务提交之后再执行，两种做法：
   - 工具里只登记「待唤醒」，lead 回合在提交后执行，队友在 `runtime/subagent.py:1030` 的提交之后执行。lead 收件本来就有 `before_round` 和回合结束后的 `kick_lead`，延迟最多到本周期结束。
   - 把 `_after_delivery` 放进后台任务（`asyncio.create_task`，保留任务引用并记录异常），工具立即返回。`wake_lead` 仍会等到周期事务提交才拿到锁，但不再成环；代价是等锁期间多占一个连接。
2. **只改普通列的会话行锁改用 `FOR NO KEY UPDATE`。** SQLAlchemy 写法是 `with_for_update(key_share=True)`。它不和外键检查的 `FOR KEY SHARE` 冲突，往子表插数据就不会挡住会话状态机。只需改 `session/repository.py:217` 一处，`lock_required`、`lock_for_team_turn` 等调用方都会生效。改之前确认没有地方依赖 `FOR UPDATE` 去挡删除会话或修改主键。

   | 已持有 \ 请求 | FOR NO KEY UPDATE | FOR UPDATE |
   | --- | --- | --- |
   | FOR KEY SHARE（外键检查） | 兼容 | 冲突 |
   | FOR NO KEY UPDATE | 冲突 | 冲突 |

   单做这一条，本次的环就不成立。但「事务里同步等另一个事务」的写法还在，以后换一种锁可能再出现，建议和第 1 条一起做。
3. **唤醒路径加锁等待超时兜底。** 在 `wake_lead`、`wake_members` 的事务里 `SET LOCAL lock_timeout = '5s'`。超时后现有的 `except` 会记日志并返回，由 `run_reaper_loop`（默认每 15 秒）的 `sweep` 补唤醒。不建议用 `idle_in_transaction_session_timeout`，队友周期等模型输出时本来就是空闲事务，会被误杀。
4. **补回归测试。** 在 `tests/test_team_mailbox_pg.py` 或 `tests/test_team_runtime_pg.py` 加用例：队友在工作周期里 `SendMessage` 给 lead，分 lead 空闲、lead 回合执行中两种情况，断言在限定时间内完成，并且 lead 空闲时发起了自动回合。关停握手也覆盖一遍。

## 7. 现场与恢复

现场还没动，可以直接看。查看等待关系：

```sql
select pid, state, wait_event_type, xact_start,
       pg_blocking_pids(pid) as blocked_by,
       left(query, 120) as query
from pg_stat_activity
where datname = current_database() and state <> 'idle'
order by xact_start;
```

重启后端进程会释放这三个连接。会话 4255 的回合和 reviewer 的激活能否被启动时的孤儿回收正确收尾，没有验证，重启后请顺带确认一下。

## 8. 修复

2026-11-15 修复，未提交。做了第 6 节第 1、2 条（第 1 条取后台任务的做法），另把唤醒路径的取锁改成不等锁；
第 3 条的 `lock_timeout` 没做，唤醒路径不等锁之后用不上。约定写进了 CLAUDE.md「Agent 核心（harness）约定」第 14 条。

### 8.1 唤醒路径不等锁

- `session/repository.py:228` 新增 `try_lock`：`FOR NO KEY UPDATE SKIP LOCKED` 取会话行，不存在或被别的事务锁着都返回 None。
  共用的 `get_for_update` 返回 None 的语义不变，其他调用方仍把 None 当「会话不存在」。
- `session/service.py:428` `lock_for_team_turn` 改用它。行被锁着说明有人正在改会话状态：锁持有者是 lead 回合收尾时，
  它提交后会再调一次 `wake_lead`（`runtime/agent.py:477`、`:666`）；取消、用户发言、审批恢复、回收等其余情况
  由 `sweep` 兜底，最长晚一个回收周期（`AGENTOS_RUN_REAPER_INTERVAL_SECONDS`，默认 15 秒）。

### 8.2 工具调用里的唤醒交给后台任务

> 已被持久化执行取代（docs/short-transaction-design.md §18 第 5 步）：队友激活的每一步是独立的短事务，团队写工具是事务型工具，
> 唤醒以提示交给每进程一个的调度器；`_pending_wakes`、`wait_pending_wakes`、`_wake_in_background` 已删除。下文记录的是当时的修复。
> docs/short-transaction-design.md 第 7 步起 lead 一侧同样只靠数据库唤醒：发给 lead 的消息走入队握手建 queued 回合，
> 终态脚本建后继回合，`wake_lead`、`lock_for_team_turn`、`sweep` 与 `AGENTOS_RUN_REAPER_INTERVAL_SECONDS` 已删除；
> 对应回归改为「入队不等会话行」（`test_reply_to_idle_lead_is_not_blocked_by_session_row_lock`）。
> 第 8 步起人工交互路径不再锁会话行互斥（`lock_required` 删除），决定与取消先锁轮次行；
> `test_child_row_insert_does_not_block_session_state_locks` 随之改为断言 `lock_interaction_turn`（FOR UPDATE）与
> `lock_owned_turn` 不被子表插入的 KEY SHARE 挡住。
> 第 12 步起会话表只存生命周期（active / archived），运行态由最近一轮派生，会话行不再承担状态机，也没有路径为改状态锁它。

- `runtime/team.py:249` `_wake_in_background`：`spawn`、`send` 提交投递后把 `_after_delivery` 交给后台任务，工具立即返回，
  「开着事务等另一个事务」这条 Python 里的边没有了。
- `TeamRuntime` 由组装根按需现建，登记放在模块级：`runtime/team.py:49` `_pending_wakes` 持任务强引用，
  完成回调移除并记录意外异常（取消不记；`wake_members`、`wake_lead` 自己已兜住业务异常）。
- `runtime/team.py:68` `wait_pending_wakes`：等本进程全部后台唤醒（含等待期间新登记的），超时取消剩余的。
  `main.py:74` 关停时在 `shutdown_executions()` 之后调用，时限与执行的关停相同（`LOCAL_STOP_TIMEOUT_SECONDS`，5 秒）；
  测试也用它等唤醒。被取消的唤醒不丢消息，消息已在收件箱里，由其他进程或重启后的兜底补上。
- 没采用「登记后等调用方提交再唤醒」：当时 lead 回合的事务贯穿整个回合，推迟到提交会让队友直到 lead 回合结束才开工。
  持久化执行之后这个前提不存在了：lead 回合每一步都是短事务，团队写工具与调用记录同一次提交，唤醒以提示在提交后交给调度器
  （docs/short-transaction-design.md §5.5、§7.3）。
- `_run_activation`、`_fail_before_start`、`sweep` 和 lead 回合收尾之后的唤醒本来就在事务之外，仍然同步 await。

### 8.3 会话行锁改为 FOR NO KEY UPDATE

- `session/repository.py:217` `get_for_update` 改为 `with_for_update(key_share=True)`，`lock_required`、`ensure_runnable`、
  `lock_owned_turn`、取消、交互恢复、回收一起生效。这些调用方只改会话的普通列；FOR NO KEY UPDATE 与外键检查的
  KEY SHARE 兼容，往子表写数据的长事务不再挡住会话状态机，两把 FOR NO KEY UPDATE 之间、与 DELETE 之间仍互斥。
- `sessions` 只有 `sessions_pkey` 一个唯一索引，会话行上的 UPDATE 不会升级成 FOR UPDATE；全仓没有别处对会话行加 FOR UPDATE。
- 轮次行没改，见 8.5。

### 8.4 回归测试

`tests/test_team_wake_deadlock_pg.py`：真实 PostgreSQL、多个真实连接、数据真实提交，用例结束物理删除。
测试连接设 `lock_timeout=20s`（远大于用例限时），回归时锁等待到点报错，不会把连接一直挂住。

| 用例 | 内容 | 修复前 |
| --- | --- | --- |
| `test_teammate_reply_inside_cycle_starts_auto_turn_for_idle_lead` | 真实队友周期（真实子代理运行器 + 模型替身）里 SendMessage 给空闲的 lead；等完后台唤醒后已起 origin=team 的自动回合 | 10 秒超时 |
| `test_teammate_reply_while_lead_turn_runs_lets_both_finish` | lead 回合执行中（长事务里写过消息）队友回信，lead 收到后收尾；两边都在限时内结束，收尾后的再次唤醒起了自动回合 | 10 秒超时 |
| `test_teammate_shutdown_response_inside_cycle_does_not_hang` | 队友在周期里回 shutdown_response 给 lead | 10 秒超时 |
| `test_lead_message_inside_turn_wakes_member_in_background` | lead 回合事务里（已插 tool_calls）SendMessage 给成员；等完后台唤醒后成员已被认领出激活 | 通过 |
| `test_team_turn_admission_skips_session_row_locked_elsewhere` | 另一个事务持会话行 FOR NO KEY UPDATE 时，`lock_for_team_turn` 2 秒内返回 None | 2 秒超时 |
| `test_child_row_insert_does_not_block_session_state_locks` | 另一个事务插入 tool_calls 未提交时，`lock_required`、`lock_owned_turn` 2 秒内拿到锁 | 2 秒超时 |

修复前跑这个文件时 `pg_stat_activity` 里的等待关系与第 3 节一致：周期连接 `idle in transaction`，
`wake_lead` 的 `SELECT … FOR UPDATE` 被它挡住；lead 回合执行中的用例还多出 lead 收尾等周期的一条边，三方成环。
`tests/test_team_runtime_pg.py` 的 `_wait_all` 改为先等后台唤醒再等激活（`tests/test_team_seed_pg.py` 复用它），原有断言不变。

### 8.5 未处理

- 轮次行的 `get_turn_for_update`、`get_turn_lease_state(for_update=True)` 仍是 FOR UPDATE。`session_turns` 有三个非部分、
  非表达式的唯一索引：`completed_message_id`、`started_message_id`、`memory_context_id`。`_complete_turn` 在
  `lock_owned_turn` 之后写 `completed_message_id`，这类 UPDATE 本身就要 FOR UPDATE 级行锁，只把读锁改成 FOR NO KEY UPDATE
  会在写入时升级，改不改、怎么改待定。本次的环不经过轮次行：队友周期写的 `tool_calls` 没有指向轮次的外键。
- `memory/recall/repository.py` 的 `freeze_context` 对轮次行加 FOR UPDATE 后写 `memory_context_id`（同属唯一索引列），
  在 lead 回合开头执行、写完立即提交，与本问题无关，未改。
