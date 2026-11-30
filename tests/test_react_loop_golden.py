"""ReAct 循环黄金测试：固化主 Agent、子代理与队友循环的事件序列、落库序列、日志与返回值。

主 Agent 驱动真实的 AgentRuntime._produce（准入提交之后的后台执行体，含挂起与回合完成），人工交互的情况先经
AgentRuntime.decide 执行决定脚本、再驱动调度器认领之后的 _produce_interaction，子代理驱动真实的 SubAgentRunner.run，队友驱动真实的 SubAgentRunner.prepare_activation
与 TeammateRunner.run（一次激活内的若干工作周期，每一步经记账网关执行真实的事务脚本）。
只替换仓储与外围服务：会话、工具调用记录与子代理运行记录换成按发生顺序记账的仓储替身，
SessionService、ToolService、ToolGateway、TeamService 与审核规则链都走真实代码，工具只用无副作用的
echo 与 Weather。逐种情况记录：发给模型的请求（调用参数、系统指令、消息、工具名）、bus 事件
（to_dict()）、按顺序记下的落库与状态变化（会话消息、工具调用记录的状态流转、会话与轮次状态、
压缩快照、交互暂停点、子代理运行记录、队友收件与周期收尾）以及 commit / flush / rollback 的先后、
日志（级别、正文、extra 与异常，不含 logger 名，耗时字段归一化）、返回值（子代理的报告与队友激活的结局；
主 Agent 的执行体没有返回值，循环结果体现在轮次完成消息、挂起提交与交互事件上），
与 tests/fixtures/react_loop_golden.py 的字面量逐项比对（含字典键序），并用 SHA-256 再校验字面量本身。
字面量由阶段 6a 重构前的代码实际产出生成；此后只允许改动 import 与本文件「驱动」一节，
字面量、情况、观测与断言一个都不许改；替身只在 docs/short-transaction-design.md §18 第 2 步按 §17 的原因替换
（数据层改同步后，async 仓储替身无法再被同步 Service 调用，换成同步的按序记账替身，记账口径不变）。
§18 第 5 步按 CLAUDE.md 第 12 条重新生成队友情况：队友激活改走工作单元网关，周期末整段写回 history 与
db.commit 换成逐个工作单元的记账（脚本名、围栏、提交、提交后的提示），团队服务的替身随之换成新的数据层方法；
主 Agent 与子代理情况逐字不变。
§18 第 6 步按 CLAUDE.md 第 12 条重新生成主 Agent 与子代理情况：lead 回合执行体走工作单元网关，运行时自身的
db.commit 换成逐个工作单元的记账（回合围栏、阶段推进、工具调用账本的意图与终态）；任务快照改由读脚本交回、
执行体发出，旧替身截在发出之前，新替身截在数据层，事件里因此多出原本就会发出的基线 task_snapshot；
不绑定执行的运行时已删除，main/turbo_exhausted_raises_unbound 随之删去。请求、返回值、状态与日志逐字不变。
§18 第 7 步按 CLAUDE.md 第 12 条重新生成：轮次边界改为合并认领用户发言与 lead 收件（会话域的输入队列），
终态脚本在同一事务里检查未消费输入建后继回合（锁轮次行、SAVEPOINT 与认领的记账），回合完成后不再唤醒 lead
（LeadWaker 删除）；队友转空闲、失败时给 lead 的提示从 LeadWake 换成入队握手建出的 lead 回合的 WakeHint。
替身随之换成新的数据层方法（会话域的输入、团队域的 lead 收件锁与标已读、按 ID 读轮次、同步会话的 SAVEPOINT）。
§18 第 8 步前置提交按同一条重新生成：UserPromptSubmit 改为在提交发言的请求里对每条输入执行一次，附加上下文随输入
落库，挂起冻结的续跑状态不再带 additional_context（恢复情况的附加上下文改由起始发言的输入给出）；请求逐字不变。
§18 第 8 步按同一条重新生成：人工交互的决定改为请求里的决定脚本（锁轮次行、请求 CAS、拒绝与回答写结果、回合回到
待认领），恢复改由调度器认领已决定的回合后执行体接着执行本批（不再有恢复事务、会话行互斥与 db.commit），执行体开场
像其他入口一样先发 session_ready 与基线 task_snapshot；提问被取消在决定脚本里中断回合（事件由请求路径补写 run_end）；
终态脚本在同一事务里收尾轮次还没完结的暂停点；入队握手锁活跃轮次不再有 exclusive 形态。替身随之补上决定、续跑状态、
收尾暂停点与等待中账本 CAS 的数据层方法。发给模型的请求、工具记录、最终状态与返回值逐字不变。
§18 第 9 步前置修正按同一条重新生成 main/resume_question_cancelled：提问被取消、回合不再续跑时，请求路径在补写 run_end
之前按序补写会话快照与 turn_end（第 8 步漏掉的两条事件，P3 只增不改），清租约一条多记它们的 offset。
§18 第 9 步按同一条重新生成：子代理先排并发闸门再一次写建运行记录，运行记录、工具调用账本与结束都带根运行的围栏
（不再有 db.flush / db.commit），子运行指回父调用；终态脚本在同一事务里打断根运行下还在跑的子运行
（run.interrupt_running）。替身随之换成新的运行记录数据层方法；发给模型的请求、事件、工具记录与返回值逐字不变。
§18 第 10 步按同一条重新生成主 Agent 情况：运行时不再持有数据库会话，准备阶段的回合配置（Agent 绑定、可委派目录、
Team 名单）从「运行时会话里读、读完 db.rollback」改为一个读脚本 read_turn_config（journal 里 db.rollback 一条换成
uow.read read_turn_config 一条，位置提前到它所读的数据之前）；替身随之删去运行时的数据库会话替身 _FakeDb。
发给模型的请求、事件、日志、工具记录与返回值逐字不变。
§18 第 12 步按同一条重新生成主 Agent 情况：会话表只存生命周期，运行态由最近一轮派生（§6.1）。会话替身改存 lifecycle，
status 换成按最近一轮派生的只读属性（与 SessionService.status_of 同一个函数，观测里的最终会话状态就是接口看到的值）；
仓储的 update_status 换成只刷新最后活跃时间的 touch（journal 里 session.update_status 一条换成 session.touch 一条），
派生读一次最近一轮（journal 多出 session.latest_turn_state）。发给模型的请求、事件（含 session_ready 的 status）、日志、工具记录、最终状态与返回值逐字不变。
落库水位修正按同一条重新生成 main/resume_denied_then_answer、main/resume_question_answered、main/resume_loop_suspends：
tool_result 改由结果行的写随提交发出、结果行记下它的 offset（docs/short-transaction-design.md §13.2），人工交互的决定
写下的结果由接着执行的运行经写脚本 publish_decided_result 补发（journal 在补发的 tool_result 之前多出这个脚本的写、
它读本回合消息与提交三条）。事件总线替身补上 RunBus 新增的 reserve / release（没有事件流，返回 None）。
发给模型的请求、事件、日志、工具记录、最终状态与返回值逐字不变。
子运行显示名（docs/stream-attribution-design.md §8.3）按同一条重新生成子代理情况：运行记录多记显示名 agent_name，
仓储的 create 多收这个参数，替身把它记进 run.create（内置子代理为 agent_type 值，委派为 Agent 名原文）。
journal 里只有 run.create 多出 agent_name，其余观测逐字不变。
SSE 归属改造（docs/stream-attribution-design.md 第 3 节、9.3）按同一条重新生成：事件不再带 actor。主线帧（主 Agent、
队友激活流）删掉 actor 键，队友 turn_start 的 task、team 随之消失；子代理与委派的帧改成 subagent_event 外层（父键是驱动
发起子运行的父调用 toolu_agent_1，sub_run_id 是运行记录 run-31，agent_name 为 general-purpose 与「天气」，turn_start
带 task），journal 里与之对应的 bus.emit 的 type 随之变成 subagent_event。替身区的 MemberView 不再收 team_id、prompt
（这两个字段只拼 TeamRef 与 Actor.task，随它们删除）。请求、工具记录、日志、返回值与 journal 的其余条目逐字不变。
删除极速模式（会话字段 mode_slug）按同一条重新生成：被覆盖的极速分支与 mode_slug 字段本身被删除，
main/turbo_last_round_without_tools、main/turbo_exhausted_raises 两个情况随之删去，情况的 mode_slug、turbo_tools 字段
与会话替身的 mode_slug 一并删除；其余情况逐字不变。
会话沙箱（docs/sandbox-design.md）按 CLAUDE.md 第 12 条用实际产出重新生成：新增 BashOutput、BashStop、BashList 三个工具（工具清单变化），Bash 入参与重放策略改变；轮次边界认领输入时多查一次后台命令的完成通知（sandbox.lock_notices，替身返回空）。
"""

import hashlib
import json
import logging
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from enum import Enum
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

import hooks as hooks_module
from agent.service import AgentDefinitionService, AgentRuntimeConfig
from core.config import settings as app_settings
from core.events import BlockType, RuntimeEvent, ToolInfo, Usage
from harness.app.ports import (
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
)
from harness.app.subagent_catalog import build_agent_spec
from harness.domain.memory import MemoryRecall
from harness.domain.messages import ThinkingBlock, ToolCall
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.tool import ShellAccess, ToolPolicy
from hooks import HookEvent, HookOutcome, HookRegistry
from interaction.service import InteractionService
from permission.service import PermissionService
from plan.service import PlanService
from harness.bootstrap import default_harness
from core.wake import WakeHint
from runtime.agent import AgentRuntime
from runtime.subagent import TeammateLaunch
from runtime.teammate import ActivationRef
from sandbox.service import SandboxService
from session.repository import SessionRepository
from session.service import derive_session_status
from skill.service import SkillService
from task.service import TaskService
from team.service import (
    ActivationState,
    CycleEnd,
    CycleOutcome,
    LeadMail,
    MemberView,
    RoundStart,
    TeamService,
    render_team_mail,
    successor_activation_id,
)
from team.subagent_run_repository import SubAgentRunRepository
from tests.fixtures.harness_factory import (
    agent_call,
    bind_test_execution,
    install_unit_of_work,
    make_agent_runtime,
    make_subagent_runner,
    make_teammate_runner,
    root_fence,
)
from tests.fixtures.react_loop_golden import EXPECTED, EXPECTED_SHA256
from tests.fixtures.recording_uow import RecordingUnitOfWork
from tools.models import ToolCallRecord
from tools.repository import ToolCatalogRepository, ToolRepository

pytestmark = pytest.mark.anyio

_SESSION_ID = 1
_USER_ID = 3
_WORKSPACE_ID = 2
_TURN_ID = UUID("00000000-0000-4000-8000-0000000b0001")
_REQUEST_ID = UUID("00000000-0000-4000-8000-0000000b0002")
_SUSPENSION_ID = UUID("00000000-0000-4000-8000-0000000b0003")
_OWNER = "owner-loop-golden"
_STARTED_MESSAGE_ID = 41
_ASSISTANT_MESSAGE_ID = 42
_AWAITING_RECORD_ID = 7
_CWD = "/srv/loop"
_TODAY = date(2026, 5, 6)
_USER_CONTENT = "查一下北京天气，再把结果回显一遍"
_SUB_PROMPT = "查北京天气并汇报"
# 子代理情况的父调用：父回合里那次 Agent 工具调用的 tool_use id。
_AGENT_CALL_ID = "toolu_agent_1"
_ACTIVATION_ID = UUID("00000000-0000-4000-8000-0000000b0004")
_ACTIVATION_OWNER = "owner-activation-golden"
_SHUTDOWN_REQUEST_ID = UUID("00000000-0000-4000-8000-0000000b0005")
_ADDITIONAL = "审批已通过，可以继续。"
# 队友转空闲或失败后，入队握手给空闲的 lead 建出的回合。
_NEXT_LEAD_TURN_ID = UUID("00000000-0000-4000-8000-0000000b0006")
# 替身团队消息的到达时间（认领按到达先后合并两类输入）。
_MAIL_AT = datetime(2026, 5, 6, 9, 0, tzinfo=UTC)

# 固定与 .env 无关的配置；主 Agent 的轮次上限按情况另行设置。
_FIXED_SETTINGS: dict[str, Any] = {
    "llm_provider": "anthropic",
    "anthropic_model": "claude-env",
    "anthropic_subagent_fast_model": "claude-fast",
    "max_tool_iterations": 3,
    "team_max_auto_turns": 5,
}


# ---------- 模型回复与工具调用（字面量的输入，不许改） ----------


@dataclass(frozen=True)
class Reply:
    """模型的一次回复：思考、文本、工具调用依次成块下发；stop_reason 为 None 表示上游未给出。"""

    text: str = ""
    calls: tuple[ToolCall, ...] = ()
    thinking: str = ""
    stop_reason: str | None = "end_turn"


@dataclass(frozen=True)
class Mail:
    """一条未读的团队消息：发送方、正文、类型与关停握手的请求 ID。"""

    sender: str
    content: str
    message_type: str = "message"
    request_id: UUID | None = None


def _echo(call_id: str, text: str) -> ToolCall:
    return ToolCall(id=call_id, tool_name="echo", arguments={"text": text})


def _weather(call_id: str, city: str) -> ToolCall:
    return ToolCall(id=call_id, tool_name="Weather", arguments={"city": city})


_QUESTION = "要查哪个城市的天气？"
_QUESTION_INPUT: dict[str, Any] = {
    "questions": [
        {
            "question": _QUESTION,
            "header": "城市",
            "options": [
                {"label": "北京", "description": "首都"},
                {"label": "上海", "description": "直辖市"},
            ],
        }
    ]
}
# 审核规范化后的提问入参：补出默认的 multiSelect。
_QUESTION_NORMALIZED: dict[str, Any] = {
    "questions": [{**_QUESTION_INPUT["questions"][0], "multiSelect": False}]
}
_RECALL = MemoryRecall(
    instruction="- [tone](memory:13@1) - 喜欢简洁的语气",
    message_prefix="<relevant_memories>回答尽量简洁</relevant_memories>",
)


# ---------- 情况：主 Agent（字面量的输入，不许改） ----------


@dataclass(frozen=True)
class MainCase:
    """主 Agent 的一种情况。

    replies 是主模型依次给出的回复；permissions 按工具名给出权限规则的判定，未列出的为 allow。
    stop_continuations 是 Stop hook 要求续跑的次数；recall 为 True 时记忆召回有结果。
    resume 非空时走人工交互恢复：approve / deny 恢复工具审批，answer / cancel 恢复提问。
    compaction_threshold 非空时按该阈值触发压缩。
    lead_mail 是 lead 第一个轮次边界认领到的队友消息。
    """

    replies: tuple[Reply, ...]
    max_tool_iterations: int = 3
    permissions: dict[str, str] = field(default_factory=dict)
    stop_continuations: int = 0
    recall: bool = False
    resume: str | None = None
    compaction_threshold: int | None = None
    lead_mail: tuple[Mail, ...] = ()


_TOOL_ROUND = "tool_use"

MAIN_CASES: dict[str, MainCase] = {
    "direct_answer": MainCase(replies=(Reply(text="北京今天晴。", thinking="直接回答即可"),)),
    "direct_answer_with_recall": MainCase(replies=(Reply(text="北京晴，简洁回答。"),), recall=True),
    "multi_round_tools": MainCase(
        replies=(
            Reply(
                text="先查天气。",
                calls=(_weather("w1", "北京"), _echo("e1", "查询中")),
                stop_reason=_TOOL_ROUND,
            ),
            Reply(calls=(_echo("e2", "北京晴朗"),), thinking="再回显一次", stop_reason=_TOOL_ROUND),
            Reply(text="北京晴朗☀️。"),
        )
    ),
    "stop_hook_continues_once": MainCase(
        replies=(Reply(text="初稿。"), Reply(text="终稿。")), stop_continuations=1
    ),
    "max_iterations_finalize": MainCase(
        max_tool_iterations=2,
        replies=(
            Reply(calls=(_echo("e1", "一"),), stop_reason=_TOOL_ROUND),
            Reply(calls=(_echo("e2", "二"),), stop_reason=_TOOL_ROUND),
            Reply(text="收尾回答。", stop_reason=None),
        ),
    ),
    "suspend_permission_ask": MainCase(
        permissions={"Weather": "ask"},
        replies=(
            Reply(
                text="先回显再查天气。",
                calls=(_echo("e1", "开始"), _weather("w1", "北京"), _echo("e2", "结束")),
                stop_reason=_TOOL_ROUND,
            ),
        ),
    ),
    "suspend_user_question": MainCase(
        replies=(
            Reply(
                text="需要先确认城市。",
                calls=(ToolCall(id="q1", tool_name="AskUserQuestion", arguments=_QUESTION_INPUT),),
                stop_reason=_TOOL_ROUND,
            ),
        ),
    ),
    "resume_approved_then_answer": MainCase(resume="approve", replies=(Reply(text="北京晴朗。"),)),
    "resume_denied_then_answer": MainCase(resume="deny", replies=(Reply(text="未能查询天气。"),)),
    "resume_question_answered": MainCase(
        resume="answer",
        replies=(
            Reply(calls=(_weather("w2", "北京"),), stop_reason=_TOOL_ROUND),
            Reply(text="已按北京查询：晴朗。"),
        ),
    ),
    "resume_suspends_again": MainCase(
        resume="approve_then_ask", permissions={"Weather": "ask"}, replies=()
    ),
    "resume_loop_suspends": MainCase(
        resume="answer",
        permissions={"Weather": "ask"},
        replies=(Reply(text="再查上海。", calls=(_weather("w2", "上海"),), stop_reason=_TOOL_ROUND),),
    ),
    "resume_question_cancelled": MainCase(resume="cancel", replies=()),
    "compaction_triggered": MainCase(
        compaction_threshold=20,
        replies=(
            Reply(calls=(_echo("e1", "压缩前"),), stop_reason=_TOOL_ROUND),
            Reply(text="压缩后回答。"),
        ),
    ),
    # 每轮开始前排空 lead 收件箱：第一轮注入队友的空闲通知，第二轮为空；回合提交后唤醒 lead。
    "lead_inbox_injected": MainCase(
        lead_mail=(Mail("writer", "北京晴，周报已起草。", "idle_notification"),),
        replies=(
            Reply(calls=(_echo("e1", "收到"),), stop_reason=_TOOL_ROUND),
            Reply(text="队友已完成：北京晴。"),
        ),
    ),
}


@dataclass(frozen=True)
class Resume:
    """挂起时冻结的现场：本轮助手消息的块、已完成的工具结果、待处理工具（首个对应 awaiting 记录）、
    交互类型、请求载荷与用户已提交的响应。"""

    kind: str
    assistant_blocks: tuple[ToolCall, ...]
    done: tuple[str, ...]
    pending: tuple[ToolCall, ...]
    request_payload: dict[str, Any]
    response: dict[str, Any]


_APPROVAL_PAYLOAD: dict[str, Any] = {
    "tool": {"id": "w1", "name": "Weather", "input": {"city": "北京"}},
    "reason": "该工具已被配置为需审批",
    "allowed_decisions": ["allow_once", "always_allow", "deny"],
    "can_update_input": True,
}
_QUESTION_PAYLOAD: dict[str, Any] = {
    "questions": [
        {
            "question": _QUESTION,
            "header": "城市",
            "options": [
                {"label": "北京", "description": "首都"},
                {"label": "上海", "description": "直辖市"},
            ],
            "multiSelect": False,
        }
    ]
}
_APPROVAL_CALLS = (_echo("e1", "开始"), _weather("w1", "北京"), _echo("e2", "结束"))
_QUESTION_CALL = ToolCall(id="q1", tool_name="AskUserQuestion", arguments=_QUESTION_NORMALIZED)

_RESUMES: dict[str, Resume] = {
    "approve": Resume(
        kind="tool_approval",
        assistant_blocks=_APPROVAL_CALLS,
        done=("e1",),
        pending=_APPROVAL_CALLS[1:],
        request_payload=_APPROVAL_PAYLOAD,
        response={"decision": "allow_once"},
    ),
    "deny": Resume(
        kind="tool_approval",
        assistant_blocks=_APPROVAL_CALLS,
        done=("e1",),
        pending=_APPROVAL_CALLS[1:],
        request_payload=_APPROVAL_PAYLOAD,
        response={"decision": "deny", "message": "不允许查天气"},
    ),
    "approve_then_ask": Resume(
        kind="tool_approval",
        assistant_blocks=(_weather("w1", "北京"), _weather("w3", "上海")),
        done=(),
        pending=(_weather("w1", "北京"), _weather("w3", "上海")),
        request_payload=_APPROVAL_PAYLOAD,
        response={"decision": "allow_once"},
    ),
    "answer": Resume(
        kind="user_question",
        assistant_blocks=(_QUESTION_CALL,),
        done=(),
        pending=(_QUESTION_CALL,),
        request_payload=_QUESTION_PAYLOAD,
        response={"decision": "submit", "answers": {_QUESTION: "北京"}},
    ),
    "cancel": Resume(
        kind="user_question",
        assistant_blocks=(_QUESTION_CALL,),
        done=(),
        pending=(_QUESTION_CALL,),
        request_payload=_QUESTION_PAYLOAD,
        response={"decision": "cancel"},
    ),
}
# 挂起前已消耗的工具额度，随续跑状态恢复。
_RESUME_BUDGET: dict[str, Any] = {
    "total_limit": 12,
    "per_tool_limit": 3,
    "total_calls": 2,
    "calls_by_tool": {"echo": 1, "Weather": 1},
}


# ---------- 情况：子代理与队友（字面量的输入，不许改） ----------


@dataclass(frozen=True)
class SubCase:
    """子代理的一种情况。

    kind 为 run 时驱动内置档位的一次性子代理，为 delegate 时驱动被委派的自建 Agent，
    为 teammate 时驱动队友的一次激活。replies 用完后模型替身抛异常，用于观察失败收尾。
    history 是队友已落库的历史（None 表示首次激活），inbox 是激活开始时 lead 发来的未读消息，
    later_mail 是之后每次排空收件箱依次取到的批次，claimable 表示有一条可认领任务。
    outcomes 是每个工作周期收尾依次得到的去向；statuses 是每轮工具执行后依次读到的成员状态，
    用完后为 working。
    """

    kind: str
    replies: tuple[Reply, ...]
    permissions: dict[str, str] = field(default_factory=dict)
    max_rounds: int = 3
    history: tuple[dict[str, Any], ...] | None = None
    inbox: tuple[str, ...] = ()
    claimable: bool = False
    later_mail: tuple[tuple[Mail, ...], ...] = ()
    outcomes: tuple[CycleOutcome, ...] = (CycleOutcome.IDLE,)
    statuses: tuple[str, ...] = ()


_WRITE = ToolCall(
    id="b1", tool_name="Write", arguments={"file_path": "/tmp/loop.md", "content": "草稿"}
)
_TEAMMATE_HISTORY: tuple[dict[str, Any], ...] = (
    {
        "role": "user",
        "content": (
            "<identity>You are 'writer', role: 写手, team session 1. Continue your work.</identity>"
        ),
    },
    {"role": "user", "content": "起草天气周报"},
    {"role": "assistant", "content": [{"kind": "text", "text": "好的，先等任务。"}]},
)

SUB_CASES: dict[str, SubCase] = {
    "run_direct_answer": SubCase(
        kind="run", replies=(Reply(text="北京晴。", thinking="想一想"),)
    ),
    "run_multi_round_tools": SubCase(
        kind="run",
        permissions={"Write": "ask"},
        replies=(
            Reply(text="先查。", calls=(_weather("w1", "北京"), _WRITE), stop_reason=_TOOL_ROUND),
            Reply(calls=(_echo("e1", "北京晴朗"),), stop_reason=_TOOL_ROUND),
            Reply(text="北京晴朗。"),
        ),
    ),
    "run_exhausted_truncated": SubCase(
        kind="run",
        max_rounds=2,
        replies=(
            Reply(text="中间结论一。", calls=(_echo("e1", "一"),), stop_reason=_TOOL_ROUND),
            Reply(calls=(_echo("e2", "二"),), stop_reason=_TOOL_ROUND),
        ),
    ),
    "run_exhausted_without_text": SubCase(
        kind="run",
        max_rounds=1,
        replies=(Reply(calls=(_echo("e1", "一"),), stop_reason=_TOOL_ROUND),),
    ),
    "run_model_error": SubCase(kind="run", replies=()),
    "delegate_with_denied_calls": SubCase(
        kind="delegate",
        permissions={"Write": "ask", "Weather": "deny"},
        replies=(
            Reply(
                calls=(_echo("e1", "开始"), _weather("w1", "北京"), _WRITE),
                stop_reason=_TOOL_ROUND,
            ),
            Reply(text="委派结论。"),
        ),
    ),
    "teammate_claims_task": SubCase(
        kind="teammate",
        history=_TEAMMATE_HISTORY,
        inbox=("先查北京",),
        claimable=True,
        replies=(
            Reply(calls=(_weather("w1", "北京"),), stop_reason=_TOOL_ROUND),
            Reply(text="任务完成。"),
        ),
    ),
    "teammate_no_task": SubCase(kind="teammate", replies=(Reply(text="暂无任务。"),)),
    "teammate_exhausted": SubCase(
        kind="teammate",
        replies=tuple(
            Reply(calls=(_echo(f"e{index}", f"第{index}轮"),), stop_reason=_TOOL_ROUND)
            for index in range(1, 13)
        ),
    ),
    "teammate_model_error": SubCase(kind="teammate", history=_TEAMMATE_HISTORY, replies=()),
    # 第一个周期的第二轮收到别的队友的消息；收尾时仍有未读，同一激活接着跑第二个周期后转空闲。
    "teammate_continue_then_idle": SubCase(
        kind="teammate",
        inbox=("先查北京",),
        later_mail=((Mail("reviewer", "顺便查上海"),), (Mail("reviewer", "补一句穿衣建议"),)),
        outcomes=(CycleOutcome.CONTINUE, CycleOutcome.IDLE),
        replies=(
            Reply(calls=(_weather("w1", "北京"),), stop_reason=_TOOL_ROUND),
            Reply(text="北京晴朗，上海稍后。"),
            Reply(text="天冷多穿一件。"),
        ),
    ),
    # 第二轮收到关停请求；工具执行后成员状态已是 shutdown（关停回应经团队邮箱另行提交），
    # 本周期不再调模型，收尾得到 shutdown。
    "teammate_shutdown": SubCase(
        kind="teammate",
        history=_TEAMMATE_HISTORY,
        later_mail=((Mail("lead", "周报已够用", "shutdown_request", _SHUTDOWN_REQUEST_ID),),),
        statuses=("working", "shutdown"),
        outcomes=(CycleOutcome.SHUTDOWN,),
        replies=(
            Reply(calls=(_echo("e1", "收尾"),), stop_reason=_TOOL_ROUND),
            Reply(calls=(_echo("e2", "同意关停"),), stop_reason=_TOOL_ROUND),
        ),
    ),
    # 每个周期收尾都还有未读：一次激活跑满周期数上限后交给下一次认领。
    "teammate_handover": SubCase(
        kind="teammate",
        inbox=("先查北京",),
        later_mail=tuple((Mail("reviewer", f"再看第 {index} 条"),) for index in range(2, 6)),
        outcomes=(CycleOutcome.CONTINUE,) * 5,
        replies=tuple(Reply(text=f"第 {index} 个周期完成。") for index in range(1, 6)),
    ),
}

_TEAM_TASK = SimpleNamespace(id=21, subject="查天气", description="查北京天气")


# ---------- 替身与记录（只在设计稿 §18 第 2 步按 §17 的原因替换） ----------

# 耗时类日志字段每次运行都不同，归一化后再比对。
_TIMING_FIELDS = frozenset({"duration_ms", "ttft_ms"})
# LogRecord 的内置属性，其余属性都来自 extra。
_LOG_BUILTIN_FIELDS = set(logging.LogRecord("", logging.INFO, "", 0, "", None, None).__dict__) | {
    "asctime",
    "message",
}


def _jsonable(value: Any) -> Any:
    """转成 JSON 原生结构：集合按序展开，UUID 与枚举取字符串，dataclass 与命名空间取字段。"""
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted(_jsonable(item) for item in value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, SimpleNamespace):
        return _jsonable(vars(value))
    if hasattr(value, "__dataclass_fields__"):
        return {name: _jsonable(getattr(value, name)) for name in value.__dataclass_fields__}
    return value


def _digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(_jsonable(value), ensure_ascii=False).encode("utf-8")
    ).hexdigest()


class _LogCollector(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.entries: list[dict[str, Any]] = []

    def emit(self, record: logging.LogRecord) -> None:
        extra: dict[str, Any] = {}
        for key, item in record.__dict__.items():
            if key in _LOG_BUILTIN_FIELDS:
                continue
            extra[key] = "<ms>" if key in _TIMING_FIELDS else _jsonable(item)
        entry: dict[str, Any] = {
            "level": record.levelname,
            "message": record.getMessage(),
            "extra": extra,
        }
        if record.exc_info and record.exc_info[1] is not None:
            exc = record.exc_info[1]
            entry["exc"] = f"{type(exc).__name__}: {exc}"
        self.entries.append(entry)


@contextmanager
def _capture_logs() -> Iterator[_LogCollector]:
    """在根 logger 上收集全部日志；只记级别、正文、extra 与异常，不记 logger 名。"""
    collector = _LogCollector()
    root = logging.getLogger()
    saved_level = root.level
    root.addHandler(collector)
    root.setLevel(logging.DEBUG)
    try:
        yield collector
    finally:
        root.removeHandler(collector)
        root.setLevel(saved_level)


class _SessionRow(SimpleNamespace):
    """会话替身：与会话表一样只存生命周期；status 只读，按最近一轮派生（与 SessionService.status_of 同一个函数），
    观测里的最终会话状态因此就是接口看到的值。latest_turn 是本世界唯一的轮次。"""

    @property
    def status(self) -> str:
        turn = self.latest_turn
        return derive_session_status(self.lifecycle, turn.status, getattr(turn, "end_reason", None))


@dataclass
class _World:
    """一种情况的全部替身状态与观测：模型请求、事件，以及按发生顺序记下的读写与事务动作。

    journal 同时记 bus.emit 的事件类型，用来固化提交与事件发布的先后。
    """

    session: SimpleNamespace
    turn: SimpleNamespace
    rows: list[SimpleNamespace] = field(default_factory=list)
    snapshot: SimpleNamespace | None = None
    tool_records: dict[int, SimpleNamespace] = field(default_factory=dict)
    requests: list[dict[str, Any]] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    journal: list[dict[str, Any]] = field(default_factory=list)
    next_record_id: int = 100

    def record(self, op: str, **fields: Any) -> None:
        self.journal.append({"op": op, **_jsonable(fields)})


def _row(message_id: int, role: str, content: Any, turn_id: UUID | None = None) -> SimpleNamespace:
    return SimpleNamespace(id=message_id, role=role, content=deepcopy(content), turn_id=turn_id)


def _tool_row(call: ToolCall, output: str) -> dict[str, Any]:
    return {
        "tool_use_id": call.id,
        "tool_name": call.tool_name,
        "input_args": call.arguments,
        "output": output,
        "is_error": False,
    }


class _FakeSyncDb:
    """同步会话替身：已改同步的数据层经它 flush 与按主键读取，记账与异步替身同口径。"""

    def __init__(self, world: _World) -> None:
        self._world = world

    def flush(self) -> None:
        self._world.record("db.flush")

    def get(self, model: type, ident: Any) -> Any:
        self._world.record("db.get", model=model.__name__, ident=ident)
        if model is ToolCallRecord:
            return self._world.tool_records.get(ident)
        return None

    @contextmanager
    def begin_nested(self) -> Iterator[None]:
        self._world.record("db.begin_nested")
        yield


class _FakeBus:
    # 没有事件流，落库水位为空。
    folded_offset = None

    async def reserve(self) -> None:
        return None

    async def release(self, offset: Any) -> None:
        return None

    def __init__(self, world: _World) -> None:
        self._world = world

    async def emit(self, event: Any) -> dict[str, Any]:
        data = _jsonable(event.to_dict())
        self._world.events.append(data)
        self._world.record("bus.emit", type=data["type"])
        return {}


def _message_rows(messages: Any) -> list[dict[str, Any]]:
    """领域消息还原为 {role, content}，与落库和发给模型的中立形状一致。"""
    rows: list[dict[str, Any]] = []
    for message in messages:
        name = type(message).__name__
        if name == "UserMessage":
            role = "user"
        elif name == "AssistantMessage":
            role = "assistant"
        else:
            role = "tool"
        rows.append({"role": role, "content": _jsonable(message.to_content())})
    return rows


def _instruction(instruction: Any) -> Any:
    """系统指令只记摘要：正文已由角色黄金测试固化，这里固化它在各轮之间是否变化。"""
    if instruction is None:
        return None
    if isinstance(instruction, tuple):
        return [
            {"sha256": _digest(block.text), "cache_breakpoint": block.cache_breakpoint}
            for block in instruction
        ]
    return {"sha256": _digest(instruction)}


class _FakeLLM:
    """模型替身：按脚本依次回复并记录每次请求；脚本用完后再被调用就抛异常。"""

    provider = "anthropic"

    def __init__(self, world: _World, label: str, model: str, replies: tuple[Reply, ...]) -> None:
        self._world = world
        self._label = label
        self.model = model
        self._replies = list(replies)
        self._calls = 0

    async def stream(
        self, context: Any, settings: ModelSettings
    ) -> AsyncIterator[ModelStreamEvent]:
        self._calls += 1
        self._world.requests.append(
            {
                "client": self._label,
                "settings": _jsonable(settings),
                "instruction": _instruction(context.instruction),
                "messages": _message_rows(context.messages),
                "tools": [tool.name for tool in context.tools],
            }
        )
        if not self._replies:
            raise RuntimeError(f"模型替身 {self._label} 没有第 {self._calls} 次回复")
        reply = self._replies.pop(0)
        for event in _reply_events(reply, self._calls):
            yield event


def _reply_events(reply: Reply, call_no: int) -> list[ModelStreamEvent]:
    """一次回复的中立流：思考块、文本块、工具调用块依次下发，最后是带用量的终局结果。"""
    events: list[ModelStreamEvent] = []
    ref = 0
    thinking: list[ThinkingBlock] = []
    if reply.thinking:
        thinking.append(ThinkingBlock(text=reply.thinking, signature=f"sig-{call_no}"))
        events += [
            ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=ref, block_type=BlockType.THINKING
            ),
            ModelStreamEvent(ModelEventKind.THINKING_DELTA, block_ref=ref, text=reply.thinking),
            ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=ref),
        ]
        ref += 1
    if reply.text:
        events += [
            ModelStreamEvent(ModelEventKind.BLOCK_START, block_ref=ref, block_type=BlockType.TEXT),
            ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=ref, text=reply.text),
            ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=ref),
        ]
        ref += 1
    for call in reply.calls:
        info = ToolInfo(id=call.id, name=call.tool_name, input=call.arguments)
        events += [
            ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=ref, block_type=BlockType.TOOL_USE
            ),
            ModelStreamEvent(ModelEventKind.TOOL_USE, block_ref=ref, tool=info),
        ]
        ref += 1
    result = ModelTurnResult(
        text=reply.text,
        tool_calls=list(reply.calls),
        thinking=thinking,
        usage=Usage(input_tokens=100 * call_no, output_tokens=10 * call_no),
        stop_reason=reply.stop_reason,
    )
    events.append(ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result))
    return events


class _FakeMemory:
    """记忆 Provider 替身：召回按情况返回固定结果，继承与回合结束写入都没有结果。"""

    def __init__(self, world: _World, recall: MemoryRecall | None) -> None:
        self._world = world
        self._recall = recall

    async def recall(self, turn: Any, fence: Any) -> MemoryRecall | None:
        self._world.record("memory.recall", turn=turn)
        return self._recall

    async def inherited(self, turn: Any) -> MemoryRecall | None:
        self._world.record("memory.inherited", turn=turn)
        return None

    def on_turn_completed(self, db: Any, turn: Any) -> None:
        self._world.record("memory.on_turn_completed", turn=turn)

    async def after_commit(self, ticket: Any) -> None:
        self._world.record("memory.after_commit", ticket=ticket)


class _Fakes:
    """仓储与外围服务的记录替身，挂到类上后忽略 self（都按类替换，与谁来构造无关）。"""

    def __init__(self, world: _World) -> None:
        self.world = world
        self.permissions: dict[str, str] = {}
        self.continuations = 0
        self.member: SimpleNamespace | None = None
        self.history_rows: list[tuple[str, Any]] = []
        self.mail_batches: list[tuple[Mail, ...]] = []
        self.outcomes: list[CycleOutcome] = []
        self.statuses: list[str] = []
        self.claimable = False
        self.resume: Resume | None = None
        # 人工交互的决定已提交（决定脚本之后，执行体读到的暂停点在 resuming）。
        self.decided = False

    # ---- 会话仓储 ----

    def session_get(self, session_id: int) -> SimpleNamespace:
        self.world.record("session.get", session_id=session_id)
        return self.world.session

    def session_get_for_update(self, session_id: int) -> SimpleNamespace:
        self.world.record("session.get_for_update", session_id=session_id)
        return self.world.session

    def get_turn(self, turn_id: UUID) -> SimpleNamespace | None:
        self.world.record("session.get_turn", turn_id=turn_id)
        return self.world.turn if turn_id == self.world.turn.id else None

    def get_turn_for_update(
        self, turn_id: UUID, *, key_share: bool = False
    ) -> SimpleNamespace | None:
        """锁轮次行；人工交互的决定取 FOR NO KEY UPDATE（key_share），只在那时记下。"""
        fields: dict[str, Any] = {"turn_id": turn_id}
        if key_share:
            fields["key_share"] = True
        self.world.record("session.get_turn_for_update", **fields)
        return self.world.turn if turn_id == self.world.turn.id else None

    def lock_active_turn(self, session_id: int) -> UUID | None:
        """入队握手第 2 步：会话的活跃轮次（FOR KEY SHARE）。"""
        self.world.record("session.lock_active_turn")
        return self.world.turn.id

    def clear_turn_lease(
        self,
        turn_id: UUID,
        *,
        owner: str | None = None,
        reserve_offset: bool = False,
        closing: int = 0,
    ) -> int | None:
        """执行之外写了终态（提问被取消）：清残留租约，为补写的收尾事件与 run_end 分配 offset。"""
        self.world.record(
            "session.clear_turn_lease",
            turn_id=turn_id,
            owner=owner,
            reserve_offset=reserve_offset,
            closing=closing,
        )
        self.world.turn.lease_owner = None
        return 9

    def lock_pending_inputs(self, session_id: int, limit: int) -> list[Any]:
        """运行中追加的用户发言：本组情况都没有。"""
        self.world.record("session.lock_pending_inputs", limit=limit)
        return []

    def has_pending_input(self, session_id: int) -> bool:
        self.world.record("session.has_pending_input")
        return False

    def team_turns_since_user(self, session_id: int) -> int:
        self.world.record("session.team_turns_since_user")
        return 0

    def mark_inputs_consumed(self, inputs: list[Any], turn_id: UUID, message_id: int) -> None:
        self.world.record(
            "session.mark_inputs_consumed", count=len(inputs), turn_id=turn_id, message_id=message_id
        )

    def touch(self, session: SimpleNamespace) -> SimpleNamespace:
        self.world.record("session.touch")
        return session

    def latest_turn_state(self, session_id: int) -> tuple[str, str | None] | None:
        """派生会话运行态读最近一轮：本世界只有一个轮次。"""
        self.world.record("session.latest_turn_state")
        return self.world.turn.status, getattr(self.world.turn, "end_reason", None)

    def update_turn_status(
        self, turn: SimpleNamespace, status: str, completed_message_id: int | None = None
    ) -> SimpleNamespace:
        self.world.record(
            "session.update_turn_status", status=status, completed_message_id=completed_message_id
        )
        turn.status = status
        turn.completed_message_id = completed_message_id
        return turn

    def latest_snapshot(self, session_id: int) -> SimpleNamespace | None:
        self.world.record("session.latest_snapshot")
        return deepcopy(self.world.snapshot)

    def list_messages_range(
        self,
        session_id: int,
        *,
        after_message_id: int | None = None,
        before_message_id: int | None = None,
        turn_id: UUID | None = None,
    ) -> list[SimpleNamespace]:
        self.world.record(
            "session.list_messages_range",
            after_message_id=after_message_id,
            before_message_id=before_message_id,
            turn_id=turn_id,
        )
        return [
            _row(row.id, row.role, row.content, row.turn_id)
            for row in self.world.rows
            if (after_message_id is None or row.id > after_message_id)
            and (before_message_id is None or row.id < before_message_id)
            and (turn_id is None or row.turn_id == turn_id)
        ]

    def add_message(
        self,
        session_id: int,
        role: str,
        content: Any,
        token_estimate: int,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> SimpleNamespace:
        row = _row(max(row.id for row in self.world.rows) + 1, role, content, turn_id)
        self.world.rows.append(row)
        self.world.record(
            "session.add_message",
            id=row.id,
            role=role,
            content=content,
            token_estimate=token_estimate,
            turn_id=turn_id,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )
        return row

    def list_turn_messages(self, turn_id: UUID) -> list[SimpleNamespace]:
        self.world.record("session.list_turn_messages", turn_id=turn_id)
        return [
            _row(row.id, row.role, row.content, row.turn_id)
            for row in self.world.rows
            if row.turn_id == turn_id
        ]

    def turn_watermark(self, turn_id: UUID) -> int:
        self.world.record("session.turn_watermark", turn_id=turn_id)
        return 0

    def set_turn_phase(self, turn_id: UUID, phase: str) -> None:
        self.world.record("session.set_turn_phase", phase=phase)
        self.world.turn.phase = phase

    def turn_states(self, turn_ids: set[UUID]) -> dict[UUID, tuple[str, bool]]:
        """历史消息所属轮次的状态：本会话之前的消息不属于任何轮次。"""
        return {}

    def input_contexts(self, message_ids: list[int]) -> dict[int, list[str]]:
        """本轮认领的输入带的 UserPromptSubmit 附加上下文：恢复的情况里起始发言带了一段。"""
        if self.resume is None or _STARTED_MESSAGE_ID not in message_ids:
            return {}
        return {_STARTED_MESSAGE_ID: [_ADDITIONAL]}

    def add_snapshot(
        self,
        session_id: int,
        messages: list[Any],
        summary: str,
        through_message_id: int,
        snapshot_type: str = "compact",
    ) -> SimpleNamespace:
        self.world.record(
            "session.add_snapshot",
            messages=messages,
            summary=summary,
            through_message_id=through_message_id,
            snapshot_type=snapshot_type,
        )
        self.world.snapshot = SimpleNamespace(
            id=1, messages=deepcopy(messages), through_message_id=through_message_id
        )
        return SimpleNamespace(id=1)

    # ---- 工具调用记录仓储 ----

    def ledger_insert(self, values: dict[str, Any]) -> int:
        self.world.next_record_id += 1
        record = SimpleNamespace(id=self.world.next_record_id, **values)
        self.world.tool_records[record.id] = record
        self.world.record("tool.insert_ledger", id=record.id, **values)
        return record.id

    def ledger_claim(
        self, record_id: int, *, from_status: str, attempt: int, input_args: dict[str, Any]
    ) -> int | None:
        self.world.record(
            "tool.claim_ledger",
            id=record_id,
            from_status=from_status,
            attempt=attempt,
            input_args=input_args,
        )
        record = self.world.tool_records.get(record_id)
        if record is None or record.status != from_status or record.attempt != attempt:
            return None
        record.status = "running"
        record.attempt += 1
        record.input_args = input_args
        return record.attempt

    def ledger_settle(
        self,
        record_id: int,
        attempt: int,
        *,
        status: str,
        output_data: Any,
        error_message: str | None,
    ) -> bool:
        self.world.record(
            "tool.settle_ledger",
            id=record_id,
            attempt=attempt,
            status=status,
            output_data=output_data,
            error_message=error_message,
        )
        record = self.world.tool_records.get(record_id)
        if record is None or record.status != "running" or record.attempt != attempt:
            return False
        record.status = status
        return True

    def ledger_list(self, run_id: UUID, caller_key: str, tool_use_ids: Any) -> list[Any]:
        self.world.record(
            "tool.list_ledger",
            run_id=run_id,
            caller_key=caller_key,
            tool_use_ids=list(tool_use_ids),
        )
        return [
            record
            for record in self.world.tool_records.values()
            if getattr(record, "run_id", None) == run_id
            and getattr(record, "caller_key", None) == caller_key
            and getattr(record, "tool_use_id", None) in tool_use_ids
        ]

    def ledger_close(self, run_id: UUID, *, from_status: str, status: str, message: str) -> int:
        self.world.record(
            "tool.close_ledger", run_id=run_id, from_status=from_status, status=status
        )
        closed = 0
        for record in self.world.tool_records.values():
            if getattr(record, "run_id", None) == run_id and record.status == from_status:
                record.status = status
                closed += 1
        return closed

    def ledger_settle_awaiting(
        self, record_id: int, *, status: str, output_data: Any, error_message: str | None
    ) -> bool:
        """等待人工交互的记录不经执行收尾（拒绝、回答、取消）：只在仍在等待时命中。"""
        self.world.record(
            "tool.settle_awaiting_ledger",
            id=record_id,
            status=status,
            output_data=output_data,
            error_message=error_message,
        )
        record = self.world.tool_records.get(record_id)
        if record is None or record.status != "awaiting_interaction":
            return False
        record.status = status
        return True

    # ---- 子代理运行记录仓储 ----

    def run_create(
        self,
        session_id: int,
        member_name: str,
        prompt: str,
        *,
        agent_id: int | None,
        agent_name: str,
        run_id: UUID,
        caller_key: str,
        tool_use_id: str,
    ) -> int:
        self.world.record(
            "run.create", session_id=session_id, member_name=member_name, prompt=prompt,
            agent_id=agent_id, agent_name=agent_name, run_id=run_id, caller_key=caller_key,
            tool_use_id=tool_use_id,
        )
        return 31

    def run_finish(
        self,
        run_id: int,
        *,
        status: str,
        report: str | None,
        error_message: str | None,
        stream_offset: int | None,
    ) -> bool:
        self.world.record(
            "run.finish", id=run_id, status=status, report=report, error_message=error_message,
            stream_offset=stream_offset,
        )
        return True

    def run_interrupt_running(
        self, run_id: UUID, *, caller_key: str | None = None, tool_use_id: str | None = None
    ) -> list[int]:
        """终态打断根运行下还在跑的子运行、同一父调用重新执行前打断上一次：本组情况都没有。"""
        self.world.record(
            "run.interrupt_running", run_id=run_id, caller_key=caller_key, tool_use_id=tool_use_id
        )
        return []

    # ---- 权限规则 ----

    def evaluate(
        self,
        session_id: int,
        tool_name: str,
        tool_input: dict[str, Any] | None = None,
        agent_type: str | None = None,
        workspace_id: int | None = None,
        *,
        policy: ToolPolicy,
    ) -> str:
        self.world.record(
            "permission.evaluate",
            tool_name=tool_name,
            tool_input=tool_input,
            agent_type=agent_type,
            workspace_id=workspace_id,
        )
        return self.permissions.get(tool_name, "allow")

    # ---- 人工交互 ----

    def _created(self, request_create: Any) -> tuple[SimpleNamespace, SimpleNamespace]:
        request = SimpleNamespace(
            id=_REQUEST_ID,
            kind=request_create.kind,
            request_payload=request_create.request_payload,
            schema_version=request_create.schema_version,
        )
        return SimpleNamespace(id=_SUSPENSION_ID), request

    def create_suspension_with_request(
        self,
        session_id: int,
        turn_id: UUID,
        continuation_payload: dict[str, Any],
        resolution_policy: dict[str, Any],
        request: Any,
    ) -> tuple[SimpleNamespace, SimpleNamespace]:
        self.world.record(
            "interaction.create_suspension_with_request",
            turn_id=turn_id,
            continuation=continuation_payload,
            resolution_policy=resolution_policy,
            request=request.model_dump(mode="json"),
        )
        return self._created(request)

    def continue_suspension_with_request(
        self, suspension_id: UUID, continuation_payload: dict[str, Any], request: Any
    ) -> tuple[SimpleNamespace, SimpleNamespace]:
        self.world.record(
            "interaction.continue_suspension_with_request",
            suspension_id=suspension_id,
            continuation=continuation_payload,
            request=request.model_dump(mode="json"),
        )
        return self._created(request)

    def _resume_request(self) -> SimpleNamespace:
        assert self.resume is not None
        return SimpleNamespace(
            id=_REQUEST_ID,
            suspension_id=_SUSPENSION_ID,
            turn_id=_TURN_ID,
            kind=self.resume.kind,
            request_payload=deepcopy(self.resume.request_payload),
            response_payload=deepcopy(self.resume.response),
            tool_call_id=_AWAITING_RECORD_ID,
            tool_use_id=self.resume.pending[0].id,
            status="resolved" if self.decided else "pending",
            sequence=1,
        )

    def get_request_required(
        self, request_id: UUID, *, session_id: int | None = None
    ) -> SimpleNamespace:
        self.world.record("interaction.get_request_required", request_id=request_id)
        return self._resume_request()

    def lock_suspension_required(
        self, suspension_id: UUID, *, session_id: int | None = None
    ) -> SimpleNamespace:
        self.world.record("interaction.lock_suspension_required", suspension_id=suspension_id)
        return self._suspension()

    def decide(
        self, request: Any, suspension: Any, response_payload: dict[str, Any], responded_by: Any
    ) -> bool:
        """首个有效决定生效：请求 CAS 成 resolved，暂停点进入 resuming。"""
        self.world.record(
            "interaction.decide",
            request_id=request.id,
            response=response_payload,
            responded_by=responded_by,
        )
        self.decided = True
        return True

    def update_continuation(self, suspension: Any, continuation_payload: dict[str, Any]) -> Any:
        self.world.record("interaction.update_continuation", continuation=continuation_payload)
        return suspension

    def resuming_suspension(self, turn_id: UUID) -> SimpleNamespace | None:
        """已决定、待接着执行本批工具的暂停点。"""
        self.world.record("interaction.resuming_suspension", turn_id=turn_id)
        if self.resume is None or not self.decided:
            return None
        suspension = self._suspension()
        suspension.requests = [self._resume_request()]
        return suspension

    def end_turn_suspensions(self, turn_id: UUID) -> None:
        self.world.record("interaction.end_turn_suspensions", turn_id=turn_id)

    def _suspension(self) -> SimpleNamespace:
        assert self.resume is not None
        pending = [
            {
                "tool_use_id": call.id,
                "tool_name": call.tool_name,
                "input": call.arguments,
                "tool_call_id": _AWAITING_RECORD_ID if index == 0 else None,
            }
            for index, call in enumerate(self.resume.pending)
        ]
        return SimpleNamespace(
            id=_SUSPENSION_ID,
            status="resuming",
            turn_id=_TURN_ID,
            continuation_payload={
                "assistant_message_id": _ASSISTANT_MESSAGE_ID,
                "pending": pending,
                "done_tool_use_ids": list(self.resume.done),
                "tool_budget": deepcopy(_RESUME_BUDGET),
            },
        )

    def mark_suspension_resolved(self, suspension_id: UUID) -> SimpleNamespace:
        self.world.record("interaction.mark_suspension_resolved", suspension_id=suspension_id)
        return SimpleNamespace(id=suspension_id, status="resolved")

    def cancel_suspension(
        self, suspension_id: UUID, responded_by: int | None = None, *, session_id: int | None = None
    ) -> tuple[SimpleNamespace, list[SimpleNamespace]]:
        self.world.record(
            "interaction.cancel_suspension", suspension_id=suspension_id, responded_by=responded_by
        )
        return SimpleNamespace(id=suspension_id, status="cancelled"), [self._resume_request()]

    # ---- 团队：lead 收件，队友激活的现场、轮次边界、历史追加与周期收尾 ----

    def lock_lead_mail(self, session_id: int, limit: int) -> list[LeadMail]:
        """会话域认领 lead 的输入时锁住的未读：每次依次返回下一批，取完后为空。"""
        self.world.record("team.lock_lead_mail", session_id=session_id, limit=limit)
        return [
            LeadMail(id=index, created_at=_MAIL_AT, content=mail.content, text=render_team_mail(mail))
            for index, mail in enumerate(self._next_mail(), start=1)
        ]

    def mark_lead_mail_read(self, mail_ids: list[int]) -> None:
        self.world.record("team.mark_lead_mail_read", mail_ids=list(mail_ids))

    def lock_notices(self, session_id: int, recipient: str, limit: int) -> list[Any]:
        """会话域认领 lead 的输入时锁住的后台命令完成通知（沙箱域）：本组情况都没有。"""
        self.world.record(
            "sandbox.lock_notices", session_id=session_id, recipient=recipient, limit=limit
        )
        return []

    def _next_mail(self) -> list[Any]:
        batch: tuple[Mail, ...] = ()
        if self.mail_batches:
            batch = self.mail_batches.pop(0)
        return [
            SimpleNamespace(
                sender=mail.sender,
                message_type=mail.message_type,
                content=mail.content,
                request_id=mail.request_id,
            )
            for mail in batch
        ]

    def load_activation(self, activation_id: UUID, member_id: int) -> ActivationState:
        """激活现场：成员快照与已落库的历史（行），新认领的激活阶段为 preparing。"""
        self.world.record("team.load_activation", activation_id=activation_id, member_id=member_id)
        assert self.member is not None
        return ActivationState(
            member=MemberView(
                id=self.member.id,
                session_id=_SESSION_ID,
                name=self.member.name,
                role=self.member.role,
            ),
            history=tuple(self.history_rows),
            phase="preparing",
            attempt=1,
        )

    def begin_round(
        self,
        member_id: int,
        activation_id: UUID,
        *,
        identity: str,
        stream_offset: int | None = None,
    ) -> RoundStart:
        """轮次边界：还没有历史时先写身份块与初始任务，再认领下一批收件与可认领的任务。"""
        assert self.member is not None
        rows: list[tuple[str, Any]] = []
        if not self.history_rows:
            rows.append(("user", identity))
            rows.append(("user", self.member.prompt))
        rows.extend(("user", render_team_mail(mail)) for mail in self._next_mail())
        if self.claimable:
            self.claimable = False
            task = _TEAM_TASK
            rows.append(("user", f"[认领任务 #{task.id}] {task.subject}\n{task.description}"))
        self.history_rows.extend(rows)
        self.world.record(
            "team.begin_round",
            member_id=member_id,
            activation_id=activation_id,
            rows=rows,
            stream_offset=stream_offset,
        )
        return RoundStart(rows=tuple(rows))

    def append_history(
        self,
        member_id: int,
        activation_id: UUID,
        rows: Any,
        *,
        phase: str | None = None,
        provider: str | None = None,
        model: str | None = None,
        stream_offset: int | None = None,
    ) -> None:
        self.history_rows.extend(rows)
        self.world.record(
            "team.append_history",
            activation_id=activation_id,
            rows=list(rows),
            phase=phase,
            provider=provider,
            model=model,
            stream_offset=stream_offset,
        )

    def member_status(self, session_id: int, name: str) -> str:
        self.world.record("team.member_status", name=name)
        if self.statuses:
            return self.statuses.pop(0)
        return "working"

    def end_cycle(
        self, member_id: int, activation_id: UUID, *, report: str, last_cycle: bool
    ) -> CycleEnd:
        """周期收尾：按情况给出去向；还有未读且是本激活最后一个周期时交给后继激活。"""
        self.world.record(
            "team.end_cycle", activation_id=activation_id, report=report, last_cycle=last_cycle
        )
        outcome = self.outcomes.pop(0)
        if outcome is CycleOutcome.CONTINUE and last_cycle:
            successor = successor_activation_id(activation_id)
            return CycleEnd(CycleOutcome.HANDOVER, (WakeHint("activation", successor),))
        if outcome is CycleOutcome.IDLE:
            return CycleEnd(outcome, (WakeHint("turn", _NEXT_LEAD_TURN_ID),))
        return CycleEnd(outcome)

    def fail_activation(
        self, member_id: int, activation_id: UUID, error: str
    ) -> tuple[WakeHint, ...]:
        self.world.record("team.fail_activation", activation_id=activation_id, error=error)
        return (WakeHint("turn", _NEXT_LEAD_TURN_ID),)

    # ---- 外围读取与 Stop hook ----

    def get_catalog(self, workspace_id: int, skill_ids: list[int] | None = None) -> str:
        self.world.record("skill.get_catalog", workspace_id=workspace_id, skill_ids=skill_ids)
        return "- weather-report: 天气播报"

    def get_active(self, session_id: int) -> None:
        self.world.record("plan.get_active", session_id=session_id)

    def snapshot_event(self, session_id: int, reason: str | None = None) -> RuntimeEvent:
        """任务快照：只记下读取，交回一帧空的快照事件（执行体提交后发出）。"""
        self.world.record("task.snapshot_event", session_id=session_id, reason=reason)
        return RuntimeEvent.task_snapshot(session_id, [], reason)

    def list_delegate_catalog(self, workspace_id: int) -> tuple[()]:
        self.world.record("agent.list_delegate_catalog", workspace_id=workspace_id)
        return ()

    async def stop_hook(self, ctx: Any) -> HookOutcome | None:
        """记录 Stop hook 看到的上下文条数；还有续跑次数时要求续跑一次。"""
        self.world.record("hook.stop", actor=ctx.actor.name, message_count=len(ctx.messages))
        if self.continuations <= 0:
            return None
        self.continuations -= 1
        return HookOutcome(continuation="[系统检查] 请补充穿衣建议")


class _FixedDate(date):
    @classmethod
    def today(cls) -> _FixedDate:
        return cls(_TODAY.year, _TODAY.month, _TODAY.day)


# 本会话本回合之前的历史：一问一答。
_HISTORY_ROWS: tuple[tuple[int, str, Any], ...] = (
    (30, "user", "昨天的天气怎么样？"),
    (31, "assistant", [{"kind": "text", "text": "昨天多云。"}]),
)


def _main_world(case: MainCase) -> _World:
    """会话、轮次与已落库的消息；恢复情况另带挂起时的助手消息、已完成的工具结果与 awaiting 记录。"""
    status = "running" if case.resume is None else "awaiting_interaction"
    session = _SessionRow(
        id=_SESSION_ID,
        title="天气",
        lifecycle="active",
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        agent_id=None,
        system_prompt="你是天气助手。",
        model_name=None,
        model_provider_id=None,
        thinking_effort="fast",
        extra={},
        team_definition_id=None,
        workflow_id=None,
    )
    turn = SimpleNamespace(
        id=_TURN_ID,
        session_id=_SESSION_ID,
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        status=status,
        origin="user",
        started_message_id=_STARTED_MESSAGE_ID,
        completed_message_id=None,
        lease_owner=_OWNER,
        phase="preparing" if case.resume is None else "awaiting_interaction",
        attempt=1,
        last_event_offset=0,
        end_reason=None,
    )
    session.latest_turn = turn
    world = _World(session=session, turn=turn)
    world.rows = [_row(message_id, role, content) for message_id, role, content in _HISTORY_ROWS]
    world.rows.append(_row(_STARTED_MESSAGE_ID, "user", _USER_CONTENT, _TURN_ID))
    if case.resume is None:
        return world
    resume = _RESUMES[case.resume]
    blocks = [call.to_dict() for call in resume.assistant_blocks]
    world.rows.append(_row(_ASSISTANT_MESSAGE_ID, "assistant", blocks, _TURN_ID))
    for call in resume.assistant_blocks:
        if call.id in resume.done:
            content = _tool_row(call, call.arguments["text"])
            world.rows.append(_row(world.rows[-1].id + 1, "tool", content, _TURN_ID))
    target = resume.pending[0]
    # 挂起时记下的账本意图：本回合名下、等待审批，执行次数 0（审批后执行时 CAS 加一）。
    world.tool_records[_AWAITING_RECORD_ID] = SimpleNamespace(
        id=_AWAITING_RECORD_ID,
        session_id=_SESSION_ID,
        tool_name=target.tool_name,
        input_args=dict(target.arguments),
        status="awaiting_interaction",
        run_id=_TURN_ID,
        caller_key="lead",
        tool_use_id=target.id,
        replay="never",
        attempt=0,
        output_data=None,
        error_message=None,
    )
    return world


def _sub_world() -> _World:
    world = _main_world(MainCase(replies=()))
    world.rows = [_row(1, "user", "占位")]
    return world


def _member(case: SubCase) -> SimpleNamespace:
    history = None
    if case.history is not None:
        history = json.dumps(list(case.history), ensure_ascii=False)
    return SimpleNamespace(
        id=8, name="writer", role="写手", team_id=5, prompt="起草天气周报", history=history
    )


def _sub_spec(case: SubCase) -> SubAgentSpec:
    if case.kind == "delegate":
        config = AgentRuntimeConfig(
            agent_id=7,
            system_prompt="你是被委派的天气 Agent。",
            model_name=None,
            tool_runtime_names=("echo", "Weather", "Write"),
            skill_ids=(),
            skill_names=(),
            name="天气",
            description=None,
        )
        return build_agent_spec(config, display_name="delegate-天气", tool_profile="delegate")
    return SubAgentSpec(
        agent_type=AgentType.GENERAL_PURPOSE,
        system_prompt="你是天气子代理。",
        max_rounds=case.max_rounds,
        shell_access=ShellAccess.READ_ONLY,
    )


def _error(exc: BaseException) -> dict[str, str]:
    return {"error": f"{type(exc).__name__}: {exc}"}


# ---------- 驱动：如何构造运行时与运行器、如何把替身接进去（重构时只改这一节） ----------


def _install(monkeypatch: pytest.MonkeyPatch, fakes: _Fakes, overrides: dict[str, Any]) -> None:
    """固定配置与环境段，把各域的仓储与外围服务方法换成记录替身（都按类替换）。"""
    for key, value in {**_FIXED_SETTINGS, **overrides}.items():
        monkeypatch.setattr(app_settings, key, value)
    monkeypatch.setattr("runtime.lead_loop.date", _FixedDate)
    monkeypatch.setattr("runtime.lead_loop.Path", SimpleNamespace(cwd=lambda: _CWD))
    registry = HookRegistry()
    registry.register(HookEvent.STOP, fakes.stop_hook)
    monkeypatch.setattr(hooks_module, "_registry", registry)

    session_methods = {
        "get": fakes.session_get,
        "get_for_update": fakes.session_get_for_update,
        "get_turn": fakes.get_turn,
        "get_turn_for_update": fakes.get_turn_for_update,
        "touch": fakes.touch,
        "latest_turn_state": fakes.latest_turn_state,
        "update_turn_status": fakes.update_turn_status,
        "latest_snapshot": fakes.latest_snapshot,
        "list_messages_range": fakes.list_messages_range,
        "add_message": fakes.add_message,
        "add_snapshot": fakes.add_snapshot,
        "list_turn_messages": fakes.list_turn_messages,
        "turn_watermark": fakes.turn_watermark,
        "set_turn_phase": fakes.set_turn_phase,
        "turn_states": fakes.turn_states,
        "input_contexts": fakes.input_contexts,
        "lock_active_turn": fakes.lock_active_turn,
        "clear_turn_lease": fakes.clear_turn_lease,
        "lock_pending_inputs": fakes.lock_pending_inputs,
        "has_pending_input": fakes.has_pending_input,
        "team_turns_since_user": fakes.team_turns_since_user,
        "mark_inputs_consumed": fakes.mark_inputs_consumed,
    }
    for name, method in session_methods.items():
        monkeypatch.setattr(SessionRepository, name, method)

    def _no_catalog(self: Any, runtime_name: str) -> None:
        return None

    # 工具调用记录按主键读取不打桩：真实仓储经数据库会话替身的 get 读取，事务动作照常记账。
    monkeypatch.setattr(ToolRepository, "settle_awaiting_ledger", fakes.ledger_settle_awaiting)
    monkeypatch.setattr(ToolRepository, "insert_ledger", fakes.ledger_insert)
    monkeypatch.setattr(ToolRepository, "claim_ledger", fakes.ledger_claim)
    monkeypatch.setattr(ToolRepository, "settle_ledger", fakes.ledger_settle)
    monkeypatch.setattr(ToolRepository, "list_ledger", fakes.ledger_list)
    monkeypatch.setattr(ToolRepository, "close_ledger", fakes.ledger_close)
    monkeypatch.setattr(ToolCatalogRepository, "get_by_runtime_name", _no_catalog)
    monkeypatch.setattr(SubAgentRunRepository, "create", fakes.run_create)
    monkeypatch.setattr(SubAgentRunRepository, "finish", fakes.run_finish)
    monkeypatch.setattr(SubAgentRunRepository, "interrupt_running", fakes.run_interrupt_running)
    monkeypatch.setattr(PermissionService, "evaluate", fakes.evaluate)
    for name in (
        "create_suspension_with_request",
        "continue_suspension_with_request",
        "get_request_required",
        "lock_suspension_required",
        "mark_suspension_resolved",
        "cancel_suspension",
        "decide",
        "update_continuation",
        "resuming_suspension",
        "end_turn_suspensions",
    ):
        monkeypatch.setattr(InteractionService, name, getattr(fakes, name))
    for name in (
        "lock_lead_mail",
        "mark_lead_mail_read",
        "load_activation",
        "begin_round",
        "append_history",
        "member_status",
        "end_cycle",
        "fail_activation",
    ):
        monkeypatch.setattr(TeamService, name, getattr(fakes, name))
    monkeypatch.setattr(SandboxService, "lock_notices", fakes.lock_notices)
    monkeypatch.setattr(SkillService, "get_catalog", fakes.get_catalog)
    monkeypatch.setattr(PlanService, "get_active", fakes.get_active)
    monkeypatch.setattr(TaskService, "snapshot_event", fakes.snapshot_event)
    monkeypatch.setattr(
        AgentDefinitionService, "list_delegate_catalog", fakes.list_delegate_catalog
    )


def _main_runtime(case: MainCase, world: _World) -> AgentRuntime:
    runtime = make_agent_runtime(
        user_id=_USER_ID,
        workspace_id=_WORKSPACE_ID,
        llm=_FakeLLM(world, "agent", "claude-loop", case.replies),  # type: ignore[arg-type]
        memory=_FakeMemory(world, _RECALL if case.recall else None),  # type: ignore[arg-type]
    )
    compact_llm = _FakeLLM(world, "compact", "claude-compact", (Reply(text="早先问过昨天的天气。"),))
    runtime.compact_service.model = ResolvedModel.from_client(compact_llm)  # type: ignore[arg-type]
    if case.compaction_threshold is not None:
        runtime.compact_service.threshold = case.compaction_threshold
    bus = _FakeBus(world)
    # 执行体的每个时点经记账网关：执行真实的事务脚本，记下脚本名、围栏、提交与提示。
    uow = RecordingUnitOfWork(world.record, _FakeSyncDb(world), bus)
    bind_test_execution(runtime, uow, bus, _OWNER)
    # 人工交互的决定是请求路径上的写脚本（不属于任何执行，经运行时的请求网关），同样经记账网关。
    runtime.requests = uow
    return runtime


def _detached_end(world: _World) -> Any:
    """请求路径在决定提交之后补写进事件流的收尾事件（提问被取消时的会话快照与 turn_end）记进本世界的事件；
    run_end 与其他情况一样不观测（由执行包装层或请求路径写进事件流）。"""
    bus = _FakeBus(world)

    async def write(
        run_id: UUID, termination: Any, *, cancelled: bool, closing: tuple[Any, ...] = ()
    ) -> None:
        for event in closing:
            await bus.emit(event)

    return write


async def _decide_then_continue(runtime: AgentRuntime, world: _World, resume: Resume) -> Any:
    """人工交互：请求里提交决定（决定脚本），调度器认领已决定的回合（进入 running、阶段 tools），
    执行体接着执行挂起时那一批工具再回到主循环；提问被取消时回合已中断，没有后续执行。"""
    await runtime.decide(_SESSION_ID, _REQUEST_ID, resume.kind, deepcopy(resume.response))
    if world.turn.status != "queued":
        return None
    world.turn.status, world.turn.phase, world.turn.attempt = "running", "tools", 1
    return await runtime._produce_interaction(_SESSION_ID, _TURN_ID)


async def _drive_main(case: MainCase, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    world = _main_world(case)
    fakes = _Fakes(world)
    fakes.permissions = dict(case.permissions)
    fakes.continuations = case.stop_continuations
    if case.resume is not None:
        fakes.resume = _RESUMES[case.resume]
    fakes.mail_batches = [case.lead_mail]
    _install(monkeypatch, fakes, {"max_tool_iterations": case.max_tool_iterations})
    monkeypatch.setattr("runtime.agent.write_detached_run_end", _detached_end(world))
    runtime = _main_runtime(case, world)
    result: Any = None
    with _capture_logs() as logs:
        try:
            if case.resume is not None:
                result = await _decide_then_continue(runtime, world, _RESUMES[case.resume])
            else:
                result = await runtime._produce(_SESSION_ID, _TURN_ID)
        except Exception as exc:  # noqa: BLE001  异常本身也是观测项
            result = _error(exc)
    return _main_observation(world, logs, result)


async def _drive_sub(case: SubCase, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    world = _sub_world()
    fakes = _Fakes(world)
    fakes.permissions = dict(case.permissions)
    fakes.member = _member(case)
    if case.history is not None:
        fakes.history_rows = [(row["role"], row["content"]) for row in case.history]
    fakes.mail_batches = [tuple(Mail("lead", text) for text in case.inbox), *case.later_mail]
    fakes.outcomes = list(case.outcomes)
    fakes.statuses = list(case.statuses)
    fakes.claimable = case.claimable
    _install(monkeypatch, fakes, {})
    # 子代理的权限判定与工具调用账本经属于父执行的工作单元：同样用记账网关执行真实脚本。
    install_unit_of_work(
        monkeypatch, lambda bus: RecordingUnitOfWork(world.record, _FakeSyncDb(world), bus)
    )
    runner = make_subagent_runner(
        bus=_FakeBus(world),
        llm=_FakeLLM(world, "subagent", "claude-sub", case.replies),
        memory=_FakeMemory(world, None),
    )
    spec = _sub_spec(case)
    scope: dict[str, Any] = {
        "user_id": _USER_ID,
        "workspace_id": _WORKSPACE_ID,
        "parent_allowed_tool_names": frozenset({"echo", "Weather", "Write"}),
        "allowed_skill_names": frozenset(),
    }
    result: Any
    with _capture_logs() as logs:
        try:
            if case.kind == "teammate":
                launch = TeammateLaunch(spec=spec, scoped=None, parent_turn_id=_TURN_ID, **scope)
                plan = await runner.prepare_activation(_SESSION_ID, launch)
                bus = _FakeBus(world)
                uow = RecordingUnitOfWork(world.record, _FakeSyncDb(world), bus)
                ref = ActivationRef(_SESSION_ID, 8, _ACTIVATION_ID, _ACTIVATION_OWNER)
                result = await make_teammate_runner(uow, bus).run(ref, plan)
            else:
                # 子运行沿用根运行（父回合）的围栏，指回父回合里的那次 Agent 调用。
                result = await runner.run(
                    _SESSION_ID,
                    _SUB_PROMPT,
                    spec,
                    fence=root_fence(_TURN_ID, _OWNER),
                    parent=agent_call(_TURN_ID, _AGENT_CALL_ID),
                    **scope,
                )
        except Exception as exc:  # noqa: BLE001  异常本身也是观测项
            result = _error(exc)
    return _sub_observation(world, logs, result)


# ---------- 断言：观测的组成与比对（不许改） ----------


def _main_observation(world: _World, logs: _LogCollector, result: Any) -> dict[str, Any]:
    return {
        "result": _jsonable(result),
        "requests": world.requests,
        "events": world.events,
        "journal": world.journal,
        "final_status": {"session": world.session.status, "turn": world.turn.status},
        "tool_records": {str(key): record.status for key, record in world.tool_records.items()},
        "logs": logs.entries,
    }


def _sub_observation(world: _World, logs: _LogCollector, result: Any) -> dict[str, Any]:
    return {
        "result": _jsonable(result),
        "requests": world.requests,
        "events": world.events,
        "journal": world.journal,
        "tool_records": {str(key): record.status for key, record in world.tool_records.items()},
        "logs": logs.entries,
    }


def _ordered(value: Any) -> Any:
    """连同字典键序一起比较。"""
    if isinstance(value, dict):
        return ("dict", tuple((key, _ordered(item)) for key, item in value.items()))
    if isinstance(value, list):
        return ("list", tuple(_ordered(item) for item in value))
    return value


def _sha256(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False).encode("utf-8")).hexdigest()


def _assert_matches(case_id: str, actual: dict[str, Any]) -> None:
    expected = EXPECTED[case_id]
    for key in expected:
        assert actual[key] == expected[key], f"{case_id} 的 {key} 与黄金字面量不一致"
    assert actual == expected
    assert _ordered(actual) == _ordered(expected), f"{case_id} 取值相同但字典键序不同"


def test_golden_literal_matches_its_digest() -> None:
    """字面量自身与摘要一致，防止字面量被悄悄改动。"""
    assert _sha256(EXPECTED) == EXPECTED_SHA256


def test_every_case_has_a_literal() -> None:
    expected_ids = {f"main/{name}" for name in MAIN_CASES}
    expected_ids |= {f"subagent/{name}" for name in SUB_CASES}
    assert set(EXPECTED) == expected_ids


@pytest.mark.parametrize("name", list(MAIN_CASES))
async def test_main_agent_loop_matches_golden(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    actual = await _drive_main(MAIN_CASES[name], monkeypatch)

    _assert_matches(f"main/{name}", actual)


@pytest.mark.parametrize("name", list(SUB_CASES))
async def test_subagent_loop_matches_golden(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    actual = await _drive_sub(SUB_CASES[name], monkeypatch)

    _assert_matches(f"subagent/{name}", actual)
