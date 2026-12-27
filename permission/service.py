"""权限规则的数据层；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

from typing import Any, Literal
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.app.tool_set import platform_tools
from harness.domain.mcp import MCP_PREFIX
from harness.domain.tool import ToolPolicy
from permission.models import PermissionRuleRecord
from permission.repository import PermissionRepository
from permission.schemas import PermissionRuleCreateRequest, PermissionRuleResponse

Scope = Literal["global", "session"]

Behavior = Literal["allow", "ask", "deny"]

# 默认策略:未被任何规则命中时的兜底判定(参考 s03_permission 的"危险工具需审批"精神)。
# 危险工具(可执行任意命令 / 有副作用)默认 ask;其余工具默认 allow。
# SkillRun:进程内执行 skill 脚本,等同在主机跑任意代码(PRD §3.5 / §17),与 Bash 同级需审批。
# Write/Edit:写入/修改文件有副作用,需审批。
# Skill / SkillResource / Read / Glob / Grep 为只读能力,默认放行(未知工具默认 allow)。
# 审批默认值由调用方传入的工具能力策略决定，PermissionService 不另维护危险工具名单，
# 也不自己按名查策略：策略由审核链按本回合的策略全集查好后传入。
# 新增工具只需在自己的 policy 声明 requires_approval=True。


DEFAULT_ALLOW: Behavior = "allow"
DEFAULT_ASK: Behavior = "ask"

# 内置定向默认策略:(agent_type, tool_name) -> behavior。
# verification 子代理必须真正跑测试命令才能给出 VERDICT,而子代理没有审批挂起通道,
# 若沿用 Bash 默认 ask 会直接坍缩成 deny,导致该 agent 结构上无法完成职责。
# 其命令另受 shell_policy 的 TMP_WRITABLE 档位约束(禁装包、禁 git 写、仅 tmp 可写),
# 故此处放行的是"受限的 Bash",不是完整 shell。用户可用同 agent_type 的显式规则覆盖。
BUILTIN_AGENT_DEFAULTS: dict[tuple[str, str], Behavior] = {
    ("verification", "Bash"): "allow",
}


class PermissionService:
    """工具调用的 allow / ask / deny 判定与权限规则维护。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = PermissionRepository(db)

    def default_behavior(
        self,
        tool_name: str,
        agent_type: str | None = None,
        *,
        policy: ToolPolicy,
    ) -> Behavior:
        """无规则命中时的默认判定;内置定向策略优先于按工具策略的粗粒度默认值。"""
        if agent_type is not None:
            builtin = BUILTIN_AGENT_DEFAULTS.get((agent_type, tool_name))
            if builtin is not None:
                return builtin
        if policy.requires_approval:
            return DEFAULT_ASK
        return DEFAULT_ALLOW

    async def evaluate(
        self,
        session_id: UUID,
        tool_name: str,
        tool_input: dict[str, Any] | None = None,
        agent_type: str | None = None,
        workspace_id: UUID | None = None,
        *,
        policy: ToolPolicy,
    ) -> Behavior:
        """判定某工具调用应 allow / ask / deny。

        优先级:会话级规则 > 当前工作区全局规则 > 内置定向默认 > 按工具默认。
        同一作用域内 matcher.agent_type 命中的定向规则优先于未限定 agent_type 的通用规则;
        agent_type=None 表示主代理,只会命中通用规则。

        workspace_id 是 global 规则的租户边界；未提供时不会读取任何 global 规则。
        policy 是调用方按本回合策略全集查到的工具策略，按工具默认值读它的 requires_approval。
        """
        # 按优先级逐层查找，命中即返回；会话级规则命中时不会再查询 global 规则。
        session_rule = await self.repo.find_match(
            "session",
            session_id,
            tool_name,
            agent_type,
            workspace_id,
        )
        if session_rule is not None:
            return self._coerce(session_rule.behavior, tool_name, agent_type, policy=policy)
        global_rule = await self.repo.find_match(
            "global",
            None,
            tool_name,
            agent_type,
            workspace_id,
        )
        if global_rule is not None:
            return self._coerce(global_rule.behavior, tool_name, agent_type, policy=policy)
        return self.default_behavior(tool_name, agent_type, policy=policy)

    async def add_always_allow(
        self,
        session_id: UUID,
        tool_name: str,
        scope: Literal["session", "global"] = "session",
        workspace_id: UUID | None = None,
    ) -> PermissionRuleRecord:
        """审批时"始终允许":落一条 behavior=allow 规则(默认会话级)。"""
        target_session = session_id if scope == "session" else None
        return await self.repo.upsert(
            scope=scope,
            session_id=target_session,
            tool_name=tool_name,
            behavior="allow",
            source="always_allow",
            workspace_id=workspace_id,
        )

    async def list_rules(
        self,
        scope: str | None = None,
        session_id: UUID | None = None,
        workspace_id: UUID | None = None,
    ) -> list[PermissionRuleRecord]:
        """按可选 scope / session_id 过滤列出规则(REST 只读,不涉及事务)。"""
        return await self.repo.list(
            scope=scope,
            session_id=session_id,
            workspace_id=workspace_id,
        )

    async def get_required(self, rule_id: UUID) -> PermissionRuleRecord:
        """读取规则；不存在或已软删除时统一返回业务错误。"""
        rule = await self.repo.get(rule_id)
        if rule is None or rule.is_deleted:
            raise AgentException.message("权限规则不存在", status_code=404)
        return rule

    async def upsert_rule(
        self,
        scope: Scope,
        session_id: UUID | None,
        tool_name: str,
        behavior: Behavior,
        matcher: dict[str, Any] | None = None,
        workspace_id: UUID | None = None,
    ) -> PermissionRuleRecord:
        """用户手动新增或更新一条规则；只 flush，提交由 由调用方提交事务。"""
        target_session = session_id if scope == "session" else None
        return await self.repo.upsert(
            scope=scope,
            session_id=target_session,
            tool_name=tool_name,
            behavior=behavior,
            source="user",
            matcher=matcher,
            workspace_id=workspace_id,
        )

    async def upsert_agent_rule(
        self,
        agent_type: str,
        tool_name: str,
        behavior: Behavior,
        scope: Scope = "global",
        session_id: UUID | None = None,
        workspace_id: UUID | None = None,
    ) -> PermissionRuleRecord:
        """为特定子代理类型落一条定向规则,覆盖 BUILTIN_AGENT_DEFAULTS。"""
        target_session = session_id if scope == "session" else None
        return await self.repo.upsert(
            scope=scope,
            session_id=target_session,
            tool_name=tool_name,
            behavior=behavior,
            source="user",
            matcher={"agent_type": agent_type},
            workspace_id=workspace_id,
        )

    async def remove_tool_rules(self, tool_names: tuple[str, ...]) -> None:
        """供工具目录同步时移除已下架工具的权限规则。"""
        await self.repo.soft_delete_tool_rules(tool_names)

    async def delete_rule(self, rule_id: UUID) -> int:
        """删除一条规则;规则不存在时抛 AgentException。提交由 由调用方提交事务。"""
        deleted = await self.repo.delete(rule_id)
        if deleted == 0:
            raise AgentException.message("权限规则不存在")
        return deleted

    def _coerce(
        self,
        behavior: str,
        tool_name: str,
        agent_type: str | None = None,
        *,
        policy: ToolPolicy,
    ) -> Behavior:
        """把落库的 behavior 收敛到合法取值;非法值退回默认策略。"""
        if behavior in ("allow", "ask", "deny"):
            return behavior  # type: ignore[return-value]
        return self.default_behavior(tool_name, agent_type, policy=policy)


# ---------- 读取操作：不持有长事务的执行（队友）经 read 判定权限 ----------


async def evaluate_permission(
    db: AsyncSession,
    session_id: UUID,
    tool_name: str,
    tool_input: dict[str, Any] | None,
    agent_type: str | None,
    workspace_id: UUID | None,
    policy: ToolPolicy,
) -> Behavior:
    return await PermissionService(db).evaluate(
        session_id,
        tool_name,
        tool_input,
        agent_type=agent_type,
        workspace_id=workspace_id,
        policy=policy,
    )


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------
# 鉴权跨 workspace、session、mcp_server 三个域，按发起域放在这里；各域的 Service 局部导入，免得与它们成环。


async def validate_tool_name(db: AsyncSession, tool_name: str, workspace_id: UUID) -> None:
    """权限规则只能引用已声明能力策略的运行时工具。

    mcp__ 开头的名字不是进程级工具，改查本工作区共享 MCP server 的工具快照（快照为空的 OAuth server
    按 server 前缀匹配）；私有 server 不参与，查不到时与未注册的工具报同一句话，不泄露它们的存在。
    """
    from mcp_server.service import McpServerService

    if tool_name.startswith(MCP_PREFIX):
        known = await McpServerService(db).is_known_shared_tool(workspace_id, tool_name)
    else:
        known = platform_tools().policy_for(tool_name).category != "unknown"
    if not known:
        raise AgentException.message(
            "工具未注册，不能配置权限规则",
            {"tool_name": tool_name},
            status_code=400,
        )


async def _require_global_admin(db: AsyncSession, user_id: UUID, workspace_id: UUID) -> None:
    """全局规则会影响所有会话，只允许当前工作区管理员维护。"""
    await AuthorizationService(db).require(workspace_id, user_id, Permission.TOOL_RULE_MANAGE)


async def _require_session_owner(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> None:
    """会话级规则只允许会话创建者维护，避免共享读取者修改审批策略。"""
    from session.service import SessionService

    await AuthorizationService(db).require(workspace_id, user_id, Permission.TOOL_RULE_SESSION)
    await SessionService(db).require_write_access(session_id, user_id, workspace_id)


async def _authorize_scope(
    db: AsyncSession,
    *,
    scope: str,
    session_id: UUID | None,
    user_id: UUID,
    workspace_id: UUID,
) -> UUID | None:
    """按作用域校验参数与操作者权限，返回规则应绑定的 session_id（global 为 None）。"""
    if scope == "global":
        if session_id is not None:
            raise AgentException.message("scope=global 时不能提供 session_id")
        await _require_global_admin(db, user_id, workspace_id)
        return None
    if scope == "session":
        if session_id is None:
            raise AgentException.message("scope=session 时必须提供 session_id")
        await _require_session_owner(db, session_id, user_id, workspace_id)
        return session_id
    raise AgentException.message("权限规则作用域无效")


async def list_rules(
    db: AsyncSession,
    scope: str | None,
    session_id: UUID | None,
    user_id: UUID,
    workspace_id: UUID,
) -> list[PermissionRuleResponse]:
    """不允许用未指定会话的查询列出全部 session 规则，避免跨会话泄漏。"""
    if scope is None:
        await _require_global_admin(db, user_id, workspace_id)
        if session_id is not None:
            raise AgentException.message("未指定 scope 时不能提供 session_id")
    else:
        await _authorize_scope(
            db, scope=scope, session_id=session_id, user_id=user_id, workspace_id=workspace_id
        )
    rules = await PermissionService(db).list_rules(
        scope=scope, session_id=session_id, workspace_id=workspace_id
    )
    return [PermissionRuleResponse.model_validate(rule) for rule in rules]


async def upsert_rule(
    db: AsyncSession,
    payload: PermissionRuleCreateRequest,
    user_id: UUID,
    workspace_id: UUID,
) -> PermissionRuleResponse:
    """先校验工具名，再按作用域鉴权，最后新增或更新规则。"""
    await validate_tool_name(db, payload.tool_name, workspace_id)
    await _authorize_scope(
        db,
        scope=payload.scope,
        session_id=payload.session_id,
        user_id=user_id,
        workspace_id=workspace_id,
    )
    rule = await PermissionService(db).upsert_rule(
        scope=payload.scope,
        session_id=payload.session_id,
        tool_name=payload.tool_name,
        behavior=payload.behavior,
        matcher=payload.matcher,
        workspace_id=workspace_id,
    )
    return PermissionRuleResponse.model_validate(rule)


async def delete_rule(db: AsyncSession, rule_id: UUID, user_id: UUID, workspace_id: UUID) -> int:
    """其他工作区的规则按不存在处理（404），不暴露规则是否存在；同工作区内 global 规则要求管理员，
    session 规则要求会话创建者。"""
    service = PermissionService(db)
    rule = await service.get_required(rule_id)
    if rule.scope == "global":
        if rule.workspace_id != workspace_id:
            raise AgentException.message("权限规则不存在", status_code=404)
        await _require_global_admin(db, user_id, workspace_id)
    elif rule.scope == "session":
        if rule.session_id is None:
            raise AgentException.message("会话级权限规则缺少会话ID")
        if rule.workspace_id != workspace_id:
            raise AgentException.message("权限规则不存在", status_code=404)
        await _require_session_owner(db, rule.session_id, user_id, workspace_id)
    else:
        raise AgentException.message("权限规则作用域无效")
    return await service.delete_rule(rule_id)
