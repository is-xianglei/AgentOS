from copy import deepcopy
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from core.errors import AgentException, LeaseLostError
from department.service import DepartmentService
from group.service import GroupService
from harness.app.session_port import (
    MessageDraft,
    PartialLoader,
    TurnExecutionState,
    TurnTermination,
)
from harness.app.uow_port import RunFence
from session.models import SessionMessage, SessionRecord, SessionSnapshot, SessionTurnRecord
from session.repository import SessionRepository, lock_turn_lease
from workspace.service import WorkspaceService


def fence_turn(db: Session, fence: RunFence) -> None:
    """轮次的围栏：锁住轮次行，在锁内校验租约（docs/short-transaction-design.md §5.2 第 3 步）。

    由组装根注册到工作单元网关，在每次带 turn 围栏的写脚本之前执行；失租抛 LeaseLostError。
    """
    fence.verify(lock_turn_lease(db, fence.run_id, exclusive=fence.exclusive))


class SessionService:
    def __init__(self, db: AsyncSession):
        """初始化会话服务依赖。"""
        self.db = db
        self.repo = SessionRepository(db)

    async def create(
        self,
        title: str | None = None,
        model_name: str | None = None,
        system_prompt: str | None = None,
        metadata: dict[str, Any] | None = None,
        user_id: int | None = None,
        workspace_id: int | None = None,
        agent_id: int | None = None,
    ) -> SessionRecord:
        """创建会话。提交交给请求边界（get_db）统一处理。"""
        return await self.repo.create(
            title=title or "新会话",
            model_name=model_name,
            system_prompt=system_prompt,
            metadata=metadata or {},
            user_id=user_id,
            workspace_id=workspace_id,
            agent_id=agent_id,
        )

    async def create_from_first_message(
        self,
        content: str,
        user_id: int | None = None,
        workspace_id: int | None = None,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        team_definition_id: int | None = None,
    ) -> SessionRecord:
        """根据首条用户消息创建会话。"""
        title = self._summarize_title(content)
        return await self.repo.create(
            title=title,
            model_name=None,
            system_prompt=None,
            metadata={},
            user_id=user_id,
            workspace_id=workspace_id,
            agent_id=agent_id,
            workflow_id=workflow_id,
            team_definition_id=team_definition_id,
        )

    async def list(self) -> list[SessionRecord]:
        """查询全部会话列表。"""
        return await self.repo.list()

    async def list_by_user(self, user_id: int) -> list[SessionRecord]:
        """查询指定用户的会话列表。"""
        return await self.repo.list_by_user(user_id)

    async def list_by_user_and_workspace(
        self,
        user_id: int,
        workspace_id: int,
    ) -> list[SessionRecord]:
        """查询当前工作区内的用户会话。"""
        return await self.repo.list_by_user_and_workspace(user_id, workspace_id)

    async def list_accessible(
        self,
        user_id: int,
        workspace_id: int,
    ) -> list[SessionRecord]:
        """查询当前工作区内由所有权、可见性或共享范围授予读取权的会话。"""
        membership = await self.db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).require_active_membership(
                workspace_id,
                user_id,
            )
        )

        department_scope_ids = await self.db.run_sync(
            lambda sync_db: DepartmentService(sync_db).get_department_scope_ids(
                workspace_id,
                membership.department_id,
            )
        )
        groups = await self.db.run_sync(
            lambda sync_db: GroupService(sync_db).list_groups_for_active_member(
                workspace_id,
                user_id,
            )
        )
        return await self.repo.list_accessible(
            user_id,
            workspace_id,
            department_scope_ids=department_scope_ids,
            group_ids=[group.id for group in groups],
        )

    async def check_access(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
    ) -> bool:
        """检查用户是否有权读取某个会话。

        访问规则：
        1. 会话的创建者
        2. 会话在 shared_with 列表中的用户
        3. 会话可见性为 workspace 且用户是该工作区成员
        4. 会话可见性为 public
        5. 用户直属部门或任一有效祖先在部门共享范围内
        6. 用户是任一有效共享群组的正式成员
        无可信用户或工作区归属的历史会话默认拒绝，避免跨租户自动认领。
        """
        if session.workspace_id != workspace_id or session.user_id is None:
            return False

        try:
            membership = await self.db.run_sync(
                lambda sync_db: WorkspaceService(sync_db).require_active_membership(
                    workspace_id,
                    user_id,
                )
            )
        except AgentException:
            return False

        if session.user_id == user_id:
            return True
        if user_id in session.shared_with:
            return True
        if session.visibility == "public":
            return True
        if session.visibility == "workspace":
            return True

        # 部门与群组判断需要额外查询，放在最后，且共享列表为空时直接跳过。
        if session.shared_with_departments:
            in_shared_department = await self.db.run_sync(
                lambda sync_db: DepartmentService(sync_db).is_department_in_shared_departments(
                    workspace_id,
                    membership.department_id,
                    session.shared_with_departments,
                )
            )
            if in_shared_department:
                return True

        if not session.shared_with_groups:
            return False
        return await self.db.run_sync(
            lambda sync_db: GroupService(sync_db).is_user_in_groups(
                workspace_id,
                user_id,
                session.shared_with_groups,
            )
        )

    async def check_write_access(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
    ) -> bool:
        """共享仅授予读取权；写入、删除和恢复运行只允许会话创建者。"""
        if session.workspace_id != workspace_id or session.user_id != user_id:
            return False
        return await self.db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).is_active_member(workspace_id, user_id)
        )

    async def require_read_access(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """返回当前用户可读的会话，否则拒绝访问。"""
        session = await self.get_required(session_id)
        if not await self.check_access(session, user_id, workspace_id):
            raise AgentException.message("无权限访问该会话", status_code=403)
        return session

    async def require_write_access(
        self,
        session_id: int,
        user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """返回当前用户拥有的会话，共享读取者不能修改。"""
        session = await self.get_required(session_id)
        if not await self.check_write_access(session, user_id, workspace_id):
            raise AgentException.message("只有会话创建者可以执行该操作", status_code=403)
        return session

    async def share(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
        *,
        visibility: str,
        user_ids: list[int],
        department_ids: list[int],
        group_ids: list[int],
    ) -> SessionRecord:
        """校验并覆盖会话共享范围，部门范围在读取时动态包含子部门。"""
        session = await self.require_write_access(session_id, actor_user_id, workspace_id)
        if visibility not in {"private", "workspace", "public"}:
            raise AgentException.message("会话可见性无效")

        # dict.fromkeys 按首次出现的顺序去重；创建者本人本就可读，不写入共享用户列表。
        users = [item for item in dict.fromkeys(user_ids) if item != actor_user_id]
        departments = list(dict.fromkeys(department_ids))
        groups = list(dict.fromkeys(group_ids))

        await self.db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).require_active_user_ids(workspace_id, users)
        )
        await self.db.run_sync(
            lambda sync_db: DepartmentService(sync_db).require_department_ids(
                workspace_id,
                departments,
            )
        )
        await self.db.run_sync(
            lambda sync_db: GroupService(sync_db).require_active_group_ids(workspace_id, groups)
        )
        return await self.repo.update_sharing(
            session,
            visibility=visibility,
            user_ids=users,
            department_ids=departments,
            group_ids=groups,
        )

    async def get(self, session_id: int) -> SessionRecord | None:
        """查询会话，不存在时返回 None；需要报错时用 get_required。"""
        return await self.repo.get(session_id)

    async def get_required(self, session_id: int) -> SessionRecord:
        """查询会话，不存在时抛出业务错误。"""
        session = await self.repo.get(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        return session

    async def archive(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """归档指定会话。提交交给请求边界统一处理。"""
        session = await self.require_write_access(session_id, actor_user_id, workspace_id)
        await self.repo.update_status(session, "archived")
        return session

    async def rename(
        self,
        session_id: int,
        title: str,
        actor_user_id: int,
        workspace_id: int,
    ) -> SessionRecord:
        """重命名会话标题。提交交给请求边界统一处理。"""
        session = await self.require_write_access(session_id, actor_user_id, workspace_id)
        session.title = title
        await self.db.flush()
        await self.db.refresh(session)
        return session

    async def update_options(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
        changes: dict[str, Any],
    ) -> SessionRecord:
        """PATCH 会话：标题随时可改，模型选项只能在会话空闲时修改。"""
        await self.require_write_access(session_id, actor_user_id, workspace_id)
        # 加行锁后再判断状态，避免与正在启动执行的请求并发改写同一会话。
        session = await self.lock_required(session_id)
        options = {key: value for key, value in changes.items() if key != "title"}
        if options and session.status not in {"idle", "created", "failed"}:
            raise AgentException.message("会话执行或等待交互期间不能修改模型选项", status_code=409)

        if "title" in changes:
            session.title = changes["title"]
        if options:
            await self.apply_model_options(session, actor_user_id, workspace_id, options)
        await self.db.flush()
        await self.db.refresh(session)
        return session

    async def apply_model_options(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
        options: dict[str, Any],
    ) -> None:
        """校验并写入会话的模型供应商、对话模式和思考强度。

        所有校验都在改写 session 之前完成，任一校验失败时会话保持原样。
        options 中未出现的项沿用会话当前值。
        """
        from model_service.policy import fast_capabilities, normalize_effort
        from model_service.service import ModelService

        mode = options.get("mode_slug", getattr(session, "mode_slug", None) or "standard")
        effort = options.get("thinking_effort", getattr(session, "thinking_effort", None) or "fast")
        provider_id = options.get("model_provider_id", getattr(session, "model_provider_id", None))

        if session.workflow_id is not None and mode == "turbo":
            raise AgentException.message("工作流包含多智能体执行，请使用标准模式", status_code=400)
        # 队友激活在极速模式下解析失败，Team 会话只能用标准模式。
        if getattr(session, "team_definition_id", None) is not None and mode == "turbo":
            raise AgentException.message(
                "Team会话包含多智能体协作，请使用标准模式", status_code=400
            )

        if session.workflow_id is not None:
            scenario = "workflow"
        else:
            scenario = "agent"
        # provider 为 None 表示工作区没有可用的模型服务配置，回落到 .env 的全局 provider。
        provider = await self.db.run_sync(
            lambda sync_db: ModelService(sync_db).select_provider(
                workspace_id,
                user_id,
                provider_id,
                scenario,
            )
        )

        if mode == "turbo":
            from core.config import settings

            if provider is not None:
                capabilities = fast_capabilities(provider.provider, provider.extra_config or {})
                turbo_supported = capabilities["turbo_supported"]
            else:
                turbo_supported = settings.llm_provider == "anthropic"
            if not turbo_supported:
                raise AgentException.message(
                    "当前模型未配置关闭思考能力，请在模型服务配置后使用极速模式",
                    status_code=400,
                )

        # 校验全部通过，开始写入会话。
        if "model_provider_id" in options:
            # 记录用户是否显式指定了供应商；显式传 null 表示恢复默认。
            extra = dict(session.extra or {})
            extra["model_provider_override"] = provider_id is not None
            session.extra = extra

        if provider is not None:
            session.model_provider_id = provider.provider_id
            provider_config = provider.extra_config
        else:
            session.model_provider_id = None
            provider_config = {}
        session.mode_slug = mode
        session.thinking_effort = normalize_effort(provider_config, effort, mode)
        await self.db.flush()

    async def runtime_model_options(self, session_id: int) -> SessionRecord:
        """供子代理读取所属会话冻结的模型策略。"""
        return await self.get_required(session_id)

    async def delete(
        self,
        session_id: int,
        actor_user_id: int,
        workspace_id: int,
    ) -> None:
        """软删除单个会话(级联标记消息/快照/任务等子表)。提交交给请求边界统一处理。"""
        session = await self.require_write_access(session_id, actor_user_id, workspace_id)
        await self.repo.delete(session)

    async def delete_many(
        self,
        ids: list[int],
        actor_user_id: int,
        workspace_id: int,
    ) -> int:
        """批量软删除会话,返回实际标记数量。级联同上。提交交给请求边界统一处理。"""
        normalized_ids = list(dict.fromkeys(ids))
        # 先逐个校验写权限，任一无权限即整批失败，不会出现只删掉一部分的情况。
        for session_id in normalized_ids:
            await self.require_write_access(session_id, actor_user_id, workspace_id)
        return await self.repo.delete_by_ids(normalized_ids)

    async def ensure_runnable(self, session_id: int) -> SessionRecord:
        """校验会话当前是否允许继续执行。"""
        session = await self.lock_required(session_id)
        if session.status not in {"idle", "created", "failed"}:
            # 准入在推流前完成,冲突需以 HTTP 409 返回给客户端。
            raise AgentException.message(
                "会话当前不可执行",
                {"status": session.status},
                status_code=409,
            )
        return session

    async def lock_required(self, session_id: int) -> SessionRecord:
        """锁定并刷新会话，供跨事务状态机按统一顺序获取行锁。"""
        session = await self.repo.get_for_update(session_id)
        if session is None:
            raise AgentException.message("会话不存在")
        return session

    async def ensure_interaction_resumable(self, session_id: int) -> SessionRecord:
        """锁定并校验等待人工交互的会话。"""
        session = await self.lock_required(session_id)
        if session.status != "awaiting_interaction":
            raise AgentException.message("会话当前没有待处理的人工交互")
        return session

    async def mark_running(self, session_id: int) -> SessionRecord:
        """将可执行会话标记为运行中。"""
        session = await self.ensure_runnable(session_id)
        await self.repo.update_status(session, "running")
        return session

    async def lock_for_team_turn(
        self,
        session_id: int,
        max_auto_turns: int,
    ) -> SessionRecord | None:
        """不等锁地判断能否起一个由队友消息触发的 lead 回合，不能起时返回 None。

        取锁用 SKIP LOCKED，行被别的事务锁着就放弃本次唤醒：这说明有人正在改会话状态；
        锁持有者是 lead 回合收尾时，它提交后会再唤醒一次，其余情况由周期兜底（sweep）补上。
        唤醒常由开着事务的执行流触发，等锁可能等到它自己头上（见 docs/team-wake-lead-deadlock.md）。
        只在会话空闲时起：运行中会在下一轮开始排空收件箱，等待人工交互或失败时等用户处理；
        Workflow 会话没有团队，极速模式不收件；自动回合数到上限后消息留在收件箱，等用户下次发言时注入。
        """
        session = await self.repo.try_lock(session_id)
        if session is None:
            return None
        if session.status != "idle" or session.workflow_id is not None:
            return None
        if session.mode_slug == "turbo":
            return None
        if session.auto_turns_since_user >= max_auto_turns:
            return None
        return session

    async def start_team_turn(self, session: SessionRecord, content: str) -> SessionTurnRecord:
        """写入团队消息摘要作为起始用户消息，建 origin=team 的轮次，会话改 running，自动回合计数加一。"""
        message = await self.add_message(session.id, "user", content)
        turn = await self.repo.create_turn(
            session_id=session.id,
            user_id=session.user_id,
            workspace_id=session.workspace_id,
            started_message_id=message.id,
            origin="team",
        )
        await self.repo.bind_message_to_turn(message, turn.id)
        session.auto_turns_since_user += 1
        await self.repo.update_status(session, "running")
        return turn

    async def running_team_turn(self, session_id: int) -> UUID | None:
        """会话中执行中的自动回合;用户发言时据此先中断它。"""
        return await self.repo.get_running_team_turn_id(session_id)

    async def latest_turn_id(self, session_id: int) -> UUID | None:
        """会话最新一轮 lead 回合;尚无轮次时返回 None。"""
        found = await self.repo.get_latest_turn_lease_state(session_id)
        if found is None:
            return None
        return found[0].id

    async def mark_finished(self, session: SessionRecord, status: str) -> SessionRecord:
        """会话执行结束(idle/failed)统一切状态并提交。"""
        await self.repo.update_status(session, status)
        await self.db.commit()
        return session

    async def set_status(self, session: SessionRecord, status: str) -> SessionRecord:
        """切换会话状态并刷新活跃时间，只 flush 不提交，随调用方事务生效。

        与自带提交的 mark_finished 区分：运行时要把会话状态与轮次状态、暂停点等写入放进同一事务。
        """
        return await self.repo.update_status(session, status)

    async def prepare_for_message(
        self,
        session_id: int | None,
        content: str,
        user_id: int,
        workspace_id: int,
        agent_id: int | None = None,
        workflow_id: int | None = None,
        model_options: dict[str, Any] | None = None,
        team_definition_id: int | None = None,
    ) -> SessionRecord:
        """获取或创建本次消息所属会话，并标记为运行中。

        workflow_id 与 agent_id 语义互斥；会话一旦锁定 Workflow，后续每轮都复检其可运行性，
        且不允许切换（与 Agent 的锁定规则同构）。不涉及 Workflow 的请求不进入任何新分支。
        team_definition_id 与另两者互斥，新会话只写入该列，不能切换：Team 名单的校验与预建由运行时
        在同一事务里完成（这里引用 team_definition 域会成环），名单已快照，之后每轮不再复检定义。
        """
        # 局部导入：真实双向 Service 依赖，改顶层仍成环
        # agent.service -> tools.service -> harness.adapters.tools.builtin_provider
        # -> harness.adapters.tools.builtin.task
        # -> task.service -> session.service（workflow.service 经 agent.service 同样成环），
        # 待依赖倒置任务处理。
        from agent.service import AgentDefinitionService
        from workflow.service import WorkflowService

        if agent_id is not None and workflow_id is not None:
            raise AgentException.message("同一次请求不能同时指定Agent和Workflow")
        if team_definition_id is not None and (agent_id is not None or workflow_id is not None):
            raise AgentException.message(
                "同一次请求不能同时指定Team和Agent或Workflow",
                status_code=400,
            )

        # 新会话：先校验请求指定的 Agent / Workflow 可运行，再按首条消息建会话。
        if session_id is None:
            if agent_id is not None:
                await self.db.run_sync(
                    lambda sync_db: AgentDefinitionService(sync_db).require_runnable(
                        agent_id,
                        workspace_id,
                    )
                )
            if workflow_id is not None:
                await self.db.run_sync(
                    lambda sync_db: WorkflowService(sync_db).require_runnable(
                        workflow_id,
                        workspace_id,
                    )
                )
            session = await self.create_from_first_message(
                content,
                user_id,
                workspace_id,
                agent_id,
                workflow_id,
                team_definition_id,
            )
            await self.repo.update_status(session, "running")
            await self.apply_model_options(session, user_id, workspace_id, model_options or {})
            return session

        # 已有会话：不允许切换已绑定的 Agent / Workflow，并复检其仍可运行。
        session = await self.get_required(session_id)
        if agent_id is not None and agent_id != session.agent_id:
            raise AgentException.message("已有会话不能切换Agent", status_code=409)
        if workflow_id is not None and workflow_id != session.workflow_id:
            raise AgentException.message("已有会话不能切换Workflow", status_code=409)
        if team_definition_id is not None and team_definition_id != session.team_definition_id:
            raise AgentException.message("已有会话不能切换Team", status_code=409)
        if session.agent_id is not None:
            await self.db.run_sync(
                lambda sync_db: AgentDefinitionService(sync_db).require_runnable(
                    session.agent_id,
                    workspace_id,
                )
            )
        if session.workflow_id is not None:
            await self.db.run_sync(
                lambda sync_db: WorkflowService(sync_db).require_runnable(
                    session.workflow_id,
                    workspace_id,
                )
            )
        # mark_running 加行锁并校验会话状态，模型选项在持锁后写入。
        session = await self.mark_running(session_id)
        # 用户发言后重新允许由队友消息触发的自动回合。
        session.auto_turns_since_user = 0
        await self.apply_model_options(session, user_id, workspace_id, model_options or {})
        return session

    @staticmethod
    def resolve_effective_workflow_id(
        requested_workflow_id: int | None,
        session: SessionRecord | None,
    ) -> int | None:
        """本次消息实际生效的 Workflow：请求体的 workflow_id 或会话已锁定的 workflow_id。

        会话锁定 Workflow 后前端不再带 workflow_id，只看请求体会让第二轮静默退回普通 Agent
        路径且不报错；发消息入口必须以本方法的结果作为分发判据。
        """
        if requested_workflow_id is not None:
            return requested_workflow_id
        if session is None:
            return None
        return session.workflow_id

    async def start_turn(
        self,
        session: SessionRecord,
        user_id: int,
        workspace_id: int,
        content: str,
    ) -> tuple[SessionTurnRecord, SessionMessage]:
        """原样保存用户输入并创建 Turn，两阶段写入解决消息与 Turn 的双向引用。"""
        if session.user_id != user_id or session.workspace_id != workspace_id:
            raise AgentException.message("会话不属于当前用户或工作区")

        message = await self.add_message(session.id, "user", content)
        turn = await self.repo.create_turn(
            session_id=session.id,
            user_id=user_id,
            workspace_id=workspace_id,
            started_message_id=message.id,
        )
        await self.repo.bind_message_to_turn(message, turn.id)
        return turn, message

    async def get_turn(self, turn_id: UUID) -> SessionTurnRecord | None:
        """查询交互轮次，不存在时返回 None；需要报错时用 get_turn_required。"""
        return await self.repo.get_turn(turn_id)

    async def get_turn_required(self, turn_id: UUID) -> SessionTurnRecord:
        """查询交互轮次，不存在时抛出业务错误。"""
        turn = await self.repo.get_turn(turn_id)
        if turn is None:
            raise AgentException.message("交互轮次不存在")
        return turn

    async def mark_turn_status(
        self,
        turn: SessionTurnRecord,
        status: str,
        completed_message_id: int | None = None,
    ) -> SessionTurnRecord:
        """更新 Turn 状态，成功完成时必须提供最终助手消息。"""
        if status == "completed" and completed_message_id is None:
            raise AgentException.message("完成交互轮次时缺少最终助手消息")
        return await self.repo.update_turn_status(turn, status, completed_message_id)

    async def add_message(
        self,
        session_id: int,
        role: str,
        content: Any,
        turn_id: UUID | None = None,
        provider: str | None = None,
        model: str | None = None,
    ) -> SessionMessage:
        """保存会话消息并估算 token 数。

        provider/model 是成本归因元数据，仅 LLM 产出的 assistant 消息由调用方
        显式传入（实际生效的模型 ID，非场景档位名）；user/tool 消息保持默认 None。
        """
        token_estimate = len(str(content)) // 4
        return await self.repo.add_message(
            session_id,
            role,
            content,
            token_estimate,
            turn_id=turn_id,
            provider=provider,
            model=model,
        )

    async def list_messages(self, session_id: int) -> list[SessionMessage]:
        """查询指定会话的消息历史。"""
        await self.get_required(session_id)
        return await self.repo.list_messages(session_id)

    async def load_context(self, session_id: int) -> list[dict[str, Any]]:
        """按“有效快照 + 水位后消息”加载可恢复的会话上下文。"""
        await self.get_required(session_id)
        snapshot = await self.repo.latest_snapshot(session_id)
        context: list[dict[str, Any]] = []
        snapshot_through_id: int | None = None
        if snapshot is not None:
            context.extend(deepcopy(snapshot.messages))
            snapshot_through_id = snapshot.through_message_id

        # 快照已覆盖到 snapshot_through_id，之后的消息逐条追加。
        messages = await self.repo.list_messages_range(
            session_id,
            after_message_id=snapshot_through_id,
        )
        context.extend(self._messages_to_context(messages))
        return context

    async def load_context_for_turn(
        self,
        turn: SessionTurnRecord,
        additional_context: str | None = None,
        rendered_memories: str | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int | None]:
        """分别加载可压缩历史和必须原样保留的当前 Turn 上下文。

        返回 (history, current, through_message_id)：through_message_id 是 history 覆盖到的
        最后一条消息 ID，供压缩时作为新快照的水位；既无快照也无历史消息时为 None。
        """
        # 1. 历史 = 最新有效快照 + 快照水位之后、本轮起始消息之前的消息。
        snapshot: SessionSnapshot | None = await self.repo.latest_snapshot(turn.session_id)
        history: list[dict[str, Any]] = []
        snapshot_through_id: int | None = None
        if snapshot is not None:
            history = deepcopy(snapshot.messages)
            snapshot_through_id = snapshot.through_message_id

        history_messages = await self.repo.list_messages_range(
            turn.session_id,
            after_message_id=snapshot_through_id,
            before_message_id=turn.started_message_id,
        )
        history.extend(self._messages_to_context(history_messages))

        # 2. 当前轮次的全部消息，记忆和附加上下文只拼到本轮起始的用户消息上。
        current_messages = await self.repo.list_messages_range(
            turn.session_id,
            turn_id=turn.id,
        )
        current = self._messages_to_context(
            current_messages,
            additional_context_message_id=turn.started_message_id,
            additional_context=additional_context,
            rendered_memories_message_id=turn.started_message_id,
            rendered_memories=rendered_memories,
        )
        # 3. 历史水位：有快照后的消息取最后一条，否则沿用快照自身的水位。
        if history_messages:
            through_message_id = history_messages[-1].id
        else:
            through_message_id = snapshot_through_id
        return history, current, through_message_id

    async def save_compact_snapshot(
        self,
        session_id: int,
        messages: list[dict[str, Any]],
        summary: str,
        through_message_id: int,
    ) -> SessionSnapshot:
        """写入一份压缩快照：此后加载上下文时以它替换 through_message_id 及之前的消息。

        messages 是压缩后的中立消息，summary 是摘要正文；只 flush 不提交，随调用方事务生效。
        """
        return await self.repo.add_snapshot(
            session_id,
            messages,
            summary,
            through_message_id=through_message_id,
        )

    def _messages_to_context(
        self,
        messages: list[SessionMessage],
        *,
        additional_context_message_id: int | None = None,
        additional_context: str | None = None,
        rendered_memories_message_id: int | None = None,
        rendered_memories: str | None = None,
    ) -> list[dict[str, Any]]:
        """把持久化消息转换为中立上下文，可对指定消息创建临时请求副本。

        三类角色均原样透出库中的中立形状（user 纯文本、assistant 中立块数组、
        tool 为 ToolResult dict），不做任何 provider wire 编码——
        编码（含 Anthropic 的连续工具结果合并）由各 LLM Client 的出站翻译私有完成。
        deepcopy 隔离 ORM 可变字段：下游压缩会原地改写上下文，不得写回落库对象。
        """
        context: list[dict[str, Any]] = []
        for message in messages:
            if message.role not in {"user", "assistant", "tool"}:
                continue
            content = deepcopy(message.content)
            if (
                message.id == rendered_memories_message_id
                and rendered_memories
                and isinstance(content, str)
            ):
                content = f"{rendered_memories}\n\n{content}"
            if (
                message.id == additional_context_message_id
                and additional_context
                and isinstance(content, str)
            ):
                content = f"{content}\n\n{additional_context}"
            context.append({"role": message.role, "content": content})
        return context

    def _summarize_title(self, content: str) -> str:
        """从首条消息生成一个简短会话标题。"""
        normalized = " ".join(content.strip().split())
        if not normalized:
            return "新会话"
        if len(normalized) <= 24:
            return normalized
        return f"{normalized[:24].rstrip()}..."

    # ---- 执行租约(run 即 turn):事务由调用方提交,本层只做校验与写入 ----

    async def claim_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> int:
        """认领执行租约,返回认领时的 last_event_offset;已有执行中的任务时拒绝。"""
        offset = await self.repo.claim_turn_lease(turn_id, owner, lease_seconds)
        if offset is None:
            raise AgentException.message(
                "该轮次已有执行中的任务",
                {"turn_id": str(turn_id)},
                status_code=409,
            )
        return offset

    async def renew_turn_lease(self, turn_id: UUID, owner: str, lease_seconds: float) -> bool:
        """心跳续约;返回 False 表示租约已不属于 owner。"""
        return await self.repo.renew_turn_lease(turn_id, owner, lease_seconds)

    async def reserve_turn_offsets(self, turn_id: UUID, owner: str, count: int) -> int:
        """在租约内预留连续 offset,返回首个;租约丢失时抛 LeaseLostError。"""
        first = await self.repo.reserve_turn_offsets(turn_id, owner, count)
        if first is None:
            raise LeaseLostError("执行租约已失效", {"turn_id": str(turn_id)})
        return first

    async def verify_turn_lease(self, turn_id: UUID, owner: str) -> None:
        """只读校验租约归属,供高频的取消可见性检查使用。"""
        if await self.repo.get_turn_lease_owner(turn_id) != owner:
            raise LeaseLostError("执行租约已失效", {"turn_id": str(turn_id)})

    async def lock_owned_turn(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
    ) -> tuple[SessionRecord, SessionTurnRecord]:
        """按「会话 → 轮次」顺序加锁并确认租约仍属于 owner,供执行方提交终态前隔离。

        与取消接口、回收任务的加锁顺序一致,避免互相等待成死锁。
        """
        session = await self.lock_required(session_id)
        turn = await self.repo.get_turn_for_update(turn_id)
        if turn is None or turn.lease_owner != owner:
            raise LeaseLostError("执行租约已失效", {"turn_id": str(turn_id)})
        return session, turn

    async def finish_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
        owner: str,
        *,
        partial: list[MessageDraft] | None = None,
        interrupted_session_status: str = "failed",
    ) -> TurnTermination:
        """持有者收尾:为 run_end 分配 offset;仍是 running 时按中断收尾。

        仍是 running 说明执行被取消或失联:同一事务里先补写 partial(执行事务回滚掉的
        半截回答),再改 turn=interrupted、会话=interrupted_session_status(用户取消为 idle,
        其余为 failed),保证半截回答排在下一条用户消息之前。
        租约在 run_end 写入 Stream 之后才由 release_turn_lease 清除,
        保证下一次执行的事件一定排在本次 run_end 之后。
        """
        session, turn = await self.lock_owned_turn(session_id, turn_id, owner)
        if turn.status == "running":
            await self._save_partial(turn, partial or [])
            await self.repo.update_turn_status(turn, "interrupted")
            if session.status == "running":
                await self.repo.update_status(session, interrupted_session_status)
        offset = await self.reserve_turn_offsets(turn_id, owner, 1)
        return TurnTermination(turn.id, session.id, turn.status, session.status, offset)

    async def _save_partial(self, turn: SessionTurnRecord, drafts: list[MessageDraft]) -> None:
        """按顺序落库取消时补写的消息;provider/model 未知,成本归因留空。"""
        for draft in drafts:
            await self.add_message(turn.session_id, draft.role, draft.content, turn_id=turn.id)

    async def release_turn_lease(self, turn_id: UUID, owner: str) -> None:
        """清除 owner 自己的租约;已被他人清除时为空操作。"""
        await self.repo.clear_turn_lease(turn_id, owner=owner)

    async def cancel_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
        *,
        partial_loader: PartialLoader | None = None,
    ) -> TurnTermination:
        """用户取消执行中的轮次:清除租约并为 run_end 分配 offset。

        running → 补写 partial_loader 给出的半截回答、turn=interrupted、会话=idle,同一事务;
        已 completed 但仍在唤醒队友等情况只停止执行,不改业务状态;
        awaiting_interaction 须走交互取消接口。partial_loader 在锁内调用,
        持有者此后提交终态时会在 lock_owned_turn 处被隔离,不会重复写入。
        """
        session = await self.lock_required(session_id)
        found = await self.repo.get_turn_lease_state(turn_id, for_update=True)
        if found is None:
            raise AgentException.message("交互轮次不存在", status_code=404)
        turn, executing = found
        # 轮次不属于该会话时同样按不存在处理，不暴露其他会话的轮次。
        if turn.session_id != session_id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        if not executing:
            raise AgentException.message("该轮次没有执行中的任务", status_code=409)
        if turn.status == "awaiting_interaction":
            raise AgentException.message(
                "轮次正在等待人工交互,请使用交互取消接口",
                {"turn_id": str(turn_id)},
                status_code=409,
            )
        if turn.status == "running" and partial_loader is not None:
            await self._save_partial(turn, await partial_loader())
        offset = await self.repo.clear_turn_lease(turn_id, reserve_offset=True)
        if offset is None:
            raise AgentException.message("交互轮次不存在", status_code=404)
        if turn.status == "running":
            await self.repo.update_turn_status(turn, "interrupted")
            await self.repo.update_status(session, "idle")
        return TurnTermination(turn.id, session.id, turn.status, session.status, offset)

    async def release_turn_for_detached_end(
        self,
        session: SessionRecord,
        turn: SessionTurnRecord,
    ) -> TurnTermination:
        """执行之外改了轮次终态(如交互取消)时,清除残留租约并为补写的 run_end 分配 offset。

        调用方须已按「会话 → 轮次」顺序持锁并写好终态。offset 由与租约预留同一行的原子
        UPDATE 分配,不与任何写入者重复;残留的持有者(挂起后正在收尾或刚认领的恢复执行)
        随后在 offset 校验或 lock_owned_turn 处被隔离,不再写入。
        """
        offset = await self.repo.clear_turn_lease(turn.id, reserve_offset=True)
        if offset is None:
            raise AgentException.message("交互轮次不存在", status_code=404)
        return TurnTermination(turn.id, session.id, turn.status, session.status, offset)

    async def list_reapable_turn_ids(self, *, include_unleased_running: bool) -> list[UUID]:
        """列出待回收的孤儿轮次 ID;只做初筛,reap_turn 加锁后会再复核。"""
        return await self.repo.list_reapable_turn_ids(
            include_unleased_running=include_unleased_running,
        )

    async def reap_turn(
        self,
        turn_id: UUID,
        *,
        include_unleased_running: bool,
    ) -> TurnTermination | None:
        """回收一个孤儿轮次;加锁后复核条件,已被续约或认领时返回 None。

        running 改 interrupted,会话仍为 running 时改 failed(与 _mark_abnormal_end 一致,
        failed 可再次执行);不重跑。
        """
        turn = await self.repo.get_turn(turn_id)
        if turn is None:
            return None
        session = await self.lock_required(turn.session_id)
        found = await self.repo.get_turn_lease_state(turn_id, for_update=True)
        if found is None:
            return None
        turn, executing = found
        expired = turn.lease_owner is not None and not executing
        unleased = (
            include_unleased_running and turn.lease_owner is None and turn.status == "running"
        )
        if not (expired or unleased):
            return None
        offset = await self.repo.clear_turn_lease(turn_id, reserve_offset=True)
        if offset is None:
            return None
        if turn.status == "running":
            await self.repo.update_turn_status(turn, "interrupted")
            if session.status == "running":
                await self.repo.update_status(session, "failed")
        return TurnTermination(turn.id, session.id, turn.status, session.status, offset)

    async def get_turn_execution(self, turn_id: UUID) -> TurnExecutionState | None:
        """读取轮次的业务状态与执行状态;轮次不存在时返回 None。"""
        found = await self.repo.get_turn_lease_state(turn_id)
        if found is None:
            return None
        turn, executing = found
        return self._execution_state(turn, executing)

    async def get_session_turn_execution(
        self,
        session_id: int,
        turn_id: UUID,
    ) -> TurnExecutionState:
        """读取属于指定会话的轮次执行状态,不属于时按不存在处理。"""
        state = await self.get_turn_execution(turn_id)
        if state is None or state.session_id != session_id:
            raise AgentException.message("交互轮次不存在", status_code=404)
        return state

    async def get_active_turn(self, session_id: int) -> TurnExecutionState | None:
        """会话最新一轮的状态与是否有执行中的任务;尚无轮次时返回 None。"""
        found = await self.repo.get_latest_turn_lease_state(session_id)
        if found is None:
            return None
        turn, executing = found
        return self._execution_state(turn, executing)

    @staticmethod
    def _execution_state(turn: SessionTurnRecord, executing: bool) -> TurnExecutionState:
        return TurnExecutionState(
            turn_id=turn.id,
            session_id=turn.session_id,
            status=turn.status,
            executing=executing,
            last_event_offset=turn.last_event_offset,
        )
