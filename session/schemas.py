from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from artifact.constants import MAX_MESSAGE_ARTIFACTS
from core.context_usage import ContextCapacitySource, ContextCategory, ContextPhase
from harness.domain.collaboration import Collaboration
from harness.domain.execution import ExecutionKind, ExecutionTarget
from session.models import CLIENT_INPUT_ID_MAX_LENGTH


class _StrictRequest(BaseModel):
    """会话写接口的严格请求基类，避免客户端字段被静默丢弃。"""

    model_config = ConfigDict(extra="forbid")


class ApplicationSelection(_StrictRequest):
    ontology_id: UUID
    object_type_id: UUID
    instance_id: str = Field(min_length=1, max_length=512)


class ApplicationPreviewElement(_StrictRequest):
    """开发预览中点选的页面元素，仅供定位源码。"""

    model_config = ConfigDict(str_strip_whitespace=True, strict=True)

    tag: str = Field(min_length=1, max_length=64)
    label: str = Field(min_length=1, max_length=120)
    selector: str = Field(min_length=1, max_length=1024)


class ApplicationPageContext(_StrictRequest):
    """绑定到单条发言的页面状态，限于定位对象和交互，业务数据另行鉴权读取。"""

    application_version_id: UUID
    build_id: UUID
    page_instance_id: UUID
    state_version: int = Field(ge=0, le=2**53 - 1, strict=True)
    route: str = Field(min_length=1, max_length=2048)
    selected: list[ApplicationSelection] = Field(default_factory=list, max_length=100)
    filters: dict[str, JsonValue] = Field(default_factory=dict)
    # 未选元素时保持原快照形状，重试历史发言仍能通过幂等校验。
    preview_element: ApplicationPreviewElement | None = Field(
        default=None, exclude_if=lambda value: value is None,
    )

    @model_validator(mode="after")
    def validate_size(self) -> ApplicationPageContext:
        encoded = self.model_dump_json().encode()
        if len(encoded) > 32 * 1024 or b"\\u0000" in encoded:
            raise ValueError("页面快照不能超过 32 KiB 或包含空字符")
        return self


class ExecutionTargetRequest(_StrictRequest):
    """以类型和资源主键选择执行对象，名称只用于界面展示。"""

    type: ExecutionKind
    id: UUID


class SessionSendMessageRequest(_StrictRequest):
    execution_target: ExecutionTargetRequest | None = Field(
        default=None, description="本次 @ 选择，仅对当前发言生效，不改变会话默认执行对象",
    )
    default_execution_target: ExecutionTargetRequest | None = Field(
        default=None, description="创建会话时显式选择的默认对象，null 表示系统默认 Agent",
    )
    session_id: UUID | None = Field(default=None, description="会话ID，不传则自动创建新会话")
    agent_id: UUID | None = Field(
        default=None,
        description="新会话使用的Agent ID，空表示使用默认Agent",
    )
    workflow_id: UUID | None = Field(
        default=None,
        description="使用的Workflow ID，与agent_id互斥",
    )
    team_definition_id: UUID | None = Field(
        default=None,
        description="新会话默认 Team ID，与 agent_id、workflow_id 互斥",
    )
    content: str = Field(description="用户消息")
    application_context: ApplicationPageContext | None = Field(
        default=None, description="发言时绑定的应用页面快照"
    )
    artifact_ids: list[UUID] = Field(
        default_factory=list,
        max_length=MAX_MESSAGE_ARTIFACTS,
        description="随本条消息发送的已上传附件ID",
    )
    client_input_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=CLIENT_INPUT_ID_MAX_LENGTH,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]*$",
        description="客户端生成的发言ID（建议UUID），回显在 input_queued、input_claimed、排队发言与消息上；"
        "同时是幂等键：同一用户重复提交同一ID不重复入队，返回跟随原发言的流，内容不同则409",
    )
    model_provider_id: UUID | None = Field(
        default=None,
        description="指定模型供应商；新会话可显式传 null 使用默认",
    )
    thinking_effort: Literal["fast", "low", "medium", "high", "xhigh", "max"] = "fast"

    @model_validator(mode="after")
    def validate_send_options(self) -> SessionSendMessageRequest:
        if self.application_context and self.session_id is None:
            raise ValueError("应用页面快照需要已绑定应用的会话")
        has_default = "default_execution_target" in self.model_fields_set
        if has_default and self.session_id is not None:
            raise ValueError("请通过会话设置修改已有会话的默认执行对象")
        legacy = (self.agent_id, self.team_definition_id, self.workflow_id)
        if (has_default or self.execution_target is not None) and any(legacy):
            raise ValueError("执行对象不能与会话绑定 ID 同时提交")
        return self

    @model_validator(mode="before")
    @classmethod
    def reject_unsupported_orchestration_plan(cls, data: object) -> object:
        """明确拒绝尚未提供资源实现的旧编排方案字段。"""
        if isinstance(data, dict) and "orchestration_plan_id" in data:
            raise ValueError(
                "当前不支持 orchestration_plan_id，请使用已存在的 workflow_id"
            )
        return data


class SessionRenameRequest(_StrictRequest):
    default_execution_target: ExecutionTargetRequest | None = Field(
        default=None, description="默认执行对象，显式传 null 切回系统默认 Agent",
    )
    title: str | None = Field(default=None, min_length=1, max_length=200, description="会话新标题")
    model_provider_id: UUID | None = None
    thinking_effort: Literal["fast", "low", "medium", "high", "xhigh", "max"] | None = None

    @model_validator(mode="after")
    def validate_patch(self) -> SessionRenameRequest:
        """至少改一项。模型供应商和执行对象显式传 null 表示恢复默认。"""
        if not self.model_fields_set:
            raise ValueError("请提供有效的会话设置")
        for name in ("title", "thinking_effort"):
            if name in self.model_fields_set and getattr(self, name) is None:
                raise ValueError("请提供有效的会话设置")
        return self


class SessionBatchDeleteRequest(_StrictRequest):
    ids: list[UUID] = Field(min_length=1, description="待删除的会话 ID，单个会话也用数组提交")


class SessionDeleteResult(BaseModel):
    deleted: int = Field(description="实际删除的会话数量")


class SessionResponse(BaseModel):
    id: UUID = Field(description="会话ID")
    title: str = Field(description="会话标题")
    status: str = Field(description="会话状态")
    model_name: str | None = Field(default=None, description="模型名称")
    model_provider_id: UUID | None = None
    thinking_effort: Literal["fast", "low", "medium", "high", "xhigh", "max"] = "fast"
    system_prompt: str | None = Field(default=None, description="系统提示词")
    user_id: UUID | None = Field(default=None, description="创建用户ID")
    workspace_id: UUID | None = Field(default=None, description="所属工作区ID")
    agent_id: UUID | None = Field(default=None, description="会话默认自建 Agent ID")
    workflow_id: UUID | None = Field(
        default=None,
        description="会话默认 Workflow ID",
    )
    team_definition_id: UUID | None = Field(
        default=None,
        description="会话默认 Team ID",
    )
    visibility: str = Field(description="可见性")
    shared_with: list[UUID] = Field(default_factory=list, description="共享用户ID列表")
    shared_with_departments: list[UUID] = Field(
        default_factory=list,
        description="共享部门ID列表",
    )
    shared_with_groups: list[UUID] = Field(
        default_factory=list,
        description="共享群组ID列表",
    )
    # ORM 属性名为 extra(DB 列名 metadata);注意 SQLAlchemy 模型自带 metadata 属性
    # (指 MetaData 对象),因此只能从 extra 读取,对外仍序列化为 metadata。
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="扩展信息",
        validation_alias="extra",
    )
    created_at: datetime = Field(description="创建时间")
    updated_at: datetime = Field(description="更新时间")
    last_active_at: datetime = Field(description="最后活跃时间")

    model_config = {"from_attributes": True, "populate_by_name": True}

    @classmethod
    def of(cls, session: Any, status: str) -> SessionResponse:
        """会话表上的字段加派生的运行态：表只存生命周期，status 由最近一轮派生（SessionService.status_of）。"""
        values = {}
        for name, field in cls.model_fields.items():
            if name == "status":
                continue
            alias = field.validation_alias
            values[name] = getattr(session, alias if isinstance(alias, str) else name)
        return cls.model_validate({**values, "status": status})


class SessionShareTargetsRequest(_StrictRequest):
    users: list[UUID] = Field(default_factory=list, description="共享用户ID列表")
    departments: list[UUID] = Field(default_factory=list, description="共享部门ID列表")
    groups: list[UUID] = Field(default_factory=list, description="共享群组ID列表")


class SessionShareRequest(_StrictRequest):
    """覆盖会话当前的完整共享范围。"""

    visibility: Literal["private", "workspace", "public"] = Field(description="可见性")
    share_with: SessionShareTargetsRequest = Field(default_factory=SessionShareTargetsRequest)


class SessionShareResponse(BaseModel):
    session_id: UUID = Field(description="会话ID")
    visibility: str = Field(description="可见性")
    users: list[UUID] = Field(default_factory=list, description="共享用户ID列表")
    departments: list[UUID] = Field(default_factory=list, description="共享部门ID列表")
    groups: list[UUID] = Field(default_factory=list, description="共享群组ID列表")


class SessionMessageResponse(BaseModel):
    id: UUID = Field(description="消息ID")
    session_id: UUID = Field(description="所属会话ID")
    turn_id: UUID | None = Field(default=None, description="所属交互轮次ID")
    role: Literal["user", "assistant", "tool"] | str = Field(description="消息角色")
    content: Any = Field(description="消息内容")
    token_estimate: int = Field(description="预估token数")
    created_at: datetime = Field(description="创建时间")
    stream_offset: int | None = Field(
        default=None,
        description="消息写入时事件流已折叠到的位置",
    )
    in_flight: bool = Field(
        default=False, description="是否属于当前仍在执行的运行；执行中的运行以订阅快照为准"
    )
    input_ids: list[UUID] = Field(
        default_factory=list,
        description="这条 user 消息认领入史的用户发言ID（排队发言接口与 input_queued 的 input_id），按到达先后；"
        "一条消息可合并多条发言，其余消息为空",
    )
    client_input_ids: list[str | None] = Field(
        default_factory=list,
        description="与 input_ids 平行的客户端发言ID，客户端没有提供的为 null",
    )

    model_config = {"from_attributes": True}


class UnknownToolCallResponse(BaseModel):
    """账本里结果未知的一次工具调用（P2 提示卡）：系统无法判断副作用是否发生，是否重做由用户决定。"""

    tool_use_id: str | None = Field(default=None, description="模型侧工具调用ID，与消息里 tool_use 块的 id 一致")
    tool_name: str = Field(description="工具名称")
    source: str | None = Field(default=None, description="工具来源，MCP工具为mcp:{server_key}，内置工具为空")
    status: str = Field(description="调用状态，恒为 unknown（结果未知）")
    input_summary: str = Field(
        description="参数摘要：入参的紧凑JSON（不转义中文、保持键序），超过200个字符截断并以「…」结尾"
    )
    started_at: datetime = Field(description="结果未知的那次执行开始的时间")
    sub_run_id: str | None = Field(
        default=None,
        description="子代理或Workflow成员发起的调用为它在事件里的 sub_run_id（run-{子运行ID}），lead 自己的调用为空",
    )
    activation_id: UUID | None = Field(
        default=None, description="Team 成员的激活 ID，其他调用为空",
    )


class TurnSummaryResponse(BaseModel):
    """会话里的一个回合（含历史回合），状态原样暴露（P4）。"""

    turn_id: UUID = Field(description="交互轮次ID")
    status: str = Field(
        description="轮次状态：queued / running / awaiting_interaction / completed / failed / interrupted / needs_attention"
    )
    started_message_id: UUID = Field(description="回合起始用户消息ID")
    collaboration: Collaboration | None = Field(default=None, description="本轮协作与验收记录")
    execution_target: ExecutionTarget | None = Field(
        default=None, description="本回合实际执行对象，null 表示系统默认 Agent",
    )
    created_at: datetime = Field(description="创建时间")
    duration_ms: int | None = Field(
        default=None,
        description="回合耗时毫秒，按 started_at 到 completed_at 的墙上时钟计算；未完成回合为空",
    )
    unknown_tool_calls: list[UnknownToolCallResponse] = Field(
        default_factory=list, description="结果未知的工具调用，含子代理、Workflow 和 Team 成员，按开始先后排列"
    )


class PendingInputResponse(BaseModel):
    """排队中、还没被认领的用户发言；认领之后不再列出，改由消息列表 user 消息的 input_ids 对应。"""

    input_id: UUID = Field(description="发言ID，与 input_queued 的 input_id 一致")
    client_input_id: str | None = Field(
        default=None, description="客户端发言ID，客户端没有提供时为空"
    )
    session_id: UUID = Field(description="所属会话ID")
    turn_id: UUID | None = Field(
        default=None, description="负责认领它的回合（会话的活跃回合），会话已归档时为空"
    )
    content: str = Field(description="发言原文")
    artifact_ids: list[UUID] = Field(default_factory=list, description="随发言提交的附件ID")
    created_at: datetime = Field(description="发言提交时间")


class SendMessageAccepted(BaseModel):
    session_id: UUID = Field(description="会话ID")
    stream: bool = Field(description="是否返回流")


class ContextCategoryUsage(BaseModel):
    key: ContextCategory
    tokens: int = Field(ge=0)
    is_estimated: bool


class ContextWindowResponse(BaseModel):
    """与聊天 SSE 的 context_window 使用相同字段。"""

    model_id: str
    capacity_tokens: int | None = Field(ge=1)
    capacity_source: ContextCapacitySource | None
    compact_threshold_tokens: int = Field(ge=1, description="自动压缩的触发阈值")
    input_tokens: int | None = Field(ge=0)
    output_tokens_so_far: int | None = Field(ge=0)
    total_tokens: int | None = Field(ge=0)
    is_estimated: bool
    phase: ContextPhase
    categories: list[ContextCategoryUsage]
    updated_at: datetime


class SessionCompactResponse(BaseModel):
    compacted: bool = Field(description="是否写入了新的压缩快照")
    history_tokens_before: int = Field(ge=0, description="压缩前历史上下文的估算 token 数")
    history_tokens_after: int = Field(ge=0, description="处理后历史上下文的估算 token 数")
    context_window: ContextWindowResponse | None = Field(
        default=None,
        description="压缩生效后按主 Agent 输入估算的上下文窗口，暂不可用时为空",
    )


class ActiveTurnResponse(BaseModel):
    """会话最新一轮的状态;executing 为 true 时可调用订阅接口续播。"""

    turn_id: UUID = Field(description="最新交互轮次ID")
    status: str = Field(description="轮次业务状态")
    executing: bool = Field(description="是否有执行中的任务")
    last_event_offset: int = Field(description="已分配的最大事件序号")
    context_window: ContextWindowResponse | None = Field(
        default=None, description="最近一次成功调用的上下文用量或手动压缩后的预览",
    )
    context_compacted: bool = Field(
        default=False, description="手动压缩已取代本轮用量，预览为空时也不再使用压缩前的快照",
    )


class TurnCancelResponse(BaseModel):
    turn_id: UUID = Field(description="交互轮次ID")
    status: str = Field(description="取消后的轮次状态")
    session_status: str = Field(description="取消后的会话状态")
    successor_turn_id: UUID | None = Field(
        default=None,
        description="收尾的同一事务建出的后继回合ID（有排队发言时，会话状态随之为 running），没有时为空",
    )
