"""会话沙箱：sandboxes（会话到沙箱的绑定）、sandbox_commands（命令账本）、sandbox_releases（销毁 outbox）。

只建新表，不动已有数据（docs/sandbox-design.md 7.1 节）。downgrade 删三张表；表里登记的远端沙箱不会随之销毁，
降级前应先在管理侧释放全部会话沙箱。

Revision ID: 0045_session_sandboxes
Revises: 0044_drop_session_mode_slug
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0045_session_sandboxes"
down_revision = "0044_drop_session_mode_slug"
branch_labels = None
depends_on = None

# 建新表不重写已有数据；外键要对父表取 SHARE ROW EXCLUSIVE，等锁有上界，撞上长事务时失败重试。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"

_SANDBOX_LIVE_STATES = ("creating", "active", "archiving", "archived")
_SANDBOX_STATES = (*_SANDBOX_LIVE_STATES, "lost", "failed", "released")
_COMMAND_RUNNING_STATES = ("launching", "running")
_COMMAND_STATES = (*_COMMAND_RUNNING_STATES, "exited", "killed", "timed_out", "lost")
_NOTICE_STATES = ("none", "pending", "consumed")
_RELEASE_KINDS = ("destroy_sandbox", "delete_snapshot")


def _in(column: str, values: tuple[str, ...]) -> str:
    quoted = ", ".join(f"'{value}'" for value in values)
    return f"{column} IN ({quoted})"


def _audit_columns() -> list[sa.Column]:
    # 注释与 database/base.py 中 Base 的审计字段保持一致，避免 autogenerate 报出注释差异。
    return [
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
    ]


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.create_table(
        "sandboxes",
        sa.Column("id", sa.BigInteger(), primary_key=True, comment="沙箱记录ID"),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="RESTRICT"),
            nullable=False,
            comment="所属会话ID",
        ),
        sa.Column(
            "workspace_id",
            sa.Integer(),
            sa.ForeignKey("workspaces.id", ondelete="RESTRICT"),
            nullable=False,
            comment="所属工作区ID,配额按工作区统计",
        ),
        sa.Column(
            "user_id",
            sa.Integer(),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
            comment="触发创建的用户ID",
        ),
        sa.Column("driver", sa.String(32), nullable=False, comment="沙箱驱动: cube / host"),
        sa.Column(
            "state",
            sa.String(16),
            nullable=False,
            comment="状态: creating / active / archiving / archived / lost / failed / released",
        ),
        sa.Column("external_id", sa.String(128), nullable=True, comment="驱动侧沙箱ID"),
        sa.Column(
            "access_token",
            sa.Text(),
            nullable=True,
            comment="数据面访问令牌: 限制公网访问时由沙箱平台在创建时签发,只在创建响应里出现",
        ),
        sa.Column("snapshot_ref", sa.String(128), nullable=True, comment="归档快照ID"),
        sa.Column("template_ref", sa.String(128), nullable=False, comment="所用模板"),
        sa.Column(
            "spec_hash",
            sa.String(64),
            nullable=False,
            comment="规格指纹: 模板与出口策略的sha256",
        ),
        sa.Column(
            "creation_token",
            postgresql.UUID(as_uuid=True),
            nullable=True,
            comment="当前创建者的令牌",
        ),
        sa.Column(
            "creation_deadline",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="创建期限,过期后可被接管",
        ),
        sa.Column(
            "last_used_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="最近使用时间",
        ),
        sa.Column("error", sa.Text(), nullable=True, comment="失败原因,不含敏感信息"),
        *_audit_columns(),
        sa.CheckConstraint(_in("state", _SANDBOX_STATES), name="ck_sandboxes_state"),
        sa.CheckConstraint(
            "(creation_token IS NULL) = (creation_deadline IS NULL)",
            name="ck_sandboxes_creation_claim",
        ),
        comment="会话沙箱",
    )
    op.create_index("ix_sandboxes_session_id", "sandboxes", ["session_id"])
    op.create_index("ix_sandboxes_workspace_id", "sandboxes", ["workspace_id"])
    op.create_index("ix_sandboxes_external_id", "sandboxes", ["external_id"])
    op.create_index("ix_sandboxes_is_deleted", "sandboxes", ["is_deleted"])
    op.create_index("ix_sandboxes_state_last_used", "sandboxes", ["state", "last_used_at"])
    op.create_index(
        "uq_sandboxes_live_session",
        "sandboxes",
        ["session_id"],
        unique=True,
        postgresql_where=sa.text(_in("state", _SANDBOX_LIVE_STATES)),
    )

    op.create_table(
        "sandbox_commands",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, comment="命令ID"),
        sa.Column(
            "sandbox_id",
            sa.BigInteger(),
            sa.ForeignKey("sandboxes.id", ondelete="RESTRICT"),
            nullable=False,
            comment="所在沙箱记录ID",
        ),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="RESTRICT"),
            nullable=False,
            comment="所属会话ID",
        ),
        sa.Column(
            "user_id",
            sa.Integer(),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
            comment="发起用户ID",
        ),
        sa.Column(
            "run_id", postgresql.UUID(as_uuid=True), nullable=True, comment="发起调用的根运行ID"
        ),
        sa.Column(
            "caller_key",
            sa.String(160),
            nullable=True,
            comment="发起方: lead / subagent:{子运行ID} / teammate:{成员名}",
        ),
        sa.Column("tool_use_id", sa.String(128), nullable=True, comment="模型侧工具调用ID"),
        sa.Column("command", sa.Text(), nullable=False, comment="命令文本(审计)"),
        sa.Column("cwd", sa.Text(), nullable=False, comment="工作目录"),
        sa.Column("run_as", sa.String(32), nullable=False, comment="沙箱内运行身份"),
        sa.Column("timeout_seconds", sa.Integer(), nullable=False, comment="执行期限(秒)"),
        sa.Column(
            "state",
            sa.String(16),
            nullable=False,
            comment="状态: launching / running / exited / killed / timed_out / lost",
        ),
        sa.Column("exit_code", sa.Integer(), nullable=True, comment="退出码"),
        sa.Column(
            "stop_reason",
            sa.String(32),
            nullable=True,
            comment="停止原因: output_limit / timeout / requested / turn_cancelled / sandbox_lost",
        ),
        sa.Column(
            "background",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
            comment="是否已转后台",
        ),
        sa.Column(
            "recipient",
            sa.String(160),
            nullable=True,
            comment="完成通知的接收方: lead / teammate:{成员名},空表示不通知",
        ),
        sa.Column(
            "notice_state",
            sa.String(16),
            nullable=False,
            server_default="none",
            comment="通知状态: none 无需通知 / pending 待认领 / consumed 已入史",
        ),
        sa.Column(
            "notice_turn_id",
            postgresql.UUID(as_uuid=True),
            nullable=True,
            comment="认领通知的回合ID",
        ),
        sa.Column(
            "stdout_tail", sa.Text(), nullable=False, server_default="", comment="标准输出的有界尾部"
        ),
        sa.Column(
            "stderr_tail", sa.Text(), nullable=False, server_default="", comment="标准错误的有界尾部"
        ),
        sa.Column(
            "omitted_bytes",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
            comment="尾部之前省略的字节数",
        ),
        sa.Column(
            "stdout_offset",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
            comment="标准输出已读到的字节游标",
        ),
        sa.Column(
            "stderr_offset",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
            comment="标准错误已读到的字节游标",
        ),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="开始时间",
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True, comment="结束时间"),
        sa.Column(
            "watch_after",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="看护进程最早接手的时间: 前台命令为等待窗口加宽限,转后台后为当下",
        ),
        sa.Column("watch_owner", sa.String(64), nullable=True, comment="看护租约持有者"),
        sa.Column(
            "watch_until", sa.DateTime(timezone=True), nullable=True, comment="看护租约到期时间"
        ),
        *_audit_columns(),
        sa.CheckConstraint(_in("state", _COMMAND_STATES), name="ck_sandbox_commands_state"),
        sa.CheckConstraint(
            _in("notice_state", _NOTICE_STATES), name="ck_sandbox_commands_notice_state"
        ),
        sa.CheckConstraint(
            "(run_id IS NULL) = (caller_key IS NULL) AND (run_id IS NULL) = (tool_use_id IS NULL)",
            name="ck_sandbox_commands_ledger_key",
        ),
        comment="沙箱命令账本",
    )
    op.create_index("ix_sandbox_commands_sandbox_id", "sandbox_commands", ["sandbox_id"])
    op.create_index("ix_sandbox_commands_session_id", "sandbox_commands", ["session_id"])
    op.create_index("ix_sandbox_commands_is_deleted", "sandbox_commands", ["is_deleted"])
    op.create_index(
        "ix_sandbox_commands_running_session",
        "sandbox_commands",
        ["session_id"],
        postgresql_where=sa.text(_in("state", _COMMAND_RUNNING_STATES)),
    )
    op.create_index(
        "ix_sandbox_commands_watch",
        "sandbox_commands",
        ["watch_until"],
        postgresql_where=sa.text(_in("state", _COMMAND_RUNNING_STATES)),
    )
    op.create_index(
        "ix_sandbox_commands_pending_notice",
        "sandbox_commands",
        ["session_id", "recipient"],
        postgresql_where=sa.text("notice_state = 'pending'"),
    )

    op.create_table(
        "sandbox_releases",
        sa.Column("id", sa.BigInteger(), primary_key=True, comment="outbox记录ID"),
        sa.Column(
            "kind",
            sa.String(32),
            nullable=False,
            comment="动作: destroy_sandbox 销毁沙箱 / delete_snapshot 删除快照",
        ),
        sa.Column(
            "sandbox_id",
            sa.BigInteger(),
            sa.ForeignKey("sandboxes.id", ondelete="SET NULL"),
            nullable=True,
            comment="来源沙箱记录ID",
        ),
        sa.Column("driver", sa.String(32), nullable=False, comment="沙箱驱动"),
        sa.Column(
            "external_id", sa.String(128), nullable=False, comment="驱动侧沙箱ID或快照ID"
        ),
        sa.Column(
            "attempts",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment="已尝试次数",
        ),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="下次尝试时间",
        ),
        sa.Column("last_error", sa.Text(), nullable=True, comment="最近一次失败原因"),
        sa.Column(
            "done_at", sa.DateTime(timezone=True), nullable=True, comment="驱动确认完成的时间"
        ),
        *_audit_columns(),
        sa.CheckConstraint(_in("kind", _RELEASE_KINDS), name="ck_sandbox_releases_kind"),
        comment="沙箱销毁outbox",
    )
    op.create_index("ix_sandbox_releases_sandbox_id", "sandbox_releases", ["sandbox_id"])
    op.create_index("ix_sandbox_releases_is_deleted", "sandbox_releases", ["is_deleted"])
    op.create_index(
        "ix_sandbox_releases_due",
        "sandbox_releases",
        ["next_attempt_at"],
        postgresql_where=sa.text("done_at IS NULL"),
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_table("sandbox_releases")
    op.drop_table("sandbox_commands")
    op.drop_table("sandboxes")
