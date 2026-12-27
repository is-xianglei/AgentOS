import asyncio
import json
import logging
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from artifact import actions
from artifact.reader import MarkItDownArtifactReader, ParsedArtifact
from artifact.service import ArtifactService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.tool import (
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)

logger = logging.getLogger(__name__)


def _parse_artifact(data: bytes, filename: str, content_type: str) -> ParsedArtifact:
    """在线程池中创建 MarkItDown 并转换。

    解析过程在线程池执行，避免同步转换阻塞 Agent 事件循环。
    """
    return MarkItDownArtifactReader().parse(
        data,
        filename=filename,
        content_type=content_type,
    )


class ReadArtifactInput(BaseModel):
    file_id: UUID = Field(description="附件ID")
    offset: int = Field(default=0, ge=0, description="字符偏移量")
    limit: int = Field(default=4000, ge=1, le=20000, description="最多返回的字符数")
    sheet: str | None = Field(default=None, description="Excel 工作表名称")
    slide: int | None = Field(default=None, ge=1, description="PPT 页码，从 1 开始")

    @model_validator(mode="after")
    def validate_scope(self) -> ReadArtifactInput:
        if self.sheet is not None and self.slide is not None:
            raise ValueError("sheet 与 slide 不能同时传入")
        return self


class ReadArtifactTool(PydanticTool[ReadArtifactInput]):
    name = "read_artifact"
    description = (
        "按需读取已上传附件。普通文档用 offset 和 limit。"
        "Excel 或 PPT 先省略 sheet/slide 查看目录，再按名称或页码读取。"
    )
    input_model = ReadArtifactInput
    policy = tool_policy(
        "read_artifact",
        "leaf",
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ReadArtifactInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        if ctx.workspace_id is None or ctx.user_id is None:
            raise AgentException.message("当前执行缺少可信用户或工作区上下文")
        await AuthorizationService(db).require(ctx.workspace_id, ctx.user_id, Permission.ARTIFACT_READ)
        view = await ArtifactService(db).require_readable(
            args.file_id,
            ctx.workspace_id,
            ctx.user_id,
        )
        extension = view.filename.rsplit(".", 1)[-1].lower() if "." in view.filename else ""
        if args.sheet is not None and extension not in {"xls", "xlsx"}:
            raise AgentException.message("sheet 参数只适用于 Excel 附件")
        if args.slide is not None and extension != "pptx":
            raise AgentException.message("slide 参数只适用于 PPT 附件")
        data = await actions.read_artifact_bytes(view)
        try:
            parsed = await asyncio.to_thread(
                _parse_artifact,
                data,
                view.filename,
                view.content_type,
            )
        except Exception as exc:
            log_context = {
                "artifact_id": view.id,
                "content_type": view.content_type,
            }
            logger.exception(
                "MarkItDown解析附件失败",
                extra=log_context,
            )
            error_details = {
                "artifact_id": view.id,
                "content_type": view.content_type,
            }
            raise AgentException.message(
                "附件解析失败",
                error_details,
            ) from exc

        if args.sheet is not None and args.sheet not in parsed.sheets:
            raise AgentException.message("指定的工作表不存在")
        if args.slide is not None and args.slide not in parsed.slides:
            raise AgentException.message("指定的幻灯片不存在")

        content, total = await asyncio.to_thread(
            MarkItDownArtifactReader.slice,
            parsed,
            offset=args.offset,
            limit=args.limit,
            sheet=args.sheet,
            slide=args.slide,
        )
        next_offset = args.offset + len(content)
        notice = None
        if (
            not content
            and total == 0
            and extension not in {"xls", "xlsx", "pptx"}
        ):
            notice = "MarkItDown 未提取到可读取的文本内容"
        response = {
            "file_id": str(view.id),
            "filename": view.filename,
            "content_type": view.content_type,
            "content": content,
            "notice": notice,
            "offset": args.offset,
            "limit": args.limit,
            "total_length": total,
            "has_more": next_offset < total,
            "next_offset": next_offset if next_offset < total else None,
            "sheets": list(parsed.sheets) if extension in {"xls", "xlsx"} else None,
            "slides": list(parsed.slides) if extension == "pptx" else None,
        }
        return json.dumps(response, ensure_ascii=False)

