"""子代理运行记录仓储的记录替身：不连数据库，按类替换 team.service 里的 SubAgentRunRepository。

建记录交回固定 ID，结束时记下报告或错误；没有同一父调用的旧记录可打断，也查不到历史运行。
"""

from dataclasses import dataclass, field
from typing import Any


@dataclass
class RecordingRunRepo:
    """记录建记录的参数（不含会话与提示）与结束时写入的报告、错误。"""

    run_id: int = 11
    create_kwargs: list[dict[str, Any]] = field(default_factory=list)
    reports: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def create(self, session_id: int, member_name: str, prompt: str, **kwargs: Any) -> int:
        self.create_kwargs.append({"member_name": member_name, **kwargs})
        return self.run_id

    def finish(
        self,
        run_id: int,
        *,
        status: str,
        report: str | None,
        error_message: str | None,
        stream_offset: int | None,
    ) -> bool:
        if report is not None:
            self.reports.append(report)
        if error_message is not None:
            self.errors.append(error_message)
        return True

    def interrupt_running(self, run_id: Any, **kwargs: Any) -> list[int]:
        return []

    def list_by_parent(self, *args: Any, **kwargs: Any) -> list[Any]:
        return []
