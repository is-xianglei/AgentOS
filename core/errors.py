"""业务异常与错误响应外壳:所有错误响应统一为 {data, error, request_id}。

本模块被领域层、应用层广泛导入，加载期不依赖 FastAPI；HTTP 异常处理器在 core/error_handlers.py。
"""

from typing import TYPE_CHECKING, Any

_DEFAULT_ERROR_CODES = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    409: "CONFLICT",
    422: "VALIDATION_ERROR",
    500: "INTERNAL_ERROR",
    503: "SERVICE_UNAVAILABLE",
}

if TYPE_CHECKING:
    # 仅作类型标注：加载期不导入 FastAPI。
    from fastapi import Request


class AgentException(Exception):
    """业务异常，携带可读消息、可选详情、HTTP 状态码和可选的机器可读错误码。"""

    status_code = 500

    def __init__(
        self,
        message: str,
        details: dict[str, Any] | None = None,
        status_code: int | None = None,
        error_code: str | None = None,
    ) -> None:
        # 实例属性 message 会遮蔽同名类方法:实例上取到的是消息文本,类上仍是构造入口。
        self.message = message
        self.details = details or {}
        self.status_code = status_code or type(self).status_code
        # 未细分的旧错误仍返回稳定的通用码，具体业务分支应提供更精确的错误码。
        self.error_code = error_code or _DEFAULT_ERROR_CODES.get(self.status_code, "HTTP_ERROR")
        super().__init__(message)

    @classmethod
    def message(
        cls,
        message: str,
        details: dict[str, Any] | None = None,
        *,
        status_code: int | None = None,
        error_code: str | None = None,
    ) -> AgentException:
        """业务异常唯一入口。"""
        return cls(message, details, status_code, error_code)


class DatabaseTimeoutError(Exception):
    """数据库连接、锁等待、语句或空闲事务超时，以及锁冲突。

    由 database.errors 把驱动异常转成本类型；message 是可展示的中文，details 只有 reason，不含 SQL、参数与连接信息。
    HTTP 经 core/error_handlers.py 返回 503，
    响应外壳与 AgentException 相同。
    不继承 AgentException：它是基础设施故障而不是业务结论，按业务错误改写的处理（鉴权失败改 401 / 403、
    记忆任务的模型缺失按不可重试）不得把它吞成业务结论。
    """

    status_code = 503

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        self.message = message
        self.details = details or {}
        super().__init__(message)


def error_payload(
    request: Request,
    message: str,
    details: dict[str, Any] | None = None,
    error_code: str | None = None,
) -> dict[str, Any]:
    """构造错误响应外壳;request_id 由请求上下文中间件写入 request.state。

    所有错误响应都包含稳定错误码；具体业务错误可以传入更精确的码。
    """
    error: dict[str, Any] = {
        "error_code": error_code or "INTERNAL_ERROR",
        "message": message,
        "details": details or {},
    }
    return {
        "data": None,
        "error": error,
        "request_id": getattr(request.state, "request_id", None),
    }

