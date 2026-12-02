"""业务异常与错误响应外壳:所有错误响应统一为 {data, error, request_id}。

本模块被领域层、应用层广泛导入，加载期不依赖 FastAPI；HTTP 异常处理器在 core/error_handlers.py。
"""

from typing import TYPE_CHECKING, Any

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
        code: str | None = None,
    ) -> None:
        # 实例属性 message 会遮蔽同名类方法:实例上取到的是消息文本,类上仍是构造入口。
        self.message = message
        self.details = details or {}
        self.status_code = status_code or type(self).status_code
        # 错误码只在调用方显式给出时写进响应外壳，前端按它分支；没有错误码的已有接口外壳不变。
        self.code = code
        super().__init__(message)

    @classmethod
    def message(
        cls,
        message: str,
        details: dict[str, Any] | None = None,
        *,
        status_code: int | None = None,
        code: str | None = None,
    ) -> AgentException:
        """业务异常唯一入口。"""
        return cls(message, details, status_code, code)


class LeaseLostError(AgentException):
    """执行租约已不属于当前持有者(被用户取消、被回收或续约失败)。

    持有者据此停止写入并静默收尾:终态与 run_end 由清除租约的一方负责。
    """

    status_code = 409


class DatabaseTimeoutError(Exception):
    """工作单元撞上数据库时限（等连接、等锁、单条语句、事务空闲、事务总时长）或锁冲突，事务已整体回滚。

    由工作单元网关把驱动异常转成本类型（docs/short-transaction-design.md §5.4、§14）：message 是可展示的中文，
    details 只有 reason，不含 SQL、参数与连接信息；执行体按失败处理，HTTP 经 core/error_handlers.py 返回 503，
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
    code: str | None = None,
) -> dict[str, Any]:
    """构造错误响应外壳;request_id 由请求上下文中间件写入 request.state。

    code 为空时不写这个键，没有错误码的接口外壳与原来一致。
    """
    error: dict[str, Any] = {"message": message, "details": details or {}}
    if code is not None:
        error = {"code": code, **error}
    return {
        "data": None,
        "error": error,
        "request_id": getattr(request.state, "request_id", None),
    }

