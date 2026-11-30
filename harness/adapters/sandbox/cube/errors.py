"""SDK 异常 → 领域错误（docs/sandbox-design.md 6.1 节）。

只有驱动确认「不存在」才是 SandboxGone；超时、连接失败、5xx 一律是 SandboxUnavailable，调用方不能据此认定沙箱没了。
集群满、配额类错误的状态码待实测（V10），目前按 429 与 507 认定为容量不足。
"""

import httpx
import requests
from cubesandbox import ApiError, CubeSandboxError, SandboxNotFoundError, TemplateNotFoundError

# 包顶层没有导出 AuthenticationError，只能从异常模块取。
from cubesandbox._exceptions import AuthenticationError

from harness.domain.sandbox import (
    SandboxCapacityExceeded,
    SandboxError,
    SandboxGone,
    SandboxMisconfigured,
    SandboxUnavailable,
)

_CAPACITY_STATUS = frozenset({429, 507})
_GONE_STATUS = frozenset({404, 410})


def translate(exc: Exception) -> SandboxError:
    """把一次 SDK 调用抛出的异常翻成领域错误；消息不带 API Key 与令牌（SDK 的消息里本来就没有）。"""
    if isinstance(exc, SandboxNotFoundError):
        return SandboxGone(f"沙箱已不存在: {exc}")
    if isinstance(exc, (TemplateNotFoundError, AuthenticationError)):
        return SandboxMisconfigured(f"沙箱集群配置有误（模板或鉴权）: {exc}")
    if isinstance(exc, ApiError):
        status = exc.status_code
        if status in _GONE_STATUS:
            return SandboxGone(f"沙箱已不存在: {exc}")
        if status in _CAPACITY_STATUS:
            return SandboxCapacityExceeded(f"沙箱集群容量不足，请稍后重试: {exc}")
        return SandboxUnavailable(f"沙箱集群返回错误（HTTP {status}）: {exc}")
    if isinstance(exc, CubeSandboxError):
        return SandboxUnavailable(f"沙箱集群调用失败: {exc}")
    if isinstance(exc, (requests.RequestException, httpx.HTTPError, TimeoutError, OSError)):
        return SandboxUnavailable(f"沙箱集群暂时不可达: {type(exc).__name__}")
    if isinstance(exc, RuntimeError):
        # 数据面（envd）的流式错误：沙箱可能在暂停或已销毁，由调用方 connect 核实。
        return SandboxUnavailable(f"沙箱数据面调用失败: {str(exc)[:200]}")
    return SandboxUnavailable(f"沙箱调用失败: {type(exc).__name__}")
