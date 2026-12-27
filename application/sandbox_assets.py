"""按应用工程的发布记录准备开发与构建沙箱共用的只读资源。"""

import hashlib
from pathlib import PurePosixPath

from application import actions
from application.runtime_versions import RUNTIME_SDK_VERSIONS
from harness.domain.sandbox import FileWrite, SandboxMisconfigured

CONTROL = "/opt/agentos"


def runtime_files(
    sdk_version: str, sdk_hash: str, protected_files: tuple[str, ...]
) -> list[FileWrite]:
    """只在新实例中写入平台资源，禁止沿用镜像中其他版本的保护清单。"""
    if sdk_version not in RUNTIME_SDK_VERSIONS:
        raise SandboxMisconfigured("应用模板的 SDK 版本无效")
    if not protected_files:
        raise SandboxMisconfigured("应用模板缺少保护清单")
    if len(set(protected_files)) != len(protected_files):
        raise SandboxMisconfigured("应用模板的保护清单含重复文件")
    for name in protected_files:
        path = PurePosixPath(name)
        if (
            not path.parts
            or path.is_absolute()
            or any(part in {"..", ".git", "node_modules"} for part in path.parts)
            or path.as_posix() != name
            or not name.isprintable()
            or name.strip() != name
            or "\\" in name
            or ":" in name
        ):
            raise SandboxMisconfigured("应用模板的保护文件路径无效")
    sdk = actions.sdk_archive(sdk_version)
    if hashlib.sha256(sdk).hexdigest() != sdk_hash:
        raise SandboxMisconfigured("运行 SDK 与应用模板发布版不匹配")
    manifest = ("\n".join(protected_files) + "\n").encode()
    script = (actions.TEMPLATE_ROOT / "application.py").read_bytes()
    return [
        FileWrite(f"{CONTROL}/application.py", script),
        FileWrite(f"{CONTROL}/protected-files.txt", manifest),
        FileWrite(f"{CONTROL}/runtime-sdk.zip", sdk),
    ]
