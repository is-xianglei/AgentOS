"""检查应用开发所需的 Cube 和 MinIO，可选验证 JuiceFS 跨沙箱读写。"""

import argparse
import asyncio
import sys
from contextlib import AsyncExitStack
from dataclasses import replace
from typing import TYPE_CHECKING
from uuid import uuid4

if TYPE_CHECKING:
    from harness.app.sandbox import SandboxConfig
    from harness.app.sandbox_port import SandboxDriver

# 与模板的挂载要求一致。Cube 在客户机中以 virtiofs 转挂，不能要求类型为 fuse.juicefs。
_MOUNT_CHECK = """
import shutil
import stat
import sys
from pathlib import Path

root = Path(sys.argv[1])
mounted = False
for line in Path("/proc/self/mountinfo").read_text().splitlines():
    fields = line.split()
    if fields[4] == str(root):
        mounted = "rw" in fields[5].split(",")
    elif fields[4].startswith(str(root) + "/"):
        sys.exit(1)
if not mounted or not stat.S_ISDIR(root.lstat().st_mode):
    sys.exit(1)
if sys.argv[2] == "prepare":
    directory = root / "check"
    directory.mkdir()
    shutil.chown(directory, user="agent")
"""


def _report_error(stage: str, exc: Exception) -> None:
    """插件响应和配置错误可能包含凭据，只输出阶段、异常类型和状态码。"""
    status = getattr(exc, "status_code", None)
    category = type(exc).__name__
    if isinstance(status, int):
        category += f"，HTTP {status}"
    sys.stderr.write(f"{stage}失败（{category}）。\n")


def _business_bucket_exists() -> bool:
    from minio import Minio
    from urllib3 import PoolManager, Timeout

    from core.config import settings
    from core.object_storage import object_storage_configured

    if not settings.minio_endpoint or not object_storage_configured():
        raise ValueError("AGENTOS_MINIO_* 配置不完整")
    # 只检查业务桶。限定探测时长，不走写入时自动创建桶的流程。
    with PoolManager(timeout=Timeout(connect=5, read=10), retries=False) as http:
        client = Minio(
            settings.minio_endpoint,
            access_key=settings.minio_access_key,
            secret_key=settings.minio_secret_key,
            secure=settings.minio_secure,
            http_client=http,
        )
        return client.bucket_exists(settings.minio_bucket)


async def _smoke_test(driver: SandboxDriver, config: SandboxConfig) -> bool:
    from cubesandbox import CubeSandboxError, Volume

    from harness.bootstrap import _cube_settings
    from harness.domain.sandbox import SANDBOX_VOLUME_ROOT, FileWrite, SandboxError, SandboxUser

    volume_id = f"agentos-check-{uuid4().hex}"
    labels = {"agentos-juicefs-check": volume_id}
    spec = replace(config.spec, volume_id=volume_id).labelled(labels)
    path = f"{SANDBOX_VOLUME_ROOT}/check/probe.txt"
    sample = uuid4().hex.encode()
    sys.stdout.write(f"本次自检标识为 {volume_id}。\n")
    sys.stdout.flush()
    # 业务开通会接管同名卷，自检必须严格新建，发生冲突或结果未知时不删除任何卷。
    try:
        volume = await asyncio.to_thread(
            Volume.create, volume_id, driver="juicefs", config=_cube_settings().sdk_config(),
        )
    except (CubeSandboxError, OSError, ValueError) as exc:
        _report_error("创建 JuiceFS 自检卷", exc)
        return False
    if volume.volume_id != volume_id or volume.name != volume_id:
        sys.stderr.write("Cube 返回的卷标识不一致，未执行挂载或删除。\n")
        return False

    stage = "挂载自检卷"
    passed = False
    try:
        for first in (True, False):
            if not first:
                stage = "核对原卷"
                await driver.ensure_volume(volume_id, create=False)
                stage = "重新挂载自检卷"
            ref = await driver.create(spec)
            try:
                stage = "核验读写挂载和目录权限"
                action = "prepare" if first else "check"
                command = ["python3", "-I", "-S", "-c", _MOUNT_CHECK, SANDBOX_VOLUME_ROOT, action]
                result = await driver.exec(
                    ref,
                    command,
                    run_as=None,
                    cwd="/",
                    deadline_seconds=config.exec_timeout_seconds,
                )
                if result.exit_code:
                    raise RuntimeError("挂载或自检目录权限异常")
                if first:
                    stage = "写入自检文件"
                    files = [FileWrite(path, sample)]
                    await driver.write_files(ref, files, run_as=SandboxUser.AGENT)
                else:
                    stage = "读回自检文件"
                    restored = await driver.read_file(
                        ref, path, run_as=SandboxUser.AGENT, max_bytes=len(sample),
                    )
                    if restored != sample:
                        raise ValueError("读回内容不一致")
            finally:
                try:
                    await driver.destroy(ref)
                except Exception:
                    stage = "销毁自检沙箱"
                    raise
        passed = True
    except (SandboxError, OSError, ValueError, RuntimeError) as exc:
        _report_error(stage, exc)
    finally:
        try:
            await driver.destroy_volume(volume_id)
        except (SandboxError, OSError) as exc:
            _report_error("清理自检卷", exc)
            sys.stderr.write("请按本次自检标识核实资源。\n")
            passed = False
    if passed:
        sys.stdout.write("JuiceFS 跨沙箱读写校验通过，已清理自检资源。\n")
    return passed


async def _run(smoke_test: bool) -> int:
    from minio.error import MinioException
    from urllib3.exceptions import HTTPError

    from core.config import settings
    from core.errors import AgentException
    from harness.bootstrap import close_sandbox_driver, sandbox_config, sandbox_driver
    from harness.domain.sandbox import SandboxError

    try:
        bucket_ready = await asyncio.to_thread(_business_bucket_exists)
        if bucket_ready:
            sys.stdout.write("AgentOS MinIO 业务桶存在。\n")
        else:
            sys.stderr.write("AGENTOS_MINIO_BUCKET 指定的业务桶不存在。\n")
    except (MinioException, HTTPError, OSError, ValueError) as exc:
        bucket_ready = False
        _report_error("检查 AgentOS MinIO 业务桶（AGENTOS_MINIO_*）", exc)
    if settings.sandbox_driver != "cube":
        sys.stderr.write("应用开发要求 AGENTOS_SANDBOX_DRIVER=cube。\n")
        return 1
    async with AsyncExitStack() as stack:
        try:
            config = sandbox_config()
            driver = sandbox_driver()
            stack.push_async_callback(close_sandbox_driver)
            labels = {"agentos-deployment": config.deployment_tag}
            await driver.inventory(labels)
            sys.stdout.write("Cube 控制面清单可读取。\n")
        except (AgentException, SandboxError, OSError, ValueError) as exc:
            _report_error("检查 Cube 控制面（AGENTOS_CUBE_*、AGENTOS_SANDBOX_*）", exc)
            return 1
        if not smoke_test:
            sys.stdout.write("只读检查结束，未验证 JuiceFS 挂载或专用桶。\n")
            return 0 if bucket_ready else 1
        success = await _smoke_test(driver, config)
        return 0 if success and bucket_ready else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False, exit_on_error=False)
    parser.add_argument(
        "--smoke-test", action="store_true", help="创建临时卷和两个沙箱，核验后清理",
    )
    try:
        args, extra = parser.parse_known_args(argv)
    except argparse.ArgumentError:
        parser.error("参数不能携带取值")
    if extra:
        parser.error("只支持 --smoke-test 或 --help")
    try:
        return asyncio.run(_run(args.smoke_test))
    except KeyboardInterrupt:
        sys.stderr.write("自检已中断。如曾开始创建资源，请核实本次自检标识。\n")
        return 130
    except Exception as exc:  # noqa: BLE001  命令行边界统一脱敏，禁止打印配置校验原文。
        _report_error("加载配置或执行自检", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
