"""应用异步构建队列与沙箱执行 Worker。"""

import asyncio
import contextlib
import hashlib
import logging
import socket
from typing import Any
from uuid import UUID, uuid4

from application import actions
from application.build_diagnostics import parse_build_diagnostics
from application.build_types import BUILD_TOPIC, BuildClaim
from application.development import DevelopmentError, prepare_development
from application.retention import run_application_retention
from application.workspace import cleanup_workspaces
from core import object_storage
from core.config import settings
from core.storage_names import application_preview_key
from core.task_queue import ConsumerSpec, RetryTask
from database.engine import AsyncSessionLocal
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import CommandProgress, SandboxRef

logger = logging.getLogger(__name__)

_LEASE_SECONDS = 90
_HEARTBEAT_SECONDS = 20.0
_STOP_GRACE_SECONDS = 10.0
_BUILD_LOG_CHUNK_CHARS = 16_000


class ApplicationBuildWorker:
    """按消息中的构建 ID 认领并生成候选预览，低频补发未送达或失租的任务。"""

    def __init__(
        self,
        *,
        driver: SandboxDriver,
        config: SandboxConfig,
        owner: str | None = None,
    ) -> None:
        self.driver = driver
        self.config = config
        self.owner = owner or f"{socket.gethostname()}-{uuid4().hex}"
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._retention_task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._task is not None:
            raise RuntimeError("应用构建 Worker 已启动")
        self._stop_event.clear()
        self._task = asyncio.create_task(self._recover(), name="application-build-recovery")
        self._retention_task = asyncio.create_task(
            run_application_retention(self._stop_event), name="application-retention"
        )

    def consumers(self) -> list[ConsumerSpec]:
        consumer = ConsumerSpec(
            name=BUILD_TOPIC,
            durable="agentos-application-build",
            handler=self._handle_build,
        )
        return [consumer]

    async def _handle_build(self, payload: dict[str, Any]) -> None:
        try:
            build_id = UUID(payload["build_id"])
        except KeyError, TypeError, AttributeError, ValueError:
            logger.error("应用构建消息缺少有效的 build_id，已丢弃")
            return
        from application.service import ApplicationService

        async with AsyncSessionLocal() as db:
            claim, delay = await ApplicationService(db).claim_build(
                self.owner,
                _LEASE_SECONDS,
                build_id,
                runtime_template_ref=self.config.spec.template_ref,
            )
            await db.commit()
        if delay is not None:
            raise RetryTask(delay)
        if claim is not None:
            await self._execute(claim)

    async def stop(self, grace_seconds: float = _STOP_GRACE_SECONDS) -> None:
        task = self._task
        if task is None:
            return
        self._stop_event.set()
        done, _ = await asyncio.wait({task}, timeout=grace_seconds)
        if not done:
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        if self._retention_task is not None:
            await self._retention_task
            self._retention_task = None
        await self._release_claims()
        self._task = None

    async def _release_claims(self) -> None:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            await repository.release_worker_claims(self.owner)
            await db.commit()

    async def _recover(self) -> None:
        """启动后和每个恢复周期只补发消息，不在扫描时执行构建。"""
        from application.service import ApplicationService

        interval = settings.task_recovery_interval_seconds
        while not self._stop_event.is_set():
            try:
                async with AsyncSessionLocal() as db:
                    await ApplicationService(db).recover_builds(interval)
                    await db.commit()
            except Exception:
                logger.exception("恢复应用构建失败", extra={"worker_id": self.owner})
            try:
                await cleanup_workspaces(self.driver)
            except Exception:
                logger.exception("扫描退役应用开发卷失败，执行节点=%s", self.owner)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)

    async def _load_artifact(self, claim: BuildClaim) -> bytes:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            template = await repository.get_template(claim.template_release_id)
            if template is None:
                raise ValueError("构建引用的模板不可用")
            baseline = await repository.get_artifact(template.source_artifact_id, kind="source")
            source = await repository.get_artifact(claim.source_artifact_id, kind="source")
            if baseline is None or source is None:
                raise ValueError("构建引用的源码不可用")
        data = await actions.read_source(source)
        if source.id == baseline.id:
            return data
        original = await actions.read_source(baseline)
        verified = await asyncio.to_thread(
            actions.normalize_source, data, original, template.protected_files
        )
        if verified != data:
            raise ValueError("构建源码缺少固定的模板文件")
        return data

    async def _execute(self, claim: BuildClaim) -> None:
        token = claim.token
        attempt_id = hashlib.sha256(token.bytes).hexdigest()[:16]
        ref: SandboxRef | None = None
        heartbeat = asyncio.create_task(
            self._heartbeat(claim), name=f"application-build-{claim.build_id}-lease"
        )

        async def progress(phase: str, sandbox_ref: SandboxRef | None) -> None:
            nonlocal ref
            if sandbox_ref is not None:
                ref = sandbox_ref
            await self._update_phase(claim, phase)

        async def log_output(
            phase: str,
            command_id: UUID,
            status: CommandProgress,
        ) -> None:
            for stream_name, output in (("stdout", status.stdout), ("stderr", status.stderr)):
                for offset in range(0, len(output), _BUILD_LOG_CHUNK_CHARS):
                    await self._append_log(
                        claim,
                        attempt_id,
                        {
                            "type": "command_output",
                            "phase": phase,
                            "command_id": str(command_id),
                            "stream": stream_name,
                            "text": output[offset : offset + _BUILD_LOG_CHUNK_CHARS],
                        },
                    )
            if status.omitted_bytes:
                await self._append_log(
                    claim,
                    attempt_id,
                    {
                        "type": "output_truncated",
                        "phase": phase,
                        "command_id": str(command_id),
                        "omitted_bytes": status.omitted_bytes,
                    },
                )

        async def build() -> None:
            from application.preview import validate_preview_archive

            source_data = await self._load_artifact(claim)
            preview_data = await prepare_development(
                self.driver,
                self.config,
                application_id=claim.application_id,
                workspace_id=claim.workspace_id,
                token=token,
                source=source_data,
                progress=progress,
                protected_files=tuple(claim.toolchain["protected_files"]),
                version_id=claim.application_version_id,
                sdk_version=claim.toolchain["runtime_sdk_version"],
                sdk_hash=claim.toolchain["sdk_sha256"],
                log_output=log_output,
            )
            digest = await validate_preview_archive(preview_data)
            key = application_preview_key(digest)
            await self._update_phase(claim, "uploading_preview")
            completed = await self._complete(claim, digest, key, preview_data)
            if not completed:
                raise RuntimeError("应用构建租约已失效，不能登记预览结果")
            await self._append_log(
                claim,
                attempt_id,
                {"type": "build_finished", "status": "succeeded"},
            )

        build_task: asyncio.Task[None] | None = None
        try:
            await self._append_log(
                claim,
                attempt_id,
                {
                    "type": "build_started",
                    "application_version_id": str(claim.application_version_id),
                    "edit_sequence": claim.edit_sequence,
                },
            )
            build_task = asyncio.create_task(build(), name=f"application-build-{claim.build_id}")
            done, _ = await asyncio.wait(
                {build_task, heartbeat}, return_when=asyncio.FIRST_COMPLETED
            )
            if heartbeat in done:
                await heartbeat
                raise RuntimeError("应用构建租约心跳意外结束")
            await build_task
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if build_task is not None and not build_task.done():
                build_task.cancel()
                await asyncio.gather(build_task, return_exceptions=True)
            code = exc.code if isinstance(exc, DevelopmentError) else "build_failed"
            message = (
                exc.message if isinstance(exc, DevelopmentError) else "应用构建失败，请稍后重试"
            )
            parsed = parse_build_diagnostics(
                phase=exc.phase if isinstance(exc, DevelopmentError) else None,
                error_code=code,
                message=message,
                stdout=exc.stdout if isinstance(exc, DevelopmentError) else "",
                stderr=exc.stderr if isinstance(exc, DevelopmentError) else "",
            )
            diagnostics = [item.model_dump(mode="json", exclude_none=True) for item in parsed]
            logger.exception(
                "应用构建失败",
                extra={"application_id": claim.application_id, "build_id": claim.build_id},
            )
            failed = await self._fail(claim, code, message, diagnostics)
            if failed:
                await self._append_log(
                    claim,
                    attempt_id,
                    {
                        "type": "build_finished",
                        "status": "failed",
                        "error_code": code,
                        "error_message": message,
                    },
                )
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
            if build_task is not None and not build_task.done():
                build_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await build_task
            if ref is not None:
                try:
                    await self.driver.destroy(ref)
                except Exception:
                    logger.exception(
                        "销毁应用构建沙箱失败",
                        extra={"application_id": claim.application_id, "build_id": claim.build_id},
                    )

    async def _heartbeat(self, claim: BuildClaim) -> None:
        while True:
            await asyncio.sleep(_HEARTBEAT_SECONDS)
            from application.repository import ApplicationRepository

            async with AsyncSessionLocal() as db:
                repository = ApplicationRepository(db)
                renewed = await repository.renew_build_lease(claim, _LEASE_SECONDS)
                await db.commit()
            if not renewed:
                raise RuntimeError("应用构建租约已失效")

    async def _update_phase(self, claim: BuildClaim, phase: str) -> None:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            updated = await repository.update_build_phase(claim, phase, _LEASE_SECONDS)
            await db.commit()
        if not updated:
            raise RuntimeError("应用构建租约已失效")
        await self._append_log(
            claim,
            hashlib.sha256(claim.token.bytes).hexdigest()[:16],
            {"type": "build_phase", "phase": phase},
        )

    async def _append_log(
        self,
        claim: BuildClaim,
        attempt_id: str,
        event: dict[str, Any],
    ) -> None:
        from application.build_logs import get_application_build_log_store

        data = {
            "build_id": str(claim.build_id),
            "attempt_id": attempt_id,
            **event,
        }
        try:
            await get_application_build_log_store().append(claim.build_id, data)
        except Exception:
            logger.exception(
                "写入应用构建日志失败",
                extra={
                    "application_id": claim.application_id,
                    "build_id": claim.build_id,
                    "attempt_id": attempt_id,
                },
            )

    async def _complete(self, claim: BuildClaim, digest: str, key: str, data: bytes) -> bool:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            # 先登记再上传，上传期间不锁运行状态。即使失租，未引用对象也能按期回收。
            output = await repository.register_artifact("frontend", digest, key, len(data))
            await db.commit()
            await object_storage.put_object(key, data, "application/zip")
            completed = await repository.complete_build(claim, output.id)
            await db.commit()
            return completed

    async def _fail(
        self,
        claim: BuildClaim,
        code: str,
        message: str,
        diagnostics: list[dict[str, Any]],
    ) -> bool:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            failed = await repository.fail_build(claim, code, message, diagnostics)
            await db.commit()
            return failed


_worker: ApplicationBuildWorker | None = None


def application_build_worker() -> ApplicationBuildWorker:
    global _worker
    if _worker is None:
        from harness.bootstrap import sandbox_config, sandbox_driver

        _worker = ApplicationBuildWorker(driver=sandbox_driver(), config=sandbox_config())
    return _worker
