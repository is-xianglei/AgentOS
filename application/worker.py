"""应用异步构建队列与沙箱执行 Worker。"""

import asyncio
import contextlib
import hashlib
import io
import json
import logging
import socket
import zipfile
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from application import actions
from application.build_types import BUILD_TOPIC, BuildClaim
from application.development import DevelopmentError, prepare_development
from application.models import ApplicationArtifactRecord
from core import object_storage
from core.config import settings
from core.storage_names import application_preview_key
from core.task_queue import ConsumerSpec, RetryTask
from database.engine import AsyncSessionLocal
from harness.app.sandbox import SandboxConfig
from harness.app.sandbox_port import SandboxDriver
from harness.domain.sandbox import CommandProgress, SandboxRef, SandboxUser

logger = logging.getLogger(__name__)

_LEASE_SECONDS = 90
_HEARTBEAT_SECONDS = 20.0
_STOP_GRACE_SECONDS = 10.0
_SOURCE_SNAPSHOT_PATH = "/workspace/source-snapshot.zip"
_BUILD_LOG_CHUNK_CHARS = 16_000


def application_toolchain() -> dict[str, Any]:
    """返回构建所绑定的沙箱镜像与平台保护清单。"""
    template_ref = settings.cube_template_id
    if not template_ref:
        from harness.bootstrap import sandbox_config

        template_ref = sandbox_config().spec.template_ref
    manifest_path = (
        Path(__file__).resolve().parents[1] / "deploy/cube-template/protected-files.txt"
    )
    protected_files = tuple(
        line.strip()
        for line in manifest_path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    )
    return {
        "runtime": "deno-vite-v1",
        "template_ref": template_ref,
        "protected_files": list(protected_files),
    }


def build_input_hash(source_digest: str, toolchain: dict[str, Any]) -> str:
    payload = json.dumps(
        {"source_digest": source_digest, "toolchain": toolchain},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def initial_build_input_hash() -> str:
    toolchain = application_toolchain()
    return build_input_hash("image-template", toolchain)


def _overlay_protected_files(
    source_data: bytes, baseline_data: bytes, protected_files: tuple[str, ...]
) -> bytes:
    """将应用固定模板快照中的平台文件覆盖到本次全量源码。"""
    protected = set(protected_files)
    with zipfile.ZipFile(io.BytesIO(source_data)) as source_archive:
        source_members = {
            item.filename: source_archive.read(item)
            for item in source_archive.infolist()
            if not item.is_dir() and item.filename not in protected
        }
    with zipfile.ZipFile(io.BytesIO(baseline_data)) as baseline_archive:
        for path in protected_files:
            try:
                source_members[path] = baseline_archive.read(path)
            except KeyError as exc:
                raise ValueError(f"模板源码缺少受保护文件：{path}") from exc
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path, content in sorted(source_members.items()):
            archive.writestr(path, content)
    return result.getvalue()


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

    def start(self) -> None:
        if self._task is not None:
            raise RuntimeError("应用构建 Worker 已启动")
        self._stop_event.clear()
        self._task = asyncio.create_task(self._recover(), name="application-build-recovery")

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
        except (KeyError, TypeError, AttributeError, ValueError):
            logger.error("应用构建消息缺少有效的 build_id，已丢弃")
            return
        from application.service import ApplicationService

        async with AsyncSessionLocal() as db:
            claim, delay = await ApplicationService(db).claim_build(
                self.owner, _LEASE_SECONDS, build_id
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
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)

    async def _load_artifact(self, claim: BuildClaim) -> tuple[bytes | None, bytes | None]:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            template = await repository.get_template_source(claim.application_id)
            revision_source: ApplicationArtifactRecord | None = None
            if claim.revision_id is not None:
                revision = await repository.get_revision(claim.application_id, claim.revision_id)
                if revision is None:
                    raise ValueError("构建修订不存在")
                revision_source = await repository.get_source(
                    claim.application_id, revision.source_artifact_id
                )
            if claim.revision_id is None:
                if template is None:
                    return None, None
                baseline_data = await actions.read_source(claim.workspace_id, template)
                return baseline_data, baseline_data
            if template is None or revision_source is None:
                raise ValueError("构建修订源码制品或应用模板源码制品不存在")
            baseline_data = await actions.read_source(claim.workspace_id, template)
            source_data = await actions.read_source(claim.workspace_id, revision_source)
            source_data = await asyncio.to_thread(
                _overlay_protected_files,
                source_data,
                baseline_data,
                tuple(claim.toolchain.get("protected_files", ())),
            )
            return source_data, baseline_data

    async def _execute(self, claim: BuildClaim) -> None:
        token = claim.token
        attempt_id = hashlib.sha256(token.bytes).hexdigest()[:16]
        ref: SandboxRef | None = None
        heartbeat = asyncio.create_task(
            self._heartbeat(claim), name=f"application-build-{claim.build_id}-lease"
        )

        async def progress(phase: str, sandbox_ref: SandboxRef | None, _command_id: UUID | None) -> None:
            nonlocal ref
            if sandbox_ref is not None:
                ref = sandbox_ref
            if phase == "installing_dependencies" and claim.revision_id is None:
                await self._update_phase(claim, "snapshotting_source")
                await self._save_template_snapshot(claim, sandbox_ref)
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

            source_data, _baseline_data = await self._load_artifact(claim)
            preview_data = await prepare_development(
                self.driver,
                self._build_config(claim),
                application_id=claim.application_id,
                workspace_id=claim.workspace_id,
                token=token,
                ref=None,
                command_id=None,
                source=source_data,
                progress=progress,
                offline=claim.revision_id is None,
                log_output=log_output,
            )
            digest = await validate_preview_archive(preview_data)
            key = application_preview_key(claim.workspace_id, claim.application_id, digest)
            await self._update_phase(claim, "uploading_preview")
            await object_storage.put_object(key, preview_data, "application/zip")
            completed = await self._complete(claim, digest, key, len(preview_data))
            if not completed:
                raise RuntimeError("应用构建租约已失效，不能登记预览结果")
            await self._append_log(
                claim,
                attempt_id,
                {"type": "build_finished", "status": "succeeded"},
            )

        try:
            await self._append_log(
                claim,
                attempt_id,
                {
                    "type": "build_started",
                    "revision_id": str(claim.revision_id) if claim.revision_id is not None else None,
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
            if "build_task" in locals() and not build_task.done():
                build_task.cancel()
                await asyncio.gather(build_task, return_exceptions=True)
            code = exc.code if isinstance(exc, DevelopmentError) else "build_failed"
            message = exc.message if isinstance(exc, DevelopmentError) else "应用构建失败，请稍后重试"
            logger.exception(
                "应用构建失败",
                extra={"application_id": claim.application_id, "build_id": claim.build_id},
            )
            failed = await self._fail(claim, code, message)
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
            if "build_task" in locals() and not build_task.done():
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

    def _build_config(self, claim: BuildClaim) -> SandboxConfig:
        from dataclasses import replace

        return replace(
            self.config,
            spec=replace(self.config.spec, template_ref=claim.toolchain["template_ref"]),
        )

    async def _save_template_snapshot(
        self, claim: BuildClaim, ref: SandboxRef | None
    ) -> None:
        if ref is None:
            raise RuntimeError("模板构建尚未创建沙箱")
        result = await self.driver.exec(
            ref,
            ["/usr/local/bin/agentos-application-source"],
            run_as=SandboxUser.AGENT,
            cwd="/workspace/application",
            deadline_seconds=self.config.exec_timeout_seconds,
        )
        if result.exit_code != 0:
            raise RuntimeError("导出应用模板源码失败")
        source_data = await self.driver.read_file(
            ref,
            _SOURCE_SNAPSHOT_PATH,
            run_as=SandboxUser.AGENT,
            max_bytes=self.config.file_max_bytes,
        )
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            existing_template = await repository.get_template_source(claim.application_id)
        if existing_template is not None:
            return
        source = await actions.validate_source(claim.workspace_id, source_data)
        await actions.store_source(source, source_data)

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            registered = await repository.set_template_source(
                claim, source.digest, source.key, source.size
            )
            await db.commit()
        if not registered:
            raise RuntimeError("应用构建租约已失效，不能登记模板源码快照")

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

    async def _complete(self, claim: BuildClaim, digest: str, key: str, size: int) -> bool:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            completed = await repository.complete_build(claim, digest, key, size)
            await db.commit()
            return completed

    async def _fail(self, claim: BuildClaim, code: str, message: str) -> bool:
        from application.repository import ApplicationRepository

        async with AsyncSessionLocal() as db:
            repository = ApplicationRepository(db)
            failed = await repository.fail_build(claim, code, message)
            await db.commit()
            return failed


_worker: ApplicationBuildWorker | None = None


def application_build_worker() -> ApplicationBuildWorker:
    global _worker
    if _worker is None:
        from harness.bootstrap import sandbox_config, sandbox_driver

        _worker = ApplicationBuildWorker(driver=sandbox_driver(), config=sandbox_config())
    return _worker

