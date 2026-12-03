"""数据库兜底的单元部分（docs/short-transaction-design.md §14、§18 第 11 步），不连接数据库。

- 配置：各项时限必须为正且 LOCK < STATEMENT <= TRANSACTION；建连参数按毫秒放进启动参数；连接池按并发执行数推导；
- 脚本时限：声明的校验与读取；放宽时限的批量脚本逐个登记（记忆保留清理、彻底删除记忆、批量删除会话）；
- 网关：按 SQLSTATE 识别时限与锁冲突，锁冲突换新事务重做一次，其余直接转成中文的 DatabaseTimeoutError；
  它不是业务错误（不继承 AgentException），回合失败时照原文展示、可重试；
- 测试引擎只经 tests/fixtures/pg_engine.py 建，连接参数与生产同源。
"""

import ast
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from core.config import Settings, settings
from core.errors import AgentException, DatabaseTimeoutError
from database import uow as uow_module
from database.engine import build_engine, connect_args, milliseconds
from dataset.curated import approve_review, read_curated_export, read_review_diff
from dataset.imports import complete_import
from dataset.migrations import complete_migration, read_migration_source
from dataset.service import (
    add_edited_version,
    add_manual_upload_version,
    create_dataset,
)
from dataset.sharing import approve_share_change
from dataset.tasks.service import complete_task_run
from harness.app.uow_port import ScriptLimits, declared_limits, script_limits
from memory.jobs.service import cleanup_retention
from memory.service import purge_memories
from ontology.release import promote_version
from ontology.service import delete_ontology
from ontology.trial import finish_trial, read_trial_datasets
from ontology_runtime.apply import read_apply_datasets, write_apply
from ontology_runtime.service import adopt_legacy
from runtime.lead import turn_failure_info
from session.service import delete_sessions

pytestmark = pytest.mark.anyio

_TESTS = Path(__file__).resolve().parent


# ---------- 配置与建连参数 ----------


@pytest.mark.parametrize(
    "overrides",
    [
        {"db_lock_timeout_seconds": 30},
        {"db_statement_timeout_seconds": 61},
        {"db_transaction_timeout_seconds": 20},
    ],
)
def test_settings_require_lock_below_statement_within_transaction(
    overrides: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError, match="AGENTOS_DB_LOCK_TIMEOUT_SECONDS"):
        Settings(**overrides)


@pytest.mark.parametrize(
    "field",
    [
        "db_pool_timeout_seconds",
        "db_lock_timeout_seconds",
        "db_statement_timeout_seconds",
        "db_idle_in_transaction_timeout_seconds",
        "db_transaction_timeout_seconds",
    ],
)
def test_settings_reject_unbounded_limits(field: str) -> None:
    """0 在 PostgreSQL 里表示不限：每一种数据库等待都必须有上界，配置不接受 0。"""
    with pytest.raises(ValidationError):
        Settings(**{field: 0})


def test_connect_args_put_limits_into_startup_options() -> None:
    config = settings.model_copy(
        update={
            "db_lock_timeout_seconds": 0.25,
            "db_statement_timeout_seconds": 2,
            "db_idle_in_transaction_timeout_seconds": 0.0001,
        }
    )
    args = connect_args(config)
    assert args == {
        "prepare_threshold": None,
        "options": "-c lock_timeout=250 -c statement_timeout=2000 "
        "-c idle_in_transaction_session_timeout=1",
    }
    assert connect_args(config, application_name="probe")["application_name"] == "probe"
    # 向上取整：再小的正数也不会变成表示「不限」的 0。
    assert milliseconds(0.0001) == 1


async def test_pool_overflow_follows_local_executions() -> None:
    config = settings.model_copy(
        update={"db_pool_size": 4, "run_max_local_executions": 7, "db_pool_timeout_seconds": 2.5}
    )
    engine = build_engine(config)
    try:
        assert engine.pool.size() == 4
        assert engine.pool._max_overflow == 7
        assert engine.pool._timeout == 2.5
    finally:
        await engine.dispose()


# ---------- 脚本显式声明的时限 ----------


def test_script_limits_are_declared_on_the_function() -> None:
    @script_limits(statement_seconds=40, transaction_seconds=90)
    def wide(db: Any) -> None:
        return None

    def plain(db: Any) -> None:
        return None

    assert declared_limits(wide) == ScriptLimits(40, 90)
    assert declared_limits(plain) is None
    with pytest.raises(ValueError):
        ScriptLimits(0, 10)
    with pytest.raises(ValueError):
        ScriptLimits(20, 10)


# 显式放宽时限的脚本：数据量随库或随用户增长、不受单次参数约束的批量语句（docs/short-transaction-design.md §14）。
_WIDENED_SCRIPTS = {
    "memory.jobs.service.cleanup_retention": cleanup_retention,
    "memory.service.purge_memories": purge_memories,
    "session.service.delete_sessions": delete_sessions,
    # 本体（docs/ontology-design.html）：发布整批重写投影、删除本体清运行态、试跑与灌入读写整份数据集。
    "dataset.service.create_dataset": create_dataset,
    "ontology.release.promote_version": promote_version,
    "ontology.service.delete_ontology": delete_ontology,
    "ontology.trial.finish_trial": finish_trial,
    "ontology.trial.read_trial_datasets": read_trial_datasets,
    "ontology_runtime.apply.read_apply_datasets": read_apply_datasets,
    "ontology_runtime.apply.write_apply": write_apply,
    "ontology_runtime.service.adopt_legacy": adopt_legacy,
    # 数据集成（docs/data-integration-design.html）：人工数据集出新版本时整份写 Parquet。
    "dataset.imports.complete_import": complete_import,
    "dataset.service.add_edited_version": add_edited_version,
    "dataset.service.add_manual_upload_version": add_manual_upload_version,
    "dataset.sharing.approve_share_change": approve_share_change,
    # 成品数据集（D2）：审核视图与导出整表读取、批准时写回修正、迁移读整版并建副本。
    "dataset.curated.approve_review": approve_review,
    "dataset.curated.read_curated_export": read_curated_export,
    "dataset.curated.read_review_diff": read_review_diff,
    "dataset.migrations.complete_migration": complete_migration,
    "dataset.migrations.read_migration_source": read_migration_source,
    # 数据任务（D4）：一次运行的入湖、版本与收尾在同一事务里，整表比较与写物理表可能较慢。
    "dataset.tasks.service.complete_task_run": complete_task_run,
}


@pytest.mark.parametrize("script", _WIDENED_SCRIPTS.values(), ids=_WIDENED_SCRIPTS.keys())
def test_bulk_scripts_declare_wider_limits_than_defaults(script: Any) -> None:
    """放宽写在脚本上，而不是全局：单条语句与事务总时长都比全局值长。"""
    limits = declared_limits(script)
    assert limits is not None
    assert limits.statement_seconds > settings.db_statement_timeout_seconds
    assert limits.transaction_seconds > settings.db_transaction_timeout_seconds


def test_only_listed_scripts_widen_limits() -> None:
    """放宽是逐个审过的例外：生产代码里用 script_limits 的脚本必须登记在 _WIDENED_SCRIPTS。"""
    root = _TESTS.parent
    found: set[str] = set()
    for path in sorted(root.rglob("*.py")):
        relative = path.relative_to(root)
        if relative.parts[0] in {".venv", "tests", "alembic"}:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module = ".".join(relative.with_suffix("").parts)
        for node in ast.walk(tree):
            if not isinstance(node, ast.FunctionDef):
                continue
            for decorator in node.decorator_list:
                target = decorator.func if isinstance(decorator, ast.Call) else decorator
                name = target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", "")
                if name == "script_limits":
                    found.add(f"{module}.{node.name}")
    assert found == set(_WIDENED_SCRIPTS)


# ---------- 网关：识别时限与锁冲突 ----------


class _DriverError(Exception):
    def __init__(self, sqlstate: str | None) -> None:
        super().__init__("驱动错误")
        self.sqlstate = sqlstate


def _db_error(sqlstate: str | None) -> DBAPIError:
    return OperationalError("SELECT 1", {}, _DriverError(sqlstate))


@pytest.mark.parametrize(
    ("error", "reason", "retry"),
    [
        (_db_error("55P03"), "lock_timeout", True),
        (_db_error("40P01"), "deadlock", True),
        (_db_error("57014"), "statement_timeout", False),
        (_db_error("25P03"), "idle_in_transaction_timeout", False),
        (PoolTimeoutError("连接池已满"), "pool_timeout", False),
        (uow_module._TransactionDeadline("超时"), "transaction_timeout", False),
    ],
)
def test_limit_failures_are_recognised(error: Exception, reason: str, retry: bool) -> None:
    failure = uow_module._limit_failure(error)
    assert failure is not None
    assert (failure.reason, failure.retry) == (reason, retry)


def test_errors_without_known_sqlstate_are_not_limit_failures() -> None:
    """连接断开等没有 SQLSTATE 的错误提交结果未知，网关原样抛出，不当作已回滚。"""
    assert uow_module._limit_failure(_db_error(None)) is None
    assert uow_module._limit_failure(_db_error("23505")) is None
    assert uow_module._limit_failure(RuntimeError("其他")) is None


class _Attempts:
    """依次抛出给定的异常，用完后返回 done；记录被调用的次数。"""

    def __init__(self, *errors: Exception) -> None:
        self.errors = list(errors)
        self.calls = 0

    async def __call__(self) -> str:
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return "done"


async def test_lock_conflict_is_retried_once_in_a_new_transaction() -> None:
    once = _Attempts(_db_error("55P03"))
    assert await uow_module._within_limits("脚本", once) == "done"
    assert once.calls == 2


async def test_repeated_lock_conflict_becomes_chinese_error() -> None:
    once = _Attempts(_db_error("40P01"), _db_error("55P03"))
    with pytest.raises(DatabaseTimeoutError) as caught:
        await uow_module._within_limits("脚本", once)
    assert once.calls == 2
    assert caught.value.status_code == 503
    assert caught.value.details == {"reason": "lock_timeout"}
    assert caught.value.message == "数据库繁忙：等待数据锁超时，请稍后重试"
    assert isinstance(caught.value.__cause__, DBAPIError)


@pytest.mark.parametrize(
    "error",
    [
        _db_error("57014"),
        _db_error("25P03"),
        PoolTimeoutError("满"),
        uow_module._TransactionDeadline(),
    ],
)
async def test_other_limits_fail_without_retry(error: Exception) -> None:
    once = _Attempts(error)
    with pytest.raises(DatabaseTimeoutError) as caught:
        await uow_module._within_limits("脚本", once)
    assert once.calls == 1
    # 消息与详情只有中文文案与原因，不带 SQL、参数或连接信息。
    assert "SELECT" not in caught.value.message
    assert set(caught.value.details) == {"reason"}


def test_database_timeout_is_not_a_business_error() -> None:
    """按业务错误改写或归类的处理（except AgentException）不会接住数据库时限。"""
    error = DatabaseTimeoutError("数据库繁忙：语句执行超时，请稍后重试", {"reason": "statement_timeout"})
    assert not isinstance(error, AgentException)
    assert str(error) == error.message


def test_turn_failure_shows_database_timeout_message_as_retriable() -> None:
    error = DatabaseTimeoutError("数据库繁忙：等待数据锁超时，请稍后重试", {"reason": "lock_timeout"})
    info = turn_failure_info(error)
    assert (info.message, info.retriable, info.fatal) == (error.message, True, True)


async def test_unknown_database_errors_pass_through_untouched() -> None:
    error = _db_error(None)
    once = _Attempts(error)
    with pytest.raises(DBAPIError) as caught:
        await uow_module._within_limits("脚本", once)
    assert caught.value is error
    assert once.calls == 1


# ---------- 测试引擎与生产同源 ----------


def test_tests_build_async_engines_only_through_pg_engine() -> None:
    """tests/ 里直接 create_async_engine 会绕开生产的连接参数，测试连接就不受数据库时限约束。

    迁移漂移检查（test_migration_drift_pg）用同步引擎比对表结构，与 alembic 一样不受这组时限约束，不在此列。
    """
    allowed = _TESTS / "fixtures" / "pg_engine.py"
    offenders: list[str] = []
    for path in sorted(_TESTS.rglob("*.py")):
        if path == allowed:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if name == "create_async_engine":
                offenders.append(f"{path.relative_to(_TESTS)}:{node.lineno}")
    assert offenders == [], f"测试引擎须经 tests/fixtures/pg_engine.py 建：{offenders}"
