"""Logger 硬上限与空闲回收.

覆盖 S2 的资源有界策略：动态 logger 名不能把进程逼到 OOM/线程耗尽；
空闲且已无调用方引用的 logger 可以被回收，且回收不破坏其他 logger 的
路径占用与单实例锁.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl
from tracing_logger import registry as registry_module
from tracing_logger.lock import held_locks


@pytest.fixture(autouse=True)
def clean_logging():
    """每个用例前后重置全局注册表与 logger 硬上限."""
    tl.shutdown(timeout=10)
    tl.set_logger_limit(None)
    yield
    tl.shutdown(timeout=10)
    tl.set_logger_limit(None)


def _config(tmp_path: Path, name: str, **overrides) -> tl.LoggerConfig:
    options = {
        "base_path": tmp_path,
        "name": name,
        "files": False,
        "console": False,
        "when": None,
        "sinks": (tl.NullSink(),),
    }
    options.update(overrides)
    return tl.LoggerConfig(**options)


def _arm(tmp_path: Path) -> None:
    """shutdown 之后重新启用注册表；否则 get_logger 只会返回 stderr 兜底对象."""
    tl.setup_logging(_config(tmp_path, "default"))


def test_logger_limit_rejects_new_names_but_keeps_existing(tmp_path):
    """达到上限后只拒绝新名字；已存在的 logger 与同名调用不受影响."""
    _arm(tmp_path)
    tl.set_logger_limit(2)
    first = tl.get_logger("limit-a", config=_config(tmp_path, "limit-a"))
    tl.get_logger("limit-b", config=_config(tmp_path, "limit-b"))

    with pytest.raises(RuntimeError, match="logger limit reached"):
        tl.get_logger("limit-c", config=_config(tmp_path, "limit-c"))

    assert tl.get_logger("limit-a") is first
    assert {log.name for log in tl.loggers()} == {"limit-a", "limit-b"}


def test_logger_limit_failure_releases_instance_lock_and_runtime(tmp_path):
    """被上限拒绝的初始化不能留下单实例锁或运行中的写线程."""
    _arm(tmp_path)
    tl.set_logger_limit(1)
    lock_target = tmp_path / "rejected.log"
    config = _config(
        tmp_path,
        "limit-d",
        instance_lock=True,
        sinks=(tl.FileSink(lock_target),),
    )
    tl.get_logger("limit-d", config=_config(tmp_path, "limit-d"))
    with pytest.raises(RuntimeError, match="logger limit reached"):
        tl.get_logger("limit-e", config=config)

    expected_lock = lock_target.parent / (lock_target.name + ".lock")
    assert expected_lock not in held_locks()
    assert [log.name for log in tl.loggers()] == ["limit-d"]


def test_limit_rejection_happens_before_building_the_runtime(tmp_path, monkeypatch):
    """上限必须在创建运行时之前拒绝，不能先起写线程再停掉."""
    _arm(tmp_path)
    tl.set_logger_limit(1)
    tl.get_logger("early-a", config=_config(tmp_path, "early-a"))

    def fail_build(*_args, **_kwargs):
        raise AssertionError("runtime must not be built for a rejected logger")

    monkeypatch.setattr(registry_module, "_build_entry", fail_build)
    with pytest.raises(RuntimeError, match="logger limit reached"):
        tl.get_logger("early-b", config=_config(tmp_path, "early-b"))


def test_path_conflict_rejection_happens_before_building_the_runtime(
    tmp_path, monkeypatch
):
    """路径冲突同样先占位再构建，拒绝路径不应启动写线程."""
    _arm(tmp_path)
    path = tmp_path / "early-shared.log"
    tl.get_logger(
        "early-c",
        config=_config(tmp_path, "early-c", sinks=(tl.FileSink(path),)),
    )

    def fail_build(*_args, **_kwargs):
        raise AssertionError("runtime must not be built for a rejected logger")

    monkeypatch.setattr(registry_module, "_build_entry", fail_build)
    with pytest.raises(RuntimeError, match="conflicts"):
        tl.get_logger(
            "early-d",
            config=_config(tmp_path, "early-d", sinks=(tl.FileSink(path),)),
        )


def test_hardlinked_paths_are_rejected(tmp_path):
    """两个不同路径指向同一 inode 时也必须拒绝（硬链接绕过字符串比较）."""
    _arm(tmp_path)
    original = tmp_path / "hard-a.log"
    original.write_text("", encoding="utf-8")
    link = tmp_path / "hard-b.log"
    try:
        link.hardlink_to(original)
    except (OSError, NotImplementedError):
        pytest.skip("filesystem does not support hard links")

    tl.get_logger(
        "hard-a",
        config=_config(tmp_path, "hard-a", sinks=(tl.FileSink(original),)),
    )
    with pytest.raises(RuntimeError, match="hard link"):
        tl.get_logger(
            "hard-b",
            config=_config(tmp_path, "hard-b", sinks=(tl.FileSink(link),)),
        )


def test_prune_timeout_argument_is_validated(tmp_path):
    """关停预算参数必须是非负数；默认值与 shutdown_timeout 对齐."""
    _arm(tmp_path)
    with pytest.raises(ValueError, match="timeout"):
        tl.prune_idle_loggers(timeout=-1)
    assert tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, timeout=0) == ()


def test_set_logger_limit_validates_and_none_rereads_environment(monkeypatch):
    """`set_logger_limit` 拒绝非正整数；`None` 重新读取环境变量."""
    for invalid in (0, -1, True, "3", 1.5):
        with pytest.raises(ValueError):
            tl.set_logger_limit(invalid)

    monkeypatch.setenv("TRACING_LOGGER_MAX_LOGGERS", "7")
    tl.set_logger_limit(None)
    assert registry_module._LOGGER_LIMIT == 7

    monkeypatch.setenv("TRACING_LOGGER_MAX_LOGGERS", "not-a-number")
    tl.set_logger_limit(None)
    assert registry_module._LOGGER_LIMIT == 4096

    monkeypatch.setenv("TRACING_LOGGER_MAX_LOGGERS", "0")
    tl.set_logger_limit(None)
    assert registry_module._LOGGER_LIMIT == 4096


def test_prune_reclaims_unreferenced_logger_and_remembers_config(tmp_path):
    """无外部引用的空闲 logger 被回收；同名重建沿用原输出目标."""
    _arm(tmp_path)
    log_path = tmp_path / "remembered.log"
    config = _config(
        tmp_path,
        "prune-a",
        fmt="%(message)s",
        sinks=(tl.FileSink(log_path),),
    )
    tl.get_logger("prune-a", config=config)
    assert tl.flush(timeout=10)

    removed = tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1)

    assert removed == ("prune-a",)
    assert tl.loggers() == ()
    assert log_path not in {handler.sink.path for handler in tl.get_handlers("prune-a")}

    rebuilt = tl.get_logger("prune-a")
    rebuilt.info("after rebuild")
    assert tl.flush(timeout=10)
    assert log_path.read_text(encoding="utf-8").splitlines() == ["after rebuild"]


def test_prune_skips_logger_with_live_reference(tmp_path):
    """调用方仍持有 Logger 时不能回收：写线程会被突然停掉."""
    _arm(tmp_path)
    log = tl.get_logger("prune-b", config=_config(tmp_path, "prune-b"))
    assert tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0) == ()
    assert [item.name for item in tl.loggers()] == ["prune-b"]

    log.info("still alive")
    assert tl.flush(timeout=10)


def test_prune_does_not_release_other_loggers_locks_or_paths(tmp_path):
    """回收一个 logger 后，另一个 logger 的锁与路径占用保持不变."""
    _arm(tmp_path)
    first_path = tmp_path / "first.log"
    second_path = tmp_path / "second.log"
    first_config = _config(
        tmp_path, "prune-c", instance_lock=True, sinks=(tl.FileSink(first_path),)
    )
    second_config = _config(
        tmp_path, "prune-d", instance_lock=True, sinks=(tl.FileSink(second_path),)
    )
    tl.get_logger("prune-c", config=first_config)
    second = tl.get_logger("prune-d", config=second_config)

    assert tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1) == (
        "prune-c",
    )
    assert [item.name for item in tl.loggers()] == ["prune-d"]

    first_lock = first_path.parent / (first_path.name + ".lock")
    second_lock = second_path.parent / (second_path.name + ".lock")
    held = held_locks()
    assert first_lock not in held
    assert second_lock in held

    # 已回收的路径可以立刻被新 logger 占用；另一个路径仍然冲突.
    tl.get_logger(
        "prune-e",
        config=_config(
            tmp_path, "prune-e", instance_lock=True, sinks=(tl.FileSink(first_path),)
        ),
    )
    with pytest.raises(RuntimeError, match="conflicts"):
        tl.get_logger(
            "prune-f",
            config=_config(
                tmp_path, "prune-f", instance_lock=True, sinks=(tl.FileSink(second_path),)
            ),
        )
    second.info("still writable")
    assert tl.flush(timeout=10)


def test_prune_validates_arguments(tmp_path):
    """负的空闲/年龄/数量参数是调用错误，必须显式报出来."""
    with pytest.raises(ValueError):
        tl.prune_idle_loggers(idle_seconds=-1)
    with pytest.raises(ValueError):
        tl.prune_idle_loggers(min_age_seconds=-1)
    with pytest.raises(ValueError):
        tl.prune_idle_loggers(limit=-1)


def test_prune_base_exception_restores_registry_entry(tmp_path, monkeypatch):
    """回收等待被 KeyboardInterrupt 打断时，已摘除的条目必须放回注册表."""
    _arm(tmp_path)
    path = tmp_path / "interrupted-prune.log"
    config = _config(
        tmp_path,
        "interrupted-prune",
        sinks=(tl.FileSink(path),),
        fmt="%(message)s",
    )
    tl.get_logger("interrupted-prune", config=config)
    entry = registry_module._REGISTRY["interrupted-prune"]

    with monkeypatch.context() as patch:
        def interrupt_stop(*_args, **_kwargs):
            raise KeyboardInterrupt

        patch.setattr(registry_module, "_stop_runtimes", interrupt_stop)
        with pytest.raises(KeyboardInterrupt):
            tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1)

    assert registry_module._REGISTRY.get("interrupted-prune") is entry
    assert tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1) == (
        "interrupted-prune",
    )


def test_fork_config_snapshot_preserves_instance_lock(tmp_path):
    """fork 配置快照不能静默关闭父进程明确要求的单实例锁."""
    _arm(tmp_path)
    path = tmp_path / "fork-locked.log"
    config = _config(
        tmp_path,
        "fork-locked",
        instance_lock=True,
        sinks=(tl.FileSink(path),),
    )
    tl.get_logger("fork-locked", config=config)

    snapshot = registry_module._fork_configs_snapshot()

    assert snapshot["fork-locked"].instance_lock is True


def test_fork_config_snapshot_includes_pruned_config(tmp_path):
    """已 prune logger 的输出目标也必须随 fork 快照继承."""
    _arm(tmp_path)
    path = tmp_path / "fork-pruned.log"
    config = _config(
        tmp_path,
        "fork-pruned",
        sinks=(tl.FileSink(path),),
        fmt="%(message)s",
    )
    tl.get_logger("fork-pruned", config=config)
    assert tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1) == (
        "fork-pruned",
    )

    snapshot = registry_module._fork_configs_snapshot()

    assert snapshot["fork-pruned"] == config


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_fork_child_keeps_instance_lock_enabled(tmp_path):
    """子进程重建同名 logger 必须重新抢锁，不能绕过父进程的跨进程互斥."""
    _arm(tmp_path)
    path = tmp_path / "fork-child-locked.log"
    config = _config(
        tmp_path,
        "fork-child-locked",
        instance_lock=True,
        sinks=(tl.FileSink(path),),
    )
    tl.get_logger("fork-child-locked", config=config)

    pid = os.fork()
    if pid == 0:  # pragma: no cover - 子进程分支
        try:
            tl.get_logger("fork-child-locked")
        except tl.InstanceLockedError:
            os._exit(0)
        except BaseException:
            os._exit(2)
        os._exit(1)

    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_fork_child_reuses_pruned_config(tmp_path):
    """子进程重建已 prune 的同名 logger 时仍写入原文件."""
    _arm(tmp_path)
    path = tmp_path / "fork-child-pruned.log"
    config = _config(
        tmp_path,
        "fork-child-pruned",
        sinks=(tl.FileSink(path, flush_each=True),),
        fmt="%(message)s",
    )
    tl.get_logger("fork-child-pruned", config=config)
    assert tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1) == (
        "fork-child-pruned",
    )

    pid = os.fork()
    if pid == 0:  # pragma: no cover - 子进程分支
        try:
            child = tl.get_logger("fork-child-pruned")
            child.info("from-child")
            os._exit(0 if child.flush(timeout=10) else 1)
        except BaseException:
            os._exit(2)

    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    assert path.read_text(encoding="utf-8").splitlines() == ["from-child"]
