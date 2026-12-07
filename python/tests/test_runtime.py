"""显式 Runtime 的隔离生命周期.

覆盖 S5：Runtime 自己管理 logger 表、写线程、路径占用与单实例锁；
全局 setup/shutdown 不影响它，它关停时也不误伤全局 logger；
同一份日志文件在同一进程内仍然只允许一个写入者.
"""

from __future__ import annotations

import asyncio
import gc
import os
import sys
import threading
import time
import weakref
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl
from tracing_logger import lock as lock_module
from tracing_logger import registry as registry_module
from tracing_logger import runtime as runtime_module


@pytest.fixture(autouse=True)
def clean_logging():
    """每个用例前后重置全局注册表；Runtime 实例由用例自己关停."""
    tl.shutdown(timeout=10)
    yield
    tl.shutdown(timeout=10)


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


def _file_config(tmp_path: Path, name: str, path: Path, **overrides) -> tl.LoggerConfig:
    options = {
        "fmt": "%(message)s",
        "sinks": (tl.FileSink(path, flush_each=True),),
    }
    options.update(overrides)
    return _config(tmp_path, name, **options)


def _arm(tmp_path: Path) -> None:
    """shutdown 之后重新启用全局注册表."""
    tl.setup_logging(_config(tmp_path, "default"))


def test_runtime_is_isolated_from_global_registry(tmp_path):
    """Runtime 的 logger 不进全局表，全局 shutdown 也不停它的写线程."""
    _arm(tmp_path)
    log_path = tmp_path / "scoped.log"
    runtime = tl.Runtime(_file_config(tmp_path, "scoped", log_path))
    log = runtime.logger()
    log.info("before-global-shutdown")
    assert runtime.flush(timeout=10)

    assert tl.loggers() == ()
    assert tl.shutdown(timeout=10)

    log.info("after-global-shutdown")
    assert runtime.flush(timeout=10)
    assert runtime.shutdown(timeout=10)

    lines = log_path.read_text(encoding="utf-8").splitlines()
    assert lines == ["before-global-shutdown", "after-global-shutdown"]


def test_runtime_shutdown_releases_own_paths_only(tmp_path):
    """Runtime 关停释放自己的路径占用与锁，全局 logger 不受影响."""
    _arm(tmp_path)
    global_path = tmp_path / "global.log"
    scoped_path = tmp_path / "scoped.log"
    global_log = tl.get_logger(
        "global",
        config=_file_config(tmp_path, "global", global_path, instance_lock=True),
    )
    runtime = tl.Runtime(
        _file_config(tmp_path, "scoped", scoped_path, instance_lock=True)
    )
    runtime.logger()
    assert runtime.shutdown(timeout=10)

    # 全局 logger 仍然可写，路径占用没有被动过.
    global_log.info("global-alive")
    assert tl.flush(timeout=10)
    assert global_path.read_text(encoding="utf-8").splitlines() == ["global-alive"]

    # Runtime 释放的路径可以被新的全局 logger 占用.
    tl.get_logger(
        "reuse",
        config=_file_config(tmp_path, "reuse", scoped_path, instance_lock=True),
    )


def test_runtime_context_manager_closes_scope(tmp_path):
    """`with Runtime(...)` 退出后实例关闭，重复 shutdown 幂等返回 True."""
    with tl.Runtime(_config(tmp_path, "scope")) as runtime:
        log = runtime.logger("worker")
        log.info("inside")
        assert runtime.loggers() == (log,)
        assert len(runtime) == 1
    assert runtime.closed
    with pytest.raises(RuntimeError, match="shut down"):
        runtime.logger("worker")
    assert runtime.shutdown(timeout=10)


def test_runtime_rejects_duplicate_file_paths_everywhere(tmp_path):
    """同一份日志文件不能被两个写入者同时打开（全局或不同 Runtime）."""
    _arm(tmp_path)
    path = tmp_path / "shared.log"
    tl.get_logger("global", config=_file_config(tmp_path, "global", path))

    runtime = tl.Runtime(_config(tmp_path, "scope"))
    with pytest.raises(RuntimeError, match="conflicts"):
        runtime.logger("scoped", config=_file_config(tmp_path, "scoped", path))

    second = tl.Runtime(_config(tmp_path, "scope2"))
    with pytest.raises(RuntimeError, match="conflicts"):
        second.logger("scoped2", config=_file_config(tmp_path, "scoped2", path))

    # 同一个 Runtime 内两个名字也不能写同一份文件.
    with pytest.raises(RuntimeError, match="conflicts"):
        runtime.logger("sibling", config=_file_config(tmp_path, "sibling", path))

    assert runtime.loggers() == ()
    assert second.loggers() == ()
    runtime.shutdown(timeout=10)
    second.shutdown(timeout=10)


def test_runtime_max_loggers_is_per_instance(tmp_path):
    """实例上限只约束本 Runtime；不同实例各自计数."""
    runtime = tl.Runtime(_config(tmp_path, "scope"), max_loggers=1)
    runtime.logger("first")
    with pytest.raises(RuntimeError, match="runtime logger limit"):
        runtime.logger("second")

    other = tl.Runtime(_config(tmp_path, "scope2"), max_loggers=1)
    other.logger("first")
    assert len(runtime) == 1
    assert len(other) == 1
    runtime.shutdown(timeout=10)
    other.shutdown(timeout=10)


def test_runtime_rejects_invalid_arguments(tmp_path):
    """配置类型与 max_loggers 在构造时校验."""
    with pytest.raises(TypeError):
        tl.Runtime(config="not-a-config")
    for invalid in (0, -1, True, 1.5, "4"):
        with pytest.raises(ValueError):
            tl.Runtime(max_loggers=invalid)


def test_runtime_child_logger_stays_in_same_scope(tmp_path):
    """`getChild` 在 Runtime 内派生，复制过滤器，且不进入全局表."""
    # 用默认文件布局（每个名字自己的文件）；固定 FileSink 路径的子 logger
    # 与父 logger 写同一份文件，本来就该冲突.
    runtime = tl.Runtime(_config(tmp_path, "svc", files=True))
    parent = runtime.logger()
    marker = object()
    parent.add_filter(marker)

    child = parent.getChild("worker")

    assert child.name == "svc.worker"
    assert child in runtime.loggers()
    assert marker in child.filters
    assert tl.loggers() == ()
    runtime.shutdown(timeout=10)


class _SlowSink:
    """写一条睡一小会儿的 sink，用来制造并发关停窗口."""

    def matches(self, level_no: int) -> bool:
        return True

    def write(self, text: str) -> None:
        time.sleep(0.01)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass

    def discard_after_fork(self) -> None:
        pass


def test_runtime_concurrent_shutdown_waits_for_the_first(tmp_path):
    """两个线程同时关停：后到者等真正停完，两者结果一致."""
    config = _config(tmp_path, "scope", sinks=(_SlowSink(),))
    runtime = tl.Runtime(config)
    log = runtime.logger()
    log.info("slow record")

    results: list[bool] = []
    barrier = threading.Barrier(2)

    def stop() -> None:
        barrier.wait()
        results.append(runtime.shutdown(timeout=10))

    threads = [threading.Thread(target=stop) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
        assert not thread.is_alive()
    assert results == [True, True]
    assert runtime.closed


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_runtime_is_discarded_in_fork_child(tmp_path):
    """fork 子进程不能复用父进程的 Runtime；父进程实例不受影响."""
    log_path = tmp_path / "forked-scope.log"
    runtime = tl.Runtime(_file_config(tmp_path, "forked", log_path))
    log = runtime.logger()
    log.info("parent-before")
    assert runtime.flush(timeout=10)

    pid = os.fork()
    if pid == 0:  # pragma: no cover - 子进程分支
        try:
            runtime.logger("child")
            os._exit(3)
        except RuntimeError:
            os._exit(0)
        except BaseException:
            os._exit(2)

    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0

    log.info("parent-after")
    assert runtime.flush(timeout=10)
    assert runtime.shutdown(timeout=10)
    assert log_path.read_text(encoding="utf-8").splitlines() == [
        "parent-before",
        "parent-after",
    ]


def test_runtime_gc_releases_paths_and_instance_locks(tmp_path):
    """忘记 shutdown 就被回收的 Runtime 必须释放路径占用与锁引用."""
    _arm(tmp_path)
    log_path = tmp_path / "gc-reclaim.log"
    runtime = tl.Runtime(
        _file_config(tmp_path, "gc-reclaim", log_path, instance_lock=True)
    )
    log = runtime.logger()
    log.info("before-gc")
    runtime.flush(timeout=10)
    del runtime
    gc.collect()

    assert not any(
        item.name == log_path.name + ".lock" for item in lock_module.held_locks()
    ), lock_module.held_locks()
    # 路径可以被新的写入者重新占用：旧写线程必须已经停止（不能双写）.
    reused = tl.get_logger(
        "gc-reclaim-reuse",
        config=_file_config(
            tmp_path, "gc-reclaim-reuse", log_path, instance_lock=True
        ),
    )
    reused.info("after-gc")
    assert tl.flush(timeout=10)
    assert "after-gc" in log_path.read_text(encoding="utf-8")
    # 仍被外部持有的旧 logger 不能悄悄回退到全局域.
    with pytest.raises(RuntimeError, match="destroyed"):
        log.getChild("child")


def test_runtime_child_after_shutdown_is_explicit_error(tmp_path):
    """Runtime 显式关停后，getChild 必须报错而不是落进全局注册表."""
    runtime = tl.Runtime(_config(tmp_path, "closed-scope", files=True))
    log = runtime.logger()
    assert runtime.shutdown(timeout=10)
    with pytest.raises(RuntimeError, match="shut down|does not belong"):
        log.getChild("child")
    assert tl.loggers() == ()


def test_runtime_async_logs_use_private_executor(tmp_path):
    """每个 Runtime 的异步执行器互相隔离，也不复用进程级 executor."""
    first = tl.Runtime(_config(tmp_path, "async-scope-a"))
    first_log = first.logger()
    asyncio.run(first_log.ainfo("first"))

    second = tl.Runtime(_config(tmp_path, "async-scope-b"))
    second_log = second.logger()
    asyncio.run(second_log.ainfo("second"))

    assert first._async_executor is not None
    assert second._async_executor is not None
    assert first._async_executor is not second._async_executor
    assert first._async_executor is not registry_module._ASYNC_EXECUTOR
    assert second._async_executor is not registry_module._ASYNC_EXECUTOR
    assert first.shutdown(timeout=10)
    assert second.shutdown(timeout=10)


def test_loggers_can_include_live_runtimes(tmp_path):
    """只读聚合入口能看到 Runtime 的 logger，但不改变隔离生命周期."""
    _arm(tmp_path)
    global_log = tl.get_logger(
        "agg-global", config=_config(tmp_path, "agg-global")
    )
    runtime = tl.Runtime(_config(tmp_path, "agg-runtime"))
    scoped_log = runtime.logger()

    assert tl.loggers() == (global_log,)
    assert set(tl.loggers(include_runtimes=True)) == {global_log, scoped_log}
    # 聚合视图不影响全局 shutdown 的隔离语义.
    assert tl.shutdown(timeout=10)
    assert not runtime.closed
    runtime.shutdown(timeout=10)


def test_runtime_shutdown_base_exception_preserves_reclaim_state(
    tmp_path, monkeypatch
):
    """关停被 KeyboardInterrupt 打断时不能撤销 GC 兜底或挂起后续等待者."""
    runtime = tl.Runtime(_config(tmp_path, "interrupted-scope"))
    runtime.logger()

    with monkeypatch.context() as patch:
        def interrupt_stop(*_args, **_kwargs):
            raise KeyboardInterrupt

        patch.setattr(registry_module, "_stop_runtimes", interrupt_stop)
        with pytest.raises(KeyboardInterrupt):
            runtime.shutdown(timeout=0)

    assert runtime._finalizer.alive
    assert runtime._shutdown_event.is_set()
    assert runtime._reclaim.runtimes
    del runtime
    gc.collect()


def test_runtime_weak_set_snapshot_is_serialized_with_add(tmp_path, monkeypatch):
    """Runtime 创建与弱集合快照互斥，避免并发迭代时集合大小变化."""
    iteration_started = threading.Event()
    resume_iteration = threading.Event()
    creator_finished = threading.Event()
    errors: list[BaseException] = []

    class PausingWeakSet(weakref.WeakSet):
        def __iter__(self):
            iteration_started.set()
            if not resume_iteration.wait(5):
                raise TimeoutError("test did not resume weak-set iteration")
            return super().__iter__()

    monkeypatch.setattr(runtime_module, "_RUNTIMES", PausingWeakSet())

    def snapshot() -> None:
        try:
            tl.loggers(include_runtimes=True)
        except BaseException as error:  # pragma: no cover - 失败时给断言用
            errors.append(error)

    def create_runtime() -> None:
        runtime = tl.Runtime(_config(tmp_path, "concurrent-scope"))
        runtime.shutdown(timeout=10)
        creator_finished.set()

    snapshot_thread = threading.Thread(target=snapshot)
    snapshot_thread.start()
    assert iteration_started.wait(5)
    creator_thread = threading.Thread(target=create_runtime)
    creator_thread.start()
    try:
        # 旧实现没有快照锁，创建线程会在迭代暂停期间直接修改 WeakSet.
        assert not creator_finished.wait(0.2)
    finally:
        resume_iteration.set()
        snapshot_thread.join(timeout=10)
        creator_thread.join(timeout=10)

    assert not snapshot_thread.is_alive()
    assert not creator_thread.is_alive()
    assert not errors
    assert creator_finished.is_set()
