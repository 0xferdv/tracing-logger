"""2026-12-06 并发、生命周期与原生/回退一致性回归用例."""

from __future__ import annotations

import asyncio
import gc
import json
import os
import sys
import threading
import time
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl
from tracing_logger import lock as lock_module
from tracing_logger import registry as registry_module
from tracing_logger import sink as sink_module
from tracing_logger.rotation import SizeRotation, TimeRotation


@pytest.fixture(autouse=True)
def clean_logging():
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


def _arm(tmp_path: Path) -> None:
    tl.setup_logging(_config(tmp_path, "default"))


@pytest.mark.parametrize("color", [False, True])
def test_file_sink_write_block_preserves_empty_records(tmp_path, color):
    path = tmp_path / f"block-{color}.log"
    sink = tl.FileSink(path, color=color)
    sink.write_block(tl.INFO, "\n")
    sink.close()
    assert path.read_bytes() in (b"\n\n", b"\r\n\r\n")


def test_console_sink_write_block_preserves_empty_records():
    class Capture:
        def __init__(self) -> None:
            self.parts: list[str] = []

        def write(self, text: str) -> None:
            self.parts.append(text)

        def flush(self) -> None:
            pass

    stream = Capture()
    tl.ConsoleSink(stream=stream, color=False).write_block(tl.INFO, "\n")
    assert "".join(stream.parts) == "\n\n"


def test_explicit_started_at_is_not_overwritten_by_existing_file(tmp_path):
    path = tmp_path / "explicit.log"
    path.write_text("existing\n", encoding="utf-8")
    rotation = TimeRotation("S", started_at=time.time() - 30)
    expected = rotation.rollover_at
    sink = tl.FileSink(path, rotation=rotation)
    try:
        assert sink._native is None
        assert sink._impl is not None
        assert rotation.rollover_at == expected
    finally:
        sink.close()


def test_surrogate_extra_key_is_escaped_in_json(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-surrogate-key",
        files=True,
        when=None,
        json=True,
    )
    tl.setup_logging(config)
    log = tl.get_logger("json-surrogate-key")
    log.info("ok", extra={"bad\ud800key": "value"})
    assert log.flush(timeout=10)
    payload = json.loads(config.file_path("json-surrogate-key").read_text(encoding="utf-8"))
    assert payload["bad\\ud800key"] == "value"
    assert log.health()["format_failures"] == 0


def test_custom_level_name_changes_are_visible_immediately(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="level-cache",
        files=True,
        when=None,
        fmt="%(levelname)s:%(message)s",
    )
    tl.setup_logging(config)
    log = tl.get_logger("level-cache")
    tl.addLevelName(25, "BEFORE")
    log.log(25, "one")
    assert log.flush(timeout=10)
    tl.addLevelName(25, "AFTER")
    log.log(25, "two")
    assert log.flush(timeout=10)
    assert config.file_path("level-cache").read_text(encoding="utf-8").splitlines() == [
        "BEFORE:one",
        "AFTER:two",
    ]


def test_native_file_sink_honors_encoding_errors(tmp_path):
    preserved = tmp_path / "preserved.log"
    sink = tl.FileSink(preserved)
    sink.write("A\ud800B")
    sink.close()
    assert b"A\\ud800B" in preserved.read_bytes()

    strict_path = tmp_path / "strict.log"
    strict = tl.FileSink(strict_path, encoding_errors="strict")
    try:
        with pytest.raises(UnicodeEncodeError):
            strict.write("A\ud800B")
    finally:
        strict.close()


def test_non_utf8_error_handler_uses_python_fallback(tmp_path):
    path = tmp_path / "surrogateescape.log"
    sink = tl.FileSink(path, encoding_errors="surrogateescape")
    assert sink._native is None
    sink.write("A\udcffB")
    sink.close()
    assert b"A\xffB" in path.read_bytes()


def test_utf8_sig_size_accounting_does_not_rotate_early(tmp_path):
    path = tmp_path / "bom.log"
    sink = tl.FileSink(
        path,
        encoding="utf-8-sig",
        rotation=SizeRotation(max_bytes=160, keep=3),
        flush_each=False,
    )
    for _ in range(40):
        sink.write("x")
    sink.close()
    assert sink.rollover_count == 0
    assert path.stat().st_size < 160


def test_utf8_sig_append_does_not_count_a_second_bom(tmp_path):
    path = tmp_path / "bom-append.log"
    path.write_bytes(b"existing\n")
    sink = tl.FileSink(
        path,
        encoding="utf-8-sig",
        rotation=SizeRotation(max_bytes=13, keep=3),
    )
    sink.write("x")
    sink.close()
    assert sink.rollover_count == 0
    assert path.read_bytes() == b"existing\nx" + os.linesep.encode("ascii")


def test_stateful_encoding_size_accounting_does_not_rotate_early(tmp_path):
    path = tmp_path / "stateful.log"
    sink = tl.FileSink(
        path,
        encoding="utf-16",
        rotation=SizeRotation(max_bytes=24, keep=3),
        flush_each=False,
    )
    for text in ("a", "b", "c"):
        sink.write(text)
    sink.close()
    assert sink.rollover_count == 0
    assert path.stat().st_size < 24


def test_zero_size_archive_is_ignored():
    rotation = SizeRotation(max_bytes=64, keep=2)
    zero = Path("app.log.0")
    assert rotation._index_of(zero) is None
    assert rotation._index_of(Path("app.log.0.gz")) is None


def test_direct_instance_lock_release_updates_registry(tmp_path):
    path = tmp_path / "direct.lock"
    lock = lock_module.acquire_instance_lock(path)
    assert lock.held
    lock.release()
    assert path not in lock_module.held_locks()
    assert lock_module._HELD_COUNTS.get(lock_module._key(path)) is None


def test_shared_instance_lock_handles_release_independently(tmp_path):
    """重复释放一个共享句柄不能提前放掉另一个持有者的锁."""
    path = tmp_path / "shared.lock"
    first = lock_module.acquire_instance_lock(path)
    second = lock_module.acquire_instance_lock(path)

    first.release()
    first.release()

    assert second.held
    assert path in lock_module.held_locks()
    third = lock_module.acquire_instance_lock(path)
    assert third.held
    second.release()
    assert third.held
    assert path in lock_module.held_locks()
    third.release()
    assert path not in lock_module.held_locks()


def test_release_all_does_not_invert_lock_order(tmp_path, monkeypatch):
    """批量释放先摘账本再放 raw lock，不能持全局锁等待路径锁."""
    path = tmp_path / "release-all.lock"
    lock_module.acquire_instance_lock(path)
    key = lock_module._key(path)
    key_lock = lock_module._key_lock(key)
    guard_released = threading.Event()
    real_guard = lock_module._HELD_GUARD

    class ObservedGuard:
        def __enter__(self):
            real_guard.acquire()
            return self

        def __exit__(self, exc_type, exc, tb):
            real_guard.release()
            guard_released.set()

    monkeypatch.setattr(lock_module, "_HELD_GUARD", ObservedGuard())
    key_lock.acquire()
    thread = threading.Thread(target=lock_module.release_all_instance_locks)
    thread.start()
    try:
        # 旧实现会在 ObservedGuard 内调用 lock.release()，因此永远等不到这里的退出事件.
        assert guard_released.wait(1)
    finally:
        key_lock.release()
        thread.join(timeout=5)
        lock_module._release_key_lock(key, key_lock)
    assert not thread.is_alive()
    assert path not in lock_module.held_locks()


def test_temp_cleanup_preserves_other_loggers_purge_files(tmp_path, monkeypatch):
    path = tmp_path / "app.log"
    sink = tl.FileSink(path, color=True)
    own = tmp_path / ".app.log.1.123.0.purging"
    other = tmp_path / ".other.log.1.123.0.purging"
    own.write_bytes(b"own")
    other.write_bytes(b"other")
    old = time.time() - 7200
    os.utime(own, (old, old))
    os.utime(other, (old, old))

    class FixedClock:
        """固定推进后的时钟，避免依赖真实墙钟与机器 uptime."""

        def monotonic(self) -> float:
            # 远大于 60s 节流窗口，保证本轮一定真正扫描目录.
            return 1_000.0

        def time(self) -> float:
            # 截止时间 = 固定时钟 - 1 小时 = old + 3600，两个文件的 mtime 都判为过期.
            return old + 7200

    try:
        with monkeypatch.context() as patch:
            patch.setattr(sink_module, "time", FixedClock())
            sink._impl._cleanup_temps()
        assert not own.exists()
        assert other.exists()
    finally:
        sink.close()


class _BlockingSink:
    matches_all_levels = True

    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()

    def matches(self, level_no: int) -> bool:
        return True

    def write(self, text: str) -> None:
        self.started.set()
        self.release.wait(10)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


def test_runtime_shutdown_timeout_keeps_path_reserved(tmp_path):
    sink = _BlockingSink()
    config = _config(tmp_path, "scope", files=True, sinks=(sink,), fmt="%(message)s")
    runtime = tl.Runtime(config)
    log = runtime.logger()
    log.info("blocked")
    assert sink.started.wait(5)
    try:
        assert not runtime.shutdown(timeout=0)
        other = tl.Runtime(
            _config(tmp_path, "scope", files=True, sinks=(tl.NullSink(),))
        )
        with pytest.raises(RuntimeError, match="conflicts"):
            other.logger()
    finally:
        sink.release.set()

    del runtime
    gc.collect()
    # finalizer 先停旧 writer，再释放路径；之后同路径才能安全重建.
    other.logger()
    other.shutdown(timeout=10)
    assert log.health()["pending"] == 0


def test_global_shutdown_timeout_keeps_path_reserved(tmp_path):
    """全局 shutdown 超时后，旧 writer 未停时同路径仍不能交给新 Runtime."""
    _arm(tmp_path)
    path = tmp_path / "global-timeout.log"
    sink = _BlockingSink()
    config = _config(
        tmp_path,
        "global-timeout",
        sinks=(tl.FileSink(path, flush_each=True), sink),
        fmt="%(message)s",
    )
    log = tl.get_logger("global-timeout", config=config)
    log.info("blocked")
    assert sink.started.wait(5)
    try:
        assert not tl.shutdown(timeout=0)
        other = tl.Runtime(
            _config(
                tmp_path,
                "reuse",
                sinks=(tl.FileSink(path, flush_each=True),),
                fmt="%(message)s",
            )
        )
        with pytest.raises(RuntimeError, match="conflicts"):
            other.logger()
    finally:
        sink.release.set()

    assert tl.shutdown(timeout=10)
    other.logger()
    other.shutdown(timeout=10)


def test_global_shutdown_base_exception_keeps_lifecycle_ledger(
    tmp_path, monkeypatch
):
    """关停等待被 KeyboardInterrupt 打断时，路径与待重试运行时不能丢失."""
    _arm(tmp_path)
    path = tmp_path / "interrupted-shutdown.log"
    config = _config(
        tmp_path,
        "interrupted-shutdown",
        sinks=(tl.FileSink(path),),
        fmt="%(message)s",
    )
    tl.get_logger("interrupted-shutdown", config=config)

    with monkeypatch.context() as patch:
        def interrupt_stop(*_args, **_kwargs):
            raise KeyboardInterrupt

        patch.setattr(registry_module, "_stop_runtimes", interrupt_stop)
        with pytest.raises(KeyboardInterrupt):
            tl.shutdown(timeout=0)

    other = tl.Runtime(
        _config(
            tmp_path,
            "reuse",
            sinks=(tl.FileSink(path),),
            fmt="%(message)s",
        )
    )
    with pytest.raises(RuntimeError, match="conflicts"):
        other.logger()
    other.shutdown(timeout=10)
    assert tl.shutdown(timeout=10)


def test_prune_same_name_cannot_reuse_path_until_old_writer_stops(
    tmp_path, monkeypatch
):
    _arm(tmp_path)
    path = tmp_path / "same.log"
    config = _config(tmp_path, "same", sinks=(tl.FileSink(path),), fmt="%(message)s")
    tl.get_logger("same", config=config)

    entered = threading.Event()
    release = threading.Event()
    original_stop = registry_module._stop_runtimes

    def blocking_stop(runtimes, timeout):
        entered.set()
        release.wait(5)
        return original_stop(runtimes, timeout)

    monkeypatch.setattr(registry_module, "_stop_runtimes", blocking_stop)
    removed: list[tuple[str, ...]] = []
    thread = threading.Thread(
        target=lambda: removed.append(
            tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1)
        )
    )
    thread.start()
    assert entered.wait(5)
    try:
        with pytest.raises(RuntimeError, match="conflicts"):
            tl.get_logger("same", config=config)
    finally:
        release.set()
        thread.join(timeout=10)
    assert not thread.is_alive()
    assert removed == [("same",)]
    assert tl.get_logger("same", config=config).name == "same"


def test_async_control_uses_dedicated_executor_when_default_is_saturated(tmp_path):
    _arm(tmp_path)
    log = tl.get_logger("async-control", config=_config(tmp_path, "async-control"))
    started = threading.Event()
    release = threading.Event()

    def block_default_executor() -> None:
        started.set()
        release.wait(10)

    async def main() -> None:
        loop = asyncio.get_running_loop()
        pool = ThreadPoolExecutor(max_workers=1)
        loop.set_default_executor(pool)
        blocker = loop.run_in_executor(None, block_default_executor)
        try:
            while not started.is_set():
                await asyncio.sleep(0.01)
            assert await asyncio.wait_for(log.aflush(timeout=2), timeout=3)
            assert await asyncio.wait_for(tl.ashutdown(timeout=2), timeout=3)
        finally:
            release.set()
            await blocker
            pool.shutdown(wait=True)

    asyncio.run(main())


def test_runtime_does_not_create_async_executor_after_shutdown(tmp_path):
    runtime = tl.Runtime(_config(tmp_path, "closed-async"))
    asyncio.run(runtime._offload_async_log(lambda: None))
    assert runtime._async_executor is not None
    assert runtime.shutdown(timeout=10)
    asyncio.run(runtime._offload_async_log(lambda: None))
    assert runtime._async_executor is None
