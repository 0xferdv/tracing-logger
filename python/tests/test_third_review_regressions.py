"""第三轮 Python/PyO3 生命周期与回退路径回归用例。"""

from __future__ import annotations

import asyncio
import ast
import datetime
import functools
import os
import threading
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in __import__("sys").path:
    __import__("sys").path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl
import tracing_logger.lock as lock_module
import tracing_logger.registry as registry_module
import tracing_logger.sink as sink_module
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


class _Filter:
    def __init__(self) -> None:
        self.reject = True

    def filter(self, _record) -> bool:
        return not self.reject


class _CaptureSink:
    matches_all_levels = True

    def __init__(self) -> None:
        self.lines: list[str] = []

    def matches(self, _level_no: int) -> bool:
        return True

    def write(self, text: str) -> None:
        self.lines.append(text)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


class _GatedHandler(tl.Handler):
    """在 writer 读取过滤器快照后、发布 handler 前设置确定性屏障。"""

    __slots__ = (
        "_armed",
        "_gate",
        "_impl_sink",
        "_reads",
        "_snapshot_taken",
        "_allow_publish",
    )

    def __init__(
        self,
        name: str,
        sink,
        *,
        gate: threading.Event,
        snapshot_taken: threading.Event,
        allow_publish: threading.Event,
    ) -> None:
        object.__setattr__(self, "_armed", False)
        object.__setattr__(self, "_gate", gate)
        object.__setattr__(self, "_reads", 0)
        object.__setattr__(self, "_snapshot_taken", snapshot_taken)
        object.__setattr__(self, "_allow_publish", allow_publish)
        super().__init__(name, sink)
        object.__setattr__(self, "_armed", True)

    @property
    def sink(self):
        if not object.__getattribute__(self, "_armed"):
            return object.__getattribute__(self, "_impl_sink")
        reads = object.__getattribute__(self, "_reads")
        object.__setattr__(self, "_reads", reads + 1)
        if reads == 2:
            object.__getattribute__(self, "_snapshot_taken").set()
            assert object.__getattribute__(self, "_gate").wait(5)
        return object.__getattribute__(self, "_impl_sink")

    @sink.setter
    def sink(self, value) -> None:
        object.__setattr__(self, "_impl_sink", value)


def test_handler_add_filter_during_mount_refreshes_published_state(tmp_path):
    capture = _CaptureSink()
    gate = threading.Event()
    snapshot_taken = threading.Event()
    allow_publish = threading.Event()
    handler = _GatedHandler(
        "gated",
        capture,
        gate=gate,
        snapshot_taken=snapshot_taken,
        allow_publish=allow_publish,
    )
    runtime = tl.Runtime(_config(tmp_path, "mount-race"))
    log = runtime.logger()
    mounted: list[bool] = []
    thread = threading.Thread(target=lambda: mounted.append(log.add_handler(handler, timeout=5)))
    thread.start()
    try:
        assert snapshot_taken.wait(5)
        record_filter = _Filter()
        handler.addFilter(record_filter)
        gate.set()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert mounted == [True]
        log.info("must-be-filtered")
        assert log.flush(timeout=5)
        assert capture.lines == []
    finally:
        gate.set()
        thread.join(timeout=5)
        runtime.shutdown(timeout=10)


class _FlakyStream:
    def __init__(self, stream) -> None:
        self._stream = stream
        self.calls = 0

    def write(self, text: str):
        self.calls += 1
        if self.calls == 1:
            split = max(1, len(text) // 2)
            self._stream.write(text[:split])
            self._stream.flush()
            return split
        if self.calls == 2:
            raise OSError("injected replay failure")
        return self._stream.write(text)

    def __getattr__(self, name):
        return getattr(self._stream, name)


def test_missing_path_replay_retries_unwritten_suffix(tmp_path, monkeypatch):
    path = tmp_path / "replay.log"
    sink = tl.FileSink(path, color=True, flush_each=False, buffer_size=4096)
    sink.write("pending")
    impl = sink._impl
    assert impl is not None
    old_stream = impl._stream
    assert old_stream is not None
    old_stream.flush()
    old_stream.close()
    impl._stream = None
    path.unlink()
    impl._stream = _FlakyStream(
        open(path, "a", encoding="utf-8", errors=impl.encoding_errors)
    )

    # Windows 不允许 unlink 打开中的文件；先关闭旧句柄再模拟外部删除，
    # 直接驱动 unlink 检测后的同一重放入口.
    monkeypatch.setattr(impl, "_close_without_flush", lambda: None)
    monkeypatch.setattr(impl, "_open", lambda: None)
    monkeypatch.setattr(impl, "_sync_with_disk_locked", impl._reopen_missing_locked)
    try:
        with pytest.raises(OSError, match="injected replay failure"):
            sink.write("new")
        sink.write("new")
    finally:
        sink.close()
    assert path.read_text(encoding="utf-8") == "pending\nnew\n"


def test_rotation_batch_partial_success_is_not_repeated_to_stderr(
    tmp_path, monkeypatch, capsys
):
    path = tmp_path / "partial.log"
    sink = tl.FileSink(
        path,
        color=True,
        rotation=SizeRotation(max_bytes=1_000_000, keep=2),
        flush_each=False,
    )
    impl = sink._impl
    assert impl is not None
    original_write_one = impl._write_one
    calls = 0

    def flaky_write_one(text: str, **kwargs) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("injected second-record failure")
        original_write_one(text, **kwargs)

    monkeypatch.setattr(impl, "_write_one", flaky_write_one)
    runtime = tl.Runtime(
        _config(
            tmp_path,
            "partial-batch",
            sinks=(tl.Handler("file", sink),),
            fmt="%(message)s",
            producer_batching=True,
            producer_batch_size=8,
            producer_flush_interval_ms=1000.0,
        )
    )
    log = runtime.logger()
    try:
        log.info("first", log_batch=True)
        log.info("second", log_batch=True)
        assert log.flush(timeout=5)
        assert path.read_text(encoding="utf-8").splitlines() == ["first"]
        assert "first" not in capsys.readouterr().err
    finally:
        runtime.shutdown(timeout=10)


class _BlockingGate:
    def __init__(self) -> None:
        self.entered = threading.Event()

    async def acquire(self) -> None:
        self.entered.set()
        await asyncio.Event().wait()

    def release(self) -> None:
        pass


class _FakeExecutor:
    def __init__(self) -> None:
        self.gate = _BlockingGate()

    def submit(self, _fn, *_args, **_kwargs):
        raise AssertionError("a timed-out control call must not submit work")


class _ControlledGate:
    def __init__(self, entered: asyncio.Event, allow: asyncio.Event) -> None:
        self.entered = entered
        self.allow = allow

    async def acquire(self) -> None:
        self.entered.set()
        await self.allow.wait()

    def release(self) -> None:
        pass


class _ImmediateExecutor:
    def __init__(self, gate) -> None:
        self.gate = gate

    def submit(self, fn, *args, **kwargs):
        future = Future()
        try:
            future.set_result(fn(*args, **kwargs))
        except BaseException as error:
            future.set_exception(error)
        return future


@pytest.mark.parametrize("operation", ["logger_flush", "global_shutdown"])
def test_async_control_gate_wait_respects_caller_deadline(tmp_path, monkeypatch, operation):
    runtime = tl.Runtime(_config(tmp_path, f"deadline-{operation}"))
    log = runtime.logger()
    executor = _FakeExecutor()
    monkeypatch.setattr(registry_module, "_async_control_executor", lambda: executor)

    async def exercise() -> None:
        if operation == "logger_flush":
            await log.aflush(timeout=0.05)
        else:
            await tl.ashutdown(timeout=0.05)

    try:
        with pytest.raises(TimeoutError):
            asyncio.run(asyncio.wait_for(exercise(), timeout=1))
        assert executor.gate.entered.is_set()
    finally:
        runtime.shutdown(timeout=10)


@pytest.mark.parametrize("binding", ["keyword", "positional"])
def test_async_control_passes_remaining_budget_after_slot_wait(monkeypatch, binding):
    calls: list[float] = []

    def control(timeout):
        calls.append(timeout)
        return True

    clock = SimpleNamespace(now=100.0)
    monkeypatch.setattr(
        registry_module,
        "time",
        SimpleNamespace(monotonic=lambda: clock.now),
    )

    async def exercise() -> bool:
        entered = asyncio.Event()
        allow = asyncio.Event()
        executor = _ImmediateExecutor(_ControlledGate(entered, allow))
        monkeypatch.setattr(registry_module, "_async_control_executor", lambda: executor)
        if binding == "keyword":
            monkeypatch.setattr(registry_module, "flush", control)
            task = asyncio.create_task(tl.aflush(timeout=5.0))
        else:
            task = asyncio.create_task(
                registry_module._dispatch_async(functools.partial(control, 5.0))
            )
        await entered.wait()
        clock.now = 103.5
        allow.set()
        return await task

    assert asyncio.run(exercise()) is True
    assert calls == [1.5]


def test_async_control_zero_timeout_keeps_immediate_fast_path(monkeypatch):
    calls: list[float] = []

    def control(timeout):
        calls.append(timeout)
        return True

    async def exercise() -> bool:
        allow = asyncio.Event()
        allow.set()
        executor = _ImmediateExecutor(_ControlledGate(asyncio.Event(), allow))
        monkeypatch.setattr(registry_module, "_async_control_executor", lambda: executor)
        monkeypatch.setattr(registry_module, "flush", control)
        return await tl.aflush(timeout=0)

    clock = SimpleNamespace(now=10.0)
    monkeypatch.setattr(
        registry_module,
        "time",
        SimpleNamespace(monotonic=lambda: clock.now),
    )
    assert asyncio.run(exercise()) is True
    assert calls == [0.0]


@pytest.mark.parametrize("use_partial", [False, True])
def test_async_control_preserves_pending_without_timeout(monkeypatch, use_partial):
    pending = (
        functools.partial(lambda value: value, "ok")
        if use_partial
        else lambda: "ok"
    )

    class ImmediateGate:
        async def acquire(self) -> None:
            pass

        def release(self) -> None:
            pass

    executor = _ImmediateExecutor(ImmediateGate())
    monkeypatch.setattr(registry_module, "_async_control_executor", lambda: executor)
    result = asyncio.run(registry_module._offload_async_control(pending, timeout=1.0))
    assert result == "ok"


def test_direct_instance_lock_is_not_released_by_registry_path_release(tmp_path):
    path = tmp_path / "mixed.log"
    lock_path = tmp_path / "mixed.log.lock"
    direct = lock_module.acquire_instance_lock(lock_path)
    config = _config(
        tmp_path,
        "mixed",
        files=True,
        instance_lock=True,
        fmt="%(message)s",
    )
    tl.setup_logging(config)
    log = tl.get_logger("mixed")
    try:
        tl.release_instance_lock(lock_path)
        assert direct.held
        assert log.flush(timeout=5)
        assert tl.shutdown(timeout=10)
        assert direct.held
    finally:
        direct.release()
    assert not direct.held


class _FakeRawLock:
    shared_locked = False
    release_entered = threading.Event()
    allow_release = threading.Event()
    second_acquire_attempted = threading.Event()

    def __init__(self, _path: str) -> None:
        self.held = False

    def acquire(self) -> None:
        if type(self).shared_locked:
            type(self).second_acquire_attempted.set()
            raise lock_module.InstanceLockedError("busy")
        type(self).shared_locked = True
        self.held = True

    def release(self) -> None:
        type(self).release_entered.set()
        assert type(self).allow_release.wait(5)
        type(self).shared_locked = False
        self.held = False

    def close_after_fork(self) -> None:
        self.held = False


def test_release_all_blocks_new_acquire_until_raw_release_finishes(tmp_path, monkeypatch):
    _FakeRawLock.shared_locked = False
    _FakeRawLock.release_entered.clear()
    _FakeRawLock.allow_release.clear()
    _FakeRawLock.second_acquire_attempted.clear()
    monkeypatch.setattr(lock_module, "RawInstanceLock", _FakeRawLock)
    path = tmp_path / "release-all.lock"
    first = lock_module.acquire_instance_lock(path)
    assert first.held
    releasing = threading.Thread(target=lock_module.release_all_instance_locks)
    releasing.start()
    assert _FakeRawLock.release_entered.wait(5)
    acquired: list[object] = []
    errors: list[BaseException] = []

    def acquire() -> None:
        try:
            acquired.append(lock_module.acquire_instance_lock(path))
        except BaseException as error:  # 测试需要把并发错误带回主线程.
            errors.append(error)

    acquiring = threading.Thread(target=acquire)
    acquiring.start()
    try:
        assert not _FakeRawLock.second_acquire_attempted.wait(0.1)
    finally:
        _FakeRawLock.allow_release.set()
        releasing.join(timeout=5)
        acquiring.join(timeout=5)
    assert not releasing.is_alive()
    assert not acquiring.is_alive()
    assert errors == []
    assert len(acquired) == 1
    assert acquired[0].held
    acquired[0].release()


def test_shared_acquire_publication_is_atomic_with_release_all(tmp_path, monkeypatch):
    path = tmp_path / "publish-race.lock"
    first = lock_module.acquire_instance_lock(path)
    entered = threading.Event()
    allow_publish = threading.Event()
    release_started = threading.Event()
    release_done = threading.Event()
    leases_cleared = threading.Event()
    guard_owned: list[bool] = []
    acquired: list[object] = []
    errors: list[BaseException] = []
    original_shared = lock_module.InstanceLock._shared

    def gated_shared(cls, lease_path, raw, *, registry_owned=False):
        guard_owned.append(lock_module._HELD_GUARD._is_owned())
        entered.set()
        assert allow_publish.wait(5)
        return original_shared(lease_path, raw, registry_owned=registry_owned)

    def acquire_second() -> None:
        try:
            acquired.append(lock_module.acquire_instance_lock(path))
        except BaseException as error:
            errors.append(error)

    def release_all() -> None:
        release_started.set()
        try:
            lock_module.release_all_instance_locks()
        except BaseException as error:
            errors.append(error)
        finally:
            release_done.set()

    class ObservedLeases(dict):
        def clear(self) -> None:
            super().clear()
            leases_cleared.set()

    monkeypatch.setattr(
        lock_module,
        "_HELD_LEASES",
        ObservedLeases(lock_module._HELD_LEASES),
    )
    monkeypatch.setattr(lock_module.InstanceLock, "_shared", classmethod(gated_shared))
    acquiring = threading.Thread(target=acquire_second)
    releasing = threading.Thread(target=release_all)
    acquiring.start()
    try:
        assert entered.wait(5)
        releasing.start()
        assert release_started.wait(5)
        # 旧实现走出 _HELD_GUARD 后才创建 lease，因此 release_all 能先清账；
        # 修复实现持守卫创建，release_all 必须等发布完成.
        if not guard_owned[0]:
            assert leases_cleared.wait(5)
    finally:
        allow_publish.set()
        acquiring.join(timeout=5)
        if releasing.ident is not None:
            releasing.join(timeout=5)
        lock_module.release_all_instance_locks()

    assert not acquiring.is_alive()
    assert not releasing.is_alive()
    assert guard_owned == [True]
    assert errors == []
    assert len(acquired) == 1
    assert release_done.is_set()
    assert lock_module.held_locks() == ()
    assert not first.held


class _USEastern2026(datetime.tzinfo):
    """2026 年美东规则，避免 Windows 测试依赖系统 tzdata."""

    def utcoffset(self, dt):
        if dt is None:
            return datetime.timedelta(hours=-5)
        moment = dt.replace(tzinfo=None)
        # 2026-03-08 02:00 跳到 03:00；不存在的 02:xx 按 fold=0 的旧偏移解析.
        daylight = datetime.datetime(2026, 3, 8, 3, 0) <= moment
        # 2026-11-01 02:00 回到 01:00；fold=0 的歧义时刻仍按 EDT.
        daylight = daylight and moment < datetime.datetime(2026, 11, 1, 2, 0)
        return datetime.timedelta(hours=-4 if daylight else -5)

    def dst(self, dt):
        return datetime.timedelta(
            hours=1 if self.utcoffset(dt) == datetime.timedelta(hours=-4) else 0
        )

    def tzname(self, dt):
        return "EDT" if self.dst(dt) else "EST"


def test_midnight_schedule_and_advance_follow_dst_wall_clock():
    zone = _USEastern2026()
    rotation = TimeRotation("MIDNIGHT")
    rotation.compute_rollover = lambda current: rotation._compute_rollover(current, zone)

    def stamp(text: str) -> float:
        return datetime.datetime.fromisoformat(text).astimezone(zone).timestamp()

    spring = rotation._compute_rollover(stamp("2026-03-07T17:00:00+00:00"), zone)
    assert spring == stamp("2026-03-08T00:00:00-05:00")
    rotation.rollover_at = spring
    rotation.advance(spring)
    assert rotation.rollover_at == stamp("2026-03-09T00:00:00-04:00")

    fall = rotation._compute_rollover(stamp("2026-10-31T16:00:00+00:00"), zone)
    assert fall == stamp("2026-11-01T00:00:00-04:00")
    rotation.rollover_at = fall
    rotation.advance(fall)
    assert rotation.rollover_at == stamp("2026-11-02T00:00:00-05:00")

    gap_rotation = TimeRotation("MIDNIGHT", at_time=datetime.time(2, 30))
    gap = gap_rotation._compute_rollover(stamp("2026-03-07T17:00:00+00:00"), zone)
    assert gap == datetime.datetime.fromisoformat("2026-03-08T07:30:00+00:00").timestamp()


def test_rotation_batch_syncs_once_per_batch(tmp_path, monkeypatch):
    path = tmp_path / "sync.log"
    sink = tl.FileSink(
        path,
        color=True,
        rotation=SizeRotation(max_bytes=1_000_000, keep=2),
        flush_each=False,
        sync_each_batch=True,
    )
    calls: list[int] = []
    monkeypatch.setattr(sink_module.os, "fsync", lambda fd: calls.append(fd))
    try:
        sink.write_many(["one", "two", "three"])
    finally:
        sink.close()
    assert len(calls) == 1


@pytest.mark.parametrize("missing", [False, True])
def test_compression_permit_is_released_once(tmp_path, monkeypatch, missing):
    semaphore = threading.BoundedSemaphore(1)
    monkeypatch.setattr(sink_module, "_COMPRESSION_SEMAPHORE", semaphore)
    sink = tl.FileSink(tmp_path / "compression.log", color=True, compression=None)
    archive = tmp_path / "archive.log"
    if not missing:
        archive.write_text("payload", encoding="utf-8")
    semaphore.acquire()
    sink._impl._compress_archive(archive, None, True)
    assert semaphore.acquire(blocking=False)
    semaphore.release()


@pytest.mark.parametrize("color", [False, True])
def test_fallback_relative_path_is_fixed_at_construction(tmp_path, monkeypatch, color):
    original = tmp_path / "original"
    other = tmp_path / "other"
    original.mkdir()
    other.mkdir()
    monkeypatch.chdir(original)
    sink = tl.FileSink(Path("relative.log"), color=color)
    monkeypatch.chdir(other)
    try:
        sink.write("line")
    finally:
        sink.close()
    assert (original / "relative.log").read_text(encoding="utf-8") == "line\n"
    assert not (other / "relative.log").exists()


def test_core_stub_declares_raw_lock_has_handle():
    stub_path = Path(tl.__file__).with_name("_core.pyi")
    tree = ast.parse(stub_path.read_text(encoding="utf-8"), filename=str(stub_path))
    raw = next(
        node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "RawInstanceLock"
    )
    assert any(
        isinstance(node, ast.FunctionDef) and node.name == "has_handle"
        for node in raw.body
    )
