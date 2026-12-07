"""生命周期深度审查回归：fork、路径租约、取消、弱引用与 handler 路由."""

from __future__ import annotations

import asyncio
import gc
import os
import sys
import threading
import time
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
        "fmt": "%(message)s",
        "sinks": (tl.NullSink(),),
    }
    options.update(overrides)
    return tl.LoggerConfig(**options)


def _arm(tmp_path: Path) -> None:
    tl.setup_logging(_config(tmp_path, "default"))


@pytest.mark.skipif(os.name == "nt", reason="Windows 不允许 unlink 正打开的文件")
def test_fallback_replays_unflushed_text_after_external_unlink(tmp_path):
    path = tmp_path / "fallback.log"
    sink = tl.FileSink(path, encoding="ascii", rotation=None, flush_each=False)
    try:
        sink.write("first-buffered")
        path.unlink()
        sink.write("second")
    finally:
        sink.close()

    assert path.read_text(encoding="ascii").splitlines() == ["first-buffered", "second"]


def test_fallback_concurrent_first_writes_emit_only_one_bom(tmp_path):
    path = tmp_path / "bom.log"
    first = tl.FileSink(path, encoding="utf-8-sig", rotation=None, flush_each=True)
    second = tl.FileSink(path, encoding="utf-8-sig", rotation=None, flush_each=True)
    barrier = threading.Barrier(2)

    def write(sink, text):
        barrier.wait()
        sink.write(text)

    threads = [
        threading.Thread(target=write, args=(first, "first")),
        threading.Thread(target=write, args=(second, "second")),
    ]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        assert all(not thread.is_alive() for thread in threads)
    finally:
        first.close()
        second.close()

    payload = path.read_bytes()
    assert payload.count(b"\xef\xbb\xbf") == 1
    assert set(payload.decode("utf-8-sig").splitlines()) == {"first", "second"}


def test_shutdown_after_chdir_releases_original_path_and_lock(tmp_path, monkeypatch):
    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    first_dir.mkdir()
    second_dir.mkdir()
    monkeypatch.chdir(first_dir)
    config = _config(
        first_dir,
        "cwd",
        instance_lock=True,
        sinks=(tl.FileSink(Path("app.log")),),
    )
    runtime = tl.Runtime(config)
    runtime.logger()

    monkeypatch.chdir(second_dir)
    assert runtime.shutdown(timeout=10)
    monkeypatch.chdir(first_dir)

    assert registry_module._PATH_OWNERS == {}
    assert lock_module.held_locks() == ()
    replacement = tl.Runtime(config)
    try:
        assert replacement.logger().name == "cwd"
    finally:
        replacement.shutdown(timeout=10)


def test_runtime_shutdown_retries_cleanup_after_base_exception(tmp_path, monkeypatch):
    path = tmp_path / "runtime-interrupt.log"
    config = _config(
        tmp_path,
        "runtime-interrupt",
        instance_lock=True,
        sinks=(tl.FileSink(path),),
    )
    runtime = tl.Runtime(config)
    runtime.logger()

    def interrupt(_path):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(runtime_module, "release_instance_lock", interrupt)
        with pytest.raises(KeyboardInterrupt):
            runtime.shutdown(timeout=10)
        assert runtime._shutdown_entries

    assert runtime.shutdown(timeout=10)
    assert registry_module._PATH_OWNERS == {}
    replacement = tl.Runtime(config)
    try:
        replacement.logger()
    finally:
        replacement.shutdown(timeout=10)


def test_prune_restores_entry_when_cleanup_is_interrupted(tmp_path, monkeypatch):
    path = tmp_path / "prune-interrupt.log"
    config = _config(
        tmp_path,
        "prune-interrupt",
        instance_lock=True,
        sinks=(tl.FileSink(path),),
    )
    _arm(tmp_path)
    tl.get_logger("prune-interrupt", config=config)
    gc.collect()
    entry = registry_module._REGISTRY["prune-interrupt"]
    # 注册表与 GC reclaim 各持一个强引用；调用方只保留 entry 这一临时引用.
    assert sys.getrefcount(entry.logger) <= 3
    assert entry.runtime.pending == 0

    def interrupt(_path):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(registry_module, "release_instance_lock", interrupt)
        with pytest.raises(KeyboardInterrupt):
            tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1)
        assert "prune-interrupt" in registry_module._REGISTRY

    assert tl.prune_idle_loggers(idle_seconds=0, min_age_seconds=0, limit=1) == (
        "prune-interrupt",
    )
    assert registry_module._PATH_OWNERS == {}


def test_dead_runtime_owner_does_not_misroute_reused_global_logger_id(tmp_path):
    _arm(tmp_path)
    runtime = tl.Runtime(_config(tmp_path, "old-scope"))
    old_logger = runtime.logger()
    old_id = id(old_logger)
    runtime.shutdown(timeout=10)
    del runtime, old_logger
    gc.collect()

    reused = None
    for index in range(1000):
        candidate = tl.get_logger(
            f"global-{index}", config=_config(tmp_path, f"global-{index}")
        )
        if id(candidate) == old_id:
            reused = candidate
            break
    assert reused is not None
    assert reused.getChild("child").name == f"{reused.name}.child"


def test_logger_owner_map_is_bounded_after_batch_gc(tmp_path):
    config = _config(tmp_path, "scope")
    items = []
    for _ in range(100):
        runtime = tl.Runtime(config)
        items.append((runtime, runtime.logger()))
    for runtime, _logger in items:
        runtime.shutdown(timeout=10)
    del runtime, _logger, items
    gc.collect()

    assert len(runtime_module._LOGGER_OWNERS) <= runtime_module._OWNER_MAP_SOFT_LIMIT


def test_global_child_waits_for_parent_filters_before_publication(tmp_path, monkeypatch):
    _arm(tmp_path)
    parent = tl.get_logger("parent", config=_config(tmp_path, "parent"))

    class Reject:
        def filter(self, _record):
            return False

    parent.add_filter(Reject())
    created = threading.Event()
    resume = threading.Event()
    logged = threading.Event()
    result = {}
    original = registry_module.get_logger

    def wrapped(name=None, config=None, **overrides):
        logger = original(name, config=config, **overrides)
        if name == "parent.child":
            created.set()
            assert resume.wait(5)
        return logger

    monkeypatch.setattr(registry_module, "get_logger", wrapped)

    def make_child():
        result["child"] = registry_module.get_child_logger("parent", "child")

    def write_child():
        child = original("parent.child")
        child.info("must-be-filtered")
        logged.set()

    creator = threading.Thread(target=make_child)
    writer = threading.Thread(target=write_child)
    creator.start()
    assert created.wait(5)
    writer.start()
    try:
        assert not logged.wait(0.1)
    finally:
        resume.set()
        creator.join(timeout=10)
        writer.join(timeout=10)

    assert len(result["child"].filters) == 1
    assert result["child"].health()["accepted"] == 0


def test_runtime_child_owner_is_registered_before_entry_publication(tmp_path, monkeypatch):
    published = threading.Event()
    resume = threading.Event()
    result = {}

    class SignalingDict(dict):
        def __setitem__(self, key, value):
            super().__setitem__(key, value)
            if key == "scope":
                published.set()
                assert resume.wait(5)

    runtime = tl.Runtime(_config(tmp_path, "scope"))
    runtime._entries = SignalingDict()

    def create_parent():
        result["parent"] = runtime.logger()

    def create_child():
        result["child"] = runtime.logger().getChild("child")

    creator = threading.Thread(target=create_parent)
    child_creator = threading.Thread(target=create_child)
    creator.start()
    assert published.wait(5)
    child_creator.start()
    try:
        assert result.get("child") is None
    finally:
        resume.set()
        creator.join(timeout=10)
        child_creator.join(timeout=10)

    try:
        assert result["child"] in runtime.loggers()
        assert tl.loggers() == ()
    finally:
        runtime.shutdown(timeout=10)


def test_async_shutdown_does_not_wait_for_log_executor_slots(tmp_path):
    async def scenario():
        log_executor = registry_module._async_executor()
        for _ in range(log_executor.gate._limit):
            await log_executor.gate.acquire()
        try:
            assert await asyncio.wait_for(tl.ashutdown(timeout=0), timeout=2)
        finally:
            for _ in range(log_executor.gate._limit):
                log_executor.gate.release()
            log_executor.shutdown(wait=True)

    try:
        asyncio.run(scenario())
    finally:
        registry_module._ASYNC_EXECUTOR = None
        control = registry_module._ASYNC_CONTROL_EXECUTOR
        if control is not None:
            control.shutdown(wait=True)
        registry_module._ASYNC_CONTROL_EXECUTOR = None


def test_closed_timed_out_runtime_discards_failed_writer_in_child(tmp_path):
    class BlockingSink:
        matches_all_levels = True

        def __init__(self):
            self.started = threading.Event()
            self.release = threading.Event()
            self.discards = 0

        def matches(self, level_no):
            return True

        def write(self, text):
            self.started.set()
            assert self.release.wait(5)

        def flush(self):
            pass

        def close(self):
            pass

        def discard_after_fork(self):
            self.discards += 1

    sink = BlockingSink()
    runtime = tl.Runtime(_config(tmp_path, "blocked", sinks=(sink,)))
    logger = runtime.logger()
    logger.info("blocked")
    assert sink.started.wait(5)
    try:
        assert not runtime.shutdown(timeout=0)
        runtime._discard_after_fork()
        assert sink.discards == 1
    finally:
        sink.release.set()


def test_dynamic_bare_native_core_keeps_python_sink_isolation(tmp_path):
    class SlowPythonSink:
        matches_all_levels = True

        def __init__(self):
            self.started = threading.Event()
            self.release = threading.Event()
            self.writes = 0

        def matches(self, level_no):
            return True

        def write(self, text):
            self.writes += 1
            if self.writes == 1:
                self.started.set()
                assert self.release.wait(5)

        def flush(self):
            pass

        def close(self):
            pass

    path = tmp_path / "native.log"
    sink = SlowPythonSink()
    config = _config(tmp_path, "isolated", sinks=(sink,), isolate_python_sinks=True)
    runtime = tl.Runtime(config)
    logger = runtime.logger()
    try:
        native = tl._core.FileSinkCore(str(path), when=None, flush_each=True)
        assert logger.add_handler(tl.Handler("native", native))
        logger.info("first")
        assert sink.started.wait(5)
        logger.info("second")
        time.sleep(0.1)
        assert path.read_text(encoding="utf-8").splitlines() == ["first", "second"]
    finally:
        sink.release.set()
        runtime.shutdown(timeout=10)

    assert path.read_text(encoding="utf-8").splitlines() == ["first", "second"]


@pytest.mark.skipif(os.name == "nt", reason="requires POSIX fork")
def test_fork_from_writer_clears_inherited_writer_tls(tmp_path):
    class ForkingSink:
        matches_all_levels = True

        def matches(self, level_no):
            return True

        def write(self, text):
            pid = os.fork()
            if pid == 0:
                try:
                    tl.get_logger("child", config=_config(tmp_path, "child"))
                except BaseException:
                    os._exit(3)
                os._exit(0)
            _pid, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == 0

        def flush(self):
            pass

        def close(self):
            pass

    tl.setup_logging(_config(tmp_path, "default", sinks=(ForkingSink(),)))
    logger = tl.get_logger("default")
    logger.info("fork-from-writer")
