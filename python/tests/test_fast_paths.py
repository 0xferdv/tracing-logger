"""Fast-path regressions for the native writer.

覆盖三条优化路径：原生 NullSink、matches_all_levels 快路径、可选的
write_block 块协议。测试只依赖 tracing_logger 的公共 API.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

# 源码树直接运行：python/ 下的包目录优先于已安装副本.
_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl


@pytest.fixture(autouse=True)
def clean_logging():
    """每个用例前后重置全局注册表，避免 logger 名/配置串扰."""
    tl.shutdown(timeout=10)
    yield
    tl.shutdown(timeout=10)


def _config(tmp_path, name: str, **overrides) -> tl.LoggerConfig:
    options = {
        "base_path": tmp_path,
        "name": name,
        "files": False,
        "console": False,
        "when": None,
    }
    options.update(overrides)
    return tl.LoggerConfig(**options)


def test_log_batch_keyword_defaults_to_false(tmp_path):
    tl.setup_logging(_config(tmp_path, "plain", sinks=(tl.NullSink(),)))
    log = tl.get_logger("plain")

    log.info("plain")
    assert log.health()["batching"] is False
    assert log.flush(timeout=10)


def test_null_sink_counts_without_writing(tmp_path):
    sink = tl.NullSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "null",
            sinks=(sink,),
            producer_batch_size=3,
        )
    )
    log = tl.get_logger("null")

    for text in ("a", "b", "c"):
        log.info(text, log_batch=True)
    assert log.flush(timeout=10)

    stats = log.health()["handler_stats"][0]
    assert stats["kind"] == "NullSink"
    assert stats["native"] is True
    assert stats["writes"] == 3
    assert stats["errors"] == 0


def test_matches_all_levels_skips_python_matches(tmp_path):
    class CountingSink:
        matches_all_levels = True

        def __init__(self) -> None:
            self.matches_calls = 0
            self.lines: list[str] = []

        def matches(self, level_no: int) -> bool:
            self.matches_calls += 1
            return True

        def write(self, text: str) -> None:
            self.lines.append(text)

        def write_many(self, texts: list[str]) -> None:
            self.lines.extend(texts)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

        def discard_after_fork(self) -> None:
            self.lines.clear()

    sink = CountingSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "match-fast",
            sinks=(sink,),
            producer_batch_size=100,
        )
    )
    log = tl.get_logger("match-fast")

    for index in range(100):
        log.info("line %d", index, log_batch=True)
    assert log.flush(timeout=10)
    assert sink.matches_calls == 0
    assert len(sink.lines) == 100


def test_write_block_receives_one_multiline_block(tmp_path):
    class BlockSink:
        matches_all_levels = True

        def __init__(self) -> None:
            self.blocks: list[tuple[int, str]] = []

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            self.blocks.append((0, text))

        def write_many(self, texts: list[str]) -> None:
            self.blocks.extend((0, text) for text in texts)

        def write_block(self, level_no: int, block: str) -> None:
            self.blocks.append((level_no, block))

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

        def discard_after_fork(self) -> None:
            self.blocks.clear()

    sink = BlockSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "block",
            sinks=(sink,),
            fmt="%(message)s",
            producer_batch_size=3,
        )
    )
    log = tl.get_logger("block")

    for text in ("a", "b", "c"):
        log.info(text, log_batch=True)
    assert log.flush(timeout=10)
    assert len(sink.blocks) == 1
    level_no, block = sink.blocks[0]
    assert level_no == 20
    assert block == "a\nb\nc"


def test_console_sink_write_block_preserves_lines(tmp_path):
    class Capture:
        def __init__(self) -> None:
            self.parts: list[str] = []

        def write(self, text: str) -> None:
            self.parts.append(text)

        def flush(self) -> None:
            pass

    stream = Capture()
    tl.setup_logging(
        _config(
            tmp_path,
            "console-block",
            fmt="%(message)s",
            producer_batch_size=2,
            sinks=(tl.ConsoleSink(stream=stream, color=False),),
        )
    )
    log = tl.get_logger("console-block")

    log.info("a", log_batch=True)
    log.info("b", log_batch=True)
    assert log.flush(timeout=10)
    assert "".join(stream.parts) == "a\nb\n"


def test_console_sink_write_many_without_color():
    class Capture:
        def __init__(self) -> None:
            self.parts: list[str] = []

        def write(self, text: str) -> None:
            self.parts.append(text)

        def flush(self) -> None:
            pass

    stream = Capture()
    sink = tl.ConsoleSink(stream=stream, color=False)
    sink.write_many(["a", "b"])
    assert "".join(stream.parts) == "a\nb\n"


def test_python_fallback_size_rotation_repeats(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="fallback-roll",
        when=None,
        max_bytes=500,
        keep=3,
        file_color=True,
        flush_each=False,
        fmt="%(message)s",
    )
    tl.setup_logging(config)
    log = tl.get_logger("fallback-roll")

    for index in range(100):
        log.info("line %04d %s", index, "z" * 40)
    assert log.flush(timeout=10)

    health = log.health()
    assert health["rollovers"] >= 2
    assert config.file_path().stat().st_size < 1000
    assert len(list(tmp_path.glob("fallback-roll.log.*"))) >= 2


def test_log_batch_flushes_every_record(tmp_path):
    tl.setup_logging(
        _config(
            tmp_path,
            "batching",
            producer_batch_size=64,
            sinks=(tl.NullSink(),),
        )
    )
    log = tl.get_logger("batching")

    for index in range(1_000):
        log.info("line %d", index, log_batch=True)
    assert log.flush(timeout=10)

    health = log.health()
    assert health["batching"] is True
    assert health["emitted"] == 1_000
    assert health["dropped"] == 0
    assert health["buffered"] == 0
    assert health["pending"] == 0

def test_log_batch_per_call_preserves_mixed_order(tmp_path):
    class Capture:
        def __init__(self) -> None:
            self.lines: list[str] = []

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            self.lines.append(text)

        def write_many(self, texts: list[str]) -> None:
            self.lines.extend(texts)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

        def discard_after_fork(self) -> None:
            self.lines.clear()

    sink = Capture()
    tl.setup_logging(
        _config(
            tmp_path,
            "mixed",
            fmt="%(message)s",
            sinks=(sink,),
        )
    )
    log = tl.get_logger("mixed")

    log.info("a", log_batch=True)
    log.info("b")
    log.info("c", log_batch=True)
    log.info("d")
    assert log.flush(timeout=10)
    assert sink.lines == ["a", "b", "c", "d"]


def test_log_batch_falls_back_to_direct_under_block_overflow(tmp_path):
    tl.setup_logging(
        _config(
            tmp_path,
            "block-batch",
            fmt="%(message)s",
            overflow="block",
            sinks=(tl.NullSink(),),
        )
    )
    log = tl.get_logger("block-batch")

    log.info("a", log_batch=True)
    log.info("b")
    assert log.flush(timeout=10)
    assert log.health()["emitted"] == 2


def test_log_batch_works_for_async_methods(tmp_path):
    import asyncio

    tl.setup_logging(
        _config(
            tmp_path,
            "async-batch",
            fmt="%(message)s",
            sinks=(tl.NullSink(),),
        )
    )
    log = tl.get_logger("async-batch")

    async def run() -> None:
        await log.ainfo("a", log_batch=True)
        await log.ainfo("b", log_batch=True)
        await log.aflush(timeout=10)

    asyncio.run(run())
    assert log.health()["emitted"] == 2


def test_str_subclass_str_override_is_respected(tmp_path):
    class Capture:
        def __init__(self) -> None:
            self.lines: list[str] = []

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            self.lines.append(text)

        def write_many(self, texts: list[str]) -> None:
            self.lines.extend(texts)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

        def discard_after_fork(self) -> None:
            self.lines.clear()

    class CustomStr(str):
        def __str__(self) -> str:
            return "CUSTOM"

    sink = Capture()
    tl.setup_logging(
        _config(
            tmp_path,
            "str-subclass",
            fmt="%(message)s",
            sinks=(sink,),
        )
    )
    log = tl.get_logger("str-subclass")

    log.info(CustomStr("raw"), log_batch=True)
    assert log.flush(timeout=10)
    assert sink.lines == ["CUSTOM"]


def test_logging_style_aliases(tmp_path):
    tl.basicConfig(
        _config(tmp_path, "alias", sinks=(tl.NullSink(),), fmt="%(message)s")
    )
    log = tl.getLogger("alias")
    log.info("hello %s", "alias")
    assert log.flush(timeout=10)
    assert log.health()["emitted"] == 1
    assert callable(tl.Logger.addHandler)
    assert callable(tl.Logger.removeHandler)


def test_default_config_uses_native_file_sink(tmp_path):
    cfg = tl.LoggerConfig(base_path=tmp_path, name="native", when=None)
    tl.setup_logging(cfg)
    log = tl.getLogger("native")
    handlers = log.handlers
    assert all(handler.name != "console" for handler in handlers)
    file_handler = next(handler for handler in handlers if handler.name == "file")
    assert file_handler.sink._native is not None


def test_prometheus_exports_peak_queue_records(tmp_path):
    tl.setup_logging(_config(tmp_path, "metrics", sinks=(tl.NullSink(),)))
    log = tl.get_logger("metrics")
    log.info("one")
    assert log.flush(timeout=10)

    text = tl.prometheus()
    assert 'tracing_logger_peak_queued_records{logger="metrics"}' in text


def test_catch_handler_preserves_original_exception_as_cause():
    @tl.catch(log=object(), handler=lambda exc, log: (_ for _ in ()).throw(RuntimeError("handler failed")))
    def fail():
        raise ValueError("original")

    with pytest.raises(RuntimeError) as caught:
        fail()
    assert isinstance(caught.value.__cause__, ValueError)


def test_get_handler_accepts_kind_name(tmp_path):
    tl.setup_logging(_config(tmp_path, "lookup", sinks=(tl.NullSink(),)))
    tl.get_logger("lookup")
    handler = tl.get_handler("lookup", kind="NullSink")
    assert handler is not None
    assert handler.kind == "NullSink"


def test_date_fmt_microseconds_does_not_drop(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="microseconds",
        when=None,
        fmt="%(asctime)s %(message)s",
        date_fmt="%Y-%m-%d %H:%M:%S.%f",
    )
    tl.setup_logging(config)
    log = tl.get_logger("microseconds")
    log.info("timestamped")
    assert log.flush(timeout=10)
    assert log.health()["dropped"] == 0
    assert "timestamped" in config.file_path().read_text(encoding="utf-8")


def test_invalid_date_fmt_is_rejected_at_configuration():
    with pytest.raises(ValueError, match="date_fmt"):
        tl.LoggerConfig(date_fmt="%Q-invalid")


def test_traceback_false_keeps_exception_type_and_message(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="no-stack",
        when=None,
        traceback=False,
        fmt="%(message)s",
    )
    tl.setup_logging(config)
    log = tl.get_logger("no-stack")
    try:
        1 / 0
    except ZeroDivisionError:
        log.exception("failed")
    assert log.flush(timeout=10)

    text = config.error_file_path().read_text(encoding="utf-8")
    assert "ZeroDivisionError" in text
    assert "Traceback (most recent call last)" not in text


def test_json_traceback_false_keeps_exception_type_and_message(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-no-stack",
        when=None,
        json=True,
        traceback=False,
    )
    tl.setup_logging(config)
    log = tl.get_logger("json-no-stack")
    try:
        1 / 0
    except ZeroDivisionError:
        log.exception("failed")
    assert log.flush(timeout=10)

    record = json.loads(config.error_file_path().read_text(encoding="utf-8"))
    assert record["exception"] == "ZeroDivisionError: division by zero"


def test_size_rotation_cleans_legacy_archives_first(tmp_path):
    rotation = tl.SizeRotation(max_bytes=1024, keep=3)
    for suffix in (".1", ".2", ".3", ".1.1", ".2.1"):
        (tmp_path / f"legacy.log{suffix}").write_text(suffix, encoding="utf-8")

    archives = rotation.archives(tmp_path / "legacy.log")
    stale = rotation.stale(tmp_path / "legacy.log", archives)
    assert {path.name for path in stale} == {"legacy.log.1.1", "legacy.log.2.1"}


def test_preload_validates_all_names_before_building(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="preload",
        files=False,
        when=None,
        sinks=(tl.NullSink(),),
    )
    with pytest.raises(ValueError):
        tl.preload(("valid-name", "../invalid"), config=config)
    assert all(log.name != "valid-name" for log in tl.loggers())


def test_encoding_errors_can_preserve_unencodable_text(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="ascii-safe",
        when=None,
        encoding="ascii",
        encoding_errors="backslashreplace",
        fmt="%(message)s",
    )
    tl.setup_logging(config)
    log = tl.get_logger("ascii-safe")
    log.info("中文")
    assert log.flush(timeout=10)

    text = config.file_path().read_text(encoding="ascii")
    assert "\\u4e2d" in text
    assert "??" not in text


def test_json_rejects_custom_fmt(tmp_path):
    with pytest.raises(ValueError, match="fmt is ignored"):
        tl.LoggerConfig(json=True, fmt="%(message)s custom")


def test_get_service_logger_keeps_service_layout_after_setup(tmp_path):
    tl.setup_logging(
        tl.LoggerConfig(
            base_path=tmp_path,
            name="base",
            when=None,
        )
    )
    service = tl.get_service_logger("svc")
    service.info("service")
    assert service.flush(timeout=10)
    assert (tmp_path / "svc" / "svc.log").exists()


def test_add_sink_accepts_handler_and_remove_by_name(tmp_path):
    class Capture:
        matches_all_levels = True

        def __init__(self) -> None:
            self.lines: list[str] = []

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            self.lines.append(text)

        def write_many(self, texts: list[str]) -> None:
            self.lines.extend(texts)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

        def discard_after_fork(self) -> None:
            self.lines.clear()

    tl.setup_logging(_config(tmp_path, "handler-api", sinks=(tl.NullSink(),)))
    log = tl.get_logger("handler-api")
    sink = Capture()
    handler = tl.Handler("named", sink)

    assert log.add_sink(handler)
    log.info("before-remove")
    assert log.flush(timeout=10)
    assert len(sink.lines) == 1

    assert log.remove_handler("named")
    log.info("after-remove")
    assert log.flush(timeout=10)
    assert len(sink.lines) == 1


def test_format_failure_raises_to_caller(tmp_path):
    tl.setup_logging(
        _config(tmp_path, "bad-format", fmt="%(message)s", sinks=(tl.NullSink(),))
    )
    log = tl.get_logger("bad-format")
    with pytest.raises(TypeError):
        log.info("missing %s and %s", "one")


def test_no_handler_uses_stderr_fallback(tmp_path, capsys):
    tl.setup_logging(_config(tmp_path, "last-resort", sinks=(tl.NullSink(),)))
    log = tl.get_logger("last-resort")
    handler_name = log.health()["handlers"][0]
    assert log.remove_handler(handler_name)
    log.info("stderr-fallback")
    assert log.flush(timeout=10)
    captured = capsys.readouterr()
    assert "stderr-fallback" in captured.err


def test_json_exception_is_structured_and_time_is_local(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-structured",
        when=None,
        json=True,
    )
    tl.setup_logging(config)
    log = tl.get_logger("json-structured")
    try:
        1 / 0
    except ZeroDivisionError:
        log.exception("failed")
    assert log.flush(timeout=10)

    record = json.loads(config.error_file_path().read_text(encoding="utf-8"))
    assert record["exception_type"] == "ZeroDivisionError"
    assert record["exception_message"] == "division by zero"
    assert not record["time"].endswith("Z")


def test_composite_rotation_uses_one_total_keep_budget(tmp_path):
    base = Path(tmp_path) / "composite.log"
    names = [
        "composite.log.1",
        "composite.log.2",
        "composite.log.3",
        "composite.log.2026-12-01",
    ]
    for offset, name in enumerate(names):
        path = Path(tmp_path) / name
        path.write_text(name, encoding="utf-8")
        os.utime(path, (1_000 + offset, 1_000 + offset))

    rotation = tl.build_rotation(
        tl.LoggerConfig(
            base_path=tmp_path,
            name="composite",
            when="D",
            max_bytes=1024,
            keep=3,
        )
    )
    assert rotation is not None
    stale = rotation.stale(base, rotation.archives(base))
    assert [path.name for path in stale] == ["composite.log.1"]


def test_empty_logger_name_is_rejected(tmp_path):
    tl.setup_logging(_config(tmp_path, "empty-name", sinks=(tl.NullSink(),)))
    with pytest.raises(ValueError, match="must not be empty"):
        tl.get_logger("")


def test_time_rotation_boundary_is_strictly_in_the_future():
    from datetime import datetime, time as datetime_time

    rotation = tl.TimeRotation("MIDNIGHT", at_time=datetime_time(0, 0, 0))
    boundary = datetime(2026, 12, 3, 0, 0, 0).timestamp()
    assert rotation.compute_rollover(boundary) > boundary


def test_override_rejects_unknown_field():
    with pytest.raises(TypeError, match="override"):
        tl.LoggerConfig(name="x").override(does_not_exist=1)


def test_basic_config_is_noop_after_setup(tmp_path):
    tl.setup_logging(_config(tmp_path, "basic", sinks=(tl.NullSink(),), level="INFO"))
    tl.basicConfig(level="DEBUG")
    assert tl.get_logger("basic").health()["level"] == "INFO"


def test_byte_budget_uses_oversize_drop_reason(tmp_path):
    tl.setup_logging(
        _config(
            tmp_path,
            "byte-budget",
            sinks=(tl.NullSink(),),
            queue_size=1000,
            max_queued_bytes=10,
        )
    )
    log = tl.get_logger("byte-budget")
    log.info("this record is larger than ten bytes")
    assert log.flush(timeout=10)
    reasons = log.health()["drop_reasons"]
    assert reasons["oversize"] == 1
    assert reasons["overload"] == 0


def test_console_sink_ignores_empty_block():
    class Capture:
        def __init__(self) -> None:
            self.parts: list[str] = []

        def write(self, text: str) -> None:
            self.parts.append(text)

        def flush(self) -> None:
            pass

    stream = Capture()
    tl.ConsoleSink(stream=stream, color=False).write_block(20, "")
    assert stream.parts == []


def test_for_project_and_production_presets(tmp_path):
    project = tmp_path / "proj"
    config = tl.LoggerConfig.for_project("api", project_root=project)
    assert config.file_path() == project / "output" / "logs" / "api" / "api.log"

    production = tl.LoggerConfig.production("api", project_root=project)
    assert production.file_path() == project / "output" / "logs" / "api" / "api.log"
    assert production.json is True
    assert production.flush_each is False
    assert production.name_as_folder is True
