"""Fast-path regressions for the native writer.

覆盖三条优化路径：原生 NullSink、matches_all_levels 快路径、可选的
write_block 块协议。测试只依赖 tracing_logger 的公共 API.
"""

from __future__ import annotations

import asyncio
import datetime
import io
import json
import os
import re
import stat
import sys
import threading
import time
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
    tl.disable(0)
    yield
    tl.shutdown(timeout=10)
    tl.disable(0)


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


def _read_archive(path: Path) -> str:
    """读取明文或已压缩归档（Python 回退压缩的断言辅助）."""
    if path.name.endswith(".gz"):
        import gzip

        return gzip.decompress(path.read_bytes()).decode("utf-8")
    if path.name.endswith(".zst"):
        import zstandard

        return zstandard.ZstdDecompressor().decompress(path.read_bytes()).decode("utf-8")
    if path.name.endswith(".lz4"):
        import lz4.frame

        return lz4.frame.decompress(path.read_bytes()).decode("utf-8")
    return path.read_text(encoding="utf-8")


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


@pytest.mark.parametrize("started_at", [float("nan"), float("inf"), float("-inf")])
def test_time_rotation_rejects_non_finite_start(started_at):
    with pytest.raises(ValueError, match="finite"):
        tl.TimeRotation("S", started_at=started_at)


def test_str_subclass_cannot_forge_native_sink_bytes(tmp_path):
    class ForgedStr(str):
        def encode(self, *args, **kwargs):
            return b"forged"

    path = tmp_path / "unicode.log"
    sink = tl.FileSink(path)
    try:
        sink._native.write(ForgedStr("real"))
        sink._native.write_many([ForgedStr("real-batch")])
        sink.flush()
    finally:
        sink.close()
    assert path.read_text(encoding="utf-8").splitlines() == ["real", "real-batch"]


def test_date_fmt_microseconds_keeps_timezone_and_distinct_values(tmp_path):
    import re

    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="microseconds-zone",
        when=None,
        fmt="%(asctime)s %(message)s",
        date_fmt="%Y-%m-%d %H:%M:%S.%f %z %Z",
    )
    tl.setup_logging(config)
    log = tl.get_logger("microseconds-zone")
    log.info("first")
    log.info("second")
    assert log.flush(timeout=10)
    lines = config.file_path().read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    for line in lines:
        assert re.match(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{6} [+-]\d{4} \S+ ", line)
    # 同一毫秒前缀缓存不得复用旧微秒.
    assert lines[0].split()[1] != lines[1].split()[1]


def test_file_sink_write_block_colors_custom_format(tmp_path):
    # 自定义 fmt 不含 `::LEVEL]`，从文本反推级别会失败；write_block 带数值级别，
    # 必须仍能上色.
    path = tmp_path / "color.log"
    sink = tl.FileSink(path, color=True, rotation=None)
    try:
        sink.write_block(40, "custom-format line")
        sink.flush()
        payload = path.read_bytes().decode("utf-8")
    finally:
        sink.close()
    assert "\x1b[" in payload
    assert "custom-format line" in payload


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


def test_log_batch_and_direct_calls_keep_order_with_bounded_queue(tmp_path):
    tl.setup_logging(
        _config(
            tmp_path,
            "block-batch",
            fmt="%(message)s",
            sinks=(tl.NullSink(),),
        )
    )
    log = tl.get_logger("block-batch")

    log.info("a", log_batch=True)
    log.info("b")
    assert log.flush(timeout=10)
    assert log.health()["emitted"] == 2


def test_bounded_queue_preserves_every_record_with_slow_sink(tmp_path):
    class SlowSink:
        matches_all_levels = True

        def __init__(self) -> None:
            self.lines: list[str] = []

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            time.sleep(0.0005)
            self.lines.append(text)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    sink = SlowSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "lossless",
            fmt="%(message)s",
            queue_size=8,
            sinks=(tl.Handler("slow", sink),),
        )
    )
    log = tl.get_logger("lossless")
    for index in range(200):
        log.info("record %d", index)

    assert log.flush(timeout=20)
    health = log.health()
    assert health["emitted"] == 200
    assert sink.lines == [f"record {index}" for index in range(200)]


def test_unmatched_handlers_use_stderr_fallback(tmp_path):
    class RejectAll:
        matches_all_levels = False

        def matches(self, level_no: int) -> bool:
            return False

        def write(self, text: str) -> None:
            raise AssertionError("unmatched sink must not receive writes")

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    capture = io.StringIO()
    old_stderr = sys.stderr
    sys.stderr = capture
    try:
        tl.setup_logging(
            _config(
                tmp_path,
                "unmatched",
                fmt="%(message)s",
                sinks=(tl.Handler("reject", RejectAll()),),
            )
        )
        log = tl.get_logger("unmatched")
        log.info("no handler matched")
        assert log.flush(timeout=10)
    finally:
        sys.stderr = old_stderr

    health = log.health()
    assert "no handler matched" in capture.getvalue()
    assert health["fallback_writes"] == 1


def test_partial_handler_failure_is_counted(tmp_path):
    class GoodSink:
        matches_all_levels = True

        def __init__(self) -> None:
            self.lines: list[str] = []

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            self.lines.append(text)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    class FailingSink(GoodSink):
        def write(self, text: str) -> None:
            raise OSError("one target failed")

    good = GoodSink()
    failing = FailingSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "partial",
            fmt="%(message)s",
            sinks=(
                tl.Handler("good", good),
                tl.Handler("failing", failing),
            ),
        )
    )
    log = tl.get_logger("partial")
    log.info("one copy survives")
    assert log.flush(timeout=10)

    health = log.health()
    assert good.lines == ["one copy survives"]
    assert health["sink_partial_failures"] == 1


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
    assert "timestamped" in config.file_path().read_text(encoding="utf-8")


def test_invalid_date_fmt_is_rejected_at_configuration():
    # glibc 把不认识的 strftime 指令原样输出，只有 Windows CRT 会抛 ValueError；
    # 配置校验跟随平台语义，这里不能要求所有平台都拒绝同一模板.
    if os.name != "nt":
        pytest.skip("unknown strftime directives only raise on Windows")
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


def test_default_encoding_errors_never_silently_replaces_text(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="ascii-default",
        when=None,
        encoding="ascii",
        fmt="%(message)s",
    )
    assert config.encoding_errors == "backslashreplace"
    tl.setup_logging(config)
    log = tl.get_logger("ascii-default")
    log.info("中文")
    assert log.flush(timeout=10)

    text = config.file_path().read_text(encoding="ascii")
    assert "\\u4e2d" in text
    assert "??" not in text


def test_fallback_size_rotation_counts_encoded_bytes(tmp_path):
    # backslashreplace 会把“中文”扩成 12 字节；轮转计量若按 replace 估算成 2 字节，
    # 含不可编码字符的日志会让 max_bytes 形同虚设.
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="ascii-roll",
        when=None,
        max_bytes=16,
        keep=2,
        encoding="ascii",
        fmt="%(message)s",
    )
    tl.setup_logging(config)
    log = tl.get_logger("ascii-roll")
    log.info("中文")
    log.info("中文")
    assert log.flush(timeout=10)

    archive = tmp_path / "ascii-roll.log.1"
    assert archive.exists()
    assert "\\u4e2d" in archive.read_text(encoding="ascii")
    assert config.file_path().stat().st_size <= 16


def test_file_sinks_reject_symlink_targets_by_default(tmp_path):
    target = tmp_path / "symlink-target.log"
    target.write_text("seed\n", encoding="utf-8")
    link = tmp_path / "symlink-link.log"
    try:
        link.symlink_to(target)
    except (OSError, NotImplementedError):
        pytest.skip("file symlinks are not permitted in this environment")

    # 原生路径与 Python 回退路径都必须拒绝；构造期或首次写入抛错都算.
    for sink in (tl.FileSink(link), tl.FileSink(link, encoding="ascii")):
        with pytest.raises(OSError, match="symbolic link"):
            sink.write("escaped")
    assert target.read_text(encoding="utf-8") == "seed\n"

    tl.FileSink(link, follow_symlinks=True).write("allowed")
    assert target.read_text(encoding="utf-8").endswith("allowed\n")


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


def test_basic_config_file_name_and_rejections(tmp_path):
    target = tmp_path / "basic.log"
    tl.basicConfig(file_name=target, format="%(message)s", level="INFO")
    log = tl.getLogger()
    log.info("basic config")
    assert log.flush(timeout=10)

    assert target.read_text(encoding="utf-8").splitlines() == ["basic config"]
    assert not (tmp_path / "basic_error.log").exists()

    with pytest.raises(ValueError, match="style"):
        tl.basicConfig(style="{")
    with pytest.raises(ValueError, match="file_mode"):
        tl.basicConfig(file_mode="w")


def test_default_logger_layout_is_run_log(tmp_path):
    config = tl.LoggerConfig(base_path=tmp_path)
    assert tl.DEFAULT_NAME == "run"
    assert config.file_path().name == "run.log"
    # 默认 logger 的错误日志沿用既有约定，仍叫 error.log.
    assert config.error_file_path().name == "error.log"


def test_basic_config_handlers_keyword(tmp_path):
    class Capture:
        matches_all_levels = True

        def __init__(self) -> None:
            self.lines: list[str] = []

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            self.lines.append(text)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    sink = Capture()
    tl.basicConfig(handlers=(tl.Handler("capture", sink),), format="%(message)s")
    assert tl.getLogger().name == tl.DEFAULT_NAME
    tl.getLogger().info("via handlers")
    assert tl.flush(timeout=10)
    assert sink.lines == ["via handlers"]


def test_has_handlers_and_get_child(tmp_path):
    tl.setup_logging(_config(tmp_path, "parent", sinks=(tl.NullSink(),)))
    log = tl.get_logger("parent")
    assert log.hasHandlers() is True
    child = log.getChild("worker")
    assert child.name == "parent.worker"
    assert child is not log
    with pytest.raises(ValueError):
        log.getChild("")


def test_stdlib_level_constants_and_names():
    assert (tl.DEBUG, tl.INFO, tl.WARNING, tl.ERROR, tl.CRITICAL, tl.NOTSET) == (
        10,
        20,
        30,
        40,
        50,
        0,
    )
    assert tl.WARN == tl.WARNING
    assert tl.FATAL == tl.CRITICAL
    tl.addLevelName(25, "AUDIT")
    assert tl.getLevelName(25) == "AUDIT"
    assert tl.getLevelNamesMapping()["AUDIT"] == 25
    assert tl.resolve_level("AUDIT") == 25


def test_log_batch_buffer_flag_resets_after_producer_exit(tmp_path):
    import threading

    tl.setup_logging(
        _config(
            tmp_path,
            "buffer-reset",
            fmt="%(message)s",
            sinks=(tl.NullSink(),),
            producer_flush_interval_ms=10,
        )
    )
    log = tl.get_logger("buffer-reset")

    thread = threading.Thread(target=lambda: log.info("from thread", log_batch=True))
    thread.start()
    thread.join()
    assert log.flush(timeout=10)

    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and log.health()["batching"]:
        time.sleep(0.01)
    assert log.health()["batching"] is False


def test_format_failure_does_not_raise_to_caller(tmp_path):
    tl.setup_logging(
        _config(tmp_path, "bad-format", fmt="%(message)s", sinks=(tl.NullSink(),))
    )
    log = tl.get_logger("bad-format")
    # stdlib 的 handleError 语义：坏记录写 stderr 诊断并计数，业务线程不抛异常.
    log.info("missing %s and %s", "one")
    assert log.health()["format_failures"] == 1


def test_never_awaited_async_record_is_counted(tmp_path):
    import asyncio

    tl.setup_logging(
        _config(
            tmp_path,
            "async-cancel",
            fmt="%(message)s",
            sinks=(tl.NullSink(),),
        )
    )
    log = tl.get_logger("async-cancel")

    async def run() -> None:
        coro = log.ainfo("never awaited")
        coro.close()
        await asyncio.sleep(0)

    asyncio.run(run())
    assert log.health()["async_cancelled"] == 1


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
    # 本地时区就是 UTC 时，“本地时间”与 UTC 输出相同，Z 后缀是正确结果，
    # 这个用例无法区分两者；在 UTC 容器里跳过，避免把环境当缺陷.
    if datetime.datetime.now().astimezone().utcoffset() == datetime.timedelta(0):
        pytest.skip("local timezone is UTC; cannot distinguish local from UTC")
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


def test_record_larger_than_byte_budget_is_delivered(tmp_path):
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
    health = log.health()
    # 超预算记录不能丢：强制预留并继续写入.
    assert health["emitted"] == 1
    assert health["write_failures"] == 0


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
    assert config.instance_lock is True

    production = tl.LoggerConfig.production("api", project_root=project)
    assert production.file_path() == project / "output" / "logs" / "api" / "api.log"
    assert production.json is True
    assert production.flush_each is True
    assert production.name_as_folder is True
    assert production.instance_lock is True


def test_rate_limit_backpressures_instead_of_dropping(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "rate-limited",
            fmt="%(message)s",
            rate_limit=8,
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("rate-limited")
    for index in range(9):
        log.info("record %d", index)
    assert log.flush(timeout=10)
    assert sink.lines == [f"record {index}" for index in range(9)]
    assert log.health()["emitted"] == 9


def test_health_reports_the_active_io_backend(tmp_path):
    path = tmp_path / "backend.log"
    tl.setup_logging(
        _config(
            tmp_path,
            "backend",
            fmt="%(message)s",
            sinks=(tl.Handler("file", tl.FileSink(path, flush_each=True)),),
        )
    )
    log = tl.get_logger("backend")
    log.info("uses a writer backend")
    assert log.flush(timeout=10)

    stats = log.health()["handler_stats"][0]
    assert stats["io_backend"] in {"buffered", "io_uring", "iocp", "python"}
    if isinstance(tl.get_handler("backend").sink, tl.FileSink):
        assert stats["io_backend"] != "unopened"


def test_health_delivery_ledger_reconciles_for_written_records(tmp_path):
    """accepted/delivered 必须对得上，否则 health 无法证明“没丢”."""
    path = tmp_path / "ledger.log"
    tl.setup_logging(
        _config(
            tmp_path,
            "ledger",
            fmt="%(message)s",
            sinks=(tl.FileSink(path, flush_each=True),),
        )
    )
    log = tl.get_logger("ledger")
    for index in range(25):
        log.info("record-%d", index)
    assert log.flush(timeout=10)

    stats = log.health()
    assert stats["schema"] == 1
    assert stats["accepted"] == 25
    assert stats["delivered"] == 25
    assert stats["fallback_writes"] == 0
    assert stats["filtered"] == 0
    assert stats["lost"] == 0
    assert len(path.read_text(encoding="utf-8").splitlines()) == 25


def test_health_delivery_ledger_counts_handler_filter_rejections(tmp_path):
    """handler 过滤器合法拒绝的记录计入 filtered，而不是丢给兜底或丢失."""
    path = tmp_path / "filtered.log"
    handler = tl.Handler(
        "reject",
        tl.FileSink(path, flush_each=True),
        filters=(lambda _record: False,),
    )
    tl.setup_logging(
        _config(tmp_path, "ledger-filter", fmt="%(message)s", sinks=(handler,))
    )
    log = tl.get_logger("ledger-filter")
    for index in range(5):
        log.info("drop-%d", index)
    assert log.flush(timeout=10)

    stats = log.health()
    assert stats["accepted"] == 5
    assert stats["filtered"] == 5
    assert stats["delivered"] == 0
    assert stats["fallback_writes"] == 0
    assert stats["lost"] == 0
    assert not path.exists()


def test_failed_python_stderr_falls_back_to_rust_stderr(tmp_path):
    class BrokenSink:
        matches_all_levels = True

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            raise OSError("sink is broken")

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    old_stderr = sys.stderr
    sys.stderr = None
    try:
        tl.setup_logging(
            _config(
                tmp_path,
                "unwritable",
                fmt="%(message)s",
                sinks=(tl.Handler("broken", BrokenSink()),),
            )
        )
        log = tl.get_logger("unwritable")
        log.info("cannot be delivered")
        assert log.flush(timeout=10)
    finally:
        sys.stderr = old_stderr

    health = log.health()
    # Python sys.stderr 不可用时应退回 Rust stderr，而不是把最后一份记录丢掉.
    assert health["fallback_writes"] == 1
    assert health["write_failures"] >= 1
    assert health["sink_partial_failures"] >= 1


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
def test_fork_child_rebuilds_with_parent_config(tmp_path):
    """fork 后子进程要沿用父进程按名配置，而不是退回默认目标/丢弃模式."""
    log_path = tmp_path / "forked-explicit.log"
    cfg = _config(
        tmp_path,
        "forked",
        files=False,
        console=False,
        fmt="%(message)s",
        instance_lock=False,
        sinks=(tl.Handler("file", tl.FileSink(log_path, flush_each=True)),),
    )
    # 每个用例前 fixture 已 shutdown；按文档，此时 get_logger(config=...) 只会
    # 返回 stderr facade，不会把配置登记进注册表。先 setup 才能测试 fork 继承.
    tl.setup_logging(cfg)
    log = tl.get_logger("forked")
    log.info("parent-before")
    assert log.flush(timeout=10)

    pid = os.fork()
    if pid == 0:  # pragma: no cover - 子进程分支
        try:
            child = tl.get_logger("forked")
            child.info("child-after")
            os._exit(0 if child.flush(timeout=10) else 1)
        except BaseException:
            os._exit(2)

    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    log.info("parent-after")
    assert log.flush(timeout=10)

    text = log_path.read_text(encoding="utf-8")
    assert "parent-before" in text
    assert "child-after" in text
    assert "parent-after" in text


class _ListSink:
    """记录格式化文本的内存 sink，用于断言 caller/extra/stack 内容."""

    def __init__(self) -> None:
        self.lines: list[str] = []

    def matches(self, level_no: int) -> bool:
        return True

    def write(self, text: str) -> None:
        self.lines.append(text)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


def test_extra_fields_render_and_validate(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "extra",
            fmt="%(request_id)s/%(user_id)03d %(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("extra")
    log.info("ok", extra={"request_id": "abc", "user_id": 7})
    assert log.flush(timeout=10)
    assert sink.lines == ["abc/007 ok"]

    # 模板字段缺失是渲染错误：与 stdlib 的 handleError 一致，不抛给业务；
    # 只计数并写 stderr 诊断，已成功的记录不受影响.
    log.info("missing", extra={"user_id": 7})
    assert log.flush(timeout=10)
    assert sink.lines == ["abc/007 ok"]
    assert log.health()["format_failures"] == 1

    with pytest.raises(KeyError, match="overwrite 'message'"):
        log.info("reserved", extra={"message": "no"})
    # LogRecord 内置属性同样不能被 extra 覆盖；标准库对这些键统一抛 KeyError.
    for reserved in ("msg", "args", "exc_info", "exc_text", "sinfo"):
        with pytest.raises(KeyError, match=reserved):
            log.info("reserved", extra={reserved: "no"})


def test_extra_fields_work_in_json_mode(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "json-extra",
            json=True,
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("json-extra")
    log.info("payload", extra={"request_id": "r-1", "attempt": 3})
    assert log.flush(timeout=10)
    payload = json.loads(sink.lines[0])
    assert payload["message"] == "payload"
    assert payload["request_id"] == "r-1"
    assert payload["attempt"] == 3


def test_stack_level_points_at_outer_caller(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "stack_level",
            fmt="%(funcName)s %(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("stack_level")

    def emit() -> None:
        log.info("outer", stack_level=2)

    emit()
    assert log.flush(timeout=10)
    assert sink.lines == ["test_stack_level_points_at_outer_caller outer"]


def test_stack_info_appends_current_stack(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "stack-info",
            fmt="%(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("stack-info")
    log.info("with-stack", stack_info=True)
    assert log.flush(timeout=10)
    text = sink.lines[0]
    assert text.startswith("with-stack\nStack (most recent call last):")
    assert "test_stack_info_appends_current_stack" in text


def test_disable_threshold_is_global_and_reversible(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "disable",
            fmt="%(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("disable")
    tl.disable(tl.INFO)
    assert not log.isEnabledFor(tl.INFO)
    log.info("hidden")
    log.error("visible")
    assert log.flush(timeout=10)

    tl.disable(0)
    assert log.isEnabledFor(tl.INFO)
    log.info("after-enable")
    assert log.flush(timeout=10)
    assert sink.lines == ["visible", "after-enable"]


def test_async_exception_keeps_type_when_traceback_disabled(tmp_path):
    import asyncio

    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "async-exc",
            traceback=False,
            fmt="%(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("async-exc")

    async def run() -> None:
        try:
            raise ValueError("boom")
        except ValueError:
            await log.aexception("failed")

    asyncio.run(run())
    assert log.flush(timeout=10)
    text = sink.lines[0]
    assert "failed" in text
    assert "ValueError: boom" in text
    assert "Traceback" not in text


def test_async_extra_is_rendered_at_await_time(tmp_path):
    import asyncio

    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "async-extra",
            fmt="%(rid)s %(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("async-extra")

    async def run() -> None:
        extra = {"rid": "r-9"}
        coro = log.ainfo("payload", extra=extra)
        # 调用后修改字典不能改变已发出的记录.
        extra["rid"] = "mutated"
        await coro

    asyncio.run(run())
    assert log.flush(timeout=10)
    assert sink.lines == ["r-9 payload"]


def test_logger_adapter_merges_extra_and_stack_level(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "adapter",
            fmt="%(funcName)s %(rid)s %(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("adapter")
    adapter = tl.LoggerAdapter(log, {"rid": "ctx"})
    adapter.info("one")
    adapter.info("two", extra={"rid": "call"})
    assert log.flush(timeout=10)
    assert sink.lines == [
        "test_logger_adapter_merges_extra_and_stack_level ctx one",
        "test_logger_adapter_merges_extra_and_stack_level call two",
    ]


def test_console_block_colors_custom_format_by_level_number():
    stream = io.StringIO()
    sink = tl.ConsoleSink(stream, color=True)
    sink.write_block(tl.ERROR, "custom-line-without-level-tag")
    output = stream.getvalue()
    assert "custom-line-without-level-tag" in output
    assert "\033[1;31m" in output


def test_mixed_sync_async_batched_stress_loses_nothing(tmp_path, capsys):
    import asyncio
    import threading

    path = tmp_path / "mixed.log"
    cfg = _config(
        tmp_path,
        "mixed",
        files=False,
        console=False,
        fmt="%(message)s",
        queue_size=32,
        producer_batch_size=64,
        producer_flush_interval_ms=1,
        sinks=(tl.Handler("file", tl.FileSink(path, flush_each=True)),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("mixed")
    errors: list[BaseException] = []

    def worker(worker_id: int) -> None:
        try:
            for index in range(200):
                log.info("t%d-%d", worker_id, index, log_batch=True)
        except BaseException as error:  # pragma: no cover - 失败时给断言用
            errors.append(error)

    threads = [threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(4)]
    for thread in threads:
        thread.start()

    async def emit_async() -> None:
        for index in range(200):
            await log.ainfo("a-%d", index, log_batch=True)

    asyncio.run(emit_async())
    for thread in threads:
        thread.join()
    assert not errors
    assert log.flush(timeout=20)
    tl.shutdown(timeout=20)

    lines = path.read_text(encoding="utf-8").splitlines()
    stderr_lines = [
        line
        for line in capsys.readouterr().err.splitlines()
        if re.fullmatch(r"(?:t[0-3]|a)-\d+", line)
    ]
    combined = lines + stderr_lines
    expected = {
        f"t{worker_id}-{index}" for worker_id in range(4) for index in range(200)
    } | {f"a-{index}" for index in range(200)}
    assert len(combined) == 1000
    assert set(combined) == expected


def test_file_sink_can_reopen_after_fork_discard(tmp_path):
    path = tmp_path / "reopen.log"
    sink = tl.FileSink(path, flush_each=True)
    sink.write("before")
    sink.flush()
    sink.discard_after_fork()
    sink.reopen_after_fork()
    sink.write("after")
    sink.flush()
    sink.close()
    text = path.read_text(encoding="utf-8")
    assert "before" in text
    assert "after" in text


def test_logger_filter_can_inspect_and_drop_records(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "filtered",
            fmt="%(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("filtered")
    seen: list[tuple[str, int, str]] = []

    class DropHealth(tl.Filter):
        def filter(self, record: object) -> bool:
            message = record.getMessage()
            seen.append((record.name, record.levelno, message))
            return "health" not in message

    record_filter = DropHealth()
    log.addFilter(record_filter)
    assert log.hasFilters()
    log.info("keep %s", 1)
    log.info("health check")
    assert log.flush(timeout=10)
    assert sink.lines == ["keep 1"]
    assert seen == [("filtered", tl.INFO, "keep 1"), ("filtered", tl.INFO, "health check")]

    assert log.removeFilter(record_filter) is True
    assert log.hasFilters() is False
    log.info("after-remove")
    assert log.flush(timeout=10)
    assert sink.lines[-1] == "after-remove"


def test_async_filter_drops_before_await(tmp_path):
    import asyncio

    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "async-filter",
            fmt="%(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("async-filter")

    class DropAll(tl.Filter):
        def filter(self, record: object) -> bool:
            return False

    record_filter = DropAll()
    log.add_filter(record_filter)

    async def run() -> None:
        await log.ainfo("hidden")
        log.remove_filter(record_filter)
        await log.ainfo("visible")

    asyncio.run(run())
    assert log.flush(timeout=10)
    assert sink.lines == ["visible"]


def test_logger_filter_can_add_extra_without_original(tmp_path):
    sink = _ListSink()

    class AddRequestId(tl.Filter):
        def filter(self, record: object) -> bool:
            record.request_id = "generated"
            return True

    tl.setup_logging(
        _config(
            tmp_path,
            "filter-add-extra",
            fmt="%(message)s request=%(request_id)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("filter-add-extra")
    log.addFilter(AddRequestId())
    log.info("hello")
    assert log.flush(timeout=10)

    assert sink.lines == ["hello request=generated"]


def test_async_filter_writeback_for_exc_stack_and_extra(tmp_path):
    import asyncio

    sink = _ListSink()

    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = "rewritten"
            record.user = "async"
            record.stack_info = None
            record.exc_info = None
            return True

    tl.setup_logging(
        _config(
            tmp_path,
            "async-writeback",
            fmt="%(message)s user=%(user)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("async-writeback")
    log.add_filter(Rewrite())

    async def run() -> None:
        try:
            raise RuntimeError("hidden")
        except RuntimeError:
            await log.ainfo(
                "original",
                exc_info=True,
                stack_info=True,
                extra={"user": "original"},
            )

    asyncio.run(run())
    assert log.flush(timeout=10)
    assert sink.lines == ["rewritten user=async"]


def test_get_child_inherits_parent_config_and_filters(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "parent-config",
            fmt="%(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    parent = tl.get_logger("parent-config")

    class DropHidden(tl.Filter):
        def filter(self, record: object) -> bool:
            return record.getMessage() != "child-hidden"

    hidden_filter = DropHidden()
    parent.addFilter(hidden_filter)
    child = parent.getChild("worker")
    assert child.name == "parent-config.worker"
    assert child.hasFilters()
    child.info("child-visible")
    child.info("child-hidden")
    assert child.flush(timeout=10)
    assert sink.lines == ["child-visible"]


def test_get_child_existing_logger_inherits_late_parent_filters(tmp_path):
    tl.setup_logging(
        _config(tmp_path, "parent-existing", sinks=(tl.NullSink(),))
    )
    parent = tl.get_logger("parent-existing")
    child = tl.get_logger(
        "parent-existing.child",
        config=_config(tmp_path, "parent-existing.child", sinks=(tl.NullSink(),)),
    )

    class DropAll(tl.Filter):
        def filter(self, record: object) -> bool:
            return False

    parent.addFilter(DropAll())
    assert parent.getChild("child") is child
    assert len(child.filters) == 1
    child.info("must-be-filtered")
    assert child.health()["accepted"] == 0


def test_handler_filter_applies_only_to_that_handler(tmp_path):
    filtered_sink = _ListSink()
    all_sink = _ListSink()

    class DropHealth(tl.Filter):
        def filter(self, record: object) -> bool:
            return "health" not in record.getMessage()

    filtered_handler = tl.Handler("filtered", filtered_sink)
    filtered_handler.addFilter(DropHealth())
    all_handler = tl.Handler("all", all_sink)
    tl.setup_logging(
        _config(
            tmp_path,
            "handler-filter",
            fmt="%(message)s",
            sinks=(filtered_handler, all_handler),
        )
    )
    log = tl.get_logger("handler-filter")
    log.info("keep")
    log.info("health")
    assert log.flush(timeout=10)
    assert filtered_sink.lines == ["keep"]
    assert all_sink.lines == ["keep", "health"]


def test_initial_handler_filters_get_a_dedicated_lane(tmp_path):
    filtered_sink = _ListSink()
    all_sink = _ListSink()

    class DropHealth(tl.Filter):
        def filter(self, record: object) -> bool:
            return "health" not in record.getMessage()

    filtered_handler = tl.Handler(
        "filtered", filtered_sink, filters=(DropHealth(),)
    )
    tl.setup_logging(
        _config(
            tmp_path,
            "lane-split",
            fmt="%(message)s",
            sinks=(filtered_handler, tl.Handler("all", all_sink)),
        )
    )
    log = tl.get_logger("lane-split")
    log.info("keep")
    log.info("health")
    assert log.flush(timeout=10)

    health = log.health()
    workers = {worker["name"]: worker for worker in health["workers"]}
    assert any(name.endswith("#filtered") for name in workers)
    # 同一条记录会进入多个 lane，账本按唯一记录计数，不能按 lane 相加.
    assert health["emitted"] == 2
    assert health["accepted"] == 2
    assert health["delivered"] == 2
    assert health["filtered"] == 0
    assert filtered_sink.lines == ["keep"]
    assert all_sink.lines == ["keep", "health"]


def test_dynamic_main_filter_does_not_hide_other_lane_delivery(tmp_path):
    main_sink = _ListSink()
    filtered_sink = _ListSink()

    class DropAll(tl.Filter):
        def filter(self, record: object) -> bool:
            return False

    class KeepAll(tl.Filter):
        def filter(self, record: object) -> bool:
            return True

    main_handler = tl.Handler("main", main_sink)
    filtered_handler = tl.Handler("filtered", filtered_sink, filters=(KeepAll(),))
    tl.setup_logging(
        _config(
            tmp_path,
            "dynamic-lane-accounting",
            fmt="%(message)s",
            sinks=(main_handler, filtered_handler),
        )
    )
    # 动态过滤器不迁移 lane：main 仍收记录但过滤，filtered lane 正常写出.
    main_handler.addFilter(DropAll())
    log = tl.get_logger("dynamic-lane-accounting")
    log.info("delivered-elsewhere")
    assert log.flush(timeout=10)

    health = log.health()
    assert health["emitted"] == health["accepted"] == 1
    assert health["delivered"] == 1
    assert health["filtered"] == 0
    assert main_sink.lines == []
    assert filtered_sink.lines == ["delivered-elsewhere"]


def test_filtered_only_lane_uses_user_logger_name_and_counts_rejections(tmp_path):
    sink = _ListSink()

    class DropAll(tl.Filter):
        def filter(self, record: object) -> bool:
            return False

    handler = tl.Handler("filtered", sink, filters=(DropAll(),))
    tl.setup_logging(
        _config(tmp_path, "visible-name", fmt="%(name)s %(message)s", sinks=(handler,))
    )
    log = tl.get_logger("visible-name")
    log.info("dropped")
    assert log.flush(timeout=10)
    health = log.health()
    assert health["emitted"] == health["accepted"] == 1
    assert health["delivered"] == 0
    assert health["filtered"] == 1
    assert sink.lines == []


def test_isolated_python_sinks_get_their_own_lane(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "isolate",
            files=True,
            isolate_python_sinks=True,
            fmt="%(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("isolate")
    health = log.health()
    assert health["isolation"] is True
    assert {worker["name"] for worker in health["workers"]} == {
        "isolate",
        "isolate#python",
    }

    import threading

    threads, per = 3, 300

    def worker(tid: int) -> None:
        for index in range(per):
            log.info("iso-%d-%04d", tid, index)

    producers = [threading.Thread(target=worker, args=(tid,)) for tid in range(threads)]
    for producer in producers:
        producer.start()
    for producer in producers:
        producer.join()
    assert log.flush(timeout=10)

    lines = Path(tmp_path / "isolate.log").read_text(encoding="utf-8").splitlines()
    assert len(lines) == threads * per
    assert len(sink.lines) == threads * per
    # 两个 lane 各自拿到完整、无重复的同一批记录.
    assert sorted(lines) == sorted(sink.lines)


def test_dynamic_handler_cannot_reuse_name_across_lanes(tmp_path):
    class KeepAll(tl.Filter):
        def filter(self, record: object) -> bool:
            return True

    initial = tl.Handler("filtered", _ListSink(), filters=(KeepAll(),))
    tl.setup_logging(
        _config(
            tmp_path,
            "lane-duplicate",
            fmt="%(message)s",
            sinks=(initial, tl.Handler("plain", _ListSink())),
        )
    )
    log = tl.get_logger("lane-duplicate")
    duplicate_sink = _ListSink()
    # 该 handler 带过滤器，会优先尝试进入 filtered lane；重名检查必须跨 lane 生效.
    duplicate = tl.Handler("plain", duplicate_sink, filters=(KeepAll(),))
    assert log.add_handler(duplicate) is False
    log.info("still-safe")
    assert log.flush(timeout=10)
    assert duplicate_sink.lines == []


def test_native_file_handler_filter_runs_in_writer(tmp_path):
    path = tmp_path / "filtered-native.log"

    class DropNoise(tl.Filter):
        def filter(self, record: object) -> bool:
            return "noise" not in record.getMessage()

    handler = tl.Handler("file", tl.FileSink(path, flush_each=True))
    handler.addFilter(DropNoise())
    tl.setup_logging(
        _config(
            tmp_path,
            "handler-filter-native",
            fmt="%(message)s",
            files=False,
            console=False,
            sinks=(handler,),
        )
    )
    log = tl.get_logger("handler-filter-native")
    log.info("real")
    log.info("noise")
    assert log.flush(timeout=10)
    text = path.read_text(encoding="utf-8")
    assert "real" in text
    assert "noise" not in text


def test_logger_filter_can_rewrite_msg_args_and_level(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "filter-mutate",
            fmt="%(levelname)s %(message)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("filter-mutate")

    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = "rewritten %s"
            record.args = ("value",)
            record.levelno = tl.ERROR
            return True

    record_filter = Rewrite()
    log.addFilter(record_filter)
    log.info("original")
    assert log.flush(timeout=10)
    assert sink.lines == ["ERROR rewritten value"]


def test_handler_filter_level_change_controls_native_level_bounds(tmp_path):
    path = tmp_path / "promoted.log"

    class Promote(tl.Filter):
        def filter(self, record: object) -> bool:
            record.levelno = tl.ERROR
            return True

    handler = tl.Handler(
        "promoted",
        tl.FileSink(path, min_level=tl.ERROR, flush_each=True),
        filters=(Promote(),),
    )
    tl.setup_logging(
        _config(
            tmp_path,
            "filter-level-bound",
            fmt="%(levelname)s %(message)s",
            sinks=(handler,),
        )
    )
    log = tl.get_logger("filter-level-bound")
    log.info("promoted")
    assert log.flush(timeout=10)
    assert path.read_text(encoding="utf-8").strip() == "ERROR promoted"


def test_handler_filters_on_different_lanes_see_independent_records(tmp_path):
    filtered_sink = _ListSink()
    plain_sink = _ListSink()

    class Append(tl.Filter):
        def __init__(self, suffix: str) -> None:
            self.suffix = suffix

        def filter(self, record: object) -> bool:
            record.msg = record.getMessage() + self.suffix
            return True

    filtered_handler = tl.Handler(
        "filtered", filtered_sink, filters=(Append("-filtered"),)
    )
    plain_handler = tl.Handler("plain", plain_sink)
    tl.setup_logging(
        _config(
            tmp_path,
            "lane-record-copy",
            fmt="%(message)s",
            sinks=(filtered_handler, plain_handler),
        )
    )
    log = tl.get_logger("lane-record-copy")
    # 给另一个 lane 的 handler 动态加过滤器后，两个 writer 线程都会运行过滤器.
    plain_handler.addFilter(Append("-plain"))
    log.info("payload")
    assert log.flush(timeout=10)
    assert filtered_sink.lines == ["payload-filtered"]
    assert plain_sink.lines == ["payload-plain"]


def test_handler_filter_can_rewrite_only_its_own_text(tmp_path):
    filtered_sink = _ListSink()
    plain_sink = _ListSink()

    class AppendMark(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = record.getMessage() + "!"
            return True

    filtered_handler = tl.Handler("marked", filtered_sink)
    filtered_handler.addFilter(AppendMark())
    tl.setup_logging(
        _config(
            tmp_path,
            "handler-mutate",
            fmt="%(message)s",
            sinks=(filtered_handler, tl.Handler("plain", plain_sink)),
        )
    )
    log = tl.get_logger("handler-mutate")
    log.info("payload")
    assert log.flush(timeout=10)
    assert filtered_sink.lines == ["payload!"]
    assert plain_sink.lines == ["payload"]


def test_handler_filter_added_after_attach_takes_effect(tmp_path):
    sink = _ListSink()
    handler = tl.Handler("dynamic", sink)
    tl.setup_logging(
        _config(tmp_path, "dynamic-filter", fmt="%(message)s", sinks=(handler,))
    )
    log = tl.get_logger("dynamic-filter")

    class DropNoise(tl.Filter):
        def filter(self, record: object) -> bool:
            return "noise" not in record.getMessage()

    record_filter = DropNoise()
    log.info("before")
    assert log.flush(timeout=10)
    handler.addFilter(record_filter)
    log.info("noise")
    log.info("middle")
    assert log.flush(timeout=10)
    handler.removeFilter(record_filter)
    log.info("noise")
    assert log.flush(timeout=10)

    assert sink.lines == ["before", "middle", "noise"]


def test_handler_filter_does_not_retroactively_filter_queued_records(tmp_path):
    sink = _ListSink()
    handler = tl.Handler("epoch", sink)
    tl.setup_logging(
        _config(
            tmp_path,
            "filter-epoch",
            fmt="%(message)s",
            sinks=(handler,),
            producer_batch_size=1000,
        )
    )
    log = tl.get_logger("filter-epoch")

    class DropAll(tl.Filter):
        def filter(self, record: object) -> bool:
            return False

    # log_batch=True 的记录先进入生产者缓冲，尚未带 handler 过滤器上下文.
    log.info("queued-before-filter", log_batch=True)
    handler.addFilter(DropAll())
    log.info("emitted-after-filter")
    assert log.flush(timeout=10)

    assert sink.lines == ["queued-before-filter"]


def test_handler_filter_sees_original_msg_args_and_extra(tmp_path):
    sink = _ListSink()
    seen: list[tuple[object, object, object, str]] = []

    class Inspect(tl.Filter):
        def filter(self, record: object) -> bool:
            seen.append(
                (record.msg, record.args, record.user, record.name)
            )
            return True

    handler = tl.Handler("inspect", sink)
    handler.addFilter(Inspect())
    tl.setup_logging(
        _config(tmp_path, "handler-metadata", fmt="%(message)s user=%(user)s", sinks=(handler,))
    )
    log = tl.get_logger("handler-metadata")
    log.info("hello %s", "world", extra={"user": "bob"})
    assert log.flush(timeout=10)

    assert seen == [("hello %s", ("world",), "bob", "handler-metadata")]
    assert sink.lines == ["hello world user=bob"]


def test_handler_filter_sees_original_exc_and_stack_info(tmp_path):
    sink = _ListSink()
    seen: list[tuple[object, object]] = []

    class Inspect(tl.Filter):
        def filter(self, record: object) -> bool:
            seen.append((record.exc_info, record.stack_info))
            return False

    handler = tl.Handler("inspect-exc", sink)
    handler.addFilter(Inspect())
    tl.setup_logging(
        _config(tmp_path, "handler-exc", fmt="%(message)s", sinks=(handler,))
    )
    log = tl.get_logger("handler-exc")
    try:
        raise ValueError("boom")
    except ValueError:
        log.info("failed", exc_info=True, stack_info=True)
    assert log.flush(timeout=10)

    assert sink.lines == []
    exc_info, stack_info = seen[0]
    assert exc_info is not None
    assert exc_info[0] is ValueError
    assert isinstance(stack_info, str) and "Stack (most recent call last)" in stack_info


def test_logger_filter_writeback_for_exc_stack_and_extra(tmp_path):
    sink = _ListSink()

    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.user = "changed"
            record.request_id = "req-1"
            record.stack_info = "STACK-MARK"
            record.exc_info = None
            return True

    tl.setup_logging(
        _config(
            tmp_path,
            "writeback",
            fmt="%(message)s user=%(user)s request=%(request_id)s",
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("writeback")
    log.addFilter(Rewrite())
    try:
        raise RuntimeError("should-be-cleared")
    except RuntimeError:
        log.info("boom", exc_info=True, extra={"user": "original"})
    assert log.flush(timeout=10)

    assert len(sink.lines) == 1
    assert sink.lines[0].startswith("boom user=changed request=req-1")
    assert "STACK-MARK" in sink.lines[0]
    assert "RuntimeError" not in sink.lines[0]


def test_handler_filter_writeback_rerenders_its_own_handler_only(tmp_path):
    filtered_sink = _ListSink()
    plain_sink = _ListSink()

    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = "changed"
            record.user = "handler"
            record.stack_info = "HSTACK"
            record.exc_info = None
            return True

    filtered_handler = tl.Handler("rewritten", filtered_sink)
    filtered_handler.addFilter(Rewrite())
    tl.setup_logging(
        _config(
            tmp_path,
            "handler-writeback",
            fmt="%(message)s user=%(user)s",
            sinks=(filtered_handler, tl.Handler("plain", plain_sink)),
        )
    )
    log = tl.get_logger("handler-writeback")
    try:
        raise RuntimeError("should-be-cleared")
    except RuntimeError:
        log.info("original", exc_info=True, extra={"user": "original"})
    assert log.flush(timeout=10)

    assert len(filtered_sink.lines) == 1
    assert filtered_sink.lines[0].startswith("changed user=handler")
    assert "HSTACK" in filtered_sink.lines[0]
    assert "RuntimeError" not in filtered_sink.lines[0]
    assert plain_sink.lines[0].startswith("original user=original")
    assert "RuntimeError: should-be-cleared" in plain_sink.lines[0]


def test_logger_filter_can_delete_extra_field_for_json(tmp_path):
    sink = _ListSink()

    class DeleteDrop(tl.Filter):
        def filter(self, record: object) -> bool:
            del record.drop
            return True

    tl.setup_logging(
        _config(tmp_path, "filter-delete-extra", json=True, sinks=(tl.Handler("capture", sink),))
    )
    log = tl.get_logger("filter-delete-extra")
    log.addFilter(DeleteDrop())
    log.info("payload", extra={"drop": "x", "keep": "y"})
    assert log.flush(timeout=10)

    payload = json.loads(sink.lines[0])
    assert payload["keep"] == "y"
    assert "drop" not in payload


def test_json_extra_unserializable_object_does_not_drop_record(tmp_path):
    sink = _ListSink()

    class BadStr:
        def __str__(self) -> str:
            raise RuntimeError("no str")

    tl.setup_logging(
        _config(tmp_path, "json-bad-extra", json=True, sinks=(tl.Handler("capture", sink),))
    )
    log = tl.get_logger("json-bad-extra")
    log.info("payload", extra={"bad": BadStr()})
    assert log.flush(timeout=10)

    payload = json.loads(sink.lines[0])
    assert payload["message"] == "payload"
    assert payload["bad"] == "<unserializable>"


def test_handler_filter_mutation_keeps_json_valid(tmp_path):
    sink = _ListSink()

    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = record.getMessage() + "-changed"
            return True

    handler = tl.Handler("json", sink)
    handler.addFilter(Rewrite())
    tl.setup_logging(
        _config(tmp_path, "handler-json", json=True, sinks=(handler,))
    )
    log = tl.get_logger("handler-json")
    log.info("payload")
    assert log.flush(timeout=10)

    assert len(sink.lines) == 1
    payload = json.loads(sink.lines[0])
    assert payload["message"] == "payload-changed"


def test_duplicate_file_sink_paths_are_rejected(tmp_path):
    shared = tmp_path / "shared.log"
    tl.setup_logging(
        _config(
            tmp_path,
            "dup-paths",
            sinks=(tl.FileSink(shared), tl.FileSink(shared)),
        )
    )
    with pytest.raises(ValueError, match="more than once"):
        tl.get_logger("dup-paths")


def test_two_loggers_cannot_share_an_explicit_file_path(tmp_path):
    from tracing_logger.lock import held_locks

    shared = tmp_path / "shared.log"
    tl.setup_logging(
        _config(tmp_path, "first", sinks=(tl.FileSink(shared),), fmt="%(message)s")
    )
    first = tl.get_logger("first")
    with pytest.raises(RuntimeError, match="conflicts"):
        tl.get_logger(
            "second",
            config=_config(tmp_path, "second", sinks=(tl.FileSink(shared),)),
        )
    # 失败的第二个 logger 不能留下锁或占用路径.
    assert all("second" not in str(path) for path in held_locks())
    first.info("still-works")
    assert first.flush(timeout=10)
    assert shared.read_text(encoding="utf-8").splitlines() == ["still-works"]


def test_coordination_lock_is_hidden_sidecar(tmp_path):
    """跨进程协调锁用点前缀（Windows 再加隐藏属性），不混进日常日志列表."""
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="hidden-lock",
        files=True,
        console=False,
        when=None,
        fmt="%(message)s",
    )
    tl.setup_logging(config)
    log = tl.get_logger("hidden-lock")
    log.info("hello")
    assert log.flush(timeout=10)

    log_path = config.file_path()
    lock_path = log_path.with_name(f".{log_path.name}.wlock")
    assert lock_path.exists()
    # 旧命名不得再出现，避免升级后两套锁各锁各的.
    assert not log_path.with_name(log_path.name + ".wlock").exists()
    if os.name == "nt":
        attributes = lock_path.stat().st_file_attributes
        assert attributes & stat.FILE_ATTRIBUTE_HIDDEN


@pytest.mark.parametrize("color", [False, True], ids=["native", "fallback"])
def test_rotation_skips_archives_locked_by_a_compressor(tmp_path, color):
    """归档被另一个进程锁住时，轮转整体退避，但日志继续写活动文件、不丢记录."""
    from tracing_logger import _core

    path = tmp_path / "locked.log"
    sink = tl.FileSink(
        path,
        rotation=tl.SizeRotation(max_bytes=400, keep=3),
        color=color,
    )
    line = "a" * 200
    sink.write(line)
    sink.write(line)  # 第二条触发轮转，生成 .1
    archive = path.with_name(path.name + ".1")
    assert archive.exists()

    lock = _core.FileLock(str(archive), create=False)
    assert lock.try_acquire(), "the test must hold the archive lock exclusively"
    try:
        sink.write("b" * 200)
        sink.write("b" * 200)  # 达到阈值，但 .1 被锁：退避并继续写活动文件
        active = path.read_text(encoding="utf-8")
        assert "b" * 200 in active
        assert not path.with_name(path.name + ".2").exists()
    finally:
        lock.release()

    time.sleep(1.1)  # 轮转退避窗口
    sink.write("c" * 200)  # 锁释放后下一次写入完成轮转：.1 -> .2，活动文件 -> .1
    assert path.with_name(path.name + ".2").exists()
    assert path.with_name(path.name + ".1").exists()
    assert "a" * 200 in path.with_name(path.name + ".2").read_text(encoding="utf-8")
    sink.close()


@pytest.mark.parametrize("codec", ["gzip", "zstd", "lz4"])
def test_python_fallback_compresses_through_the_locked_handle(tmp_path, codec):
    """Python 回退输出目标的压缩也必须复用归档锁句柄，且不残留 .purging 文件."""
    if codec == "zstd":
        pytest.importorskip("zstandard")
    if codec == "lz4":
        pytest.importorskip("lz4.frame")

    path = tmp_path / "fallback-compress.log"
    sink = tl.FileSink(
        path,
        rotation=tl.SizeRotation(max_bytes=400, keep=4),
        color=True,  # 强制 Python 回退实现
        compression=codec,
    )
    for index in range(10):
        sink.write(f"line-{index:02d} " + "x" * 60)
    sink.close()

    extension = {"gzip": ".gz", "zstd": ".zst", "lz4": ".lz4"}[codec]
    archives = [
        candidate
        for candidate in tmp_path.iterdir()
        if candidate.name.startswith("fallback-compress.log.")
        and candidate.name.endswith(extension)
    ]
    assert archives, sorted(candidate.name for candidate in tmp_path.iterdir())
    combined = "\n".join(_read_archive(candidate) for candidate in archives)
    assert "line-00" in combined
    assert not list(tmp_path.glob("*.purging"))


def test_python_fallback_opens_before_taking_the_coordination_lock(tmp_path):
    """每个进程的首条记录也必须在跨进程协调锁内写入.

    旧实现先取锁（此时锁对象还没创建，等于空操作）再懒打开文件；
    并发轮转下首条记录可能被写进已改名的归档.
    """
    from tracing_logger.sink import _PythonFileSink

    events: list[str] = []

    class RecordingSink(_PythonFileSink):
        def _open(self) -> None:
            events.append("open")
            super()._open()

        def _coordination_acquire(self) -> None:
            events.append("lock")
            super()._coordination_acquire()

    sink = RecordingSink(
        tmp_path / "first-write.log",
        rotation=None,
        encoding="utf-8",
        min_level=None,
        max_level=None,
        flush_each=True,
        buffer_size=64 * 1024,
        compression=None,
    )
    sink.write("first")
    assert events[:2] == ["open", "lock"], events
    assert sink._coordination is not None
    sink.close()


def test_instance_lock_covers_explicit_file_sink_path(tmp_path):
    from tracing_logger.lock import held_locks

    shared = tmp_path / "shared.log"
    config = _config(
        tmp_path,
        "lock-sink",
        sinks=(tl.FileSink(shared),),
        instance_lock=True,
    )
    tl.setup_logging(config)
    tl.get_logger("lock-sink")

    lock = shared.with_name(shared.name + ".lock")
    assert lock.exists()
    assert lock in held_locks()
    # files=False 时不再为未写入的默认路径上锁.
    assert not (tmp_path / "lock-sink.log.lock").exists()


def test_instance_lock_skips_config_without_file_sinks(tmp_path):
    from tracing_logger.lock import held_locks

    config = _config(
        tmp_path,
        "no-files",
        sinks=(tl.NullSink(),),
        instance_lock=True,
    )
    tl.get_logger("no-files", config=config)
    assert not list(tmp_path.glob("*.lock"))
    assert not held_locks()


def test_held_locks_ignores_directly_released_lock(tmp_path):
    from tracing_logger.lock import held_locks

    path = tmp_path / "direct.log.lock"
    lock = tl.acquire_instance_lock(path)
    assert path in held_locks()
    lock.release()
    assert path not in held_locks()
    tl.release_instance_lock(path)


def test_per_path_key_locks_are_pruned_after_release(tmp_path):
    """按路径的进程内打开锁用完即删，避免动态 logger 名让这张表无界增长."""
    from tracing_logger import lock as lock_module
    from tracing_logger.lock import _key

    path = tmp_path / "pruned.log.lock"
    key = _key(path)
    before = set(lock_module._KEY_LOCKS)
    tl.acquire_instance_lock(path)
    tl.release_instance_lock(path)
    assert key not in lock_module._KEY_LOCKS
    assert set(lock_module._KEY_LOCKS) == before


def test_add_handler_rejects_stdlib_handler_with_clear_error(tmp_path):
    import logging

    tl.setup_logging(_config(tmp_path, "stdlib-handler", sinks=(tl.NullSink(),)))
    log = tl.get_logger("stdlib-handler")

    with pytest.raises(TypeError, match="tracing_logger.protocol.Handler"):
        log.addHandler(logging.StreamHandler())
    assert log.handlers


def test_non_string_extra_key_names_the_type(tmp_path):
    tl.setup_logging(_config(tmp_path, "extra-key", sinks=(tl.NullSink(),)))
    log = tl.get_logger("extra-key")

    with pytest.raises(TypeError, match="extra keys must be strings, got int"):
        log.info("payload", extra={1: "value"})


def test_format_failures_do_not_raise_into_business(tmp_path, capsys):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "format-failures",
            sinks=(tl.Handler("capture", sink),),
            fmt="%(message)s",
        )
    )
    log = tl.get_logger("format-failures")

    # stdlib 语义：坏记录由 handleError 输出诊断，业务线程不抛异常.
    log.info("value=%d", "not-an-int")
    assert log.flush(timeout=10)
    assert sink.lines == []
    assert log.health()["format_failures"] == 1
    assert "Logging error" in capsys.readouterr().err


def test_async_format_failures_are_counted_and_not_raised(tmp_path):
    tl.setup_logging(
        _config(
            tmp_path,
            "async-format-failures",
            sinks=(tl.Handler("capture", _ListSink()),),
            fmt="%(message)s",
        )
    )
    log = tl.get_logger("async-format-failures")

    async def main() -> None:
        await log.ainfo("value=%d", "not-an-int")

    asyncio.run(main())
    assert log.health()["format_failures"] == 1


def test_async_logging_waits_instead_of_dropping(tmp_path, monkeypatch):
    from tracing_logger import registry

    class SlowListSink(_ListSink):
        matches_all_levels = True

        def write(self, text: str) -> None:
            time.sleep(0.01)
            super().write(text)

    sink = SlowListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "async-backpressure",
            sinks=(tl.Handler("capture", sink),),
            fmt="%(message)s",
            queue_size=1,
        )
    )
    log = tl.get_logger("async-backpressure")

    executor = registry._BoundedExecutor(1, 1)
    monkeypatch.setattr(registry, "_async_executor", lambda: executor)
    try:
        async def main() -> None:
            await asyncio.gather(*(log.ainfo("m-%d", index) for index in range(5)))

        asyncio.run(main())
    finally:
        executor.shutdown(wait=True)

    assert log.flush(timeout=10)
    assert sorted(sink.lines) == [f"m-{index}" for index in range(5)]
    assert log.health()["async_cancelled"] == 0


def test_lone_surrogate_is_escaped_not_replaced(tmp_path):
    config = tl.LoggerConfig(
        base_path=tmp_path,
        name="surrogate",
        files=True,
        when=None,
        fmt="%(message)s",
        sinks=(),
    )
    tl.setup_logging(config)
    log = tl.get_logger("surrogate")
    log.info("A\ud800B")
    assert log.flush(timeout=10)

    data = config.file_path("surrogate").read_bytes()
    assert b"A\\ud800B" in data
    assert b"\xef\xbf\xbd" not in data


def test_get_child_rejects_shared_fixed_file_sink(tmp_path):
    shared = tmp_path / "shared.log"
    tl.setup_logging(_config(tmp_path, "parent", sinks=(tl.FileSink(shared),)))
    parent = tl.get_logger("parent")
    with pytest.raises(RuntimeError, match="conflicts"):
        parent.getChild("worker")


def test_two_processes_append_without_overwrite(tmp_path):
    """两个进程写同一文件：每个写入批次按磁盘长度重定位，不允许互相覆盖."""
    import subprocess

    base = tmp_path / "logs"
    marker = tmp_path / "ready"
    script = tmp_path / "child.py"
    script.write_text(
        "\n".join(
            [
                "import pathlib, sys, time",
                "import tracing_logger as tl",
                "base = pathlib.Path(sys.argv[1])",
                "role = sys.argv[2]",
                "marker = pathlib.Path(sys.argv[3])",
                "cfg = tl.LoggerConfig(base_path=base, name='shared', when=None, files=True)",
                "log = tl.get_logger('shared', config=cfg)",
                "pad = '-' * 40",
                "if role == 'first':",
                "    for index in range(20):",
                "        log.info('pre %d %s', index, pad)",
                "    tl.flush()",
                "    marker.write_text('ok', encoding='utf-8')",
                "    done = marker.with_suffix('.done')",
                "    while not done.exists():",
                "        time.sleep(0.01)",
                "    for index in range(200):",
                "        log.info('first %d %s', index, pad)",
                "else:",
                "    while not marker.exists():",
                "        time.sleep(0.01)",
                "    for index in range(200):",
                "        log.info('second %d %s', index, pad)",
                "    tl.flush()",
                "    marker.with_suffix('.done').write_text('ok', encoding='utf-8')",
                "tl.flush()",
                "healthy = log.health()['pending'] == 0",
                "tl.shutdown()",
                "raise SystemExit(0 if healthy else 1)",
            ]
        ),
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = str(_PACKAGE_ROOT)
    processes = [
        subprocess.Popen(
            [sys.executable, str(script), str(base), role, str(marker)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for role in ("first", "second")
    ]
    outputs = [process.communicate(timeout=120) for process in processes]
    assert all(process.returncode == 0 for process in processes), outputs

    text = (base / "shared.log").read_text(encoding="utf-8")
    lines = text.splitlines()
    assert len(lines) == 420
    for index in range(20):
        assert f"pre {index} " in text
    for index in range(200):
        assert f"first {index} " in text
        assert f"second {index} " in text


def test_path_alias_is_rejected_by_realpath_key(tmp_path):
    """目录别名/junction 解析到同一底层文件时，去重与占用检查必须生效."""
    import subprocess

    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    if os.name == "nt":
        result = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link), str(real)],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            pytest.skip("directory junctions are unavailable")
    else:
        os.symlink(real, link, target_is_directory=True)

    tl.setup_logging(_config(tmp_path, "alias", sinks=(tl.NullSink(),)))
    with pytest.raises(ValueError, match="more than once"):
        tl.get_logger(
            "alias",
            config=_config(
                tmp_path,
                "alias",
                sinks=(
                    tl.Handler("a", tl.FileSink(real / "dup.log")),
                    tl.Handler("b", tl.FileSink(link / "dup.log")),
                ),
            ),
        )

    first = tl.get_logger(
        "first",
        config=_config(tmp_path, "first", sinks=(tl.FileSink(real / "other.log"),)),
    )
    assert first is not None
    with pytest.raises(RuntimeError, match="conflicts"):
        tl.get_logger(
            "second",
            config=_config(tmp_path, "second", sinks=(tl.FileSink(link / "other.log"),)),
        )


def test_cross_logger_sink_forwarding_does_not_deadlock(tmp_path):
    """writer 线程给另一个 logger 记日志必须走兜底，不能等待对方队列."""

    class ForwardSink:
        def __init__(self, holder, key):
            self.holder = holder
            self.key = key

        def matches(self, level_no: int) -> bool:
            return True

        def write(self, text: str) -> None:
            self.holder[self.key].info("forwarded %s", text)

        def write_many(self, texts: list[str]) -> None:
            for text in texts:
                self.write(text)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    holder = {}
    logger_a = tl.get_logger(
        "cross-a",
        config=_config(
            tmp_path,
            "cross-a",
            sinks=(tl.Handler("a", ForwardSink(holder, "b")),),
            queue_size=1,
        ),
    )
    logger_b = tl.get_logger(
        "cross-b",
        config=_config(
            tmp_path,
            "cross-b",
            sinks=(tl.Handler("b", ForwardSink(holder, "a")),),
            queue_size=1,
        ),
    )
    holder.update(a=logger_a, b=logger_b)
    finished = threading.Event()

    def run() -> None:
        for index in range(10):
            logger_a.info("a-%d", index)
            logger_b.info("b-%d", index)
        tl.flush(timeout=10)
        finished.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert finished.wait(10), "cross-logger forwarding blocked two writer threads"


def test_for_service_supports_json_preset(tmp_path):
    config = tl.LoggerConfig.for_service("svc", base_path=tmp_path, json=True)
    assert config.json
    assert config.fmt == tl.DEFAULT_FORMAT


def test_config_rejects_invalid_values_early(tmp_path):
    with pytest.raises(ValueError, match="log file name"):
        tl.LoggerConfig(base_path=tmp_path, name="x" * 252)
    # files=False 时名字不落盘，长名字可以保留.
    tl.LoggerConfig(base_path=tmp_path, name="x" * 252, files=False, sinks=(tl.NullSink(),))
    with pytest.raises(ValueError, match="rate_limit"):
        tl.LoggerConfig(base_path=tmp_path, rate_limit=2**40)
    with pytest.raises(ValueError, match="log format"):
        tl.LoggerConfig(base_path=tmp_path, fmt="%(message")


def test_flush_and_shutdown_report_degraded_writes(tmp_path):
    class FailingSink(_ListSink):
        def write(self, text: str) -> None:
            raise OSError("probe write failure")

    tl.setup_logging(
        _config(tmp_path, "degraded", sinks=(tl.Handler("bad", FailingSink()),))
    )
    log = tl.get_logger("degraded")
    log.info("will-fail")
    assert not tl.flush(timeout=10)
    health = log.health()
    assert health["write_failures"] >= 1
    assert health["fallback_writes"] >= 1
    assert not tl.shutdown(timeout=10)


def test_bare_file_sink_core_keeps_native_fast_path(tmp_path):
    from tracing_logger import _core

    path = tmp_path / "raw.log"
    tl.setup_logging(
        _config(
            tmp_path,
            "bare-core",
            sinks=(tl.Handler("raw", _core.FileSinkCore(str(path))),),
            fmt="%(message)s",
        )
    )
    log = tl.get_logger("bare-core")
    log.info("native-core")
    assert log.flush(timeout=10)

    stats = log.health()["handler_stats"][0]
    assert stats["native"] is True
    assert stats["io_backend"] in ("iocp", "buffered", "io_uring")
    assert path.read_text(encoding="utf-8").splitlines() == ["native-core"]


def test_json_extra_with_non_finite_float_stays_valid_json(tmp_path):
    sink = _ListSink()
    tl.setup_logging(
        _config(
            tmp_path,
            "json-nan",
            sinks=(tl.Handler("capture", sink),),
            json=True,
        )
    )
    log = tl.get_logger("json-nan")
    log.info("payload", extra={"x": float("nan"), "ok": 1})
    assert log.flush(timeout=10)

    payload = json.loads(sink.lines[0])
    assert payload["ok"] == 1
    assert "x" in payload


def test_archive_namespace_is_reserved(tmp_path):
    tl.setup_logging(tl.LoggerConfig(base_path=tmp_path, name="app", when=None))
    tl.get_logger("app")
    with pytest.raises(RuntimeError, match="archive namespace"):
        tl.get_logger(
            "other",
            config=_config(
                tmp_path,
                "other",
                sinks=(tl.FileSink(tmp_path / "app.log.1"),),
            ),
        )


def test_batched_record_flushes_after_interval(tmp_path):
    path = tmp_path / "deferred.log"
    tl.setup_logging(
        _config(
            tmp_path,
            "deferred",
            sinks=(tl.FileSink(path),),
            fmt="%(message)s",
            producer_flush_interval_ms=5,
        )
    )
    log = tl.get_logger("deferred")
    log.info("deferred-record", log_batch=True)

    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if path.exists() and "deferred-record" in path.read_text(encoding="utf-8"):
            break
        time.sleep(0.01)
    assert "deferred-record" in path.read_text(encoding="utf-8")


def test_sync_each_batch_flushes_python_target_even_when_flush_each_is_false(
    tmp_path, monkeypatch
):
    """`sync_each_batch` 必须自身触发 flush，不能依赖 `flush_each`."""
    from tracing_logger import sink as sink_module

    calls: list[int] = []
    real_fsync = os.fsync

    def counting_fsync(fd: int) -> None:
        calls.append(fd)
        real_fsync(fd)

    monkeypatch.setattr(sink_module.os, "fsync", counting_fsync)
    path = tmp_path / "durable.log"
    # color=True 强制走 Python 回退实现，才能观察到 Python 侧的 fsync 调用.
    tl.setup_logging(
        _config(
            tmp_path,
            "durable",
            sinks=(
                tl.Handler(
                    "file",
                    tl.FileSink(
                        path,
                        color=True,
                        flush_each=False,
                        sync_each_batch=True,
                    ),
                ),
            ),
            fmt="%(message)s",
        )
    )
    log = tl.get_logger("durable")
    log.info("durable-line")
    assert log.flush(timeout=10)
    assert calls, "sync_each_batch did not fsync when flush_each=False"
    assert "durable-line" in path.read_text(encoding="utf-8")
