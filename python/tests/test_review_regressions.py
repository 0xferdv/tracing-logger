"""代码审查中假阳性与类型契约的独立回归测试。"""

from __future__ import annotations

import ast
import asyncio
import json
import sys
import time
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl
import tracing_logger.sink as sink_module


@pytest.fixture(autouse=True)
def clean_logging():
    tl.shutdown(timeout=10)
    tl.disable(0)
    yield
    tl.shutdown(timeout=10)
    tl.disable(0)


def _config(tmp_path: Path, name: str, **overrides) -> tl.LoggerConfig:
    options = {
        "base_path": tmp_path,
        "name": name,
        "files": False,
        "console": False,
        "when": None,
    }
    options.update(overrides)
    return tl.LoggerConfig(**options)


def test_python_file_fallback_is_selected_and_injection_is_observed(tmp_path, monkeypatch):
    native_calls: list[str] = []

    def forbidden_native(*args, **kwargs):
        native_calls.append("called")
        raise AssertionError("color=True must not construct FileSinkCore")

    monkeypatch.setattr(sink_module._core, "FileSinkCore", forbidden_native)
    path = tmp_path / "fallback.log"
    sink = tl.FileSink(path, color=True, flush_each=True)

    assert sink._native is None
    assert sink._impl is not None
    sink.write("fallback-line")
    sink.close()
    assert native_calls == []
    assert path.read_text(encoding="utf-8") == "fallback-line\n"


def test_python_rate_limit_waits_instead_of_only_preserving_count(tmp_path):
    tl.setup_logging(
        _config(
            tmp_path,
            "review-rate-limit",
            fmt="%(message)s",
            rate_limit=1,
            sinks=(tl.NullSink(),),
        )
    )
    log = tl.get_logger("review-rate-limit")

    started = time.monotonic()
    for index in range(3):
        log.info("limited-%d", index)
    elapsed = time.monotonic() - started

    assert elapsed >= 0.9
    assert log.flush(timeout=10)
    assert log.health()["emitted"] == 3


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_json_is_rejected_by_a_strict_parser(tmp_path, value):
    class Capture:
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
    tl.setup_logging(
        _config(
            tmp_path,
            "review-strict-json",
            json=True,
            sinks=(tl.Handler("capture", sink),),
        )
    )
    log = tl.get_logger("review-strict-json")
    log.info("payload", extra={"value": value})
    assert log.flush(timeout=10)

    def reject_constant(token: str):
        pytest.fail(f"non-standard JSON constant emitted: {token}")

    payload = json.loads(sink.lines[0], parse_constant=reject_constant)
    assert payload["message"] == "payload"
    assert "value" in payload


def test_core_stub_declares_after_fork_and_async_handler_name_removal():
    stub_path = Path(tl.__file__).with_name("_core.pyi")
    tree = ast.parse(stub_path.read_text(encoding="utf-8"), filename=str(stub_path))
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    assert "after_fork" in functions
    logger = next(
        node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Logger"
    )
    removal = next(
        node
        for node in logger.body
        if isinstance(node, ast.FunctionDef) and node.name == "aremove_handler"
    )
    handler = next(arg for arg in removal.args.args if arg.arg == "handler")
    assert "Handler | str" in ast.unparse(handler.annotation)
    assert callable(tl._core.after_fork)


def test_async_handler_removal_accepts_a_registered_name(tmp_path):
    async def exercise() -> None:
        runtime = tl.Runtime(
            _config(
                tmp_path,
                "review-remove-name",
                sinks=(tl.Handler("capture", tl.NullSink()),),
            )
        )
        try:
            log = runtime.logger()
            assert await log.aremove_handler("capture", timeout=5)
            assert log.handlers == ()
        finally:
            assert runtime.shutdown(timeout=10)

    asyncio.run(exercise())
