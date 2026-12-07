"""标准库 logging 桥接的兼容性契约.

桥接层必须保留 stdlib 的 formatter、filter、propagate、异常与配置语义，
同时把最终文本交给 tracing-logger 的有界写管线.
"""

from __future__ import annotations

import io
import json
import logging
import logging.config
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Any:
    root = logging.getLogger()
    saved_handlers = tuple(root.handlers)
    saved_filters = tuple(root.filters)
    saved_level = root.level
    saved_disabled = root.manager.disable
    tl.uninstall_stdlib_bridge()
    tl.shutdown(timeout=10)
    tl.setup_logging(tl.LoggerConfig.testing("bridge-default"))
    try:
        yield
    finally:
        tl.uninstall_stdlib_bridge()
        for handler in tuple(root.handlers):
            if handler not in saved_handlers:
                root.removeHandler(handler)
                handler.close()
        root.handlers[:] = saved_handlers
        root.filters[:] = saved_filters
        root.setLevel(saved_level)
        logging.disable(saved_disabled)
        tl.shutdown(timeout=10)


def _config(tmp_path: Path, **overrides: Any) -> tl.LoggerConfig:
    values: dict[str, Any] = {
        "base_path": tmp_path,
        "name": "bridge",
        "when": None,
        "console": False,
        "files": True,
        "flush_each": True,
    }
    values.update(overrides)
    return tl.LoggerConfig(**values)


def _subprocess_env() -> dict[str, str]:
    env = os.environ.copy()
    current = env.get("PYTHONPATH")
    env["PYTHONPATH"] = str(_PACKAGE_ROOT) if not current else f"{_PACKAGE_ROOT}{os.pathsep}{current}"
    return env


def test_preformatted_ingress_does_not_reinterpret_percent_or_core_template(tmp_path: Path) -> None:
    config = _config(tmp_path, fmt="CORE:%(message)s")
    log = tl.get_logger(config.name, config=config)

    assert log.log_preformatted("INFO", "literal %s and 100%") is True
    assert tl.flush(timeout=10)
    assert config.file_path().read_text(encoding="utf-8") == "literal %s and 100%\n"

    log.setLevel("ERROR")
    assert log.log_preformatted("INFO", "filtered") is False
    assert tl.flush(timeout=10)
    assert config.file_path().read_text(encoding="utf-8") == "literal %s and 100%\n"


def test_preformatted_json_keeps_text_and_explicit_extra(tmp_path: Path) -> None:
    config = _config(tmp_path, json=True)
    log = tl.get_logger(config.name, config=config)

    assert log.log_preformatted(
        "WARNING",
        "formatted %s",
        extra={"request_id": "req-1"},
    )
    assert tl.flush(timeout=10)
    payload = json.loads(config.file_path().read_text(encoding="utf-8"))
    assert payload["message"] == "formatted %s"
    assert payload["level"] == "WARNING"
    assert payload["request_id"] == "req-1"

    with pytest.raises(KeyError):
        log.log_preformatted("INFO", "bad extra", extra={"message": "reserved"})


def test_handler_preserves_stdlib_formatter_and_propagation(tmp_path: Path) -> None:
    config = _config(tmp_path, fmt="CORE:%(message)s")
    handler = tl.TracingHandler(config)
    handler.setFormatter(logging.Formatter("%(levelname)s|%(name)s|%(message)s"))
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(logging.INFO)

    logging.getLogger("app.child").info("hello %s", "world")
    assert tl.flush(timeout=10)
    assert config.file_path().read_text(encoding="utf-8") == "INFO|app.child|hello world\n"


def test_internal_warning_does_not_reenter_stdlib_bridge(tmp_path: Path) -> None:
    """库自身的告警不能经 root bridge 重入管线.

    修复前：内部告警走 ``logging.getLogger("tracing_logger").warning`` 并传播到
    root；root 上的 `TracingHandler` 把它当作业务记录重新入队，worker 未就绪时
    还会记成 stderr 兜底，让 ``flush()`` 永久返回 False（io_uring 不可用的
    容器里必现）. 修复后告警只停在库自己的 logger 上.
    """
    broken = tmp_path / "not-a-file"
    broken.mkdir()
    config = _config(
        tmp_path,
        files=False,
        console=False,
        sinks=(tl.FileSink(broken),),
    )
    handler = tl.TracingHandler(config)
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)

    logging.getLogger("bridge.child").info("cannot open")
    assert handler.logger.flush(timeout=10)

    health = handler.logger.health()
    assert health["write_failures"] >= 1, health
    assert health["accepted"] == 1, health
    assert logging.getLogger("tracing_logger").propagate is False


def test_handler_preserves_exception_and_stack_info(tmp_path: Path) -> None:
    config = _config(tmp_path)
    handler = tl.TracingHandler(config)
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(logging.INFO)

    try:
        1 / 0
    except ZeroDivisionError:
        logging.getLogger("app").exception("boom %s", "value", stack_info=True)

    assert tl.flush(timeout=10)
    text = config.error_file_path().read_text(encoding="utf-8")
    assert "boom value" in text
    assert "ZeroDivisionError" in text
    assert "Stack (most recent call last)" in text


def test_handler_respects_stdlib_filters_and_logger_adapter(tmp_path: Path) -> None:
    config = _config(tmp_path)
    handler = tl.TracingHandler(config)
    handler.setFormatter(logging.Formatter("%(request_id)s:%(message)s"))

    class RejectLowercase(logging.Filter):
        def filter(self, record: logging.LogRecord) -> bool:
            return "drop" not in record.getMessage()

    handler.addFilter(RejectLowercase())
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    adapter = logging.LoggerAdapter(logging.getLogger("app"), {"request_id": "req-7"})

    adapter.info("drop this")
    adapter.info("keep %s", "this")
    assert tl.flush(timeout=10)
    assert config.file_path().read_text(encoding="utf-8") == "req-7:keep this\n"


def test_handler_uses_handle_error_for_formatter_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _config(tmp_path)
    handler = tl.TracingHandler(config)
    errors: list[logging.LogRecord] = []

    class BrokenFormatter(logging.Formatter):
        def format(self, record: logging.LogRecord) -> str:
            raise RuntimeError("formatter failed")

    handler.setFormatter(BrokenFormatter())
    monkeypatch.setattr(handler, "handleError", errors.append)
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(logging.INFO)

    logging.getLogger("app").info("message")
    assert len(errors) == 1
    assert errors[0].getMessage() == "message"


def test_installer_is_idempotent_and_restores_root(tmp_path: Path) -> None:
    config = _config(tmp_path)
    root = logging.getLogger()
    existing = logging.StreamHandler(io.StringIO())
    root.addHandler(existing)
    root.setLevel(logging.WARNING)

    handler = tl.install_stdlib_bridge(
        config,
        level=logging.INFO,
        replace_handlers=True,
    )
    assert root.handlers == [handler]
    assert root.level == logging.INFO
    assert tl.install_stdlib_bridge(config) is handler

    logging.getLogger("app").info("installed")
    assert tl.uninstall_stdlib_bridge() is True
    assert existing in root.handlers
    assert handler not in root.handlers
    assert root.level == logging.WARNING
    assert config.file_path().read_text(encoding="utf-8") == "installed\n"
    assert tl.uninstall_stdlib_bridge() is False


def test_uninstall_preserves_handlers_added_after_install(tmp_path: Path) -> None:
    root = logging.getLogger()
    previous = logging.NullHandler()
    root.addHandler(previous)
    tl.install_stdlib_bridge(_config(tmp_path), replace_handlers=True)
    added = logging.NullHandler()
    root.addHandler(added)

    assert tl.uninstall_stdlib_bridge()
    assert previous in root.handlers
    assert added in root.handlers


def test_handler_structured_mode_serializes_dynamic_fields(tmp_path: Path) -> None:
    config = _config(tmp_path, json=True)
    handler = tl.TracingHandler(config, structured=True)
    handler.setFormatter(logging.Formatter("%(message)s"))
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(logging.INFO)

    logging.getLogger("app").info("event", extra={"request_id": "req-json", "count": 3})
    assert tl.flush(timeout=10)
    payload = json.loads(config.file_path().read_text(encoding="utf-8"))
    assert payload["message"] == "event"
    assert payload["request_id"] == "req-json"
    assert payload["count"] == 3
    assert "args" not in payload


def test_dictconfig_can_construct_handler_in_subprocess(tmp_path: Path) -> None:
    script = r"""
import logging
import logging.config
import sys
from pathlib import Path
import tracing_logger as tl

base = Path(sys.argv[1])
logging.config.dictConfig({
    "version": 1,
    "disable_existing_loggers": False,
    "handlers": {
        "tracing": {
            "()": "tracing_logger.integrations.logging.TracingHandler",
            "level": "INFO",
            "formatter": "simple",
            "config": {"base_path": str(base), "name": "dict", "when": None,
                       "console": False, "files": True},
        }
    },
    "formatters": {"simple": {"format": "%(levelname)s:%(name)s:%(message)s"}},
    "root": {"handlers": ["tracing"], "level": "INFO"},
})
logging.getLogger("dict.child").info("dict %s", "ok")
assert tl.flush(timeout=10)
"""
    subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        cwd=tmp_path,
        env=_subprocess_env(),
        check=True,
        capture_output=True,
        text=True,
    )
    assert (tmp_path / "dict.log").read_text(encoding="utf-8") == "INFO:dict.child:dict ok\n"


def test_fileconfig_can_construct_handler_in_subprocess(tmp_path: Path) -> None:
    config_path = tmp_path / "logging.ini"
    handler_config = {
        "base_path": str(tmp_path),
        "name": "filecfg",
        "when": None,
        "console": False,
        "files": True,
    }
    config_path.write_text(
        f"""
[loggers]
keys=root

[handlers]
keys=tracing

[formatters]
keys=simple

[logger_root]
level=INFO
handlers=tracing

[handler_tracing]
class=tracing_logger.integrations.logging.TracingHandler
level=INFO
formatter=simple
args=({handler_config!r},)

[formatter_simple]
format=%(levelname)s:%(name)s:%(message)s
""",
        encoding="utf-8",
    )
    script = r"""
import logging
import logging.config
import sys
from pathlib import Path
import tracing_logger as tl

base = Path(sys.argv[1])
tl.setup_logging(tl.LoggerConfig(base_path=base, name="filecfg", when=None,
                                 console=False, files=True))
logging.config.fileConfig(sys.argv[2], disable_existing_loggers=False)
logging.getLogger("filecfg.child").info("file %s", "ok")
assert tl.flush(timeout=10)
"""
    subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), str(config_path)],
        cwd=tmp_path,
        env=_subprocess_env(),
        check=True,
        capture_output=True,
        text=True,
    )
    assert (tmp_path / "filecfg.log").read_text(encoding="utf-8") == "INFO:filecfg.child:file ok\n"


def test_structlog_processor_formatter_uses_bridge(tmp_path: Path) -> None:
    structlog = pytest.importorskip("structlog")
    config = _config(tmp_path)
    handler = tl.TracingHandler(config)
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=[
            structlog.stdlib.add_log_level,
            structlog.processors.format_exc_info,
        ],
        processors=[structlog.processors.JSONRenderer()],
    )
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_log_level,
            structlog.stdlib.add_logger_name,
            structlog.processors.format_exc_info,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    try:
        structlog.get_logger("app").info("event", key="value")
        assert tl.flush(timeout=10)
    finally:
        structlog.reset_defaults()
    payload = json.loads(config.file_path().read_text(encoding="utf-8"))
    assert payload["event"] == "event"
    assert payload["key"] == "value"
    assert payload["level"] == "info"
    assert payload["logger"] == "app"
