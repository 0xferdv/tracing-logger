"""第三轮 JSON/格式化审查的独立回归用例。"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from collections import UserDict
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl


class CaptureSink:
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


@pytest.fixture(autouse=True)
def clean_logging():
    tl.shutdown(timeout=10)
    tl.disable(0)
    yield
    tl.shutdown(timeout=10)
    tl.disable(0)
    logging.addLevelName(logging.INFO, "INFO")



def test_json_budget_uses_bounded_extra_rendering(tmp_path: Path, monkeypatch) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-total-budget",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-total-budget")

    huge = "x" * (17 * 1024 * 1024)
    dumps_calls: list[str] = []

    def guarded_dumps(value, *args, **kwargs):
        dumps_calls.append(type(value).__name__)
        return json_dumps(value, *args, **kwargs)

    json_dumps = json.dumps
    monkeypatch.setattr(json, "dumps", guarded_dumps)

    log.info("m" * (17 * 1024 * 1024), extra={"nested": [{"payload": huge}]})
    assert log.flush(timeout=10)

    assert dumps_calls == []
    assert sink.lines == []
    assert log.health()["format_failures"] == 1


def test_json_budget_failure_has_small_explicit_diagnostic(tmp_path: Path, capsys) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-budget-diagnostic",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-budget-diagnostic")

    log.info(
        "m" * (17 * 1024 * 1024),
        exc_info=(ValueError, ValueError("e" * (17 * 1024 * 1024)), None),
    )
    assert log.flush(timeout=10)

    diagnostic = capsys.readouterr().err
    assert sink.lines == []
    assert "32 MiB" in diagnostic
    assert len(diagnostic) < 64 * 1024
    assert log.health()["format_failures"] == 1


def test_bounded_json_preserves_fallback_and_escaping_semantics(tmp_path: Path) -> None:
    class Custom:
        def __str__(self) -> str:
            return "custom-value"

    class WeirdFloat(float):
        def __repr__(self) -> str:
            return "not-json"

    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-fallback-semantics",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-fallback-semantics")

    log.info(
        "line\n\x1b",
        extra={
            "nan": float("nan"),
            "inf": float("inf"),
            "nested": [{"text": 'quote"\\\n'}],
            "nested_nan": [1, float("nan")],
            "tuple": (1, "two"),
            "keys": {1: "one", None: "none"},
            "float_subclass": WeirdFloat(1.5),
            "custom": Custom(),
        },
    )
    assert log.flush(timeout=10)

    payload = json.loads(sink.lines[0])
    assert payload["message"] == "line\n\x1b"
    assert payload["nan"] == "nan"
    assert payload["inf"] == "inf"
    assert payload["nested"] == [{"text": 'quote"\\\n'}]
    assert payload["nested_nan"] == "[1, nan]"
    assert payload["tuple"] == [1, "two"]
    assert payload["keys"] == {"1": "one", "null": "none"}
    assert payload["float_subclass"] == 1.5
    assert payload["custom"] == "custom-value"


def test_json_extra_surrogate_key_keeps_backslashreplace_semantics(tmp_path: Path) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-surrogate-key",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-surrogate-key")

    log.info("ok", extra={"bad\ud800key": "value"})
    assert log.flush(timeout=10)

    payload = json.loads(sink.lines[0])
    assert payload["bad\\ud800key"] == "value"
    assert log.health()["format_failures"] == 0


@pytest.mark.parametrize("json_mode", [False, True])
def test_standard_level_name_changes_are_immediate(tmp_path: Path, json_mode: bool) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name=f"dynamic-level-{json_mode}",
        files=False,
        console=False,
        when=None,
        json=json_mode,
        fmt=tl.DEFAULT_FORMAT if json_mode else "%(levelname)s %(message)s",
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger(f"dynamic-level-{json_mode}")

    log.info("before")
    log.info("before-again")
    logging.addLevelName(logging.INFO, "NOTICE")
    log.info("after")
    log.info("after-again")
    assert log.flush(timeout=10)

    if json_mode:
        assert [json.loads(line)["level"] for line in sink.lines] == [
            "INFO",
            "INFO",
            "NOTICE",
            "NOTICE",
        ]
    else:
        assert sink.lines == [
            "INFO before",
            "INFO before-again",
            "NOTICE after",
            "NOTICE after-again",
        ]


@pytest.mark.parametrize("json_mode", [False, True])
def test_logger_filter_mapping_args_are_used(tmp_path: Path, json_mode: bool) -> None:
    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = "rewritten %(who)s"
            record.args = UserDict({"who": "mapping"})
            return True

    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name=f"logger-mapping-{json_mode}",
        files=False,
        console=False,
        when=None,
        json=json_mode,
        fmt=tl.DEFAULT_FORMAT if json_mode else "%(message)s",
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger(f"logger-mapping-{json_mode}")
    log.addFilter(Rewrite())

    log.info("original")
    assert log.flush(timeout=10)

    assert len(sink.lines) == 1
    if json_mode:
        assert json.loads(sink.lines[0])["message"] == "rewritten mapping"
    else:
        assert sink.lines == ["rewritten mapping"]


def test_positional_mapping_args_are_used(tmp_path: Path) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="positional-mapping",
        files=False,
        console=False,
        when=None,
        fmt="%(message)s",
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("positional-mapping")

    log.info("%(who)s", UserDict({"who": "mapping"}))
    assert log.flush(timeout=10)
    assert sink.lines == ["mapping"]


def test_async_logger_filter_mapping_args_are_used(tmp_path: Path) -> None:
    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = "async %(who)s"
            record.args = UserDict({"who": "mapping"})
            return True

    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="async-logger-mapping",
        files=False,
        console=False,
        when=None,
        fmt="%(message)s",
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("async-logger-mapping")
    log.addFilter(Rewrite())

    async def emit() -> None:
        await log.ainfo("original")

    asyncio.run(emit())
    assert log.flush(timeout=10)
    assert sink.lines == ["async mapping"]


@pytest.mark.parametrize("json_mode", [False, True])
def test_handler_filter_mapping_args_are_used_on_rerender(
    tmp_path: Path, json_mode: bool
) -> None:
    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            record.msg = "handler %(who)s"
            record.args = UserDict({"who": "mapping"})
            return True

    sink = CaptureSink()
    handler = tl.Handler("capture", sink, filters=(Rewrite(),))
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name=f"handler-mapping-{json_mode}",
        files=False,
        console=False,
        when=None,
        json=json_mode,
        fmt=tl.DEFAULT_FORMAT if json_mode else "%(message)s",
        sinks=(handler,),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger(f"handler-mapping-{json_mode}")

    log.info("original")
    assert log.flush(timeout=10)

    assert len(sink.lines) == 1
    if json_mode:
        assert json.loads(sink.lines[0])["message"] == "handler mapping"
    else:
        assert sink.lines == ["handler mapping"]


@pytest.mark.parametrize(
    ("message", "args"),
    [
        ("%1000000000s", ("x",)),
        ("%.1000000000f", (1.0,)),
        ("%*s", (1000000000, "x")),
        ("%*s", (-1000000000, "x")),
        ("%*.*f", (1000000000, 1000000000, 1.0)),
        ("%(key)1000000000s", ({"key": "x"},)),
        ("prefix %(key)1000000000s suffix", ({"key": "x"},)),
        ("%s %1000000000s", ("x", "y")),
        ("%d", (1 << 200_000_000,)),
        ("%x", (1 << 200_000_000,)),
        ("%o", (1 << 200_000_000,)),
        ("%s", (1 << 200_000_000,)),
        ("%r", (1 << 200_000_000,)),
        ("%a", (1 << 200_000_000,)),
        ("%.999999999d", (1,)),
        ("%s", (b"x" * 10_000_000,)),
        ("%r", ("\x01" * 10_000_000,)),
        ("%a", ("é" * 10_000_000,)),
        ("%s", (["x" * 40_000_000],)),
        ("%r", ({"key": "x" * 40_000_000},)),
    ],
)
def test_json_percent_width_and_precision_are_rejected_before_allocation(
    tmp_path: Path, message: str, args: tuple
) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-format-width-budget",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-format-width-budget")

    log.info(message, *args)
    assert log.flush(timeout=10)

    assert sink.lines == []
    assert log.health()["format_failures"] == 1


@pytest.mark.parametrize("kind", ["scalar", "mapping"])
def test_json_filter_scalar_and_generic_mapping_args_are_preflighted(
    tmp_path: Path, kind: str
) -> None:
    huge = 1 << 200_000_000

    class Rewrite(tl.Filter):
        def filter(self, record: object) -> bool:
            if kind == "scalar":
                record.msg = "%s"
                record.args = huge
            else:
                record.msg = "%(key)s"
                record.args = UserDict({"key": huge})
            return True

    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name=f"json-filter-args-{kind}",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger(cfg.name)
    log.addFilter(Rewrite())

    log.info("original")
    assert log.flush(timeout=10)
    assert sink.lines == []
    assert log.health()["format_failures"] == 1


@pytest.mark.parametrize("message", [b"x" * 40_000_000, ["x" * 40_000_000]])
def test_json_no_arg_builtin_message_is_rejected_before_str(tmp_path: Path, message) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-no-arg-budget",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-no-arg-budget")

    log.info(message)
    assert log.flush(timeout=10)

    assert sink.lines == []
    assert log.health()["format_failures"] == 1


@pytest.mark.parametrize(
    ("message", "args", "expected"),
    [
        ("%*.*f", (8, 2, 1.5), "    1.50"),
        ("%*s", (-8, "x"), "x       "),
        ("%(key)8.2s", ({"key": "abcdef"},), "      ab"),
        ("%% %*.*f", (8, 2, 1.5), "%     1.50"),
    ],
)
def test_json_percent_normal_width_semantics(
    tmp_path: Path, message: str, args: tuple, expected: str
) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-format-width-normal",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-format-width-normal")

    log.info(message, *args)
    assert log.flush(timeout=10)

    assert json.loads(sink.lines[0])["message"] == expected
    assert log.health()["format_failures"] == 0


@pytest.mark.parametrize(
    "nested",
    [
        {1: "a", "1": "b"},
        {"1": "a", 1: "b"},
        {None: "a", "null": "b"},
        {True: "a", "true": "b"},
        {1.0: "a", "1.0": "b"},
    ],
)
def test_json_nested_converted_key_collisions_are_last_wins(
    tmp_path: Path, nested: dict
) -> None:
    expected = json.dumps(nested)
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-key-collision",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-key-collision")

    log.info("ok", extra={"outer": [{"before": 0, "payload": nested, "after": 1}]})
    assert log.flush(timeout=10)

    pairs = json.loads(sink.lines[0], object_pairs_hook=lambda value: value)
    outer = dict(pairs)["outer"]
    nested_object = dict(outer[0])
    payload = nested_object["payload"]
    assert len(payload) == 1
    assert list(dict(payload).values()) == ["b"]
    assert list(nested_object) == ["before", "payload", "after"]
    assert log.health()["format_failures"] == 0


def test_json_key_collision_replacement_preserves_order_and_nested_values(
    tmp_path: Path
) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-key-collision-order",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-key-collision-order")

    log.info(
        "ok",
        extra={
            "payload": {
                1: "first",
                "middle": {"x": 1},
                2: "second",
                "1": {"replacement": [1, 2]},
                "tail": True,
            }
        },
    )
    assert log.flush(timeout=10)

    payload = json.loads(sink.lines[0], object_pairs_hook=lambda value: value)
    members = dict(payload)["payload"]
    assert [key for key, _ in members] == ["1", "middle", "2", "tail"]
    assert dict(dict(members)["1"]) == {"replacement": [1, 2]}


def test_json_collision_replacement_does_not_double_count_old_value(tmp_path: Path) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-key-collision-budget",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger(cfg.name)
    first = "x" * (20 * 1024 * 1024)
    replacement = "y" * (15 * 1024 * 1024)

    log.info("ok", extra={"payload": {1: first, "1": replacement}})
    assert log.flush(timeout=10)
    payload = json.loads(sink.lines[0])
    assert payload["payload"] == {"1": replacement}
    assert log.health()["format_failures"] == 0


def test_json_large_unique_dict_stays_within_member_limit(tmp_path: Path) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-large-dict",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-large-dict")
    value = {f"key-{index}": index for index in range(20_000)}

    log.info("ok", extra={"payload": value})
    assert log.flush(timeout=10)

    assert json.loads(sink.lines[0])["payload"] == value
    assert log.health()["format_failures"] == 0


def test_json_dict_over_member_limit_uses_bounded_fallback(tmp_path: Path) -> None:
    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-dict-member-limit",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-dict-member-limit")
    value = {f"key-{index}": index for index in range(65_537)}

    log.info("ok", extra={"payload": value})
    assert log.flush(timeout=10)

    # 超条目上限后仍有有界 repr 兜底；不承诺固定占位文本，但必须保留前缀且受预算约束.
    fallback = json.loads(sink.lines[0])["payload"]
    assert fallback.startswith("{'key-0': 0,")
    assert len(fallback.encode()) < 32 * 1024 * 1024
    assert log.health()["format_failures"] == 0


@pytest.mark.parametrize("kind", ["list", "dict", "indirect"])
def test_json_nested_cycles_fail_without_recursing_forever(tmp_path: Path, kind: str) -> None:
    if kind == "list":
        value = []
        value.append(value)
    elif kind == "dict":
        value = {}
        value["self"] = value
    else:
        value = []
        value.append({"back": value})

    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name=f"json-cycle-{kind}",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger(f"json-cycle-{kind}")

    log.info("ok", extra={"payload": value})
    assert log.flush(timeout=10)

    assert sink.lines == []
    assert log.health()["format_failures"] == 1


def test_json_deep_nesting_is_bounded(tmp_path: Path) -> None:
    value = "leaf"
    for _ in range(1000):
        value = [value]

    sink = CaptureSink()
    cfg = tl.LoggerConfig(
        base_path=tmp_path,
        name="json-deep-nesting",
        files=False,
        console=False,
        when=None,
        json=True,
        sinks=(tl.Handler("capture", sink),),
    )
    tl.setup_logging(cfg)
    log = tl.get_logger("json-deep-nesting")

    log.info("ok", extra={"payload": value})
    assert log.flush(timeout=10)

    assert len(sink.lines) == 1
    # 超过 128 层后整值走既有有界 fallback；明确固定文本，避免部分 JSON 泄漏.
    assert json.loads(sink.lines[0])["payload"] == "<unserializable>"
    assert log.health()["format_failures"] == 0
