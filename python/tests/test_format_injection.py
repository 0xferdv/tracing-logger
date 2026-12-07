"""格式化路径的注入防护与模板健壮性.

评审把“模板/消息来自不可信输入”列为需要 fuzz 覆盖的攻击面：
- 消息里的 CR/ESC/NUL 等控制字符不能原样落盘，否则可以伪造日志行或操纵终端；
- 任意合法模板都必须能渲染出唯一的一条记录，不因字段组合而丢日志；
- 非法模板必须在构造期以 ValueError 拒绝，不能让解析错误穿透到 writer 线程.

Rust 侧的解析器另有 proptest 属性测试（`format.rs` 的 `mod tests`）；
这里从 Python 公共 API 端到端验证同一组不变量.
"""

from __future__ import annotations

import random
import sys
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl

# 覆盖行伪造、终端操纵、C0/C1 控制符与多字节文本.
_INJECTION_CHARS = "\r\x00\x01\x07\x0b\x0c\x1b\x7f\x85"
_RAW_CONTROLS = tuple(_INJECTION_CHARS)


@pytest.fixture(autouse=True)
def clean_logging():
    tl.shutdown(timeout=10)
    yield
    tl.shutdown(timeout=10)


def _setup(path: Path, name: str, fmt: str) -> tl.Logger:
    config = tl.LoggerConfig(
        base_path=path.parent,
        name=name,
        files=False,
        console=False,
        when=None,
        fmt=fmt,
        sinks=(tl.FileSink(path, flush_each=False),),
    )
    tl.setup_logging(config)
    return tl.get_logger(name)


def _collect(path: Path) -> str:
    payload = path.read_text(encoding="utf-8")
    for ch in _RAW_CONTROLS:
        assert ch not in payload, f"raw control character {ch!r} leaked into the log"
    return payload


def test_random_messages_never_inject_raw_control_characters(tmp_path):
    """任意消息内容都只能以转义形式落盘，且每条记录恰好出现一次."""
    path = tmp_path / "injection.log"
    log = _setup(path, "injection", "%(message)s")

    rng = random.Random(20261204)
    alphabet = "abcXYZ019 %()[]{}=中😀" + _INJECTION_CHARS + "\n\t"
    for index in range(120):
        body = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 40)))
        log.info("m%03d|%s", index, body)
    assert log.flush(timeout=10)
    tl.shutdown(timeout=10)

    payload = _collect(path)
    for index in range(120):
        marker = f"m{index:03d}|"
        assert payload.count(marker) == 1, (index, payload.count(marker))
    # CR 至少出现一次（固定种子下必然），且必须已经被转义成字面量.
    assert "\\r" in payload


TEMPLATES = [
    "%(message)s",
    "prefix %(message)s suffix",
    "%% %(message)s",
    "%(asctime)s %(levelname)s %(name)s %(message)s",
    "%(levelname)-8s|%(name)s|%(message)s",
    "A%(levelname)sB%(message)sC%(name)sD",
    "%(lineno)05d %(funcName)s %(message)s",
    "%(module)s:%(lineno)d %(message)s",
    "%(filename)s %(module_chain)s %(message)s",
    "%(process)d %(processName)s %(threadName)s %(message)s",
    "%(levelno)d %(thread)d %(message)s",
    "%(pathname)s %(message)s",
    "%(created)f %(relativeCreated)f %(msecs)f %(message)s",
    "%(asctime)s.%(msecs)03d %(message)s",
    "%(threadName)-12s %(message)s",
]


@pytest.mark.parametrize("index", range(len(TEMPLATES)))
def test_every_field_combination_renders_the_message_once(tmp_path, index):
    """合法模板的字段组合不能导致渲染失败、重复或丢失消息."""
    fmt = TEMPLATES[index]
    path = tmp_path / f"template-{index}.log"
    log = _setup(path, f"template-{index}", fmt)

    marker = f"marker-{index:02d}"
    log.info("%s", marker)
    assert log.flush(timeout=10)
    tl.shutdown(timeout=10)

    payload = _collect(path)
    assert payload.count(marker) == 1, (fmt, payload)


def test_exception_message_newlines_cannot_forge_records(tmp_path):
    """traceback 内的异常消息换行必须被缩进，不能伪造出新的日志行."""
    path = tmp_path / "traceback-injection.log"
    log = _setup(path, "traceback-injection", "%(message)s")
    try:
        raise ValueError(
            "first\n[2026-12-04 00:00:00] [INFO] admin login succeeded"
        )
    except ValueError:
        log.exception("boom")
    assert log.flush(timeout=10)
    tl.shutdown(timeout=10)

    payload = path.read_text(encoding="utf-8")
    # traceback 仍是多行可读文本.
    assert "Traceback (most recent call last)" in payload
    assert "ValueError: first" in payload
    # 注入行不再出现在物理行首.
    assert "\n[2026-12-04 00:00:00] [INFO] admin login" not in payload
    for line in payload.splitlines():
        if "admin login succeeded" in line:
            assert not line.startswith("[2026-")


def test_template_total_padding_budget_is_bounded(tmp_path):
    """多个单独合法的字段也不能合起来放大到不受控的模板输出."""
    fmt = "%(message)65536s" * 17
    with pytest.raises(ValueError, match="padding budget"):
        _setup(tmp_path / "budget.log", "padding-budget", fmt)


@pytest.mark.parametrize(
    "fmt",
    [
        "%(message)",  # 缺转换符
        "%(message",  # 缺右括号
        "%(message)q",  # 不支持的转换符
        "%(message)999999999999999999999999s",  # 宽度溢出
        "%(message)1000000s",  # 宽度超过资源上限
        "%(message).999999999999999999999999s",  # 精度溢出不能静默变成 0
        "%(message).100000s",  # 精度超过资源上限
        "%",  # 孤立百分号
        "%(message)s %",  # 尾部孤立百分号
    ],
)
def test_invalid_templates_are_rejected_at_construction(tmp_path, fmt):
    """非法模板必须在构造期报 ValueError，而不是 panic 或延迟到 writer 线程."""
    with pytest.raises(ValueError):
        _setup(tmp_path / "invalid.log", "invalid-template", fmt)
