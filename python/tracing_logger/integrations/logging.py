"""标准库 :mod:`logging` 与 tracing-logger 的桥接.

桥接层只负责把标准库已经格式化的记录送入有界写管线.
logger 层级、``propagate``、过滤器和 formatter 仍由标准库处理.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from tracing_logger.config import LoggerConfig
from tracing_logger.registry import get_logger

_STANDARD_RECORD_FIELDS = frozenset(
    logging.LogRecord("", 0, "", 0, "", (), None).__dict__
) | {"asctime", "message"}


def _coerce_config(config: LoggerConfig | Mapping[str, Any] | None) -> LoggerConfig:
    """把 dictConfig 传入的字典转换成 `LoggerConfig`.

    参数：`config` 为 `None` 时使用默认配置；映射按关键字展开.
    返回：可直接注册到 tracing-logger 的配置.
    错误：类型不受支持时抛 `TypeError`；字段非法时由 `LoggerConfig` 抛 `ValueError`.
    """
    if config is None:
        return LoggerConfig()
    if isinstance(config, LoggerConfig):
        return config
    if isinstance(config, Mapping):
        return LoggerConfig(**dict(config))
    raise TypeError(
        "config must be a LoggerConfig, mapping, or None, "
        f"got {type(config).__name__}"
    )


class TracingHandler(logging.Handler):
    """把标准库 `LogRecord` 转发给 tracing-logger.

    Args:
        config: tracing-logger 配置或 dictConfig 风格字典；与 `logger` 二选一.
        logger: 已存在的 tracing-logger `Logger`；与 `config` 二选一.
        level: 标准库 handler 级别，沿用 `logging.Handler` 语义.
        structured: 为 `True` 时把记录中的动态属性作为 JSON extra 传递.
        extra_fields: 结构化字段白名单；`None` 表示所有非标准 `LogRecord` 属性.

    Note:
        文本模式调用标准库 `self.format(record)` 后直接入队，不再套用
        tracing-logger 的 `fmt`，因此不会双重格式化.
    """

    def __init__(
        self,
        config: LoggerConfig | Mapping[str, Any] | None = None,
        *,
        logger: Any | None = None,
        level: int | str = logging.NOTSET,
        structured: bool = False,
        extra_fields: Iterable[str] | None = None,
    ) -> None:
        super().__init__(level)
        if config is not None and logger is not None:
            raise TypeError("config and logger are mutually exclusive")
        if logger is None:
            chosen = _coerce_config(config)
            logger = get_logger(chosen.name, config=chosen)
        self._logger = logger
        self.structured = bool(structured)
        self.extra_fields = None if extra_fields is None else tuple(extra_fields)
        if self.extra_fields is not None:
            invalid = [name for name in self.extra_fields if not isinstance(name, str) or not name]
            if invalid:
                raise TypeError("extra_fields must contain non-empty strings")

    @property
    def logger(self) -> Any:
        """底层 tracing-logger `Logger`，只读."""
        return self._logger

    def _structured_extra(self, record: logging.LogRecord) -> dict[str, Any]:
        """提取允许进入 JSON 的动态字段.

        参数：`record` 是标准库已经过 filter/formatter 处理的记录.
        返回：字段字典；白名单模式下不存在的属性直接跳过.
        原因：默认排除 `LogRecord` 内置字段，避免把异常栈和时间戳重复序列化.
        """
        if self.extra_fields is not None:
            extra: dict[str, Any] = {}
            for name in self.extra_fields:
                try:
                    extra[name] = getattr(record, name)
                except AttributeError:
                    continue
            return extra
        return {
            name: value
            for name, value in record.__dict__.items()
            if name not in _STANDARD_RECORD_FIELDS
        }

    def emit(self, record: logging.LogRecord) -> None:
        """格式化并入队一条标准库记录.

        参数：`record` 由标准库 `Logger.callHandlers` 提供.
        返回：无.
        错误：格式化或入队异常按标准库语义交给 `handleError`，不向业务抛出.
        """
        try:
            text = self.format(record)
            extra = self._structured_extra(record) if self.structured else None
            self._logger.log_preformatted(record.levelno, text, extra=extra)
        except RecursionError:
            raise
        except Exception:
            self.handleError(record)

    def flush(self) -> None:
        """排空底层 logger 的队列并刷新输出目标."""
        self._logger.flush()

    def close(self) -> None:
        """刷新后关闭 handler；不关闭可能被其他 handler 共用的 logger."""
        try:
            self.flush()
        finally:
            super().close()

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(logger={self._logger.name!r}, "
            f"structured={self.structured!r})"
        )


@dataclass(slots=True)
class _InstallState:
    """一次 root logger 桥接安装的恢复快照."""

    handler: TracingHandler
    previous_handlers: tuple[logging.Handler, ...]
    previous_level: int
    replace_handlers: bool


_INSTALL_LOCK = threading.RLock()
_INSTALL_STATE: _InstallState | None = None


def install_stdlib_bridge(
    config: LoggerConfig | Mapping[str, Any] | None = None,
    *,
    logger: Any | None = None,
    level: int | str = logging.INFO,
    replace_handlers: bool = False,
    structured: bool = False,
    extra_fields: Iterable[str] | None = None,
) -> TracingHandler:
    """显式把 tracing-logger 安装到 root logger.

    参数：`config`/`logger` 与 `TracingHandler` 相同；`level` 是 root logger 级别；
    `replace_handlers=True` 时替换现有 root handlers，否则追加.
    返回：本次安装的 handler；重复安装返回第一个 handler，不修改全局状态.
    错误：配置或 handler 构造失败时抛出，root logger 保持不变.
    """
    global _INSTALL_STATE
    with _INSTALL_LOCK:
        if _INSTALL_STATE is not None:
            return _INSTALL_STATE.handler
        handler = TracingHandler(
            config,
            logger=logger,
            level=level,
            structured=structured,
            extra_fields=extra_fields,
        )
        root = logging.getLogger()
        previous_handlers = tuple(root.handlers)
        previous_level = root.level
        try:
            root.setLevel(level)
            if replace_handlers:
                for existing in previous_handlers:
                    root.removeHandler(existing)
            root.addHandler(handler)
        except BaseException:
            root.handlers[:] = previous_handlers
            root.setLevel(previous_level)
            handler.close()
            raise
        _INSTALL_STATE = _InstallState(
            handler=handler,
            previous_handlers=previous_handlers,
            previous_level=previous_level,
            replace_handlers=replace_handlers,
        )
        return handler


def uninstall_stdlib_bridge() -> bool:
    """移除 root bridge，并尽力恢复安装前的 handlers 与级别.

    返回：存在并移除安装状态时为 `True`；未安装时为 `False`.
    说明：安装后新增的 root handler 会保留，避免卸载时删除宿主程序的新配置.
    """
    global _INSTALL_STATE
    with _INSTALL_LOCK:
        state = _INSTALL_STATE
        if state is None:
            return False
        root = logging.getLogger()
        root.removeHandler(state.handler)
        restored = list(state.previous_handlers)
        for current in root.handlers:
            if current not in restored:
                restored.append(current)
        root.handlers[:] = restored
        root.setLevel(state.previous_level)
        try:
            state.handler.close()
        finally:
            _INSTALL_STATE = None
        return True
