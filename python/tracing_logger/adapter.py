#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : adapter.py
# @Time   : 2026/12/03

"""标准库风格的 `LoggerAdapter`.

Adapter 只做两件事：把固定的上下文字典合并进每次调用的 `extra=`，并把
`stack_level` 上移一层，让 caller 指向业务代码而不是 adapter 自身。
底层 logger 仍是 tracing_logger 的扁平模型，不引入 parent/propagate.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import tracing_logger._core as _core

_LEVEL_METHODS = (
    "debug",
    "info",
    "warning",
    "warn",
    "error",
    "critical",
    "fatal",
    "exception",
)
_ASYNC_LEVEL_METHODS = tuple(f"a{name}" for name in _LEVEL_METHODS)


class LoggerAdapter:
    """给一个 logger 绑定固定 `extra` 上下文.

    Args:
        logger (Logger): 底层 logger.
        extra (Mapping[str, Any] | None, optional): 每次调用都会合并的上下文字段；
            调用点的 `extra=` 优先覆盖同名键.

    Note:
        `extra` 只在模板引用对应 `%(field)s` 或 JSON 模式下可见；
        不实现标准库的 `LoggerAdapter.process()` 钩子，子类可自行覆盖 `_merge`.
    """

    def __init__(
        self,
        logger: _core.Logger,
        extra: Mapping[str, Any] | None = None,
    ) -> None:
        self.logger = logger
        self.extra: dict[str, Any] = dict(extra or {})

    @property
    def name(self) -> str:
        """底层 logger 名."""
        return self.logger.name

    @property
    def level(self) -> int:
        """底层 logger 的数值级别."""
        return self.logger.level

    @level.setter
    def level(self, value: int | str) -> None:
        self.logger.level = value

    def isEnabledFor(self, level: int) -> bool:
        """透传底层级别判断."""
        return self.logger.isEnabledFor(level)

    def getEffectiveLevel(self) -> int:
        """透传底层生效级别."""
        return self.logger.getEffectiveLevel()

    def setLevel(self, level: int | str) -> None:
        """透传底层 `setLevel`."""
        self.logger.setLevel(level)

    def hasHandlers(self) -> bool:
        """透传底层 `hasHandlers`."""
        return self.logger.hasHandlers()

    def process(self, msg: Any, kwargs: dict[str, Any]) -> tuple[Any, dict[str, Any]]:
        """标准库扩展点：合并固定上下文并上移 caller 一层."""
        return msg, self._merge(kwargs)

    def _merge(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        """合并固定上下文并上移 caller 一层."""
        merged = dict(kwargs)
        extra = dict(self.extra)
        call_extra = merged.get("extra")
        if call_extra:
            extra.update(call_extra)
        if extra:
            merged["extra"] = extra
        else:
            merged.pop("extra", None)
        merged["stack_level"] = int(merged.get("stack_level", 1)) + 1
        return merged

    def log(self, level: int | str, msg: Any, *args: Any, **kwargs: Any) -> None:
        """按显式级别记录."""
        msg, kwargs = self.process(msg, kwargs)
        self.logger.log(level, msg, *args, **kwargs)

    def alog(
        self, level: int | str, msg: Any, *args: Any, **kwargs: Any
    ) -> Any:
        """异步按显式级别记录."""
        msg, kwargs = self.process(msg, kwargs)
        return self.logger.alog(level, msg, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        """其余方法（flush/add_handler 等）直接委托底层 logger."""
        return getattr(self.logger, name)

    def __repr__(self) -> str:
        return f"LoggerAdapter({self.logger.name!r}, {self.extra!r})"


def _make_level_method(name: str) -> Any:
    """生成同步级别方法，避免 8 个手写函数体."""

    def method(self: LoggerAdapter, msg: Any, *args: Any, **kwargs: Any) -> None:
        msg, kwargs = self.process(msg, kwargs)
        getattr(self.logger, name)(msg, *args, **kwargs)

    method.__name__ = name
    return method


def _make_async_level_method(name: str) -> Any:
    """生成异步级别方法."""

    def method(self: LoggerAdapter, msg: Any, *args: Any, **kwargs: Any) -> Any:
        msg, kwargs = self.process(msg, kwargs)
        return getattr(self.logger, name)(msg, *args, **kwargs)

    method.__name__ = name
    return method


for _name in _LEVEL_METHODS:
    setattr(LoggerAdapter, _name, _make_level_method(_name))
for _name in _ASYNC_LEVEL_METHODS:
    setattr(LoggerAdapter, _name, _make_async_level_method(_name))

__all__ = ("LoggerAdapter",)
