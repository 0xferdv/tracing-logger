#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : logger.py
# @Time   : 2026/11/26

"""Logger 类型.

Logger 的方法由原生扩展实现, 本模块只负责导出.
"""

from tracing_logger._core import Logger


def _has_handlers(self: Logger) -> bool:
    """是否存在可用 handler，语义对齐标准库 `Logger.hasHandlers()`."""
    return bool(self.handlers)


def _get_child(self: Logger, suffix: str) -> Logger:
    """按名字前缀派生 logger.

    注意：这是名字拼接，不实现标准库的 parent/propagate 继承；
    子 logger 仍是独立 logger，但会复制父 logger 的配置、过滤器和输出目标.
    显式 `Runtime` 的 logger 在同一个 Runtime 内派生；其余走全局注册表.
    """
    if not suffix:
        raise ValueError("getChild() suffix must not be empty")
    from tracing_logger.runtime import _child_for

    child = _child_for(self, suffix)
    if child is not None:
        return child
    from tracing_logger.registry import get_child_logger

    return get_child_logger(self.name, suffix)


# 标准库命名风格的方法别名；handler 类型仍是 tracing_logger 的原生 Handler/Sink.
Logger.addHandler = Logger.add_handler  # type: ignore[attr-defined]
Logger.removeHandler = Logger.remove_handler  # type: ignore[attr-defined]
Logger.hasHandlers = _has_handlers  # type: ignore[attr-defined]
Logger.getChild = _get_child  # type: ignore[attr-defined]

__all__ = ("Logger",)
