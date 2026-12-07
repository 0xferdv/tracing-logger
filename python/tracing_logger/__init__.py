#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/11/26

"""线程安全的 Python 日志包.

每个 logger 拥有独立的有界队列和写线程, 支持同步/异步调用、文件轮转、压缩、
JSON Lines 与 Python handler.

Examples:
    >>> from tracing_logger import LoggerConfig, basicConfig, getLogger
    >>> basicConfig(LoggerConfig(base_path="logs", name="app"))
    >>> log = getLogger("app")
    >>> log.info("order %s created", 42)
"""

from tracing_logger._core import (
    MAX_QUEUE_RECORDS,
    MAX_QUEUE_SIZE,
    MAX_QUEUED_BYTES,
    InstanceLockedError,
    NullSink,
    __version__,
    disable as _disable,
)
from logging import Filter
from tracing_logger.catch import ExceptionHandler, acatch, catch
from tracing_logger.adapter import LoggerAdapter
from tracing_logger.config import (
    BOUNDARY_WHEN,
    CRITICAL,
    DEBUG,
    DEFAULT_DATE_FORMAT,
    DEFAULT_FORMAT,
    DEFAULT_NAME,
    DEFAULT_SERVICE_FORMAT,
    DEFAULT_SERVICE_KEEP,
    ERROR,
    FATAL,
    INFO,
    LEGACY_FORMAT,
    NOTSET,
    PROC_NAME,
    PROC_NONE,
    PROC_PID,
    WARN,
    WARNING,
    LoggerConfig,
    addLevelName,
    getLevelName,
    getLevelNamesMapping,
    resolve_level,
)
from tracing_logger.integrations.logging import (
    TracingHandler,
    install_stdlib_bridge,
    uninstall_stdlib_bridge,
)
from tracing_logger.lock import (
    InstanceLock,
    acquire_instance_lock,
    release_instance_lock,
)
from tracing_logger.logger import Logger
from tracing_logger.protocol import Handler, Sink
from tracing_logger.registry import (
    aflush,
    aget_logger,
    aget_service_logger,
    asetup_logging,
    ashutdown,
    basicConfig,
    flush,
    get_handler,
    get_handlers,
    get_logger,
    getLogger,
    get_service_logger,
    loggers,
    preload,
    prune_idle_loggers,
    set_logger_limit,
    setup_logging,
    shutdown,
)
from tracing_logger.rotation import (
    Rotation,
    SizeRotation,
    TimeRotation,
    build_rotation,
)
from tracing_logger.runtime import Runtime
from tracing_logger.sink import ConsoleSink, FileSink


def disable(level: int | str = CRITICAL) -> None:
    """全局禁用低于等于 `level` 的日志，语义对齐 `logging.disable(level)`.

    Args:
        level (int | str, optional): 级别名或数值；默认 `CRITICAL`，即关掉全部日志.
            传 `0` 恢复全部级别.

    Note:
        阈值是进程级原子变量；对已存在的 logger 立即生效，不修改各自的 `level`.
    """
    _disable(level)


__all__ = (
    "BOUNDARY_WHEN",
    "CRITICAL",
    "DEBUG",
    "DEFAULT_DATE_FORMAT",
    "DEFAULT_FORMAT",
    "DEFAULT_NAME",
    "DEFAULT_SERVICE_FORMAT",
    "DEFAULT_SERVICE_KEEP",
    "ERROR",
    "FATAL",
    "INFO",
    "LEGACY_FORMAT",
    "MAX_QUEUED_BYTES",
    "MAX_QUEUE_RECORDS",
    "MAX_QUEUE_SIZE",
    "NOTSET",
    "PROC_NAME",
    "PROC_NONE",
    "PROC_PID",
    "WARN",
    "WARNING",
    "ConsoleSink",
    "ExceptionHandler",
    "FileSink",
    "Filter",
    "Handler",
    "InstanceLock",
    "InstanceLockedError",
    "Logger",
    "LoggerAdapter",
    "LoggerConfig",
    "NullSink",
    "Rotation",
    "Runtime",
    "Sink",
    "SizeRotation",
    "TimeRotation",
    "TracingHandler",
    "__version__",
    "acatch",
    "acquire_instance_lock",
    "addLevelName",
    "aflush",
    "aget_logger",
    "aget_service_logger",
    "asetup_logging",
    "ashutdown",
    "basicConfig",
    "build_rotation",
    "catch",
    "disable",
    "flush",
    "getLevelName",
    "getLevelNamesMapping",
    "getLogger",
    "get_handler",
    "get_handlers",
    "get_logger",
    "get_service_logger",
    "install_stdlib_bridge",
    "loggers",
    "preload",
    "prune_idle_loggers",
    "release_instance_lock",
    "resolve_level",
    "set_logger_limit",
    "setup_logging",
    "shutdown",
    "uninstall_stdlib_bridge",
)
