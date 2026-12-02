#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/11/26

"""线程安全的 Python 日志包.

每个 logger 拥有独立的有界队列和写线程, 支持同步/异步调用、文件轮转、压缩、
JSON Lines、Python handler 与 Prometheus 指标.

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
    DropCounter,
    InstanceLockedError,
    NullSink,
    __version__,
)
from tracing_logger.catch import ExceptionHandler, acatch, catch
from tracing_logger.config import (
    BOUNDARY_WHEN,
    DEFAULT_DATE_FORMAT,
    DEFAULT_FORMAT,
    DEFAULT_NAME,
    DEFAULT_SERVICE_FORMAT,
    DEFAULT_SERVICE_KEEP,
    LEGACY_FORMAT,
    PROC_NAME,
    PROC_NONE,
    PROC_PID,
    LoggerConfig,
    resolve_level,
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
    dropped,
    flush,
    get_handler,
    get_handlers,
    get_logger,
    getLogger,
    get_service_logger,
    loggers,
    preload,
    setup_logging,
    shutdown,
)
from tracing_logger.metrics import prometheus, snapshot
from tracing_logger.rotation import (
    Rotation,
    SizeRotation,
    TimeRotation,
    build_rotation,
)
from tracing_logger.sink import ConsoleSink, FileSink

__all__ = (
    "BOUNDARY_WHEN",
    "DEFAULT_DATE_FORMAT",
    "DEFAULT_FORMAT",
    "DEFAULT_NAME",
    "DEFAULT_SERVICE_FORMAT",
    "DEFAULT_SERVICE_KEEP",
    "LEGACY_FORMAT",
    "MAX_QUEUED_BYTES",
    "MAX_QUEUE_RECORDS",
    "MAX_QUEUE_SIZE",
    "PROC_NAME",
    "PROC_NONE",
    "PROC_PID",
    "ConsoleSink",
    "DropCounter",
    "ExceptionHandler",
    "FileSink",
    "Handler",
    "InstanceLock",
    "InstanceLockedError",
    "Logger",
    "LoggerConfig",
    "NullSink",
    "Rotation",
    "Sink",
    "SizeRotation",
    "TimeRotation",
    "__version__",
    "acatch",
    "acquire_instance_lock",
    "aflush",
    "aget_logger",
    "aget_service_logger",
    "asetup_logging",
    "ashutdown",
    "basicConfig",
    "build_rotation",
    "catch",
    "dropped",
    "flush",
    "getLogger",
    "get_handler",
    "get_handlers",
    "get_logger",
    "get_service_logger",
    "loggers",
    "preload",
    "prometheus",
    "release_instance_lock",
    "resolve_level",
    "setup_logging",
    "shutdown",
    "snapshot",
)
