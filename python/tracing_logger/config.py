#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : config.py
# @Time   : 2026/11/26

"""日志配置.

`LoggerConfig` 是不可变 dataclass, 构造时校验字段并派生日志文件路径.
运行时配置通过 `override()` 派生新对象, 不修改已初始化的 logger.

Examples:
    >>> LoggerConfig(base_path="logs", name="app", when="D", keep=7)
    >>> LoggerConfig.for_service("app", level="DEBUG")
"""

from __future__ import annotations

import codecs
import datetime
import logging
import math
import multiprocessing
import os
import warnings
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Final

from tracing_logger._core import (
    MAX_QUEUE_RECORDS,
    MAX_QUEUE_SIZE,
    MAX_QUEUED_BYTES,
    NullSink,
    validate_format,
)
from tracing_logger.protocol import Handler, Sink

# 默认 logger 名; 其落盘布局是 run.log + error.log.
DEFAULT_NAME: Final[str] = "run"

# 与标准库数值完全一致的级别常量；`resolve_level` 和原生 logger 都直接接受这些整数.
DEBUG: Final[int] = logging.DEBUG
INFO: Final[int] = logging.INFO
WARNING: Final[int] = logging.WARNING
WARN: Final[int] = logging.WARN
ERROR: Final[int] = logging.ERROR
CRITICAL: Final[int] = logging.CRITICAL
FATAL: Final[int] = logging.FATAL
NOTSET: Final[int] = logging.NOTSET

# 默认格式: [时间-毫秒] [pid:线程id] [模块::行号::级别] > 正文.
# module_chain 取调用方模块路径最后 3 段, 点号转为 `::`.
# 修改格式会影响按旧格式解析日志的脚本.
DEFAULT_FORMAT: Final[str] = (
    "[%(asctime)s-%(msecs)03d] [%(process)d:%(thread)d] [%(module_chain)s::%(lineno)d::%(levelname)s] > %(message)s"
)
DEFAULT_DATE_FORMAT: Final[str] = "%Y-%m-%d %H:%M:%S"

# 服务日志的默认格式: 在通用格式后追加 `[logger/线程名]`.
# 通用格式给库/脚本用, 不假设一定有服务名; 服务 preset 才带这一段.
DEFAULT_SERVICE_FORMAT: Final[str] = DEFAULT_FORMAT + " [%(name)s/%(threadName)s]"
DEFAULT_SERVICE_KEEP: Final[int] = 7

# 历史 ` - ` 分隔符格式: 供仍按该格式解析日志的外部脚本使用, 新代码不要再用.
LEGACY_FORMAT: Final[str] = (
    "[%(asctime)s-%(msecs)03d] - [%(process)d:%(thread)s] - "
    "[%(module_chain)s::%(lineno)s::%(levelname)s] - [%(message)s]"
)

# 支持的时间轮转粒度, 大小写无关; 归档名正则与清理逻辑共用这份白名单.
_WHEN_ALIASES: Final[frozenset[str]] = frozenset(
    {"S", "M", "H", "D", "MIDNIGHT", "W0", "W1", "W2", "W3", "W4", "W5", "W6"},
)

# 需要"对齐到边界"的粒度(午夜与周); 其余粒度的下次触发时间 = 当前时间 + 间隔.
BOUNDARY_WHEN: Final[frozenset[str]] = frozenset(
    {"MIDNIGHT", "W0", "W1", "W2", "W3", "W4", "W5", "W6"},
)

# proc_split 的三种模式.
PROC_NONE: Final[int] = 0
PROC_NAME: Final[int] = 1
PROC_PID: Final[int] = 2


# Windows 保留设备名; 尾随点/空格会被 Win32 截断, 在配置阶段直接拒绝.
_WINDOWS_RESERVED: Final[frozenset[str]] = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        "CLOCK$",
        *(f"COM{index}" for index in range(1, 10)),
        *(f"LPT{index}" for index in range(1, 10)),
    },
)


@dataclass(frozen=True, slots=True)
class LoggerConfig:
    """日志配置.

    Args:
        base_path (str | Path): 日志根目录.
        folder (str | None): 根目录下的二级目录.
        name (str): 默认 logger 名, 同时决定文件名.
        name_as_folder (bool): 是否把 logger 名作为子目录.
        level (str | int): 记录级别.
        fmt (str): 文本格式.
        date_fmt (str): 时间格式.
        encoding (str): 文件编码.
        encoding_errors (str): 落盘编码错误策略. 格式化阶段遇到孤立代理项时统一
            转成 `\\udxxx` 文本（与 `backslashreplace` 一致），不会先变成 U+FFFD.
        console (bool): 是否输出到控制台.
        files (bool): 是否写文件.
        color (bool | None): 控制台颜色; None 自动判断.
        file_color (bool): 文件是否写 ANSI 颜色.
        flush_each (bool): 每批结束是否 flush.
        sync_on_flush (bool): flush/close 是否 fsync.
        sync_each_batch (bool): 每批是否 fsync.
        follow_symlinks (bool): 是否允许日志路径跟随符号链接. 关闭时做打开前检查，
            Unix 叶子路径另有 `O_NOFOLLOW` 兜底；这是尽力防护，检查与打开之间仍有
            竞态，父目录/junction 不在此检查范围内.
        file_buffer_size (int): 文件缓冲字节数.
        compression (str | None): 归档压缩算法.
        producer_batch_size (int): 内部批量缓冲的记录数上限（log_batch=True 时生效）.
            该缓冲会减少队列消息数，但进程被 SIGKILL/os._exit 硬退出时，尚未刷入
            队列的尾部记录无法落盘；关键记录请用 log_batch=False，或在退出前调用
            `flush()`/`shutdown()`.
        producer_batching (bool): 旧版全局批量开关；新代码用 log.info(..., log_batch=True).
        producer_flush_interval_ms (float): 缓冲最大滞留毫秒数.
        isolate_python_sinks (bool): Python 输出目标是否使用独立写线程.
        when (str | None): 时间轮转粒度.
        interval (int): 轮转粒度倍数.
        at_time (datetime.time | None): 边界模式的触发时刻.
        utc (bool): 是否按 UTC 计算.
        keep (int): 归档保留份数.
        max_bytes (int | None): 单文件字节上限.
        proc_split (int): 进程隔离模式, 0/1/2.
        proc_tag (str | None): 进程隔离时使用的标识.
        queue_size (int): 队列记录数上限; 上限为 ``MAX_QUEUE_SIZE``, 且与批量缓冲合计不超过
            ``MAX_QUEUE_RECORDS``.
        max_queued_bytes (int | None): 队列正文字节预算; 上限为 ``MAX_QUEUED_BYTES``.
            这是估算值（正文 + 结构体 + 过滤器上下文的浅层估值），不是内存硬上限：
            过滤器保留的自定义对象、嵌套容器可能超出估算.
        rate_limit (int | None): 每秒入队记录上限.
        shutdown_timeout (float): 关停排空的秒数上限.
        worker_restarts (int): 写线程异常退出后的重启次数.
        traceback (bool): exception 是否附带异常栈.
        auto_exc_info (bool): error/critical 是否自动附带当前异常栈.
        sinks (tuple[Sink | Handler, ...]): 额外输出目标.
        instance_lock (bool): 是否启用单实例锁. 对每个已知文件落点（`files=True`
            的默认文件，以及 `sinks` 里的内置 `FileSink`/`FileSinkCore`）在相邻的
            `<file>.lock` 上取锁；两个进程不能同时写同一个文件. 自定义 sink 的路径
            无法枚举，不在此保护范围内，需自行保证唯一.

    Raises:
        ValueError: 任一字段非法.

    Examples:
        >>> LoggerConfig(base_path="logs", name="app", when="D", keep=7)
        >>> LoggerConfig(base_path="logs", name="app", when=None, max_bytes=10 << 20)
    """

    base_path: str | Path = "logs"
    folder: str | None = None
    name: str = DEFAULT_NAME
    name_as_folder: bool = False
    level: str | int = "INFO"
    fmt: str = DEFAULT_FORMAT
    date_fmt: str = DEFAULT_DATE_FORMAT
    encoding: str = "utf-8"
    console: bool = False
    files: bool = True
    color: bool | None = None
    file_color: bool = False
    flush_each: bool = True
    sync_on_flush: bool = False
    file_buffer_size: int = 64 * 1024
    compression: str | None = None
    producer_batching: bool = False
    producer_batch_size: int = 512
    producer_flush_interval_ms: float = 1.0
    isolate_python_sinks: bool = False
    when: str | None = "D"
    interval: int = 1
    at_time: datetime.time | None = None
    utc: bool = False
    keep: int = 3
    max_bytes: int | None = None
    proc_split: int = PROC_NONE
    proc_tag: str | None = None
    queue_size: int = 65_536
    shutdown_timeout: float = 5.0
    worker_restarts: int = 1
    traceback: bool = True
    auto_exc_info: bool = True
    sinks: tuple[Sink | Handler, ...] = ()
    instance_lock: bool = False
    # 新字段追加在末尾，避免改变既有位置参数顺序.
    max_queued_bytes: int | None = None
    rate_limit: int | None = None
    sync_each_batch: bool = False
    follow_symlinks: bool = False
    json: bool = False
    encoding_errors: str = "backslashreplace"

    def __post_init__(self) -> None:
        """校验并归一化; 任何非法取值都在这里抛 `ValueError`."""
        interval = _require_positive_int(self.interval, "interval")
        keep = _require_positive_int(self.keep, "keep")
        queue_size = _require_positive_int(self.queue_size, "queue_size")
        max_queued_bytes = (
            None if self.max_queued_bytes is None else _require_positive_int(self.max_queued_bytes, "max_queued_bytes")
        )
        rate_limit = None if self.rate_limit is None else _require_positive_int(self.rate_limit, "rate_limit")
        if rate_limit is not None and rate_limit > 0xFFFF_FFFF:
            # Rust 侧按 u32 接收；超界值在这里拒绝，避免延迟到 get_logger 才抛 OverflowError.
            raise ValueError(
                f"rate_limit must not exceed {0xFFFF_FFFF}, got {rate_limit}"
            )
        file_buffer_size = _require_positive_int(self.file_buffer_size, "file_buffer_size")
        producer_batch_size = _require_positive_int(self.producer_batch_size, "producer_batch_size")
        # 队列上限由打包预算决定: 超出后 runtime 无法表示, 与其在启动阶段失败,
        # 不如在配置构造时给出可操作的上限值.
        if queue_size > MAX_QUEUE_SIZE:
            raise ValueError(
                f"queue_size must not exceed {MAX_QUEUE_SIZE}, got {queue_size}"
            )
        if queue_size + producer_batch_size > MAX_QUEUE_RECORDS:
            raise ValueError(
                f"queue_size + producer_batch_size must not exceed "
                f"{MAX_QUEUE_RECORDS}, got {queue_size + producer_batch_size}",
            )
        if max_queued_bytes is not None and max_queued_bytes > MAX_QUEUED_BYTES:
            raise ValueError(
                f"max_queued_bytes must not exceed {MAX_QUEUED_BYTES}, "
                f"got {max_queued_bytes}"
            )
        producer_flush_interval_ms = _require_positive_seconds(
            self.producer_flush_interval_ms, "producer_flush_interval_ms"
        )
        if producer_flush_interval_ms < 0.1:
            # 低于 100µs 的定时器会让 writer 线程忙循环.
            raise ValueError(
                f"producer_flush_interval_ms must be >= 0.1, "
                f"got {producer_flush_interval_ms}"
            )
        shutdown_timeout = _require_positive_seconds(self.shutdown_timeout, "shutdown_timeout")
        max_bytes = None if self.max_bytes is None else _require_positive_int(self.max_bytes, "max_bytes")
        if not isinstance(self.base_path, (str, Path)):
            raise ValueError(
                f"base_path must be str or Path, got {type(self.base_path).__name__}"
            )
        base_text = str(self.base_path)
        if not base_text.strip():
            raise ValueError("base_path must not be empty")
        if "\x00" in base_text:
            raise ValueError("base_path must not contain NUL")
        # `True == 1`, 不显式挡 bool 的话 `proc_split=True` 会被当成"按进程名".
        if (
            isinstance(self.proc_split, bool)
            or not isinstance(self.proc_split, int)
            or self.proc_split not in (PROC_NONE, PROC_NAME, PROC_PID)
        ):
            raise ValueError(f"proc_split must be 0/1/2, got {self.proc_split!r}")
        if isinstance(self.worker_restarts, bool) or not isinstance(self.worker_restarts, int):
            raise ValueError(
                f"worker_restarts must be an integer, got "
                f"{type(self.worker_restarts).__name__}"
            )
        if self.worker_restarts < 0:
            raise ValueError(
                f"worker_restarts must not be negative, got {self.worker_restarts}"
            )
        for name in (
            "console",
            "files",
            "json",
            "flush_each",
            "sync_on_flush",
            "sync_each_batch",
            "follow_symlinks",
            "utc",
            "traceback",
            "auto_exc_info",
            "instance_lock",
            "producer_batching",
            "isolate_python_sinks",
            "file_color",
            "name_as_folder",
        ):
            _require_bool(getattr(self, name), name)
        if self.color is not None:
            _require_bool(self.color, "color")
        if self.json and (self.color or self.file_color):
            raise ValueError(
                "color/file_color cannot be enabled when json=True; "
                "ANSI escapes break JSON Lines"
            )
        if self.json and self.fmt != DEFAULT_FORMAT:
            raise ValueError(
                "fmt is ignored when json=True; remove the custom fmt or disable JSON"
            )
        compression = self.compression
        if compression is not None:
            compression = str(compression).strip().lower()
            if compression not in ("gzip", "zstd", "lz4"):
                raise ValueError(
                    "compression must be None / 'gzip' / 'zstd' / 'lz4', "
                    f"got {self.compression!r}",
                )
        object.__setattr__(self, "compression", compression)

        # 这些值会被直接拼进文件名/目录名: 不校验的话 `get_logger("../../x")` 能把日志写到
        # 日志目录之外. 宁可启动时报错, 也不静默写到别处.
        _require_component(self.name, "name")
        if self.folder is not None:
            _require_component(self.folder, "folder")
        if self.proc_tag is not None:
            _require_component(self.proc_tag, "proc_tag")
        if self.files:
            # 实际文件名会在名字后追加 `.log` / `_error.log`（以及进程后缀）；
            # 只按裸名字判断 255 字节上限会把失败推迟到首次写盘（OS error 123），
            # 而且那时 API 看起来仍然“成功”.
            _validate_component(self.file_path(self.name).name, "logger name")
            _validate_component(self.error_file_path(self.name).name, "logger name")
        for text_field in ("fmt", "date_fmt"):
            value = getattr(self, text_field)
            if not isinstance(value, str) or not value:
                raise ValueError(
                    f"{text_field} must be a non-empty string, got {value!r}"
                )
        # 模板语法与 Runtime 构造使用同一套编译器；在配置阶段失败，报错点更接近调用方.
        validate_format(self.fmt)
        try:
            datetime.datetime.now().strftime(self.date_fmt)
        except (TypeError, ValueError) as error:
            raise ValueError(
                f"date_fmt is invalid: {self.date_fmt!r}: {error}"
            ) from None
        if not isinstance(self.encoding, str) or not self.encoding.strip():  # type: ignore[redundant-expr]
            raise ValueError(
                f"encoding must be a non-empty string, got {self.encoding!r}"
            )
        try:
            codecs.lookup(self.encoding)
        except LookupError:
            raise ValueError(f"unknown encoding: {self.encoding!r}") from None
        try:
            codecs.lookup_error(self.encoding_errors)
        except LookupError:
            raise ValueError(
                f"unknown encoding_errors handler: {self.encoding_errors!r}"
            ) from None
        if not isinstance(self.sinks, tuple):
            raise ValueError("sinks must be a tuple")
        sink_ids: set[int] = set()
        for item in self.sinks:
            target = getattr(item, "sink", item)
            if id(target) in sink_ids:
                raise ValueError(
                    "sinks must not contain the same sink more than once"
                )
            sink_ids.add(id(target))
            for method in ("matches", "write", "flush", "close"):
                if not callable(getattr(target, method, None)):
                    raise ValueError(
                        f"{type(item).__name__} in sinks is missing {method}()"
                    )
        reserved_names = {"file", "error"} if self.files else set()
        if self.console:
            reserved_names.add("console")
        seen_names: set[str] = set()
        for item in self.sinks:
            if not isinstance(item, Handler):
                continue
            if item.name in seen_names:
                raise ValueError(f"duplicate handler name in sinks: {item.name!r}")
            if item.name in reserved_names:
                raise ValueError(
                    f"handler name {item.name!r} collides with a built-in sink"
                )
            seen_names.add(item.name)
        if not self.files and not self.console and not self.sinks:
            raise ValueError(
                "files=False requires console=True or at least one sink; "
                "otherwise all logs are discarded",
            )
        if self.at_time is not None and not isinstance(self.at_time, datetime.time):
            raise ValueError(
                f"at_time must be datetime.time, got {type(self.at_time).__name__}"
            )

        normalized = _normalize_when(self.when)
        if self.at_time is not None and normalized not in BOUNDARY_WHEN:
            raise ValueError(
                "at_time is only meaningful for MIDNIGHT / W0..W6, "
                f"got when={self.when!r}",
            )
        if normalized in BOUNDARY_WHEN and self.interval != 1:
            # compute_rollover 的边界分支不读 interval; 静默忽略会让"每两天切一次"变成每天切.
            raise ValueError(
                f"MIDNIGHT / W0..W6 interval must be 1, got {self.interval}; "
                "use when='D' + interval for day/week multiples",
            )
        # 归一化结果写回字段: 之后所有读 `when`/数值的地方都不用再判类型.
        object.__setattr__(self, "when", normalized)
        object.__setattr__(self, "interval", interval)
        object.__setattr__(self, "keep", keep)
        object.__setattr__(self, "queue_size", queue_size)
        object.__setattr__(self, "max_queued_bytes", max_queued_bytes)
        object.__setattr__(self, "rate_limit", rate_limit)
        object.__setattr__(self, "file_buffer_size", file_buffer_size)
        object.__setattr__(self, "producer_batch_size", producer_batch_size)
        object.__setattr__(self, "producer_flush_interval_ms", producer_flush_interval_ms)
        object.__setattr__(self, "shutdown_timeout", shutdown_timeout)
        object.__setattr__(self, "max_bytes", max_bytes)

        # level 也在这里试解析一次: 否则非法级别要等到 get_logger() 才抛, 与本文档说的
        # "任一字段取值非法(构造时就报)" 不符.
        self.resolved_level()

    @classmethod
    def low_latency(
        cls,
        name: str = DEFAULT_NAME,
        *,
        base_path: str | Path = "logs",
        **overrides: Any,
    ) -> LoggerConfig:
        """低延迟可见性预设.

        Args:
            name (str): logger 名, 默认 ``run``.
            base_path (str | Path): 日志根目录.
            **overrides: 任意 `LoggerConfig` 字段覆盖.

        Returns:
            LoggerConfig: 每批 flush + 8 KiB 缓冲, 不做 fsync.
        """
        options: dict[str, Any] = {
            "base_path": base_path,
            "name": name,
            "when": None,
            "flush_each": True,
            "file_buffer_size": 8 * 1024,
            "sync_on_flush": False,
            "sync_each_batch": False,
        }
        options.update(overrides)
        return cls(**options)

    @classmethod
    def durable(
        cls,
        name: str = DEFAULT_NAME,
        *,
        base_path: str | Path = "logs",
        **overrides: Any,
    ) -> LoggerConfig:
        """审计级持久化预设.

        Args:
            name (str): logger 名, 默认 ``run``.
            base_path (str | Path): 日志根目录.
            **overrides: 任意 `LoggerConfig` 字段覆盖.

        Returns:
            LoggerConfig: 每批 flush + fsync, 显式 flush 也 fsync.
        """
        options: dict[str, Any] = {
            "base_path": base_path,
            "name": name,
            "when": None,
            "flush_each": True,
            "sync_on_flush": True,
            "sync_each_batch": True,
        }
        options.update(overrides)
        return cls(**options)

    @classmethod
    def development(
        cls,
        name: str = DEFAULT_NAME,
        *,
        base_path: str | Path = "logs",
        **overrides: Any,
    ) -> LoggerConfig:
        """本地开发预设：控制台 DEBUG、带颜色、不落盘.

        适合交互式调试与会话型工具：错误立刻可见，不会在工作目录里堆日志.
        需要同时写文件时显式传 ``files=True`` 或挂 ``sinks``.

        Args:
            name (str): logger 名, 默认 ``run``.
            base_path (str | Path): 保留给覆盖后的文件落点.
            **overrides: 任意 `LoggerConfig` 字段覆盖.

        Returns:
            LoggerConfig: 控制台调试配置.
        """
        options: dict[str, Any] = {
            "base_path": base_path,
            "name": name,
            "level": "DEBUG",
            "console": True,
            "color": True,
            "files": False,
            "when": None,
        }
        options.update(overrides)
        return cls(**options)

    @classmethod
    def testing(
        cls,
        name: str = DEFAULT_NAME,
        **overrides: Any,
    ) -> LoggerConfig:
        """测试预设：`NullSink` 吞掉记录，不碰磁盘、不写控制台.

        适合单元测试里替换生产配置；需要断言输出时显式挂一个自定义 sink
        （``sinks=...``），不要用本预设去读文件.

        Args:
            name (str): logger 名, 默认 ``run``.
            **overrides: 任意 `LoggerConfig` 字段覆盖.

        Returns:
            LoggerConfig: 无输出副作用的测试配置.
        """
        options: dict[str, Any] = {
            "name": name,
            "level": "DEBUG",
            "console": False,
            "files": False,
            "when": None,
            "sinks": (NullSink(),),
        }
        options.update(overrides)
        return cls(**options)

    def resolved_level(self) -> int:
        """把 `level` 解析成标准库的数值级别.

        Returns:
            int: 级别数值, 如 `logging.INFO` = 20.

        Raises:
            ValueError: 既不是已知级别名, 也不是整数.
        """
        return resolve_level(self.level)

    @classmethod
    def for_service(cls, service: str, *, base_path: str | Path = "logs", **overrides: Any) -> LoggerConfig:
        """按服务名生成常用配置.

        默认使用原生 FileSink、按天轮转、保留 7 份和单实例锁，并使用服务名作为目录.
        默认不挂 Python ConsoleSink；需要控制台输出时显式传 ``console=True``.
        输出路径为 `<base>/<service>/<service>.log` 与对应的 `<service>_error.log`.
        `json=True` 时自动使用 `DEFAULT_FORMAT`（JSON Lines 不使用文本模板）.

        Args:
            service (str): 服务名; 同时作为默认 logger 名与文件名.
            base_path (str | Path, optional): 日志根目录, 默认 `logs`.
            **overrides: 任意 `LoggerConfig` 字段覆盖.

        Returns:
            LoggerConfig: 服务默认配置.

        Raises:
            TypeError: `overrides` 里有未知字段.
            ValueError: 字段非法(与直接构造 `LoggerConfig` 相同).

        Example:
            ```
            LoggerConfig.for_service("filing", level="DEBUG", keep=14)
            ```
        """
        options: dict[str, Any] = {
            "base_path": base_path,
            "name": service,
            "name_as_folder": True,
            "fmt": DEFAULT_SERVICE_FORMAT,
            # 默认路径只挂原生 FileSink；ConsoleSink 是 Python sink，
            # 高并发生产路径不应默认进入 writer.
            "console": False,
            "when": "D",
            "keep": DEFAULT_SERVICE_KEEP,
            "instance_lock": True,
        }
        options.update(overrides)
        # JSON Lines 忽略模板，但构造期要求 fmt 为 DEFAULT_FORMAT；
        # 服务预设的模板只适用于文本模式，json=True 时自动切回默认模板，
        # 而不是让 for_service(..., json=True) 必然失败.
        if options.get("json") and options.get("fmt") == DEFAULT_SERVICE_FORMAT:
            options["fmt"] = DEFAULT_FORMAT
        return cls(**options)

    @classmethod
    def for_project(
        cls,
        service: str | None = None,
        *,
        project_root: str | Path | None = None,
        **overrides: Any,
    ) -> LoggerConfig:
        """按项目级目录契约生成配置.

        路径为 `<project_root>/output/logs/<service>/<service>.log`。
        默认启用单实例锁，避免多个 worker 进程同时写同一文件。
        未显式给 `project_root` 时回退当前工作目录并发出 `RuntimeWarning`；生产环境
        应显式传入，避免启动方式变化导致落点漂移.
        `service` 不传时依次使用环境变量 `SERVICE_NAME`、默认 logger 名；
        生产环境建议显式传入，避免工作目录/进程名变化导致落点漂移.

        Args:
            service (str | None): 服务名; 默认 None.
            project_root (str | Path): 项目根目录, 默认当前目录.
            **overrides: 任意 `LoggerConfig` 字段覆盖.

        Returns:
            LoggerConfig: 带服务目录布局的配置.
        """
        resolved = service or os.environ.get("SERVICE_NAME") or DEFAULT_NAME
        if project_root is None:
            warnings.warn(
                "project_root was not specified; falling back to the current working "
                "directory. Production code should pass the project root explicitly",
                RuntimeWarning,
                # 这是标准库 warnings.warn 的关键字，不是本库参数；不能改成 stack_level.
                stacklevel=2,
            )
            project_root = Path.cwd()
        base_path = Path(project_root) / "output" / "logs"
        options: dict[str, Any] = {
            "base_path": base_path,
            "name": resolved,
            "name_as_folder": True,
            # 项目级目录同样可能被多个 worker 进程同时写入；默认启用单实例锁,
            # 避免无锁追加导致行交错或撕裂.
            "instance_lock": True,
        }
        options.update(overrides)
        return cls(**options)

    @classmethod
    def production(
        cls,
        service: str | None = None,
        *,
        project_root: str | Path | None = None,
        **overrides: Any,
    ) -> LoggerConfig:
        """项目级生产预设：服务目录 + JSON Lines + 大批量文件落点.

        这是配置预设，不改变 `LoggerConfig()` 的全局默认；逐条 `log_batch=True`
        仍由调用方按需开启.

        Args:
            service (str | None): 服务名; 默认 None.
            project_root (str | Path): 项目根目录.
            **overrides: 任意 `LoggerConfig` 字段覆盖.

        Returns:
            LoggerConfig: 生产预设.
        """
        options: dict[str, Any] = {
            "json": True,
            "console": False,
            "when": "D",
            "keep": DEFAULT_SERVICE_KEEP,
            # 生产预设不能以“崩溃时丢一批缓冲”换吞吐；批量写入仍然按批 flush，
            # 需要更强持久性时再显式打开 sync_each_batch.
            "flush_each": True,
            "file_buffer_size": 1 << 20,
            "queue_size": 1_000_000,
            "max_queued_bytes": 64 << 20,
        }
        options.update(overrides)
        return cls.for_project(service, project_root=project_root, **options)

    def override(self, **changes: Any) -> LoggerConfig:
        """基于当前配置派生一份新配置, 适合只改一两个字段.

        Args:
            **changes: 要覆盖的字段.

        Returns:
            LoggerConfig: 新配置(原对象不变).

        Raises:
            TypeError: `changes` 里有未知字段.
            ValueError: 覆盖后的字段非法.

        Note:
            这是浅拷贝：`sinks` 元组本身新建，但里面的 `Handler`/`Sink` 对象仍与
            原配置共享。内置 sink 都有锁保护；自定义 sink 若同一实例交给多个
            logger，必须自己保证线程安全.
            关停契约也要注意：任意一个使用该 sink 的 logger 关停时都会调用它的
            `close()`；内置 `FileSink` 会在下一次写入时惰性重开，自定义 sink
            不保证具备这个能力. 因此不要跨 logger 共享有状态的自定义 sink 实例.
        """
        unknown = sorted(set(changes) - set(self.__dataclass_fields__))
        if unknown:
            names = ", ".join(repr(name) for name in unknown)
            raise TypeError(f"override() got unexpected keyword argument(s): {names}")
        return replace(self, **changes)

    def log_dir(self) -> Path:
        """日志根目录(`base_path` / 可选 `folder`).

        Returns:
            Path: 目录路径(只算不建). `name_as_folder=True` 时各 logger 的名字再下一层.
        """
        base = Path(self.base_path)
        return base if not self.folder else base / self.folder

    def service_dir(self, name: str | None = None) -> Path:
        """某个 logger 的落盘目录.

        Args:
            name (str | None, optional): logger 名; 不传用配置里的默认名.

        Returns:
            Path: `name_as_folder=True` 时为 `<log_dir>/<name>`, 否则就是 `log_dir()`;
                只计算不创建.

        Raises:
            ValueError: 名字不是合法的文件名片段.
        """
        resolved = _resolve_name(name, self.name)
        _validate_component(resolved, "logger name")
        root = self.log_dir()
        return root / resolved if self.name_as_folder else root

    def proc_suffix(self) -> str:
        """进程标识后缀, 如 `_worker` / `_2048`; 不隔离时为空串.

        Returns:
            str: 可直接拼进文件名的后缀.

        Note:
            用 `proc_split` 的值判断, 不能用真值判断 —— `0` 是合法模式(不隔离).
        """
        if self.proc_split == PROC_PID:
            return f"_{os.getpid()}"
        if self.proc_split == PROC_NAME:
            ident = self._proc_identifier().lower()
            _validate_component(ident, "proc_split=1 process identifier")
            return f"_{ident}"
        return ""

    def _proc_identifier(self) -> str:
        """`proc_split=1` 时的进程标识: 显式 `proc_tag` 优先, 否则取当前进程名."""
        return self.proc_tag or multiprocessing.current_process().name

    def file_path(self, name: str | None = None) -> Path:
        """常规日志文件路径.

        Args:
            name (str | None, optional): logger 名; 不传用配置里的默认名.

        Returns:
            Path: 形如 `<base>/[<folder>/][<name>/]<name><proc>.log`.
        """
        resolved = _resolve_name(name, self.name)
        _validate_component(resolved, "logger name")
        path = self.service_dir(resolved) / f"{resolved}{self.proc_suffix()}.log"
        # 名字本身合法不代表加后缀后仍是合法文件名（255 字节上限）.
        _validate_component(path.name, "log file name")
        return path

    def lock_path(self, name: str | None = None) -> Path:
        """按默认文件布局推导的单实例锁文件路径.

        Args:
            name (str | None, optional): logger 名; 不传用配置里的默认名.

        Returns:
            Path: 形如 `<base>/[<folder>/][<name>/]<name><proc>.log.lock`.

        Note:
            拼 `path.name + ".lock"` 而不是 `path.with_suffix(".lock")`: `with_suffix` 会把最后一个
            点之后的部分当成后缀换掉, 名字里带点的 logger 会塌到同一个锁文件上
            (本项目在案号文件名上就踩过这个坑).锁名必须与日志文件名一一对应,
            否则两个不同的日志会被同一把锁误挡.

            `instance_lock=True` 实际会锁住**所有已知文件落点**的相邻锁文件：
            默认的常规/错误日志，以及 `sinks` 里的内置 `FileSink`. 本方法只返回
            默认常规日志这一把，用于诊断/兼容；`files=False` 时返回的路径可能
            并不在持锁集合里.
        """
        path = self.file_path(name)
        lock = path.parent / (path.name + ".lock")
        _validate_component(lock.name, "instance lock file name")
        return lock

    def error_file_path(self, name: str | None = None) -> Path:
        """错误日志文件路径.

        Args:
            name (str | None, optional): logger 名; 不传用配置里的默认名.

        Returns:
            Path: 默认 logger 是 `error.log`(`proc_split` 非 0 时带进程后缀),
                其余是 `<name><proc>_error.log`; `name_as_folder=True` 时在
                `<name>/` 目录下.

        Note:
            默认 logger 的错误文件叫 `error.log`(不是 `run_error.log`), 这是既有目录约定.
            开了 `proc_split` 时必须带进程后缀: 否则正常日志按进程分开了, 错误日志却还是
              所有进程抢同一个 `error.log`.
        """
        resolved = _resolve_name(name, self.name)
        _validate_component(resolved, "logger name")
        if resolved == DEFAULT_NAME:
            stem = f"error{self.proc_suffix()}"
        else:
            stem = f"{resolved}{self.proc_suffix()}_error"
        path = self.service_dir(resolved) / f"{stem}.log"
        _validate_component(path.name, "error log file name")
        return path


def addLevelName(level: int, level_name: str) -> None:
    """注册自定义级别名，与标准库共享同一张级别表.

    Args:
        level (int): 数值级别.
        level_name (str): 级别名.

    Returns:
        None: 无返回值.
    """
    logging.addLevelName(level, level_name)


def getLevelName(level: int | str) -> str:
    """数值级别转名称，或名称转数值，语义与标准库一致."""
    return logging.getLevelName(level)


def getLevelNamesMapping() -> dict[str, int]:
    """返回标准库当前的级别名到数值映射副本."""
    return logging.getLevelNamesMapping()


def resolve_level(level: str | int) -> int:
    """把级别(名字或数值)解析成标准库的数值级别.

    `LoggerConfig` 构造时的校验与运行期换级别(`Logger.set_level`)走的是同一处实现 ——
    两处各写一遍的话，迟早会在"允不允许空格/大小写"这类细节上分叉.

    Args:
        level (str | int): 级别名字(大小写与首尾空格无关)或数值.

    Returns:
        int: 级别数值, 如 `logging.INFO` = 20.

    Raises:
        ValueError: 既不是已知级别名, 也不是整数.
    """
    if isinstance(level, bool):
        raise ValueError(f"log level must not be a bool: {level!r}")
    if isinstance(level, int):
        if not -(2**31) <= level < 2**31:
            raise ValueError(f"log level is outside the 32-bit integer range: {level}")
        return level
    # `logging.getLevelNamesMapping()` 要 Python 3.11+；`_nameToLevel` 是同一张表，
    # 也包含通过 logging.addLevelName 注册的自定义级别.
    getter = getattr(logging, "getLevelNamesMapping", None)
    mapping = getter() if getter is not None else logging._nameToLevel  # type: ignore[attr-defined]
    key = str(level).strip().upper()
    if key not in mapping:
        raise ValueError(f"unknown log level: {level!r}")
    return int(mapping[key])


def _normalize_when(when: str | None) -> str | None:
    """校验并归一化轮转粒度; None 表示不按时间轮转.

    Raises:
        ValueError: 粒度不在白名单里.
    """
    if when is None:
        return None
    key = str(when).strip().upper()
    if key not in _WHEN_ALIASES:
        raise ValueError(
            f"unsupported rotation granularity: {when!r}; "
            f"expected one of {sorted(_WHEN_ALIASES)} or None",
        )
    return key


def _resolve_name(name: str | None, default: str) -> str:
    """未显式给名字时回落到配置里的默认名.

    Raises:
        ValueError: `name` 既不是 None 也不是字符串.
    """
    if name is None:
        return default
    if not isinstance(name, str):
        raise ValueError(
            f"logger name must be a string, got {type(name).__name__}"
        )
    return name


def _validate_component(value: str, what: str) -> None:
    """校验会被拼进文件名/目录名的配置项, 挡住路径穿越.

    Args:
        value (str): 待校验的值.
        what (str): 报错里的字段名.

    Raises:
        ValueError: 空值、含路径分隔符/盘符/NUL, 值为 `.` / `..`,
            或（Windows）是设备名/含冒号/以点或空格结尾.
    """
    text = str(value)
    if not text:
        raise ValueError(f"{what} must not be empty")
    if "\x00" in text or "/" in text or "\\" in text or os.path.splitdrive(text)[0]:
        raise ValueError(
            f"{what} must not contain path separators, drive letters, or NUL: "
            f"{value!r}"
        )
    # 控制字符在 Linux 文件名里合法, 但会破坏按行解析与 Windows 文件名;
    # 拒绝它, 同一个配置才能跨平台一致.
    if any(ord(char) < 32 or ord(char) == 127 for char in text):
        raise ValueError(
            f"{what} must not contain control characters: {value!r}"
        )
    if len(text) > 255 or len(text.encode("utf-8")) > 255:
        raise ValueError(
            f"{what} is longer than the 255-byte/character filesystem limit: "
            f"{value!r}"
        )
    if text in (".", ".."):
        raise ValueError(f"{what} must not be {text!r}")
    # 冒号会被解释为 NTFS 数据流; 设备名和尾随点/空格会被系统改写.
    if os.name == "nt" and (
        any(char in text for char in ':"<>|?*')
        or text != text.rstrip(" .")
        or text.split(".", 1)[0].upper() in _WINDOWS_RESERVED
    ):
        raise ValueError(f"{what} is not a valid Windows filename: {value!r}")


def _require_positive_int(value: Any, field_name: str) -> int:
    """校验正整数.

    这些字段最终会进 `range()` / `queue.Queue(maxsize=)` / 序列切片: 传 1.5 能过
    "大于 0" 的检查, 却会在建运行时或清理归档时抛 TypeError, 报错点离配置很远.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"{field_name} must be an integer, got {type(value).__name__}"
        )
    if value <= 0:
        raise ValueError(f"{field_name} must be > 0, got {value}")
    return value


def _require_positive_seconds(value: Any, field_name: str) -> float:
    """校验正有限数值; inf 会让 join/等待变成永久阻塞, nan 会让比较恒为假."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(
            f"{field_name} must be a number, got {type(value).__name__}"
        )
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(
            f"{field_name} must be a positive finite number, got {value!r}"
        )
    if number <= 0:
        raise ValueError(f"{field_name} must be > 0, got {value}")
    return number


def _require_component(value: Any, what: str) -> str:
    """校验会被拼进文件名的字符串字段.

    Raises:
        ValueError: 不是字符串, 或不是合法的文件/目录名片段.
    """
    if not isinstance(value, str):
        raise ValueError(
            f"{what} must be a string, got {type(value).__name__}"
        )
    _validate_component(value, what)
    return value


def _require_bool(value: Any, field_name: str) -> None:
    """校验布尔字段, 避免 `'false'` 之类的真值字符串混进配置."""
    if not isinstance(value, bool):
        raise ValueError(
            f"{field_name} must be a bool, got {type(value).__name__}"
        )


__all__ = (
    "BOUNDARY_WHEN",
    "DEFAULT_DATE_FORMAT",
    "DEFAULT_FORMAT",
    "DEFAULT_NAME",
    "DEFAULT_SERVICE_FORMAT",
    "DEFAULT_SERVICE_KEEP",
    "LEGACY_FORMAT",
    "PROC_NAME",
    "PROC_NONE",
    "PROC_PID",
    "LoggerConfig",
    "resolve_level",
)
