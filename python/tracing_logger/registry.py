#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : registry.py
# @Time   : 2026/11/26

"""logger 注册表与进程生命周期.

`get_logger(name)` 首次调用时初始化队列、写线程和 handler, 同名后续调用返回同一个
Logger 对象. `setup_logging` / `shutdown` / `flush` 管理进程级生命周期.

并发约束:
    - 已初始化 logger 的读取只查字典, 不拿全局锁;
    - 首次初始化按名字串行, 不同名字可以并行;
    - setup/shutdown 会等待在途初始化结束, 避免运行时装进正在清空的注册表;
    - 同一份日志文件只允许一个 logger 初始化.
"""

from __future__ import annotations

import asyncio
import atexit
import logging
import os
import threading
import time
import weakref
from collections.abc import Iterable
from typing import Any, Final, NamedTuple

from tracing_logger import _core
from tracing_logger.config import DEFAULT_DATE_FORMAT, DEFAULT_FORMAT, DEFAULT_NAME, LoggerConfig
from tracing_logger.lock import (
    acquire_instance_lock,
    close_all_after_fork,
    release_all_instance_locks,
    release_instance_lock,
)
from tracing_logger.protocol import Handler
from tracing_logger.rotation import build_rotation
from tracing_logger.sink import ConsoleSink, FileSink

logger: Final = logging.getLogger(__name__)

# logger 名 -> (Logger 对象, 运行时, 初始化配置); 写操作持 _LOCK.
_REGISTRY: Final[dict[str, _Entry]] = {}
# 已占用的日志路径 -> logger 名; 防止两个 logger 写同一份文件.
_PATH_OWNERS: Final[dict[str, str]] = {}
_LOCK = threading.RLock()

# setup_logging / shutdown / force 重建的串行锁.
_LIFECYCLE_LOCK = threading.RLock()

# 每个名字的首次初始化锁; 已初始化 logger 的读取不碰它.
# 弱引用避免动态 logger 名永久累积锁对象；等待/持锁线程本身持有强引用.
_BUILD_LOCKS: Final[weakref.WeakValueDictionary[str, threading.RLock]] = (
    weakref.WeakValueDictionary()
)

# 初始化计数与生命周期切换条件变量.
_BUILD_COND = threading.Condition(_LOCK)
_INFLIGHT_BUILDS = 0
_EXCLUSIVE = False
_REBUILDING = False

# 进程级丢弃计数; fork 后替换为子进程的新对象.
_DROPPED: _core.DropCounter = _core.DropCounter()

# 默认配置与启用状态; shutdown 后置为未启用.
_DEFAULT_CONFIG: LoggerConfig | None = None
_ARMED = True
_HOOKS_REGISTERED = False

# 上次关停超时后仍可能存活的运行时; 非空时禁止重新启用.
_STOPPING: Final[list[Any]] = []


def _reject_from_writer(operation: str) -> None:
    """在拿任何锁之前拒绝 writer 线程发起的生命周期调用.

    sink 运行在 writer 线程内；从这里调用全局 setup/get/flush/shutdown 会等待 writer
    自己，或等待并发关停持有的生命周期锁.
    """
    if _core.is_writer_thread():
        raise RuntimeError(
            f"cannot call {operation}() from the logging writer thread; "
            "run it on an application thread",
        )


class _Entry(NamedTuple):
    """注册表条目: Logger 对象、运行时与初始化配置."""

    logger: _core.Logger
    runtime: _core.Runtime
    config: LoggerConfig


def setup_logging(config: LoggerConfig | None = None, *, force: bool = False) -> None:
    """设置默认日志配置(通常放在进程入口调用一次).

    Args:
        config (LoggerConfig | None, optional): 默认配置; 不传用 `LoggerConfig()` 的默认值.
        force (bool, optional): True 表示先关停已有运行时再按新配置重建; 默认 False.

    Raises:
        TypeError: `config` 不是 `LoggerConfig`.
        RuntimeError: 已配置过默认配置却又传了不同的配置(不静默覆盖), 且没给 `force=True`;
            或 `force=True` 时旧运行时未在超时内停干净.

    Note:
        幂等. 重复调用同一份配置只执行一次; shutdown 后调用可重新启用.
    """
    if config is not None and not isinstance(config, LoggerConfig):
        raise TypeError(f"config must be a LoggerConfig, got {type(config).__name__}")
    _reject_from_writer("setup_logging")

    with _LIFECYCLE_LOCK:
        # 上次关停若超时, 旧写线程可能还活着: 先尝试收掉, 失败就拒绝重建.
        _retry_stopping_locked()
        stale: list[Any] = []
        with _LOCK:
            # 先等正在进行的初始化收尾: 它们要么发布到注册表(随后被 force 一起停掉),
            # 要么看到 _ARMED=False 而自行放弃, 不会留下漏网的运行时.
            _begin_lifecycle_locked()
            try:
                global _DEFAULT_CONFIG, _ARMED, _REBUILDING
                already = _DEFAULT_CONFIG
                if already is not None and not force:
                    if config is not None and config != already:
                        raise RuntimeError(
                            "default logging configuration is already set; "
                            "use force=True to replace it"
                        )
                    _ARMED = True
                    return
                _DEFAULT_CONFIG = config or LoggerConfig()
                if force:
                    # 重建期间先"解除启用": 否则并发 get_logger 会在旧写线程还没退出时新建一套.
                    # _REBUILDING 让新调用等待重建完成，而不是拿到永久丢弃的 facade.
                    _REBUILDING = True
                    _ARMED = False
                    stale = [entry.runtime for entry in _REGISTRY.values()]
                    _REGISTRY.clear()
                    _PATH_OWNERS.clear()
                else:
                    _ARMED = True
                _register_hooks()
            finally:
                # 条件变量必须在状态改完之后打开: 等在外面的初始化会自动看到新的 _ARMED.
                _end_lifecycle_locked()

        if stale:  # 排空在 _LOCK 外(锁内不做 I/O), 但仍在生命周期锁内
            try:
                failed, _clean = _stop_runtimes(stale, None)
            except BaseException:
                with _LOCK:
                    _REBUILDING = False
                    _BUILD_COND.notify_all()
                raise
            if not failed:
                # 先释放旧锁，再重新启用；反过来会让重建期间新建的 logger
                # 被 release_all_instance_locks() 误释放.
                release_all_instance_locks()
                with _LOCK:
                    _ARMED = True
                    _REBUILDING = False
                    _BUILD_COND.notify_all()
            else:
                _STOPPING.extend(failed)
                with _LOCK:
                    _REBUILDING = False
                    _BUILD_COND.notify_all()
                logger.warning(
                    "forced rebuild left runtimes that did not stop before the timeout; "
                    "instance locks are not released"
                )
                raise RuntimeError(
                    "forced rebuild failed: the old runtime did not stop within the timeout; "
                    "continuing would double-write the same log",
                )
        elif force:
            with _LOCK:
                _ARMED = True
                _REBUILDING = False
                _BUILD_COND.notify_all()


def basicConfig(
    config: LoggerConfig | None = None,
    *,
    level: str | int | None = None,
    format: str | None = None,
    datefmt: str | None = None,
    stream: Any = None,
    force: bool = False,
) -> None:
    """`logging.basicConfig` 风格的命名入口."""
    if config is not None and any(
        value is not None for value in (level, format, datefmt, stream)
    ):
        raise TypeError("basicConfig() cannot combine config with level/format/datefmt/stream")
    if not force and _DEFAULT_CONFIG is not None:
        # 对齐 stdlib：已经配置过时 basicConfig 是 no-op，不抛异常.
        return
    if config is None:
        base = _DEFAULT_CONFIG or LoggerConfig()
        changes: dict[str, Any] = {}
        if level is not None:
            changes["level"] = level
        if format is not None:
            changes["fmt"] = format
        if datefmt is not None:
            changes["date_fmt"] = datefmt
        if stream is not None:
            changes["files"] = False
            changes["console"] = False
            changes["sinks"] = (Handler("console", ConsoleSink(stream=stream)),)
        config = base.override(**changes) if changes else base
    setup_logging(config, force=force)


def get_logger(name: str | None = None, config: LoggerConfig | None = None, **overrides: Any) -> _core.Logger:
    """取 logger(首次调用即初始化运行时并按需新建目录/文件/写线程).

    Args:
        name (str | None, optional): 服务名 / logger 名; 不传用默认配置里的名字.
        config (LoggerConfig | None, optional): 只给这个 logger 用的完整配置.
        **overrides: 只覆盖部分字段; 与 `config` 互斥.

    Returns:
        Logger: 日志对象.

    Raises:
        TypeError: 同时传了 `config` 与 `overrides`，或 `overrides` 里有未知字段.
        ValueError: `overrides` 里的字段取值非法.

    Note:
        已初始化的 logger 按名字直接返回, 不拿任何全局锁; 首次初始化只锁这个名字,
        不同服务名可以同时初始化, 互不等候. 名字已存在时传入的 `config`/`overrides`
        只参与解析、不会重建或修改现有 logger; 换配置请用 `setup_logging(force=True)`.
    """
    if config is not None and overrides:
        raise TypeError("get_logger() cannot take both config and overrides")
    if name is not None and not name:
        raise ValueError("logger name must not be empty")
    resolved = _default_name() if name is None else name
    # 高频路径: 已初始化的名字直接返回. 这里不调用 Rust 的 writer 检查，
    # 避免每次取 logger 都跨一次 FFI；真正需要建房时才检查 writer.
    entry = _REGISTRY.get(resolved)
    if entry is not None:
        return entry.logger
    _reject_from_writer("get_logger")

    chosen = _resolve_config(resolved, config, overrides)
    retried = False
    while True:
        # 首次初始化/force 竞态: 再次检查缓存, 避免重复构造配置.
        entry = _REGISTRY.get(resolved)
        if entry is not None:
            return entry.logger

        # 按名初始化: 同名首次调用只有一个线程真正初始化; 不同名字各用一把锁.
        with _build_lock(resolved):
            with _LOCK:
                entry = _REGISTRY.get(resolved)
                if entry is not None:
                    return entry.logger
                # 生命周期切换(setup/shutdown)进行中: 等它结束再重新看 _ARMED,
                # 避免把运行时装进一张正在被清空的注册表.
                if not _enter_build_locked():
                    return _dropping_facade(resolved, chosen or _DEFAULT_CONFIG)
                if chosen is None:
                    chosen = _DEFAULT_CONFIG or LoggerConfig()

            entry, published, existing, armed = _assemble_and_publish(resolved, chosen)
            if published:
                return entry.logger
            # 关停/强制重建抢在前面, 或同名已被另一条路径发布: 这套刚初始化好的运行时
            # 既不能留在注册表外, 也不能和别人的写线程同时写一份日志.
            entry.runtime.stop()
            if armed:
                release_instance_lock(chosen.lock_path(resolved))
            if existing is not None:
                return existing.logger
            with _LOCK:
                still_armed = _ARMED
            if not still_armed or retried:
                return _dropping_facade(resolved, chosen)
            # force 重建期间放弃过一次, 重建完成后重试一次就能拿到正常 logger.
            retried = True


# 标准库风格别名；不额外包一层 Python 函数，避免每次取 logger 多一帧.
getLogger = get_logger


def preload(
    names: str | Iterable[str],
    config: LoggerConfig | None = None,
    **overrides: Any,
) -> tuple[_core.Logger, ...]:
    """在进程启动阶段预先装配一组 logger.

    请求路径首次 ``get_logger()`` 需要创建 runtime 和写线程；高并发服务应在
    startup 阶段调用本函数，避免第一批请求承担初始化延迟.

    Args:
        names: 一个名字或名字集合.
        config: 与 ``get_logger`` 相同的完整配置.
        **overrides: 与 ``get_logger`` 相同的字段覆盖.

    Returns:
        按输入顺序返回的 Logger 元组.
    """
    if isinstance(names, str):
        names = (names,)
    resolved_names = tuple(names)
    # 先校验全部名字，再开始创建 runtime；否则中间某个非法名字会让前面已经
    # 进入 registry/writer 的 logger 留下半套装配结果.
    for name in resolved_names:
        if config is not None:
            config.override(name=name)
        elif _DEFAULT_CONFIG is not None:
            _DEFAULT_CONFIG.override(**{**overrides, "name": name})
        else:
            LoggerConfig(**{**overrides, "name": name})
    return tuple(
        get_logger(name, config=config, **overrides) for name in resolved_names
    )


def _resolve_config(resolved: str, config: LoggerConfig | None, overrides: dict[str, Any]) -> LoggerConfig | None:
    """把 `config` / `overrides` 归一成这份 logger 要用的配置(纯计算, 不碰锁).

    Returns:
        LoggerConfig | None: 没传 config/overrides 时返回 None, 表示"用默认配置".
    """
    if not overrides:
        return config
    if config is not None:
        raise TypeError("get_logger() cannot take both config and overrides")
    base = _DEFAULT_CONFIG
    if base is not None:
        return base.override(**{**overrides, "name": resolved})
    # 与无 override 的 get_logger 保持同一套默认配置；不能因为只覆盖 level
    # 就把它悄悄切到 for_service 的目录/单实例锁布局.
    return LoggerConfig(**{**overrides, "name": resolved})


def _dropping_facade(name: str, config: LoggerConfig | None) -> _core.Logger:
    """关停/重建窗口期使用的对象: 写入只计数丢弃, 不入队、不碰磁盘."""
    level = config.resolved_level() if config is not None else logging.INFO
    fmt = config.fmt if config is not None else DEFAULT_FORMAT
    date_fmt = config.date_fmt if config is not None else DEFAULT_DATE_FORMAT
    with_traceback = config.traceback if config is not None else True
    auto_exc_info = config.auto_exc_info if config is not None else True
    runtime = _core.Runtime.dropping(_DROPPED, fmt, date_fmt)
    return _core.Logger(
        name,
        runtime,
        level=level,
        with_traceback=with_traceback,
        auto_exc_info=auto_exc_info,
        json=config.json if config is not None else False,
    )


def _build_lock(name: str) -> threading.RLock:
    """取(必要时创建)这个名字的首次初始化锁."""
    with _LOCK:
        lock = _BUILD_LOCKS.get(name)
        if lock is None:
            lock = threading.RLock()
            _BUILD_LOCKS[name] = lock
        return lock


def _enter_build_locked() -> bool:
    """登记一次初始化(调用方持有 `_LOCK`).

    Note:
        生命周期切换进行中时在条件变量上等(等待期间自动放开 `_LOCK`), 让 setup/shutdown
        能把注册表收干净; 切换结束后再看一遍 `_ARMED`.

    Returns:
        bool: True 表示登记成功, 调用方随后必须调用 `_leave_build_locked()`;
            False 表示当前未启用, 调用方应返回只丢弃写入的 Logger 对象.
    """
    global _INFLIGHT_BUILDS
    while _EXCLUSIVE or _REBUILDING:
        _BUILD_COND.wait()
    if not _ARMED:
        return False
    _INFLIGHT_BUILDS += 1
    return True


def _leave_build_locked() -> None:
    """注销一次初始化并唤醒等待中的生命周期操作(调用方持有 `_LOCK`)."""
    global _INFLIGHT_BUILDS
    _INFLIGHT_BUILDS -= 1
    _BUILD_COND.notify_all()


def _begin_lifecycle_locked() -> None:
    """开始一次生命周期切换: 关门并等正在初始化的 logger 收尾(调用方持有 `_LOCK`).

    Note:
        等的是"初始化代码已经跑完并决定了发布/放弃", 不是等它们发布; 因此不会和
        初始化线程争按名锁, 也不会出现停掉一半运行时的窗口.
    """
    global _EXCLUSIVE
    _EXCLUSIVE = True
    while _INFLIGHT_BUILDS:
        _BUILD_COND.wait()


def _end_lifecycle_locked() -> None:
    """结束生命周期切换, 放等待中的初始化进来(调用方持有 `_LOCK`)."""
    global _EXCLUSIVE
    _EXCLUSIVE = False
    _BUILD_COND.notify_all()


def _path_keys(name: str, config: LoggerConfig) -> list[str]:
    """返回该 logger 会占用的解析后文件路径键（不碰文件系统）."""
    if not config.files:
        return []
    keys: list[str] = []
    for path in (config.file_path(name), config.error_file_path(name)):
        keys.append(os.path.normcase(os.path.abspath(os.fspath(path))))
    return keys


def _reserve_paths_locked(name: str, config: LoggerConfig) -> None:
    """在发布前检查并占用路径（调用方持有 `_LOCK`）."""
    keys = _path_keys(name, config)
    for key in keys:
        owner = _PATH_OWNERS.get(key)
        if owner is not None and owner != name:
            raise RuntimeError(
                f"logger {name!r} log path conflicts with {owner!r}: {key}; "
                "use name_as_folder=True or a different name/base_path",
            )
    for key in keys:
        _PATH_OWNERS[key] = name


def _assemble_and_publish(name: str, config: LoggerConfig) -> tuple[_Entry, bool, _Entry | None, bool]:
    """初始化运行时并发布到注册表; 不持任何全局锁做 I/O.

    Note:
        整个过程登记在 `_INFLIGHT_BUILDS` 里, 所以 setup/shutdown 会等它给出明确结果:
        要么发布进注册表(随后被一起停掉), 要么调用方自行停掉.

    Returns:
        (刚初始化的条目, 是否已发布, 发布时看到的同名条目, 是否持有了单实例锁).
    """
    entry: _Entry | None = None
    armed = False
    try:
        entry = _build_entry(name, config)
        if config.instance_lock:
            acquire_instance_lock(config.lock_path(name))
            armed = True
        with _LOCK:
            existing = _REGISTRY.get(name)
            # _ARMED 在本次初始化期间不会变: setup/shutdown 要等 _INFLIGHT_BUILDS 归零
            # 才会改状态/清表, 所以这里看到 True 就说明发布是安全的.
            published = existing is None and _ARMED
            if published:
                _reserve_paths_locked(name, config)
                _REGISTRY[name] = entry
                _register_hooks()
    except BaseException:
        if entry is not None:
            entry.runtime.stop()
        if armed:
            release_instance_lock(config.lock_path(name))
        with _LOCK:
            _leave_build_locked()
        raise
    with _LOCK:
        _leave_build_locked()
    assert entry is not None  # 走到这里说明没有异常, 初始化一定成功
    return entry, published, existing, armed


def get_service_logger(
    service: str,
    *,
    config: LoggerConfig | None = None,
    **overrides: Any,
) -> _core.Logger:
    """按服务名取 logger 的便捷入口.

    Args:
        service (str): 服务名/logger 名.
        config (LoggerConfig | None, optional): 该 logger 的完整配置.
        **overrides: 首次初始化时覆盖的字段; 与 `config` 互斥.

    Returns:
        _core.Logger: 已初始化或新建的 Logger 对象.

    Raises:
        TypeError: `config` 与 `overrides` 同时传入.
    """
    if config is not None:
        if overrides:
            raise TypeError(
                "get_service_logger() cannot take both config and overrides"
            )
        return get_logger(service, config=config)
    # 已初始化的服务直接返回, 不构造配置、不拿锁；
    # override 只在首次初始化时生效.
    entry = _REGISTRY.get(service)
    if entry is not None:
        return entry.logger
    base = _DEFAULT_CONFIG
    if base is not None:
        # 服务入口必须保持服务布局，不能因为进程先调用过 setup_logging
        # 就静默退回扁平目录/无单实例锁；显式 overrides 仍然优先.
        chosen = base.override(
            **{"name_as_folder": True, "instance_lock": True, **overrides, "name": service}
        )
    else:
        chosen = LoggerConfig.for_service(service, **{**overrides, "name": service})
    return get_logger(service, config=chosen)


async def asetup_logging(config: LoggerConfig | None = None, *, force: bool = False) -> None:
    """`setup_logging` 的异步版本(等待期间让出事件循环).

    Args:
        config (LoggerConfig | None, optional): 默认日志配置.
        force (bool, optional): 是否先关停旧运行时再重建.
    """
    await asyncio.to_thread(setup_logging, config, force=force)


async def aget_logger(
    name: str | None = None,
    config: LoggerConfig | None = None,
    **overrides: Any,
) -> _core.Logger:
    """`get_logger` 的异步版本.

    Args:
        name (str | None, optional): logger 名; 不传用默认配置里的名字.
        config (LoggerConfig | None, optional): 首次初始化配置.
        **overrides: 首次初始化的字段覆盖.

    Returns:
        _core.Logger: Logger 对象.
    """
    return await asyncio.to_thread(get_logger, name, config=config, **overrides)


async def aget_service_logger(
    service: str,
    *,
    config: LoggerConfig | None = None,
    **overrides: Any,
) -> _core.Logger:
    """`get_service_logger` 的异步版本.

    Args:
        service (str): 服务名/logger 名.
        config (LoggerConfig | None, optional): 首次初始化配置.
        **overrides: 首次初始化的字段覆盖.

    Returns:
        _core.Logger: Logger 对象.
    """
    return await asyncio.to_thread(get_service_logger, service, config=config, **overrides)


def get_handlers(
    name: str | None = None,
    *,
    kind: type[Any] | str | None = None,
    handler_name: str | None = None,
) -> tuple[Handler, ...]:
    """按 logger 名取已初始化的 handler 快照(不会创建 logger).

    Args:
        name (str | None, optional): logger 名; 不传用默认名.
        kind (type[Any] | str | None, optional): 只保留该 sink 类型或类型名
            （如 `"FileSink"`）的 handler.
        handler_name (str | None, optional): 只保留该名字的 handler.

    Returns:
        tuple[Handler, ...]: 匹配的 handler 快照; logger 不存在时为空元组.
    """
    if name is not None and not name:
        raise ValueError("logger name must not be empty")
    resolved = _default_name() if name is None else name
    with _LOCK:
        entry = _REGISTRY.get(resolved)
    if entry is None:
        return ()
    handlers: tuple[Handler, ...] = entry.runtime.handlers
    if handler_name is not None:
        handlers = tuple(handler for handler in handlers if handler.name == handler_name)
    if isinstance(kind, str):
        handlers = tuple(handler for handler in handlers if handler.kind == kind)
    elif kind is not None:
        handlers = tuple(handler for handler in handlers if isinstance(handler.sink, kind))
    return handlers


def get_handler(
    name: str | None = None,
    *,
    kind: type[Any] | str | None = None,
    handler_name: str | None = None,
) -> Handler | None:
    """按 logger 名取第一个 handler; 没有时返回 None.

    Args:
        name (str | None, optional): logger 名; 不传用默认名.
        kind (type[Any] | str | None, optional): 只在该 sink 类型或类型名中查找.
        handler_name (str | None, optional): 只查找该名字.

    Returns:
        Handler | None: 第一个匹配项, 没有则为 None.
    """
    handlers = get_handlers(name, kind=kind, handler_name=handler_name)
    return handlers[0] if handlers else None


def flush(*, timeout: float | None = None) -> bool:
    """把所有 logger 的队列排空并刷新输出目标(不关停).

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部在超时内刷完为 True.
    """
    _reject_from_writer("flush")
    runtimes = _snapshot()
    if not runtimes:
        return True
    budget = max(runtime.shutdown_timeout for runtime in runtimes) if timeout is None else max(timeout, 0.0)
    deadline = time.monotonic() + budget
    ok = True
    for runtime in runtimes:
        remaining = max(deadline - time.monotonic(), 0.0)
        if not runtime.flush(remaining):
            ok = False
    return ok


async def aflush(*, timeout: float | None = None) -> bool:
    """`flush` 的异步版本(等待期间让出事件循环).

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部运行时在预算内刷新成功为 True.
    """
    return await asyncio.to_thread(flush, timeout=timeout)


def shutdown(*, timeout: float | None = None) -> bool:
    """关停全部 logger: 拒绝新记录 → 排空 → 关输出目标 → 收写线程.

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部在超时内停干净为 True(超时的运行时会把剩余条数计入 `dropped()`).

    Note:
        - 幂等且并发安全;
        - 退出时由 `atexit` 自动调用;
        - 关停之后 `get_logger()` 返回只丢弃写入的对象, 要恢复必须显式 `setup_logging(...)`.
    """
    _reject_from_writer("shutdown")
    with _LIFECYCLE_LOCK:
        with _LOCK:
            # 等正在初始化的 logger 给出结果: 要么进了注册表(下面一起停), 要么自行放弃.
            _begin_lifecycle_locked()
            try:
                global _ARMED, _DEFAULT_CONFIG
                entries = list(_REGISTRY.values())
                _REGISTRY.clear()
                _PATH_OWNERS.clear()
                _DEFAULT_CONFIG = None
                _ARMED = False
            finally:
                _end_lifecycle_locked()

        targets = [entry.runtime for entry in entries] + _STOPPING
        _STOPPING.clear()
        failed, clean = _stop_runtimes(targets, timeout)
        if not failed:
            release_all_instance_locks()
        else:
            _STOPPING.extend(failed)
            logger.warning(
                "some runtimes did not stop within the timeout; instance locks are kept "
                "until process exit (the kernel releases them then)",
            )
        # clean=False 表示线程已停但最终 flush/close 失败；关停必须如实报告，不能只
        # 看“线程有没有退出”.
        return not failed and clean


async def ashutdown(*, timeout: float | None = None) -> bool:
    """`shutdown` 的异步版本(等待期间让出事件循环).

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部运行时干净关停为 True.
    """
    return await asyncio.to_thread(shutdown, timeout=timeout)


def dropped() -> int:
    """累计丢弃条数(过载 + 输出目标写失败 + 关停后写入 + 关停超时遗留).

    Returns:
        int: 进程级丢弃总数.
    """
    return _DROPPED.value


def loggers() -> tuple[_core.Logger, ...]:
    """返回当前已注册 Logger 对象的快照（不会创建新 logger）.

    Returns:
        tuple[_core.Logger, ...]: 已注册 Logger 对象.
    """
    with _LOCK:
        return tuple(entry.logger for entry in _REGISTRY.values())


def _default_name() -> str:
    """当前默认 logger 名(未配置时用 `DEFAULT_NAME`)."""
    config = _DEFAULT_CONFIG
    return config.name if config is not None else DEFAULT_NAME


def _snapshot() -> list[_core.Runtime]:
    """取当前所有运行时的快照(锁内只做取值)."""
    with _LOCK:
        return [entry.runtime for entry in _REGISTRY.values()]


def _build_entry(name: str, config: LoggerConfig) -> _Entry:
    """初始化一个 logger: handler、队列、写线程和 Logger 对象(不碰磁盘).

    级别分流在这里落地: 常规 handler 收 `< ERROR`, 错误 handler 收 `>= ERROR` —— 于是
    `error.log` 只装错误, 而两者共用同一条队列、同一个写线程.
    """
    handlers: list[Handler] = []
    if config.files:
        # 每个文件一个 Rotation 实例：TimeRotation 保存 rollover_at/_anchored 等可变状态，
        # 并由 advance() 推进.若 app.log 与 error.log 共用一个实例，错误文件会继承另一个
        # 文件的边界，在它没写近边界时跳过一次轮转；参考实现也分别构造两个实例.
        handlers.extend(
            [
                Handler(
                    "file",
                    FileSink(
                        config.file_path(name),
                        rotation=build_rotation(config),
                        encoding=config.encoding,
                        encoding_errors=config.encoding_errors,
                        max_level=logging.ERROR,
                        flush_each=config.flush_each,
                        buffer_size=config.file_buffer_size,
                        compression=config.compression,
                        color=config.file_color,
                        sync_on_flush=config.sync_on_flush,
                        follow_symlinks=config.follow_symlinks,
                        sync_each_batch=config.sync_each_batch,
                    ),
                ),
                Handler(
                    "error",
                    FileSink(
                        config.error_file_path(name),
                        rotation=build_rotation(config),
                        encoding=config.encoding,
                        encoding_errors=config.encoding_errors,
                        min_level=logging.ERROR,
                        flush_each=config.flush_each,
                        buffer_size=config.file_buffer_size,
                        compression=config.compression,
                        color=config.file_color,
                        sync_on_flush=config.sync_on_flush,
                        follow_symlinks=config.follow_symlinks,
                        sync_each_batch=config.sync_each_batch,
                    ),
                ),
            ],
        )
    for index, item in enumerate(config.sinks, 1):
        # 自定义 handler 保留显式名字; 裸 Sink 自动命名.
        handlers.append(item if isinstance(item, Handler) else Handler(f"custom-{index}", item))
    if config.console:
        handlers.append(Handler("console", ConsoleSink(color=config.color)))
    runtime = _core.Runtime(
        name,
        handlers,
        config.fmt,
        config.date_fmt,
        config.queue_size,
        config.overflow == "block",
        config.shutdown_timeout,
        _DROPPED,
        config.worker_restarts,
        producer_batching=config.producer_batching,
        batch_size=config.producer_batch_size,
        batch_interval_ms=config.producer_flush_interval_ms,
        isolate_python_sinks=config.isolate_python_sinks,
        max_queued_bytes=config.max_queued_bytes,
        rate_limit=config.rate_limit,
    )
    facade = _core.Logger(
        name,
        runtime,
        level=config.resolved_level(),
        with_traceback=config.traceback,
        auto_exc_info=config.auto_exc_info,
        json=config.json,
    )
    return _Entry(facade, runtime, config)


def _stop_runtimes(runtimes: list[_core.Runtime], timeout: float | None) -> tuple[list[_core.Runtime], bool]:
    """停掉一批运行时, 共用一个时间预算.

    Note:
        逐个只拿剩余时间: 若每个运行时各等一次 `timeout`, N 个 logger 的最坏关停时间
        就是 N × timeout.

    Returns:
        (仍存活、需要重试的运行时, 是否全部干净关停). `stop()` 返回 False 既可能是
        写线程没退出, 也可能是最终 flush/close 失败; 后者线程已经停了, 不能再留在
        `_STOPPING` 里(否则下次 setup 会误判"旧写线程还在"), 但必须让 shutdown 返回 False.
    """
    if not runtimes:
        return [], True
    budget = max(runtime.shutdown_timeout for runtime in runtimes) if timeout is None else max(timeout, 0.0)
    deadline = time.monotonic() + budget
    failed: list[_core.Runtime] = []
    clean = True
    for runtime in runtimes:
        remaining = max(deadline - time.monotonic(), 0.0)
        try:
            ok = runtime.stop(remaining)
        except Exception:
            failed.append(runtime)
            clean = False
            continue
        if runtime.alive:
            failed.append(runtime)
            clean = False
        elif not ok:
            clean = False
    return failed, clean


def _retry_stopping_locked() -> None:
    """再尝试停掉上次超时的运行时; 还有活着的就拒绝重新启用.

    调用方必须持有 `_LIFECYCLE_LOCK`.

    Raises:
        RuntimeError: 仍有旧运行时未退出.
    """
    if not _STOPPING:
        return
    failed, _clean = _stop_runtimes(list(_STOPPING), None)
    _STOPPING[:] = failed
    if failed:
        raise RuntimeError(
            f"the previous shutdown left {len(failed)} runtime(s) running past the timeout; "
            "continuing would let two writer threads write the same log; "
            "unblock the output target first",
        )
    release_all_instance_locks()


def _register_hooks() -> None:
    """注册 atexit 与 atfork 钩子(只注册一次)."""
    global _HOOKS_REGISTERED
    if _HOOKS_REGISTERED:
        return
    _HOOKS_REGISTERED = True
    atexit.register(shutdown)
    if hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=_reset_after_fork)


def _reset_after_fork() -> None:
    """Fork 之后在子进程里丢弃继承来的运行时.

    子进程没有父进程的写线程, 复用那套运行时会让 `flush()` / `shutdown()` 永久阻塞.
    单实例锁只 close 不 unlock: `flock` 的锁挂在 open file description 上, 父子共享同一个.
    """
    global _DROPPED, _LIFECYCLE_LOCK, _LOCK, _BUILD_COND, _INFLIGHT_BUILDS, _EXCLUSIVE, _ARMED
    global _REBUILDING
    # 父进程 fork 时如果别的线程正持有注册表锁, 子进程会继承一个永远解不开的锁.
    _LOCK = threading.RLock()
    _LIFECYCLE_LOCK = threading.RLock()
    # 条件变量绑的是旧 _LOCK, 必须跟着换; 初始化计数与条件变量也回到初始态:
    # 父进程的初始化线程不会在子进程里继续跑, 继承下来的计数只会把子进程永远挡在门外.
    _BUILD_COND = threading.Condition(_LOCK)
    _INFLIGHT_BUILDS = 0
    _EXCLUSIVE = False
    _REBUILDING = False
    _ARMED = _DEFAULT_CONFIG is not None
    _BUILD_LOCKS.clear()
    inherited = list(_REGISTRY.values())
    _REGISTRY.clear()
    _PATH_OWNERS.clear()
    stopping = list(_STOPPING)
    _STOPPING.clear()
    _DROPPED = _core.DropCounter()
    for entry in inherited:
        entry.runtime.discard_after_fork(_DROPPED)
    for runtime in stopping:
        runtime.discard_after_fork(_DROPPED)
    close_all_after_fork()


__all__ = (
    "aflush",
    "aget_logger",
    "aget_service_logger",
    "asetup_logging",
    "ashutdown",
    "dropped",
    "flush",
    "get_handler",
    "get_handlers",
    "get_logger",
    "get_service_logger",
    "loggers",
    "setup_logging",
    "shutdown",
)
