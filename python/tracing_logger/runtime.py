#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : runtime.py
# @Time   : 2026/12/04

"""显式 Runtime：与全局注册表隔离的 logger 生命周期容器.

全局 `get_logger()` 把 logger 放进进程级注册表，由 `setup_logging` / `shutdown`
统一管理；测试、插件、多租户宿主等场景需要“只关掉我自己这一组 logger”，
不能影响进程里其他日志使用者. `Runtime` 提供这样的作用域：

- 每个 Runtime 维护自己的 logger 表、路径占用与单实例锁；
- `shutdown()` 只停止本实例的写线程、只释放本实例占用的路径和锁；
- 与全局注册表共享同一套跨进程约束：同一份日志文件在同一进程内仍然只允许
  一个写入者（无论它来自全局注册表还是哪个 Runtime）；
- 上下文管理器退出时自动关停，`atexit` 兜底；fork 子进程里实例被丢弃.

保证边界：Runtime 的 logger 默认不进入全局 `loggers()` / `flush()` / `shutdown()`；
全局 `shutdown()` 也不会停止 Runtime 的写线程. 需要只读的进程级视图时可用
`loggers(include_runtimes=True)`. 需要进程级统一关停时，两者都要关.
"""

from __future__ import annotations

import asyncio
import atexit
import functools
import gc
import itertools
import os
import threading
import time
import weakref
from collections.abc import Callable
from pathlib import Path
from typing import Any

from tracing_logger import _core
from tracing_logger import registry as _registry
from tracing_logger.config import LoggerConfig
from tracing_logger.lock import InstanceLock, release_instance_lock

# 活跃实例的弱集合：atexit 与 fork 钩子只处理仍被用户引用的 Runtime；
# 被丢弃的实例由 `_core.RuntimeHandle::drop` 异步停止写线程（排空后退出）.
_RUNTIMES: weakref.WeakSet[Runtime] = weakref.WeakSet()
# WeakSet 的 add 与快照迭代必须串行；WeakSet 自身的迭代保护只处理弱引用回收,
# 不能阻止另一个线程在迭代期间显式 add.
_RUNTIMES_LOCK = threading.RLock()
_HOOKS_LOCK = threading.Lock()
_HOOKS_REGISTERED = False
# fork 钩子重入保护：主动调用全局注册表的重置时，它也会回调本模块.
_DISCARDING = False
# 实例序号只增不减：owner 字符串不能依赖 `id(self)`，对象回收后 id 可能复用，
# 旧 owner 会被误判成“自己已占用”.
_INSTANCE_IDS = itertools.count(1)

# Logger 对象 id -> 所属 Runtime 的弱引用. 用于让 `Logger.getChild()` 在显式
# Runtime 的 logger 上派生到同一个 Runtime，而不是悄悄掉进全局注册表.
# 用弱引用避免这张表把已丢弃的 Runtime 钉住；Runtime 持有 Logger 的强引用，
# id 在持有期内稳定，owner 存活时不会发生 id 复用.
# `None` 是“owner 已回收”的墓碑：getChild 必须显式报错而不是回退全局域.
_LOGGER_OWNERS: dict[int, weakref.ref[Runtime] | None] = {}
# 墓碑对应的 logger 名：id 被新对象复用且名字不同时，说明墓碑已过期.
_DEAD_LOGGER_NAMES: dict[int, str] = {}


def _mark_logger_owner_dead(logger: Any) -> None:
    """给仍被外部持有的 logger 留墓碑，防止其 getChild 回退全局域."""
    logger_id = id(logger)
    _LOGGER_OWNERS[logger_id] = None
    _DEAD_LOGGER_NAMES[logger_id] = logger.name


_OWNER_MAP_SOFT_LIMIT = 64


def _prune_logger_owner_map() -> None:
    """GC 后清除已不存在 Logger 的 owner/墓碑映射.

    原生 `Logger` 不支持弱引用，因此在映射超过软上限时扫描一次 GC 对象表；
    正常小规模 Runtime 不付扫描成本，动态租户场景则不会按历史峰值无限增长.
    """
    if len(_LOGGER_OWNERS) <= _OWNER_MAP_SOFT_LIMIT:
        return
    live = {id(obj) for obj in gc.get_objects() if isinstance(obj, _core.Logger)}
    for logger_id in list(_LOGGER_OWNERS):
        if logger_id not in live:
            _LOGGER_OWNERS.pop(logger_id, None)
            _DEAD_LOGGER_NAMES.pop(logger_id, None)


def _logger_gc_callback(_phase: str, _info: dict[str, Any]) -> None:
    """GC 回调；解释器收尾或扫描失败时不能向用户抛异常."""
    try:
        _prune_logger_owner_map()
    except BaseException:
        return


gc.callbacks.append(_logger_gc_callback)


class _ReclaimState:
    """GC 兜底回收所需的独立状态.

    只保存“如何释放”的信息，绝不引用 `Runtime` 本身，否则 finalize 会形成一个
    永远无法触发环. 持有 `_core.Runtime` 与 Logger 的强引用是有意的：
    finalize 触发时先同步停止写线程、再释放路径与锁，避免出现
    “旧写线程还在排空、新 logger 已占用同一路径”的双写窗口.
    """

    __slots__ = ("locks", "loggers", "prefix", "reservations", "runtimes")

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix
        self.locks: list[InstanceLock] = []
        self.loggers: list[Any] = []
        self.reservations: list[tuple[str, LoggerConfig]] = []
        self.runtimes: list[_core.Runtime] = []


def _release_reclaim_state(state: _ReclaimState) -> None:
    """`Runtime` 未被显式关停就被回收时的兜底释放.

    顺序必须是“先停写线程、再释放占用”：反过来的话，新 logger 可能与仍在排空的
    旧写线程同时写同一路径. 解释器收尾阶段 `stop`/锁操作都可能不可用，
    失败也继续释放其余资源；这里的异常不能抛回 GC.
    """
    runtimes, state.runtimes = state.runtimes, []
    for runtime in runtimes:
        try:
            runtime.stop(None)
        except Exception:
            continue
    loggers, state.loggers = state.loggers, []
    for logger in loggers:
        # 不能直接删除映射：仍被调用方持有的 logger 再调 getChild 会悄悄落到
        # 全局注册表；留下墓碑让分派入口显式报错.
        _mark_logger_owner_dead(logger)
    reservations, state.reservations = state.reservations, []
    for name, config in reservations:
        try:
            with _registry._LOCK:
                _registry._release_paths_locked(
                    name, config, owner=f"{state.prefix}:{name}"
                )
        except Exception:
            continue
    locks, state.locks = state.locks, []
    for lease in locks:
        try:
            release_instance_lock(lease)
        except Exception:
            continue


def _ensure_hooks() -> None:
    """首次创建 Runtime 时注册 atexit 与 atfork 兜底钩子（只注册一次）."""
    global _HOOKS_REGISTERED
    with _HOOKS_LOCK:
        if _HOOKS_REGISTERED:
            return
        _HOOKS_REGISTERED = True
    atexit.register(_shutdown_all)
    if hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=_discard_all_after_fork)


def _runtime_snapshot() -> tuple[Runtime, ...]:
    """返回活跃 Runtime 的稳定快照；与注册/摘除共享同一把锁."""
    with _RUNTIMES_LOCK:
        return tuple(_RUNTIMES)


def _shutdown_all() -> None:
    """进程退出时关停所有仍存活的 Runtime；单个失败不阻止其余关停."""
    for runtime in _runtime_snapshot():
        try:
            runtime.shutdown()
        except Exception:
            # 解释器收尾阶段不能把异常抛回 atexit；残余写线程由进程退出兜底.
            continue


def _discard_all_after_fork() -> None:
    """fork 之后在子进程里丢弃父进程的 Runtime.

    子进程没有父进程的写线程，也不能复用父进程的实例锁/文件句柄；
    每个实例收敛为关闭状态，后续使用必须显式新建 Runtime.
    全局注册表从未启用时（只有显式 Runtime），这里主动执行它的 fork 重置，
    以免继承的锁 FD 与注册表状态无人清理；该重置会回调本函数，用重入标志防环.
    """
    global _DISCARDING, _RUNTIMES_LOCK
    if _DISCARDING:
        return
    _DISCARDING = True
    # 父进程 fork 时可能正持有快照锁；子进程只有当前线程，必须换新对象.
    _RUNTIMES_LOCK = threading.RLock()
    try:
        if not _registry._HOOKS_REGISTERED:
            try:
                _registry._reset_after_fork()
            except Exception:
                pass
        for runtime in _runtime_snapshot():
            try:
                runtime._discard_after_fork()
            except Exception:
                # fork 钩子里不能把异常抛回 os.fork 调用方.
                continue
        if not _registry._HOOKS_REGISTERED:
            # 全局重置若在任何一步失败，锁句柄仍需在子进程里关闭.
            from tracing_logger.lock import close_all_after_fork

            try:
                close_all_after_fork()
            except Exception:
                pass
    finally:
        _DISCARDING = False


async def _offload_runtime_async(
    runtime_ref: weakref.ref[Runtime], pending: Any
) -> Any:
    """弱引用版异步入口：核心运行时不能持有 Runtime 的强引用.

    参数：`runtime_ref` 是所属实例的弱引用；`pending` 是待执行的写入 callable.
    原因：`_core.Runtime` 不是 GC 可追踪的 pyclass；如果它持有绑定方法
    （隐式强引用 `Runtime`），会形成 Python GC 看不见的环，实例永远不会被回收，
    GC 兜底释放也就永远不触发. 弱引用在 owner 已回收时直接执行 `pending`，
    由底层运行时的 stderr 兜底处理.
    """
    owner = runtime_ref()
    if owner is None or owner._state != "open":
        return pending()
    # PendingRecord 是异步日志；Logger 的 aflush/aadd_* 等控制入口复用同一个
    # async_runner，但必须分流到独立控制 executor，不能排在日志槽位后面.
    if not isinstance(pending, _core.PendingRecord):
        return await _registry._offload_async_control(
            pending, timeout=_registry._control_timeout(pending)
        )
    return await owner._offload_async_log(pending)


class Runtime:
    """一组 logger 的生命周期作用域.

    参数：`config` 是默认配置模板（`logger()` 未显式给配置时使用）；
    `max_loggers` 是本实例的 logger 硬上限，`None` 表示在构造时取进程级上限
    （`TRACING_LOGGER_MAX_LOGGERS` / 默认 4096）的快照；之后调用
    `set_logger_limit()` 不会改变已有实例的上限.
    错误：`TypeError`/`ValueError` 表示参数类型或取值非法.

    线程安全：所有方法可在任意应用线程并发调用；`flush`/`shutdown` 不能在
    写线程（sink 回调）里调用，否则会等待自己.
    """

    __slots__ = (
        "_async_executor",
        "_config",
        "_entries",
        "_finalizer",
        "_limit",
        "_lock",
        "_owner_prefix",
        "_reclaim",
        "_self_ref",
        "_shutdown_event",
        "_shutdown_entries",
        "_shutdown_retry_lock",
        "_shutdown_ok",
        "_state",
        "__weakref__",
    )

    def __init__(
        self,
        config: LoggerConfig | None = None,
        *,
        max_loggers: int | None = None,
    ) -> None:
        """创建作用域；此时不打开任何文件、不启动写线程.

        参数：`config` 为默认配置模板，`None` 使用 `LoggerConfig()`;
        `max_loggers` 为正整数上限，`None` 沿用进程级上限.
        错误：配置类型/取值非法，或 `max_loggers` 不是正整数.
        """
        if config is not None and not isinstance(config, LoggerConfig):
            raise TypeError(
                f"config must be a LoggerConfig, got {type(config).__name__}"
            )
        if max_loggers is None:
            limit = _registry._LOGGER_LIMIT
        elif (
            not isinstance(max_loggers, int)
            or isinstance(max_loggers, bool)
            or max_loggers <= 0
        ):
            raise ValueError(
                f"max_loggers must be a positive int or None, got {max_loggers!r}"
            )
        else:
            limit = max_loggers
        self._config = config or LoggerConfig()
        self._limit = limit
        self._lock = threading.RLock()
        self._entries: dict[str, _registry._Entry] = {}
        self._owner_prefix = f"runtime:{next(_INSTANCE_IDS)}"
        self._self_ref = weakref.ref(self)
        # 并发的 shutdown 用事件协调：先到的负责真正关停，后到的等它完成.
        self._shutdown_event = threading.Event()
        self._shutdown_entries: list[_registry._Entry] = []
        self._shutdown_retry_lock = threading.Lock()
        self._shutdown_ok = False
        # "open" -> "closed" -> （fork 后）"discarded".
        self._state = "open"
        # 未被显式 shutdown 就被 GC 时的兜底：释放路径占用与实例锁引用.
        # 状态对象不引用 Runtime 本身；异常路径也不能让占位永久泄漏.
        self._reclaim = _ReclaimState(self._owner_prefix)
        self._finalizer = weakref.finalize(
            self, _release_reclaim_state, self._reclaim
        )
        _prune_logger_owner_map()
        # 异步日志执行器按实例隔离：一个 Runtime 的慢异步 sink 不会占满
        # 另一个 Runtime 的槽位. 首次 await 时才创建线程.
        self._async_executor: _registry._BoundedExecutor | None = None
        with _RUNTIMES_LOCK:
            _RUNTIMES.add(self)
        _ensure_hooks()

    @property
    def config(self) -> LoggerConfig:
        """默认配置模板（只读快照，修改请用 `config.override(...)` 派生）."""
        return self._config

    @property
    def max_loggers(self) -> int:
        """本实例允许的最大 logger 数."""
        return self._limit

    @property
    def closed(self) -> bool:
        """是否已关停（或因 fork 被丢弃）."""
        return self._state != "open"

    def __len__(self) -> int:
        """当前持有的 logger 数."""
        return len(self._entries)

    def __repr__(self) -> str:
        """调试表示：logger 数量与状态."""
        return f"Runtime(loggers={len(self._entries)}, state={self._state!r})"

    def logger(
        self,
        name: str | None = None,
        config: LoggerConfig | None = None,
        **overrides: Any,
    ) -> _core.Logger:
        """在本作用域内取 logger（首次调用即初始化写线程）.

        参数：`name` 为 logger 名，`None` 使用默认配置里的名字；
        `config` 为这份 logger 的完整配置；`overrides` 只覆盖部分字段.
        返回：已初始化或新建的 Logger 对象.
        错误：`config` 与 `overrides` 同时传入、未知字段或非法取值；
        同名 logger 已存在时返回原有对象、不应用新配置；
        已达 `max_loggers`、实例已关停、路径与其他写入者冲突时抛 `RuntimeError`.
        """
        if config is not None and overrides:
            raise TypeError("Runtime.logger() cannot take both config and overrides")
        if name is not None and not name:
            raise ValueError("logger name must not be empty")
        resolved = self._config.name if name is None else name

        # 已初始化的名字直接返回, 不拿锁（对齐全局 get_logger 快路径）.
        entry = self._entries.get(resolved)
        if entry is not None:
            return entry.logger
        if self._state != "open":
            self._raise_not_open()

        base = config or self._config
        chosen = (
            base.override(**{**overrides, "name": resolved}) if overrides else base
        )
        _registry._reject_from_writer("Runtime.logger")

        with self._lock:
            entry = self._entries.get(resolved)
            if entry is not None:
                return entry.logger
            if self._state != "open":
                self._raise_not_open()
            if len(self._entries) >= self._limit:
                raise RuntimeError(
                    f"runtime logger limit reached ({self._limit}); "
                    f"refusing to create {resolved!r}. Reuse logger names or "
                    "raise Runtime(max_loggers=...)"
                )
            entry, locked, lock_leases = self._build_and_publish(resolved, chosen)
            entry = entry._replace(lock_paths=locked, lock_leases=lock_leases)
            # owner 映射必须先于条目发布，避免另一线程走快路径时 getChild 掉进全局域.
            _LOGGER_OWNERS[id(entry.logger)] = self._self_ref
            _DEAD_LOGGER_NAMES.pop(id(entry.logger), None)
            self._entries[resolved] = entry
            # 登记给 GC 兜底：finalize 时先停写线程，再按这些信息释放占用.
            self._reclaim.loggers.append(entry.logger)
            self._reclaim.reservations.append((resolved, chosen))
            self._reclaim.runtimes.append(entry.runtime)
            self._reclaim.locks.extend(lock_leases)
        return entry.logger

    def _build_and_publish(
        self, name: str, config: LoggerConfig
    ) -> tuple[_registry._Entry, tuple[Path, ...], tuple[InstanceLock, ...]]:
        """初始化运行时并占用路径/单实例锁（调用方持有 `self._lock`）.

        顺序：先做路径占用，再创建运行时. 冲突或上限拒绝的调用不应启动写线程；
        构建失败时回滚占位与锁，不留下任何副作用.
        """
        _registry._check_unique_file_paths(name, config)
        lock_leases = (
            _registry._acquire_config_locks(name, config)
            if config.instance_lock
            else ()
        )
        locked = tuple(lease.path for lease in lock_leases)
        owner = f"{self._owner_prefix}:{name}"
        reserved = False
        try:
            with _registry._LOCK:
                _registry._reserve_paths_locked(name, config, owner=owner)
            reserved = True
            entry = _registry._build_entry(
                name,
                config,
                async_runner=functools.partial(
                    _offload_runtime_async, self._self_ref
                ),
            )
        except BaseException:
            if reserved:
                with _registry._LOCK:
                    _registry._release_paths_locked(name, config, owner=owner)
            for lease in lock_leases:
                release_instance_lock(lease)
            raise
        return entry, locked, lock_leases

    async def _offload_async_log(self, pending: Any) -> Any:
        """把本 Runtime 的异步记录提交到实例私有 executor.

        参数：`pending` 是待执行的渲染/入队 callable.
        说明：在途任务饱和时等待槽位而不是丢弃；Runtime 已关停时直接执行
        `pending`（由底层运行时的 stderr 兜底处理），不能让它永久等待一个
        不再排空的队列.
        """
        if _core.is_writer_thread():
            return pending()
        if self._state != "open":
            return pending()
        executor = self._async_executor
        if executor is None:
            with self._lock:
                # shutdown 可能在第一次状态检查之后、这里拿锁之前完成；
                # 锁内必须重新检查，否则会在关停后重新创建线程池并泄漏.
                if self._state != "open":
                    executor = None
                else:
                    if self._async_executor is None:
                        self._async_executor = _registry._BoundedExecutor(
                            2, _registry._ASYNC_EXECUTOR_LIMIT
                        )
                    executor = self._async_executor
        if executor is None:
            return pending()
        await executor.gate.acquire()
        try:
            future = executor.submit(pending)
        except BaseException as error:
            executor.gate.release()
            if not isinstance(error, RuntimeError):
                raise
            # executor 正在关闭：退回默认线程池；它也拒绝时直接同步执行.
            try:
                return await asyncio.to_thread(pending)
            except RuntimeError:
                return pending()
        future.add_done_callback(lambda _future: executor.gate.release())
        return await asyncio.wrap_future(future)

    def _raise_not_open(self) -> None:
        """状态不允许创建 logger 时抛出对应错误."""
        if self._state == "discarded":
            raise RuntimeError(
                "this Runtime was discarded in a forked child process; "
                "create a new Runtime in the child"
            )
        raise RuntimeError("this Runtime has been shut down")

    def _child_logger(
        self, parent: _core.Logger, suffix: str
    ) -> _core.Logger:
        """在同一个 Runtime 内按 `parent.suffix` 派生 logger.

        参数：`parent` 是本实例持有的 Logger；`suffix` 为非空后缀.
        返回：子 logger；复制父 logger 的配置与过滤器.
        错误：父 logger 已随实例关停，或子名路径与现有写入者冲突.
        """
        if not suffix:
            raise ValueError("getChild() suffix must not be empty")
        child_name = f"{parent.name}.{suffix}"
        with self._lock:
            parent_entry = self._entries.get(parent.name)
            if parent_entry is None or parent_entry.logger is not parent:
                raise RuntimeError(
                    f"logger {parent.name!r} does not belong to this Runtime "
                    "(it may have been shut down)"
                )
            existing = self._entries.get(child_name)
            if existing is not None:
                return existing.logger
            config = parent_entry.config.override(name=child_name)
            child = self.logger(child_name, config=config)
            attached = {id(item) for item in child.filters}
            for record_filter in parent.filters:
                if id(record_filter) not in attached:
                    child.add_filter(record_filter)
            return child

    def flush(self, *, timeout: float | None = None) -> bool:
        """排空本作用域所有 logger 的队列并刷新输出（不关停）.

        参数：`timeout` 是所有运行时共用的总预算秒数；`None` 用各自的
        `shutdown_timeout` 最大值.
        返回：全部在预算内刷完，且本次运行期没有记录只能写到 stderr 时为 True.
        错误：在写线程里调用时抛 `RuntimeError`.
        """
        _registry._reject_from_writer("Runtime.flush")
        with self._lock:
            runtimes = [entry.runtime for entry in self._entries.values()]
        return _flush_runtimes(runtimes, timeout)

    def shutdown(self, *, timeout: float | None = None) -> bool:
        """关停本作用域：拒绝新 logger → 排空 → 收写线程 → 释放锁与路径.

        参数：`timeout` 是所有运行时共用的总预算秒数.
        返回：全部干净关停且没有只能写到 stderr 的记录时为 True.
        错误：在写线程里调用时抛 `RuntimeError`.
        说明：幂等；关停后 `logger()` 抛 `RuntimeError`. 仍存活的运行时会让
        单实例锁保持到进程退出（内核兜底），与全局关停语义一致.
        """
        _registry._reject_from_writer("Runtime.shutdown")
        # 只在状态切换期间持锁；停写线程在锁外进行，避免写线程上的 sink 回调
        # （例如 getChild）在关停等待 writer 时反过来等这把锁.
        with self._lock:
            if self._state == "open":
                self._state = "closed"
                entries = list(self._entries.values())
                self._entries.clear()
                self._shutdown_entries = entries
                for entry in entries:
                    _mark_logger_owner_dead(entry.logger)
                owner = True
            else:
                owner = False
        if not owner:
            # 等待正在进行的那次关停告一段落；若它被 BaseException 打断，
            # 后续调用必须能重试 stop/清理，而不是直接返回失败的旧结果.
            self._shutdown_event.wait()
            with self._shutdown_retry_lock:
                if not self._shutdown_entries:
                    return self._shutdown_ok
                return self._shutdown_remaining(timeout)
        return self._shutdown_remaining(timeout)

    def _shutdown_remaining(self, timeout: float | None) -> bool:
        """停止并清理 `_shutdown_entries`；清理中断时保留未完成条目供重试."""
        entries = list(self._shutdown_entries)
        failed: list[_core.Runtime] = []
        clean = False
        completed = False
        try:
            failed, clean = _registry._stop_runtimes(
                [entry.runtime for entry in entries], timeout
            )
            failed_ids = {id(runtime) for runtime in failed}
            remaining: list[_registry._Entry] = []
            for index, entry in enumerate(entries):
                # 仍存活的写线程可能继续排空并写同一路径；在它退出前释放占用，
                # 会让同名/同路径的新 logger 与旧 writer 双写.
                if id(entry.runtime) in failed_ids:
                    remaining.append(entry)
                    continue
                try:
                    if entry.config.instance_lock:
                        for lease in entry.lock_leases:
                            release_instance_lock(lease)
                    with _registry._LOCK:
                        _registry._release_paths_locked(
                            entry.logger.name,
                            entry.config,
                            owner=f"{self._owner_prefix}:{entry.logger.name}",
                        )
                except BaseException:
                    # 当前条目可能只释放了部分资源；幂等重试必须保留它和后续条目.
                    remaining.append(entry)
                    remaining.extend(entries[index + 1 :])
                    self._shutdown_entries = remaining
                    raise
            self._shutdown_entries = remaining
            self._shutdown_ok = not remaining and clean
            completed = not remaining
            return self._shutdown_ok
        finally:
            # 只有完整走完关停与资源释放才撤销 GC 兜底.
            if completed:
                self._finalizer.detach()
                self._reclaim.locks.clear()
                self._reclaim.loggers.clear()
                self._reclaim.reservations.clear()
                self._reclaim.runtimes.clear()
            executor = self._async_executor
            self._async_executor = None
            if executor is not None:
                executor.shutdown(wait=False)
            # 即使关停被 BaseException 打断，也不能让并发 shutdown 等待者永久挂起.
            self._shutdown_event.set()

    def _discard_after_fork(self) -> None:
        """在 fork 子进程里丢弃本实例（不停止、不等待父进程的写线程）."""
        # 父进程 fork 时可能有别的线程正持有这把锁；子进程继承后会永久阻塞，
        # 这里换成新锁. 子进程只有当前线程，替换不会破坏任何互斥.
        self._lock = threading.RLock()
        with self._lock:
            if self._state == "open":
                entries = list(self._entries.values())
                self._entries.clear()
            else:
                # 父进程可能恰好在关停中途 fork：状态已 closed，但关停事件
                # 不会在子进程里被置位. 子进程统一收敛为 discarded，不能等
                # 父进程的写线程. 已超时/中断的条目仍在 reclaim 账本中，
                # 必须从账本恢复并 discard，否则继承句柄会失去管理.
                entries = [
                    _registry._Entry(logger, runtime, config)
                    for logger, runtime, (_name, config) in zip(
                        self._reclaim.loggers,
                        self._reclaim.runtimes,
                        self._reclaim.reservations,
                    )
                ]
            self._state = "discarded"
            self._shutdown_entries = []
        for entry in entries:
            try:
                entry.runtime.discard_after_fork()
            except Exception:
                continue
        for entry in entries:
            # 子进程不能继承父进程的路径占用；全局注册表的 fork 重置也会清，
            # 但只使用显式 Runtime 的进程不会触发那段逻辑.
            with _registry._LOCK:
                _registry._release_paths_locked(
                    entry.logger.name,
                    entry.config,
                    owner=f"{self._owner_prefix}:{entry.logger.name}",
                )
        # 子进程里没有并发线程；父进程的 finalize 义务随 fork 一起失效，
        # 不能让子进程退出时再去减父进程（已分叉）的锁引用.
        self._finalizer.detach()
        self._async_executor = None
        self._reclaim.locks.clear()
        self._reclaim.loggers.clear()
        self._reclaim.reservations.clear()
        self._reclaim.runtimes.clear()
        # 子进程里没有并发线程；置位只是让任何残留的 shutdown 等待者立刻返回.
        self._shutdown_event.set()

    def loggers(self) -> tuple[_core.Logger, ...]:
        """返回本作用域内 Logger 对象的快照."""
        with self._lock:
            return tuple(entry.logger for entry in self._entries.values())

    def __enter__(self) -> Runtime:
        """进入上下文；`with` 块退出时自动 `shutdown()`."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        """退出上下文时关停本实例（不抑制异常）."""
        self.shutdown()


def _flush_runtimes(
    runtimes: list[_core.Runtime], timeout: float | None
) -> bool:
    """按共用时间预算刷新一组运行时.

    参数：`runtimes` 是待刷新运行时；`timeout` 为总预算，`None` 用最大
    `shutdown_timeout`.
    返回：全部刷新成功且没有降级记录时为 True.
    """
    if not runtimes:
        return True
    budget = (
        max(runtime.shutdown_timeout for runtime in runtimes)
        if timeout is None
        else max(timeout, 0.0)
    )
    deadline = time.monotonic() + budget
    ok = True
    for runtime in runtimes:
        remaining = max(deadline - time.monotonic(), 0.0)
        if not runtime.flush(remaining):
            ok = False
        if _registry._runtime_has_failures(runtime):
            ok = False
    return ok


def _all_loggers() -> tuple[_core.Logger, ...]:
    """返回所有存活 Runtime 的 Logger 快照（只读聚合，不改变生命周期）.

    原因：`loggers()` / 健康看板默认只看全局注册表；需要进程级视图时，
    调用方可以显式把显式 Runtime 也聚合进来，而不会误停它们.
    """
    found: list[_core.Logger] = []
    for runtime in _runtime_snapshot():
        try:
            found.extend(runtime.loggers())
        except Exception:
            # 并发关停中的实例：跳过即可，聚合视图是尽力快照.
            continue
    return tuple(found)


def _child_for(logger: _core.Logger, suffix: str) -> _core.Logger | None:
    """`Logger.getChild()` 的 Runtime 分派入口.

    参数：`logger` 是调用 `getChild` 的门面对象；`suffix` 是后缀.
    返回：属于显式 Runtime 时返回同作用域的子 logger；不属于时返回 `None`，
    调用方继续走全局注册表.
    错误：Runtime 已回收但 logger 仍被外部引用时抛 `RuntimeError`，
    不能悄悄把子 logger 建到全局域.
    """
    logger_id = id(logger)
    if logger_id not in _LOGGER_OWNERS:
        return None
    owner_ref = _LOGGER_OWNERS[logger_id]
    if owner_ref is None:
        # 墓碑：owner 已被回收. 先排除 id 复用（新对象名字不同）与
        # “这个 logger 本来就是全局对象”的两种误判，其余情况显式报错，
        # 不能悄悄把子 logger 建到全局域.
        dead_name = _DEAD_LOGGER_NAMES.get(logger_id)
        entry = _registry._REGISTRY.get(logger.name)
        global_object = entry is not None and entry.logger is logger
        if global_object or (dead_name is not None and dead_name != logger.name):
            _LOGGER_OWNERS.pop(logger_id, None)
            _DEAD_LOGGER_NAMES.pop(logger_id, None)
            return None
        raise RuntimeError(
            f"logger {logger.name!r} belongs to a Runtime that has been "
            "shut down or destroyed; create the child logger in a new Runtime instead"
        )
    owner = owner_ref()
    if owner is None:
        raise RuntimeError(
            f"logger {logger.name!r} belongs to a Runtime that has been "
            "shut down or destroyed; create the child logger in a new Runtime instead"
        )
    return owner._child_logger(logger, suffix)


__all__ = ("Runtime",)
