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
    - 同一份日志文件只允许一个 logger 初始化（默认文件与内置 FileSink 路径都检查）.
"""

from __future__ import annotations

import asyncio
import atexit
import functools
import inspect
import itertools
import logging
import math
import os
import sys
import threading
import time
import unicodedata
import weakref
from collections import deque
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Final, NamedTuple

from tracing_logger import _core
from tracing_logger.config import DEFAULT_DATE_FORMAT, DEFAULT_FORMAT, DEFAULT_NAME, LoggerConfig
from tracing_logger.lock import (
    InstanceLock,
    acquire_instance_lock,
    close_all_after_fork,
    release_instance_lock,
)
from tracing_logger import protocol as _protocol
from tracing_logger import sink as _sink
from tracing_logger.protocol import Handler
from tracing_logger.rotation import build_rotation
from tracing_logger.sink import ConsoleSink, FileSink

logger: Final = logging.getLogger(__name__)

# logger 名 -> (Logger 对象, 运行时, 初始化配置); 写操作持 _LOCK.
_REGISTRY: Final[dict[str, _Entry]] = {}
# 已占用的日志路径 -> 占用者; 防止两个 logger 写同一份文件.
# 显式 Runtime 用 `runtime:` 前缀的 owner，全局 force/shutdown 不能清掉它们.
_PATH_OWNERS: Final[dict[str, str]] = {}
# 按目录分桶的占用索引：dir -> {basename -> owner}. 归档命名空间冲突只可能发生在
# 同一目录内，用它把每次占位的冲突扫描从全表 O(n) 降到同目录条目.
_PATH_OWNERS_BY_DIR: Final[dict[str, dict[str, str]]] = {}
# 已存在文件的身份索引，用于识别指向同一文件的硬链接路径.
# `_PATH_IDENTITIES` 记录占位时每个路径看到的身份，释放时精确回收.
_PATH_IDENTITIES: Final[dict[str, tuple[int, int]]] = {}
_PATH_IDENTITY_OWNERS: Final[dict[tuple[int, int], str]] = {}
# owner -> 实际占用的绝对路径键；释放时不能按可能已变化的 cwd 重新推导.
_RESERVED_PATH_KEYS: Final[dict[str, tuple[str, ...]]] = {}
# 正在复制父过滤器的新 child 名；get_logger 快路径必须等它完整发布后再返回.
_FILTER_PENDING: Final[set[str]] = set()
_RUNTIME_OWNER_PREFIX = "runtime:"
# 全局 logger 的占用者也必须唯一：同名 prune/重建期间，旧 writer 尚未退出时，
# 新条目不能因为 owner 字符串相同而绕过路径冲突检查.
_GLOBAL_OWNER_IDS = itertools.count(1)
# 全局注册表构建持有的单实例锁 lease. 只释放这些精确对象，
# 不能误放显式 Runtime 或调用方直接持有的跨进程锁.
_GLOBAL_LOCK_LEASES: Final[set[InstanceLock]] = set()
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

# fork 子进程继承的按名配置. 子进程不能复用父进程的写线程，但应沿用父进程
# 为每个名字选定的输出目标；否则子进程会悄悄退回默认配置/标准错误.
_FORK_CONFIGS: dict[str, LoggerConfig] = {}
# fork 子进程继承的按名过滤器；过滤器是纯 Python 状态，没有父进程线程依赖.
_FORK_FILTERS: dict[str, tuple[Any, ...]] = {}

# 每个 logger 至少拥有一个 writer 线程和一条有界队列；动态名字（按租户/请求）
# 会让线程/内存随名字数线性增长。超过阈值时告警一次，帮助运维发现拓扑问题.
_MAX_LOGGERS_WARN = 512
_many_loggers_warned = False


def _parse_logger_limit(raw: str | None) -> int:
    """解析 `TRACING_LOGGER_MAX_LOGGERS`；非法值退回默认硬上限.

    参数：`raw` 是环境变量文本.
    返回：正整数的 logger 硬上限.
    原因：拓扑故障（按请求建 logger）不能把进程逼到 OOM/线程耗尽；
    上限属于保护性配置，非法输入按默认值处理并在首次越界时报错，不让进程启动失败.
    """
    if raw is None:
        return _MAX_LOGGERS_HARD_DEFAULT
    try:
        value = int(raw, 10)
    except ValueError:
        return _MAX_LOGGERS_HARD_DEFAULT
    return value if value > 0 else _MAX_LOGGERS_HARD_DEFAULT


# 进程内 logger 硬上限；超过后拒绝创建，而不是继续建写线程/队列.
_MAX_LOGGERS_HARD_DEFAULT = 4096
_LOGGER_LIMIT = _parse_logger_limit(os.environ.get("TRACING_LOGGER_MAX_LOGGERS"))


def set_logger_limit(limit: int | None) -> None:
    """设置进程内 logger 硬上限；`None` 恢复环境变量/默认值.

    参数：`limit` 是新的上限（必须 > 0）；`None` 表示重新读取
    `TRACING_LOGGER_MAX_LOGGERS`，未设置时使用 4096.
    错误：`ValueError` 表示上限不是正整数.
    原因：硬上限把“动态 logger 名”的资源消耗变成明确失败，而不是线性增长到
    OOM/线程耗尽；软告警（512）仍然保留，给运维更早的信号.
    """
    global _LOGGER_LIMIT
    if limit is None:
        _LOGGER_LIMIT = _parse_logger_limit(os.environ.get("TRACING_LOGGER_MAX_LOGGERS"))
        return
    if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
        raise ValueError(f"logger limit must be a positive int, got {limit!r}")
    _LOGGER_LIMIT = limit


# 因空闲回收而停止的 logger 配置：下一次 get_logger(name) 按原配置重建，
# 而不是悄悄退回默认目录. 容量有界，防止按请求命名让记忆表无限增长.
_PRUNED_CONFIGS: dict[str, LoggerConfig] = {}
_MAX_PRUNED_CONFIGS = 256
# 每个 logger 的空闲统计：name -> (健康快照里的 accepted 总数, 上次变化时刻, 创建时刻).
_IDLE_STATS: dict[str, tuple[int, float, float]] = {}

# 异步日志专用线程池：不能复用 asyncio 默认 executor，否则日志风暴会饿死
# ashutdown/aflush 等同样依赖默认线程池的协程.
_ASYNC_EXECUTOR: _BoundedExecutor | None = None
_ASYNC_EXECUTOR_LOCK = threading.Lock()
_ASYNC_EXECUTOR_WORKERS = max(2, min(8, (os.cpu_count() or 4)))
_ASYNC_EXECUTOR_LIMIT = 4096
# 生命周期控制不能排在异步日志槽位后面，否则慢日志会无限推迟 shutdown 的超时起点.
_ASYNC_CONTROL_EXECUTOR: _BoundedExecutor | None = None
_ASYNC_CONTROL_EXECUTOR_LOCK = threading.Lock()
_ASYNC_CONTROL_EXECUTOR_LIMIT = 64


class _AsyncSlotGate:
    """有界异步槽位门：拿不到槽位时挂起等待，不丢记录、不阻塞事件循环.

    槽位由 executor 里的写任务持有，任务真正完成后释放。等待者分散在多个
    事件循环/线程时，释放方只用 `call_soon_threadsafe` 唤醒，不直接触碰其他
    循环的 Future.

    与线程信号量的区别：等待发生在协程里，事件循环可以继续调度其他任务；
    如果这里改成 `threading.Semaphore.acquire()`，持 GIL 阻塞会把需要 GIL 的
    writer/executor 线程一起饿死.
    """

    __slots__ = ("_limit", "_used", "_waiters", "_lock")

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._used = 0
        self._waiters: deque[tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]] = deque()
        self._lock = threading.Lock()

    async def acquire(self) -> None:
        """等待并占用一个槽位；任务取消时退出，不占用容量."""
        loop = asyncio.get_running_loop()
        while True:
            with self._lock:
                if self._used < self._limit:
                    self._used += 1
                    return
                future = loop.create_future()
                self._waiters.append((loop, future))
            try:
                await future
            except BaseException:
                with self._lock:
                    try:
                        self._waiters.remove((loop, future))
                    except ValueError:
                        # 已被 release 唤醒并弹出；容量没有转交给本协程，
                        # 把这次唤醒继续传给下一个等待者.
                        popped = True
                    else:
                        popped = False
                if popped:
                    self._wake_one()
                raise

    def release(self) -> None:
        """归还槽位并唤醒一个等待者；可从任意线程调用."""
        with self._lock:
            if self._used > 0:
                self._used -= 1
        self._wake_one()

    def _wake_one(self) -> None:
        """唤醒一个仍有效的等待者；等待者醒来后重新竞争槽位."""
        while True:
            with self._lock:
                if not self._waiters:
                    return
                loop, future = self._waiters.popleft()
            if loop.is_closed() or future.done():
                continue
            try:
                loop.call_soon_threadsafe(_resolve_waiter, future)
            except RuntimeError:
                # 循环正在关闭；继续找下一个，容量本身没有变化.
                continue
            return


def _resolve_waiter(future: asyncio.Future[None]) -> None:
    """在目标事件循环里完成等待 Future；重复取消由 done 检查兜底."""
    if not future.done():
        future.set_result(None)


class _BoundedExecutor:
    """带在途上限的日志 executor.

    标准库 ThreadPoolExecutor 的提交队列无界；日志突发时无限排队会把内存和
    延迟一起拖垮。这里用 `_AsyncSlotGate` 在提交前限制在途任务；饱和时调用方
    等待而不是丢弃，与同步队列满时的背压语义一致.
    """

    def __init__(self, workers: int, limit: int) -> None:
        from concurrent.futures import ThreadPoolExecutor

        self._pool = ThreadPoolExecutor(
            max_workers=workers,
            thread_name_prefix="tracing-logger-async",
        )
        # 在途任务上限；等待者挂起在事件循环里，不丢记录.
        self.gate = _AsyncSlotGate(limit)

    def submit(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        """提交任务；调用方必须先通过 `gate.acquire()` 拿到槽位."""
        return self._pool.submit(fn, *args, **kwargs)

    def shutdown(self, wait: bool = True) -> None:
        self._pool.shutdown(wait=wait)


def _async_executor() -> _BoundedExecutor:
    """惰性创建进程级异步日志 executor."""
    global _ASYNC_EXECUTOR
    with _ASYNC_EXECUTOR_LOCK:
        if _ASYNC_EXECUTOR is None:
            _ASYNC_EXECUTOR = _BoundedExecutor(
                _ASYNC_EXECUTOR_WORKERS, _ASYNC_EXECUTOR_LIMIT
            )
        return _ASYNC_EXECUTOR


async def _offload_async_log(pending: Any) -> Any:
    """把一条待写记录延迟提交到专用 executor.

    协程只有在 await 时才提交；未 await 的 ainfo 仍不会产生日志，与原有
    `asyncio.to_thread` 语义一致，同时不占用默认线程池.

    在途任务达到上限时，await 会停在 `gate.acquire()` 等槽位，而不是丢弃记录：
    与同步队列满时的背压一致，事件循环仍可调度其他任务.
    """
    # sink 在 writer 线程里再 await 日志时，等 executor 可能形成环：
    # 写线程被 sink 占着，executor 任务又要等写线程。直接同步写出，
    # route_record 会把重入写兜底到 stderr.
    if _core.is_writer_thread():
        return pending()
    executor = _async_executor()
    await executor.gate.acquire()
    try:
        future = executor.submit(pending)
    except BaseException as error:
        executor.gate.release()
        if not isinstance(error, RuntimeError):
            raise
        # executor 已关闭（解释器收尾）：先交给默认线程池执行，避免把日志队列的
        # 背压直接压到事件循环线程上；默认 executor 也已关闭时再同步写出，
        # 保证记录不丢.
        try:
            return await asyncio.to_thread(pending)
        except RuntimeError:
            return pending()
    future.add_done_callback(lambda _future: executor.gate.release())
    return await asyncio.wrap_future(future)


def _async_control_executor() -> _BoundedExecutor:
    """返回独立的有界控制 executor，避免生命周期调用被日志槽位饥饿."""
    global _ASYNC_CONTROL_EXECUTOR
    with _ASYNC_CONTROL_EXECUTOR_LOCK:
        if _ASYNC_CONTROL_EXECUTOR is None:
            _ASYNC_CONTROL_EXECUTOR = _BoundedExecutor(2, _ASYNC_CONTROL_EXECUTOR_LIMIT)
        return _ASYNC_CONTROL_EXECUTOR


def _partial_timeout_location(
    pending: functools.partial,
) -> tuple[bool, int] | None:
    """定位 partial 已绑定的 timeout 参数.

    参数：`pending` 是待执行的控制调用.
    返回：`(is_keyword, index)`；关键字绑定返回 `(True, -1)`，位置绑定返回
    `(False, 参数在 pending.args 中的下标)`。没有 timeout 参数时返回 `None`.
    原因：控制入口可能用关键字或位置参数传 timeout；普通 PendingRecord/无 timeout
    的 partial 必须原样执行，不能假设 `pending.keywords["timeout"]` 一定存在.
    """
    keywords = pending.keywords or {}
    if "timeout" in keywords:
        return True, -1
    try:
        signature = inspect.signature(pending.func)
    except (TypeError, ValueError):
        return None
    parameter = signature.parameters.get("timeout")
    if parameter is None or parameter.kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        return None
    positional_names = [
        name
        for name, item in signature.parameters.items()
        if item.kind
        in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    index = positional_names.index("timeout")
    if index >= len(pending.args):
        return None
    return False, index


def _control_timeout(pending: Any) -> float | None:
    """从控制调用 partial 中取调用方 timeout，供 executor 门限共享.

    参数：`pending` 是 Logger 异步控制方法生成的 `functools.partial`.
    返回：显式 timeout；日志 `PendingRecord` 或没有该参数时返回 `None`.
    """
    if not isinstance(pending, functools.partial):
        return None
    location = _partial_timeout_location(pending)
    if location is None:
        return None
    is_keyword, index = location
    value = pending.keywords["timeout"] if is_keyword else pending.args[index]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _pending_with_remaining_timeout(pending: Any, deadline: float | None) -> Any:
    """把控制调用的 timeout 替换为槽位等待后的剩余预算.

    参数：`pending` 是待执行调用；`deadline` 是单调时钟总预算终点.
    返回：绑定了剩余 timeout 的新 partial；无法定位 timeout 时原样返回 `pending`.
    原因：剩余预算必须在 worker 真正开始执行前计算，才能把线程调度延迟也计入
    调用方总预算；无 timeout 的调用保持原语义.
    """
    if deadline is None or not isinstance(pending, functools.partial):
        return pending
    location = _partial_timeout_location(pending)
    if location is None:
        return pending
    remaining = max(deadline - time.monotonic(), 0.0)
    is_keyword, index = location
    keywords = dict(pending.keywords or {})
    if is_keyword:
        keywords["timeout"] = remaining
        return functools.partial(pending.func, *pending.args, **keywords)
    args = list(pending.args)
    args[index] = remaining
    return functools.partial(pending.func, *args, **keywords)


def _control_deadline(timeout: float | None) -> float | None:
    """把控制调用 timeout 转成单调 deadline；非法值立即报错.

    参数：`timeout` 是调用方总预算秒数，`None` 表示不额外限制门限等待.
    返回：单调时钟 deadline，或 `None`.
    错误：非有限数或负数以外的非法值返回 `ValueError`.
    """
    if timeout is None:
        return None
    if not math.isfinite(timeout):
        raise ValueError("timeout must be a finite number")
    return time.monotonic() + max(timeout, 0.0)


async def _await_control(awaitable: Any, deadline: float | None) -> Any:
    """在调用方 deadline 内等待控制槽位；超时取消等待而不提交工作."""
    if deadline is None:
        return await awaitable
    remaining = deadline - time.monotonic()
    if remaining > 0:
        return await asyncio.wait_for(awaitable, remaining)
    # timeout=0 仍给立即可用的槽位一次调度机会，避免把无竞争的 ashutdown(0)
    # 误报成超时；真正阻塞的 acquire 会在本次让出后取消.
    task = asyncio.ensure_future(awaitable)
    await asyncio.sleep(0)
    if task.done():
        return task.result()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    raise TimeoutError


async def _offload_async_control(
    pending: Any, *, timeout: float | None = None
) -> Any:
    """在独立控制 executor 中运行生命周期/获取 logger 的异步入口.

    与日志 executor 隔离，保证 `ashutdown(timeout=...)` 的等待预算从自身开始计算，
    而不是先无限等待异步日志槽位. `timeout` 是槽位等待与 pending 执行共用的总预算；
    拿到槽位后把剩余时间传给 pending，避免两段等待各消耗一次完整 timeout.
    """
    if _core.is_writer_thread():
        return pending()
    executor = _async_control_executor()
    deadline = _control_deadline(timeout)
    await _await_control(executor.gate.acquire(), deadline)

    def run_pending() -> Any:
        # 在 worker 内计算剩余预算，把提交后等待线程调度的耗时也计入总预算.
        return _pending_with_remaining_timeout(pending, deadline)()

    try:
        future = executor.submit(run_pending)
    except BaseException as error:
        executor.gate.release()
        if not isinstance(error, RuntimeError):
            raise
        try:
            return await asyncio.to_thread(run_pending)
        except RuntimeError:
            return run_pending()
    future.add_done_callback(lambda _future: executor.gate.release())
    return await asyncio.wrap_future(future)


async def _dispatch_async(pending: Any) -> Any:
    """Runtime 默认异步入口：日志走日志 executor，控制走独立控制 executor."""
    if isinstance(pending, _core.PendingRecord):
        return await _offload_async_log(pending)
    return await _offload_async_control(
        pending, timeout=_control_timeout(pending)
    )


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
    """注册表条目: Logger 对象、运行时、初始化配置与路径占用者."""

    logger: _core.Logger
    runtime: _core.Runtime
    config: LoggerConfig
    owner: str = ""
    lock_paths: tuple[Path, ...] = ()
    lock_leases: tuple[InstanceLock, ...] = ()


# 与 `_STOPPING` 一一对应的全局条目；用于旧 writer 最终退出后精确归还路径.
_STOPPING_ENTRIES: Final[list[_Entry]] = []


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
        stale_entries: list[_Entry] = []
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
                # 显式重新配置后，fork 继承的按名配置不再代表当前意图.
                _FORK_CONFIGS.clear()
                _FORK_FILTERS.clear()
                if force:
                    # 重建期间先"解除启用": 否则并发 get_logger 会在旧写线程还没退出时新建一套.
                    # _REBUILDING 让新调用等待重建完成，而不是拿到只走 stderr 兜底的 facade.
                    _REBUILDING = True
                    _ARMED = False
                    stale_entries = list(_REGISTRY.values())
                    _REGISTRY.clear()
                    # 路径占用保留到旧 writer 确认退出；超时或中断时新 Runtime
                    # 仍会因同路径冲突而拒绝，不会与旧写线程双写.
                    # 旧配置时代留下的空闲回收记忆（重建配置后按名重建应走新默认）.
                    _PRUNED_CONFIGS.clear()
                    _IDLE_STATS.clear()
                else:
                    _ARMED = True
                _register_hooks()
            finally:
                # 条件变量必须在状态改完之后打开: 等在外面的初始化会自动看到新的 _ARMED.
                _end_lifecycle_locked()

        if stale_entries:  # 排空在 _LOCK 外(锁内不做 I/O), 但仍在生命周期锁内
            try:
                failed_entries, _clean = _stop_entries_and_release_paths(
                    stale_entries, None
                )
            except BaseException:
                # 中断时无法确认哪些 writer 已退出：全部留在待重试账本，
                # 路径和锁继续保持，直到后续 setup/shutdown 完整收尾.
                _STOPPING.extend(entry.runtime for entry in stale_entries)
                _STOPPING_ENTRIES.extend(stale_entries)
                with _LOCK:
                    _REBUILDING = False
                    _BUILD_COND.notify_all()
                raise
            if not failed_entries:
                # 先释放旧锁，再重新启用；反过来会让重建期间新建的 logger
                # 被锁清理误释放. 只释放全局注册表持有的锁，显式 Runtime 的锁不动.
                _release_global_instance_locks()
                with _LOCK:
                    _ARMED = True
                    _REBUILDING = False
                    _BUILD_COND.notify_all()
            else:
                _STOPPING.extend(entry.runtime for entry in failed_entries)
                _STOPPING_ENTRIES.extend(failed_entries)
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
    file_name: str | os.PathLike[str] | None = None,
    file_mode: str = "a",
    level: str | int | None = None,
    format: str | None = None,
    date_fmt: str | None = None,
    style: str = "%",
    stream: Any = None,
    handlers: Iterable[Any] | None = None,
    encoding: str | None = None,
    errors: str | None = None,
    force: bool = False,
) -> None:
    """`logging.basicConfig` 风格的命名入口.

    参数名统一使用 snake_case；从标准库迁移时，请把旧关键字改成对应的
    snake_case 形式（如 `file_name`/`file_mode`/`date_fmt`）.
    """
    if style != "%":
        raise ValueError("basicConfig() only supports style='%'")
    if file_mode != "a":
        raise ValueError("basicConfig() only supports file_mode='a'; log files are append-only")
    extras = (file_name, level, format, date_fmt, stream, handlers, encoding, errors)
    if config is not None and any(value is not None for value in extras):
        raise TypeError(
            "basicConfig() cannot combine config with file_name/level/format/date_fmt/"
            "stream/handlers/encoding/errors"
        )
    # 与 setup_logging 共用生命周期锁（RLock）：并发 basicConfig 必须像 stdlib 一样
    # “第一个生效、其余 no-op”；无锁时两个线程会同时看到未配置，
    # 后到的 setup_logging 因配置不相等抛 RuntimeError.
    with _LIFECYCLE_LOCK:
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
            if date_fmt is not None:
                changes["date_fmt"] = date_fmt
            if encoding is not None:
                changes["encoding"] = encoding
            if errors is not None:
                changes["encoding_errors"] = errors
            if file_name is not None and (stream is not None or handlers is not None):
                raise ValueError(
                    "basicConfig() cannot combine file_name with stream/handlers"
                )
            if stream is not None and handlers is not None:
                raise ValueError("basicConfig() cannot combine stream with handlers")
            if file_name is not None:
                path = Path(file_name)
                # 对应 stdlib 的同名入口：只有一条文件流；这里用显式 FileSink，
                # 不创建额外的 _error.log，也不启用轮转.
                changes["files"] = False
                changes["console"] = False
                changes["when"] = None
                changes["sinks"] = (
                    Handler(
                        "file",
                        FileSink(
                            path,
                            rotation=None,
                            encoding=encoding or base.encoding,
                            encoding_errors=errors or base.encoding_errors,
                            flush_each=base.flush_each,
                            buffer_size=base.file_buffer_size,
                            color=False,
                            sync_on_flush=base.sync_on_flush,
                            follow_symlinks=base.follow_symlinks,
                            sync_each_batch=base.sync_each_batch,
                        ),
                    ),
                )
            elif handlers is not None:
                sinks = tuple(handlers)
                if not sinks:
                    raise ValueError("basicConfig() handlers must not be empty")
                changes["files"] = False
                changes["console"] = False
                changes["sinks"] = sinks
            elif stream is not None:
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

        名字是扁平的: 没有 stdlib logging 的 parent/propagate 层级. 多个模块名要汇聚到
        同一份日志时, 为它们配置同一组 sinks, 或使用 `get_service_logger` 共享服务布局.
    """
    if config is not None and overrides:
        raise TypeError("get_logger() cannot take both config and overrides")
    if name is not None and not name:
        raise ValueError("logger name must not be empty")
    resolved = _default_name() if name is None else name
    # 高频路径: 已初始化的名字直接返回. 这里不调用 Rust 的 writer 检查，
    # 避免每次取 logger 都跨一次 FFI；真正需要建房时才检查 writer.
    entry = _REGISTRY.get(resolved)
    if entry is not None and resolved not in _FILTER_PENDING:
        return entry.logger
    _reject_from_writer("get_logger")

    chosen = _resolve_config(resolved, config, overrides)
    retried = False
    while True:
        # 首次初始化/force 竞态: 再次检查缓存, 避免重复构造配置.
        entry = _REGISTRY.get(resolved)
        if entry is not None and resolved not in _FILTER_PENDING:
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
                    return _closed_facade(resolved, chosen or _DEFAULT_CONFIG)
                # 进入 build 临界区后重新取默认配置：force rebuild 可能已经替换了
                # _DEFAULT_CONFIG；继续使用等待前解析的 chosen 会把旧 fmt/路径装进新 logger.
                if config is None:
                    # fork 子进程没有父进程的写线程，但父进程给这个名字选定的
                    # 配置仍然有效；优先复用它，而不是退回默认配置.
                    base = _FORK_CONFIGS.get(resolved)
                    if base is None:
                        # 空闲回收停掉的 logger：按它原来的输出目标重建，
                        # 不能因为一次回收就悄悄换目录/换格式.
                        base = _PRUNED_CONFIGS.get(resolved)
                    if base is None:
                        base = _DEFAULT_CONFIG
                    try:
                        if overrides:
                            merged = {**overrides, "name": resolved}
                            chosen = base.override(**merged) if base is not None else LoggerConfig(**merged)
                        else:
                            chosen = base or LoggerConfig()
                    except BaseException:
                        # 配置校验失败也要注销本次初始化，否则 setup/shutdown 会一直等.
                        _leave_build_locked()
                        raise

            entry, published, existing, locked = _assemble_and_publish(resolved, chosen)
            if published:
                return entry.logger
            # 关停/强制重建抢在前面, 或同名已被另一条路径发布: 这套刚初始化好的运行时
            # 既不能留在注册表外, 也不能和别人的写线程同时写一份日志.
            entry.runtime.stop()
            for lease in locked:
                release_instance_lock(lease)
            if existing is not None:
                return existing.logger
            with _LOCK:
                still_armed = _ARMED
            if not still_armed or retried:
                return _closed_facade(resolved, chosen)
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


def _closed_facade(name: str, config: LoggerConfig | None) -> _core.Logger:
    """关停/重建窗口期使用的对象: 写入走 stderr 兜底, 不入队、不碰磁盘."""
    level = config.resolved_level() if config is not None else logging.INFO
    fmt = config.fmt if config is not None else DEFAULT_FORMAT
    date_fmt = config.date_fmt if config is not None else DEFAULT_DATE_FORMAT
    with_traceback = config.traceback if config is not None else True
    auto_exc_info = config.auto_exc_info if config is not None else True
    runtime = _core.Runtime.closed(fmt, date_fmt)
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
            False 表示当前未启用, 调用方应返回只走 stderr 兜底的 Logger 对象.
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


def _normalized_path(path: Path) -> str:
    """把路径归一成注册表键.

    解析符号链接、junction 与 `..`，并统一 Unicode 归一化形式：同一底层文件用
    不同写法（目录别名、大小写差异、macOS 的 NFC/NFD）必须落到同一个键，
    否则去重与单实例锁都会被绕过，两个写入者会静默互相覆盖.

    解析只在配置/发布阶段发生（每个路径一次），不在写日志热路径上.
    极端路径解析失败时退回 `abspath`，宁可少一次别名合并，也不让配置构造失败.
    """
    absolute = os.path.abspath(os.fspath(path))
    try:
        resolved = os.path.realpath(absolute)
    except (OSError, ValueError):  # pragma: no cover - 极端路径
        resolved = absolute
    return os.path.normcase(unicodedata.normalize("NFC", resolved))


def _file_paths(name: str, config: LoggerConfig) -> tuple[Path, ...]:
    """本配置已知会落盘的全部路径（默认文件 + 内置 FileSink）.

    自定义 sink 可能写文件，但没有可枚举的 `path`；它们不参与冲突检测与
    单实例锁，由调用方自行保证路径唯一.

    参数：`name` 是本次初始化的 logger 名（默认文件路径随名字变化）；
    `config` 是归一后的配置.
    返回：路径元组；顺序为默认文件在前，显式 FileSink 按 `sinks` 顺序.
    """
    paths: list[Path] = []
    if config.files:
        paths.append(Path(config.file_path(name)))
        paths.append(Path(config.error_file_path(name)))
    for item in config.sinks:
        sink = getattr(item, "sink", item)
        if isinstance(sink, (FileSink, _core.FileSinkCore)):
            path = getattr(sink, "path", None)
            if path is not None:
                paths.append(Path(path))
    return tuple(paths)


def _check_unique_file_paths(name: str, config: LoggerConfig) -> None:
    """拒绝同一配置内写入同一文件的多个 sink.

    原生 IOCP/io_uring 后端按打开时缓存的 offset 写入；两个 sink 打开同一
    文件会互相覆盖，而 health 仍显示全部写入成功. 这是配置错误，必须在
    启动时就报出来，不能等日志丢了一半才发现.

    错误：同一路径出现多次时抛 `ValueError`，消息包含冲突路径.
    """
    seen: dict[str, Path] = {}
    for path in _file_paths(name, config):
        key = _normalized_path(path)
        previous = seen.get(key)
        if previous is not None:
            raise ValueError(
                f"logger {name!r} would write {str(path)!r} more than once "
                f"(also {str(previous)!r}); two file sinks on the same path overwrite "
                "each other's lines. Use one sink per file or give each sink a distinct path."
            )
        seen[key] = path


def _path_keys(name: str, config: LoggerConfig) -> list[str]:
    """返回该 logger 会占用的解析后文件路径键（不碰文件系统）."""
    return [_normalized_path(path) for path in _file_paths(name, config)]


def _is_archive_name(candidate: str, base: str) -> bool:
    """`candidate` 是否是 `base` 的轮转归档名（同目录 `<base>.<数字或时间戳>`）."""
    prefix = base + "."
    if not candidate.startswith(prefix):
        return False
    rest = candidate[len(prefix) :]
    # 内置轮转的归档都以数字开头：大小 `.1`、时间 `.2026-12-04...`；
    # 压缩后缀不影响首字符.限制这一点可以避免把 `app.log.json` 这类并列文件误判为归档.
    return bool(rest) and rest[0].isdigit()


def _paths_collide_in_archive_namespace(left: str, right: str) -> bool:
    """两个归一化路径是否互为轮转归档命名空间.

    参数：`left`/`right` 是 `_normalized_path` 的结果.
    返回：同目录且一方名称像另一方的归档名时为 True.
    原因：轮转会把 `app.log` 改名为 `app.log.1` / 带时间戳的名字；
    如果另一个 sink 的活动文件恰好占用了这个命名空间，轮转的 rename/清理会
    移动或删除它，造成静默丢日志.
    """
    left_dir, left_name = os.path.split(left)
    right_dir, right_name = os.path.split(right)
    if left_dir != right_dir:
        return False
    return _is_archive_name(left_name, right_name) or _is_archive_name(
        right_name, left_name
    )


def _file_identity(path: str) -> tuple[int, int] | None:
    """返回文件的 `(st_dev, st_ino)` 身份；文件不存在/不可 stat 时返回 None.

    原因：路径字符串无法识别硬链接；同一文件的另一个硬链接路径会绕过
    “一份日志一个写入者”的检查，两个后端按 offset 写会互相覆盖.
    文件必须已存在才会形成硬链接，因此占位时的身份检查足以覆盖该场景.
    跨进程的硬链接仍不在保证范围内，见文档.
    """
    try:
        stat = os.stat(path)
    except OSError:
        return None
    return (int(stat.st_dev), int(stat.st_ino))


def _path_owner_add_locked(key: str, owner: str) -> None:
    """登记路径占用并维护按目录分桶的索引（调用方持有 `_LOCK`）."""
    directory, base = os.path.split(key)
    _PATH_OWNERS[key] = owner
    _PATH_OWNERS_BY_DIR.setdefault(directory, {})[base] = owner


def _path_owner_remove_locked(key: str, owner: str) -> None:
    """释放一个路径占用；owner 不匹配时保持不动（调用方持有 `_LOCK`）."""
    if _PATH_OWNERS.get(key) != owner:
        return
    del _PATH_OWNERS[key]
    identity = _PATH_IDENTITIES.pop(key, None)
    if identity is not None and _PATH_IDENTITY_OWNERS.get(identity) == owner:
        del _PATH_IDENTITY_OWNERS[identity]
    directory, base = os.path.split(key)
    names = _PATH_OWNERS_BY_DIR.get(directory)
    if names is not None:
        names.pop(base, None)
        if not names:
            _PATH_OWNERS_BY_DIR.pop(directory, None)


def _clear_path_owners_locked() -> None:
    """清空全部路径占用与身份索引（调用方持有 `_LOCK`）."""
    _PATH_OWNERS.clear()
    _PATH_OWNERS_BY_DIR.clear()
    _PATH_IDENTITIES.clear()
    _PATH_IDENTITY_OWNERS.clear()
    _RESERVED_PATH_KEYS.clear()


def _reserve_paths_locked(name: str, config: LoggerConfig, *, owner: str | None = None) -> None:
    """在发布前检查并占用路径（调用方持有 `_LOCK`）.

    参数：`name` 是 logger 名（用于推导文件路径与错误信息）；`config` 是配置；
    `owner` 是 `_PATH_OWNERS` 里记录的占用者标识，默认等于 `name`.
    显式 Runtime 传入带实例前缀的 owner，避免两个实例用同名 logger 时
    把同一路径误判为“自己已占用”.
    """
    owner = owner or name
    keys = _path_keys(name, config)
    seen_identities: dict[tuple[int, int], str] = {}
    for index, key in enumerate(keys):
        existing_owner = _PATH_OWNERS.get(key)
        if existing_owner is not None and existing_owner != owner:
            raise RuntimeError(
                f"logger {name!r} log path conflicts with {existing_owner!r}: {key}; "
                "use name_as_folder=True or a different name/base_path",
            )
        # 活动文件不能落在另一份日志的轮转归档命名空间里：轮转 rename/keep 清理
        # 会把那个文件当归档移走或删除.
        # 只比较同目录条目：归档名不可能跨目录，按目录分桶把构建总成本
        # 从 O(n²) 降到“同目录内线性”.
        directory, base = os.path.split(key)
        for existing_name, occupied_by in _PATH_OWNERS_BY_DIR.get(directory, {}).items():
            if existing_name == base:
                continue
            existing = os.path.join(directory, existing_name)
            if _paths_collide_in_archive_namespace(key, existing):
                raise RuntimeError(
                    f"logger {name!r} log path {key!r} collides with the rotation archive "
                    f"namespace of {occupied_by!r} ({existing!r}); "
                    "use a different file name or base_path",
                )
        for earlier in keys[:index]:
            if _paths_collide_in_archive_namespace(key, earlier):
                raise RuntimeError(
                    f"logger {name!r} has log paths that share a rotation archive "
                    f"namespace: {key!r} and {earlier!r}; use distinct file names",
                )
        identity = _file_identity(key)
        if identity is not None:
            earlier_key = seen_identities.get(identity)
            if earlier_key is not None:
                raise RuntimeError(
                    f"logger {name!r} has log paths that are hard links to the same file: "
                    f"{key!r} and {earlier_key!r}; two sinks on one file overwrite each other",
                )
            held_by = _PATH_IDENTITY_OWNERS.get(identity)
            if held_by is not None and held_by != owner:
                raise RuntimeError(
                    f"logger {name!r} log path {key!r} is a hard link to a file already "
                    f"used by {held_by!r}; use a different file or remove the hard link",
                )
            seen_identities[identity] = key
    for key in keys:
        _path_owner_add_locked(key, owner)
        identity = _file_identity(key)
        if identity is not None:
            _PATH_IDENTITIES[key] = identity
            _PATH_IDENTITY_OWNERS[identity] = owner
    _RESERVED_PATH_KEYS[owner] = tuple(keys)


def _release_paths_locked(name: str, config: LoggerConfig, *, owner: str | None = None) -> None:
    """释放 `_reserve_paths_locked` 占用的路径（调用方持有 `_LOCK`）.

    参数：`name`/`config` 与占用时一致；`owner` 必须与占用时一致.
    说明：空闲回收与显式 Runtime 关停需要精确归还自己占用的键；
    直接清空 `_PATH_OWNERS` 会把其他 logger 的占用一起放掉.
    """
    owner = owner or name
    keys = _RESERVED_PATH_KEYS.pop(owner, None)
    if keys is None:
        keys = tuple(_path_keys(name, config))
    for key in keys:
        _path_owner_remove_locked(key, owner)


def _drop_global_path_owners_locked() -> None:
    """释放全局注册表占用的路径，保留显式 Runtime 的占用（调用方持有 `_LOCK`）."""
    for key, owner in list(_PATH_OWNERS.items()):
        if not owner.startswith(_RUNTIME_OWNER_PREFIX):
            _path_owner_remove_locked(key, owner)
            _RESERVED_PATH_KEYS.pop(owner, None)


def _release_global_instance_locks() -> None:
    """只释放全局注册表构建过的单实例锁；显式 Runtime 的锁保持不变.

    说明：`release_all_instance_locks()` 会连同其他组件持有的锁一起放掉；
    显式 Runtime 仍可能在使用同一批路径，跨进程互斥不能被全局 force/shutdown 破坏.
    """
    with _LOCK:
        leases = list(_GLOBAL_LOCK_LEASES)
        _GLOBAL_LOCK_LEASES.clear()
    for lease in leases:
        release_instance_lock(lease)


def _config_lock_paths(name: str, config: LoggerConfig) -> tuple[Path, ...]:
    """`instance_lock=True` 时需要持有的全部锁路径.

    每个真实文件落点相邻一个 `<file>.lock`；默认文件与显式 FileSink 都覆盖，
    这样两个不同名字的进程也不会绕过单实例保护去写同一份文件.
    按归一化键排序并去重，保证多进程的报错/获取顺序稳定.
    """
    ordered = sorted(_file_paths(name, config), key=lambda path: _normalized_path(path))
    locks: list[Path] = []
    seen: set[str] = set()
    for path in ordered:
        lock = path.parent / (path.name + ".lock")
        key = _normalized_path(lock)
        if key in seen:
            continue
        seen.add(key)
        # 获取与释放都使用绝对路径，避免进程在两者之间 chdir 后释放错误锁文件.
        locks.append(Path(os.path.abspath(lock)))
    return tuple(locks)


def _acquire_config_locks(name: str, config: LoggerConfig) -> tuple[InstanceLock, ...]:
    """获取本配置的全部单实例锁；中途失败回滚已获取的锁.

    返回：本次实际获取的精确 lease；调用方必须逐个按对象释放，
    不能用 `release_all_instance_locks()`，否则会误放其他 logger 的锁.
    """
    acquired: list[InstanceLock] = []
    try:
        for path in _config_lock_paths(name, config):
            acquired.append(acquire_instance_lock(path, _registry=True))
    except BaseException:
        for lease in acquired:
            release_instance_lock(lease)
        raise
    return tuple(acquired)



def _warn_if_many_loggers() -> None:
    """logger 数量超过阈值时告警一次（阈值内不做任何检查开销）."""
    global _many_loggers_warned
    if _many_loggers_warned:
        return
    with _LOCK:
        count = len(_REGISTRY)
        if count < _MAX_LOGGERS_WARN:
            return
        _many_loggers_warned = True
    # 告警放在锁外：stdlib logging 的 handler 可能回调用户代码.
    logger.warning(
        "tracing_logger has %d live loggers; each owns at least one writer thread "
        "and a bounded queue. Prefer a bounded set of service names over "
        "per-request/per-tenant logger names.",
        count,
    )


def _assemble_and_publish(
    name: str, config: LoggerConfig
) -> tuple[_Entry, bool, _Entry | None, tuple[Path, ...]]:
    """初始化运行时并发布到注册表; 不持任何全局锁做 I/O.

    Note:
        整个过程登记在 `_INFLIGHT_BUILDS` 里, 所以 setup/shutdown 会等它给出明确结果:
        要么发布进注册表(随后被一起停掉), 要么调用方自行停掉.

    Returns:
        (刚初始化的条目, 是否已发布, 发布时看到的同名条目, 本次持有的锁路径).
    """
    entry: _Entry | None = None
    locked: tuple[Path, ...] = ()
    lock_leases: tuple[InstanceLock, ...] = ()
    reserved = False
    owner = f"global:{next(_GLOBAL_OWNER_IDS)}"
    try:
        # 同一配置内的重复文件路径必须在启动时拒绝：原生后端按 offset 写入，
        # 两个 sink 打开同一文件会静默互相覆盖.
        _check_unique_file_paths(name, config)
        # 先拿锁再建 runtime：sink 构造（尤其是 Python 回退实现）可能立刻打开
        # 文件，不能在没有单实例保护时先碰磁盘.
        if config.instance_lock:
            lock_leases = _acquire_config_locks(name, config)
            locked = tuple(lease.path for lease in lock_leases)
        # 上限检查与路径占位必须在创建运行时之前完成：被拒绝的调用不应启动
        # 写线程、注册运行时再停掉，也不应留下任何磁盘副作用.
        with _LOCK:
            existing = _REGISTRY.get(name)
            # 硬上限：拒绝创建新 logger，而不是继续线性增长写线程/队列.
            # 已存在的同名 logger 不受影响；重建（force）期间也不受影响.
            if existing is None and _ARMED and len(_REGISTRY) >= _LOGGER_LIMIT:
                raise RuntimeError(
                    f"logger limit reached ({_LOGGER_LIMIT}); refusing to create {name!r}. "
                    "Reuse logger names, call prune_idle_loggers() to reclaim unreferenced "
                    "idle loggers, or raise the limit with set_logger_limit() / "
                    "TRACING_LOGGER_MAX_LOGGERS"
                )
            # _ARMED 在本次初始化期间不会变: setup/shutdown 要等 _INFLIGHT_BUILDS 归零
            # 才会改状态/清表, 所以这里看到 True 就说明发布是安全的.
            published = existing is None and _ARMED
            if published:
                _reserve_paths_locked(name, config, owner=owner)
                reserved = True
        entry = _build_entry(name, config)._replace(
            owner=owner, lock_paths=locked, lock_leases=lock_leases
        )
        # fork 子进程重建同名 logger 时，把父进程注册过的过滤器重新挂上.
        for inherited_filter in _FORK_FILTERS.get(name, ()):
            entry.logger.add_filter(inherited_filter)
        if published:
            with _LOCK:
                _REGISTRY[name] = entry
                _GLOBAL_LOCK_LEASES.update(lock_leases)
                now = time.monotonic()
                _IDLE_STATS[name] = (0, now, now)
                _PRUNED_CONFIGS.pop(name, None)
                _register_hooks()
    except BaseException:
        if entry is not None:
            entry.runtime.stop()
        if reserved:
            with _LOCK:
                _release_paths_locked(name, config, owner=owner)
        for lease in lock_leases:
            release_instance_lock(lease)
        with _LOCK:
            _leave_build_locked()
        raise
    with _LOCK:
        _leave_build_locked()
    assert entry is not None  # 走到这里说明没有异常, 初始化一定成功
    if published:
        _warn_if_many_loggers()
    return entry, published, existing, lock_leases


def _copy_parent_filters(parent: _core.Logger, child: _core.Logger) -> None:
    """按对象身份补齐父过滤器，重复调用不会重复添加.

    参数：`parent` 提供过滤器快照；`child` 是接收过滤器的已有或新建 logger.
    返回：无.
    原因：已存在的子 logger 可能先被独立创建，`getChild` 仍必须兑现继承契约.
    """
    existing = {id(item) for item in child.filters}
    for record_filter in parent.filters:
        if id(record_filter) not in existing:
            child.add_filter(record_filter)
            existing.add(id(record_filter))


def get_child_logger(parent: str, suffix: str) -> _core.Logger:
    """按 `parent.suffix` 派生 logger，并复制父 logger 的配置与过滤器.

    参数：`parent` 是父 logger 名；`suffix` 是子名后缀.
    返回：子 logger；父 logger 尚未初始化时使用默认配置.
    说明：这是扁平模型，不做 parent/propagate；但输出目标、级别和过滤器与父 logger
    保持一致，避免 `getChild` 悄悄退回另一套目录.
    错误：`RuntimeError` 表示子 logger 的落盘路径与父 logger/其他 logger 冲突；
    典型场景是父配置使用固定路径的 FileSink——两个 logger 不能同时写一个文件,
    请改用 `files=True`（子 logger 自动得到自己的文件）或给子 logger 单独的 sink.
    """
    if not suffix:
        raise ValueError("getChild() suffix must not be empty")
    child = f"{parent}.{suffix}"
    with _LOCK:
        entry = _REGISTRY.get(parent)
        existing_child = _REGISTRY.get(child)
    if existing_child is not None:
        if entry is not None:
            # 与首次创建共用 child 锁，避免并发补拷贝时把同一过滤器添加两次.
            with _build_lock(child):
                with _LOCK:
                    current_parent = _REGISTRY.get(parent)
                    current_child = _REGISTRY.get(child)
                    if current_child is not None:
                        _FILTER_PENDING.add(child)
                try:
                    if current_parent is not None and current_child is not None:
                        _copy_parent_filters(current_parent.logger, current_child.logger)
                        return current_child.logger
                    return existing_child.logger
                finally:
                    with _LOCK:
                        _FILTER_PENDING.discard(child)
    if entry is None:
        return get_logger(child)
    config = entry.config.override(name=child)
    # child 必须在父过滤器复制完成后才对其它 get_logger 调用可见.
    with _build_lock(child):
        with _LOCK:
            existing_child = _REGISTRY.get(child)
            _FILTER_PENDING.add(child)
        try:
            if existing_child is not None:
                if entry is not None:
                    _copy_parent_filters(entry.logger, existing_child.logger)
                return existing_child.logger
            logger = get_logger(child, config=config)
            _copy_parent_filters(entry.logger, logger)
            return logger
        finally:
            with _LOCK:
                _FILTER_PENDING.discard(child)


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
    if entry is not None and service not in _FILTER_PENDING:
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
    await _offload_async_control(functools.partial(setup_logging, config, force=force))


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
    return await _offload_async_control(
        functools.partial(get_logger, name, config=config, **overrides)
    )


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
    return await _offload_async_control(
        functools.partial(get_service_logger, service, config=config, **overrides)
    )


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


def _runtime_has_failures(runtime: Any) -> bool:
    """本次运行期是否已有记录未能写入全部目标.

    参数：`runtime` 是 `_core.Runtime`.
    返回：写失败、部分落点失败或只能落到 stderr 时为 True.
    原因：`flush()`/`shutdown()` 的布尔值不能只反映“线程退出/flush 系统调用成功”，
    否则调用方会把已经降级的记录当成全部落盘.
    """
    return bool(
        getattr(runtime, "write_failures", 0)
        or getattr(runtime, "sink_partial_failures", 0)
        or getattr(runtime, "fallback_writes", 0)
    )


def flush(*, timeout: float | None = None) -> bool:
    """把所有 logger 的队列排空并刷新输出目标(不关停).

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部在超时内刷完，且本次运行期没有记录只能写到 stderr 时为 True.
            历史写失败会让结果保持 False；明细见 `logger.health()`.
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
        if _runtime_has_failures(runtime):
            ok = False
    return ok


async def aflush(*, timeout: float | None = None) -> bool:
    """`flush` 的异步版本(等待期间让出事件循环).

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部运行时在预算内刷新成功为 True.
    """
    return await _offload_async_control(
        functools.partial(flush, timeout=timeout), timeout=timeout
    )


def shutdown(*, timeout: float | None = None) -> bool:
    """关停全部 logger: 拒绝新记录 → 排空 → 关输出目标 → 收写线程.

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部在超时内停干净，且本次运行期没有记录只能写到 stderr 时为 True.
            后者可通过 `logger.health()` 的 `write_failures`/`sink_partial_failures`/
            `fallback_writes` 对账.

    Note:
        - 幂等且并发安全;
        - 退出时由 `atexit` 自动调用;
        - 关停之后 `get_logger()` 返回只走 stderr 兜底的对象, 要恢复必须显式 `setup_logging(...)`.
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
                # 不提前摘路径：只有 writer 已停止的条目才在下面归还占用.
                # 超时/中断的旧 writer 继续占路径，阻止新 Runtime 双写.
                _FORK_CONFIGS.clear()
                _FORK_FILTERS.clear()
                _PRUNED_CONFIGS.clear()
                _IDLE_STATS.clear()
                _DEFAULT_CONFIG = None
                _ARMED = False
            finally:
                _end_lifecycle_locked()

        target_entries = entries + list(_STOPPING_ENTRIES)
        targets = [entry.runtime for entry in target_entries]
        with _LOCK:
            _STOPPING.clear()
            _STOPPING_ENTRIES.clear()
        try:
            failed_entries, clean = _stop_entries_and_release_paths(
                target_entries, timeout
            )
        except BaseException:
            # stop 可能已被 KeyboardInterrupt/SystemExit 打断；无法确认哪些线程
            # 已退出，因此保留全部目标及路径/锁，后续 shutdown/setup 可重试.
            _STOPPING.extend(targets)
            _STOPPING_ENTRIES.extend(target_entries)
            raise
        _STOPPING.extend(entry.runtime for entry in failed_entries)
        _STOPPING_ENTRIES.extend(failed_entries)
        if not failed_entries:
            # 显式 Runtime 可能仍持有同一批路径的跨进程锁，不能一起放掉.
            _release_global_instance_locks()
        else:
            logger.warning(
                "some runtimes did not stop within the timeout; paths and instance locks "
                "are kept until a later shutdown or process exit"
            )
        # clean=False 表示线程已停但最终 flush/close 失败；关停必须如实报告，不能只
        # 看“线程有没有退出”.
        return not failed_entries and clean


async def ashutdown(*, timeout: float | None = None) -> bool:
    """`shutdown` 的异步版本(等待期间让出事件循环).

    Args:
        timeout (float | None, optional): 所有运行时共用的总预算秒数.

    Returns:
        bool: 全部运行时干净关停为 True.
    """
    return await _offload_async_control(
        functools.partial(shutdown, timeout=timeout), timeout=timeout
    )


def loggers(*, include_runtimes: bool = False) -> tuple[_core.Logger, ...]:
    """返回当前已注册 Logger 对象的快照（不会创建新 logger）.

    参数：`include_runtimes=True` 时把仍存活的显式 `Runtime` 的 logger 也聚合进来
    （只读，不改变它们的生命周期；默认 False 保持原有隔离语义）.
    返回：已注册 Logger 对象；全局注册表在前，Runtime 按实例顺序在后.
    原因：进程级健康/排障视图需要看到全部写者，但 `shutdown()` 仍不得误停 Runtime.
    """
    with _LOCK:
        found = [entry.logger for entry in _REGISTRY.values()]
    if include_runtimes:
        from tracing_logger import runtime as _runtime

        found.extend(_runtime._all_loggers())
    return tuple(found)


def prune_idle_loggers(
    *,
    idle_seconds: float = 600.0,
    min_age_seconds: float = 60.0,
    limit: int | None = None,
    timeout: float | None = None,
) -> tuple[str, ...]:
    """回收“长时间无写入且已无调用方引用”的 logger.

    每个 logger 至少占一个写线程和一条有界队列；按租户/请求动态命名会让资源
    线性增长。本函数把这些长时间空闲、且调用方已不再持有 Logger 引用的条目
    停掉并从注册表移除；活动文件保留，名字的配置会记住，下一次 `get_logger`
    按原配置重建.

    Args:
        idle_seconds: 连续多久没有新记录才算空闲（默认 600 秒）.
        min_age_seconds: logger 至少存活多久才允许回收（默认 60 秒）.
        limit: 本次最多回收多少个；`None` 表示不限制.
        timeout: 本次回收共用的关停预算秒数；`None` 取候选运行时
            `shutdown_timeout` 的最大值（与 `flush`/`shutdown` 一致）.
            预算耗尽后立即停止处理剩余候选，不会让生命周期锁被 N 个卡住的
            运行时累计冻结 N × timeout 秒.

    Returns:
        本次被回收的 logger 名（按回收顺序）.

    Raises:
        ValueError: `idle_seconds`/`min_age_seconds` 为负，或 `limit` 为负.
        RuntimeError: 在 writer 线程内调用.

    Note:
        安全前提：判定使用“从注册表摘除 → 检查 Python 引用计数”的顺序.
        摘除之后新的 `get_logger` 只会重建新运行时；已经拿到 Logger 的线程
        在检查时必然持有一个强引用，因而会被跳过. 只有 `accepted` 计数
        停滞、队列排空且没有任何外部引用的 logger 才会被停止.
        第一次观察到的 logger 只记录基线，当次不回收.
    """
    if idle_seconds < 0 or min_age_seconds < 0:
        raise ValueError("idle_seconds/min_age_seconds must be >= 0")
    if limit is not None and limit < 0:
        raise ValueError("limit must be >= 0")
    if timeout is not None and timeout < 0:
        raise ValueError("timeout must be >= 0")
    _reject_from_writer("prune_idle_loggers")
    # 回收会停运行时并释放单实例锁；与 setup/shutdown 串行，避免同一个运行时
    # 被两条关停路径同时处理.
    with _LIFECYCLE_LOCK:
        now = time.monotonic()
        with _LOCK:
            snapshot = list(_REGISTRY.items())
        candidates: list[tuple[str, _Entry]] = []
        for name, entry in snapshot:
            health = entry.logger.health()
            accepted = int(health.get("accepted", 0))
            with _LOCK:
                stat = _IDLE_STATS.get(name)
                if stat is None:
                    _IDLE_STATS[name] = (accepted, now, now)
                    continue
                total, changed, born = stat
                if accepted != total:
                    # 上次采样后有新记录：刷新变化时刻.
                    _IDLE_STATS[name] = (accepted, now, born)
                    continue
                if now - changed < idle_seconds or now - born < min_age_seconds:
                    continue
            if entry.runtime.pending:
                continue
            candidates.append((name, entry))

        # 所有候选共用一份关停预算：某个 sink 卡住时不能让生命周期锁被
        # N 个候选累计阻塞 N × shutdown_timeout.
        budget = (
            max(
                (entry.runtime.shutdown_timeout for _name, entry in candidates),
                default=0.0,
            )
            if timeout is None
            else max(timeout, 0.0)
        )
        deadline = time.monotonic() + budget
        removed: list[str] = []
        for name, entry in candidates:
            if limit is not None and len(removed) >= limit:
                break
            remaining = max(deadline - time.monotonic(), 0.0)
            if remaining <= 0.0:
                break
            # 先摘除再检查引用：摘除后新的 get_logger 不会再拿到这个运行时；
            # 已经持有的调用方会让引用计数高于基线（条目 + getrefcount 参数）.
            with _LOCK:
                if _REGISTRY.get(name) is not entry:
                    continue
                del _REGISTRY[name]
                if sys.getrefcount(entry.logger) > 2:
                    _REGISTRY[name] = entry
                    continue
            try:
                failed, _clean = _stop_runtimes([entry.runtime], remaining)
                if failed:
                    # 没停干净：放回注册表，避免留下无人管理却仍占路径的运行时.
                    with _LOCK:
                        _REGISTRY[name] = entry
                    continue
                config = entry.config
                if config.instance_lock:
                    lock_leases = entry.lock_leases
                    with _LOCK:
                        _GLOBAL_LOCK_LEASES.difference_update(lock_leases)
                    for lease in lock_leases:
                        release_instance_lock(lease)
                with _LOCK:
                    _release_paths_locked(name, config, owner=entry.owner or name)
                    _IDLE_STATS.pop(name, None)
                    _PRUNED_CONFIGS[name] = config
                    while len(_PRUNED_CONFIGS) > _MAX_PRUNED_CONFIGS:
                        _PRUNED_CONFIGS.pop(next(iter(_PRUNED_CONFIGS)))
            except BaseException:
                # stop 或 stop 后的锁/路径清理被中断时，条目必须回到注册表；
                # 后续 prune/shutdown 才能重试并归还资源.
                with _LOCK:
                    _REGISTRY[name] = entry
                raise
            removed.append(name)
        return tuple(removed)


def _default_name() -> str:
    """当前默认 logger 名(未配置时用 `DEFAULT_NAME`)."""
    config = _DEFAULT_CONFIG
    return config.name if config is not None else DEFAULT_NAME


def _snapshot() -> list[_core.Runtime]:
    """取当前所有运行时的快照(锁内只做取值)."""
    with _LOCK:
        return [entry.runtime for entry in _REGISTRY.values()]


def _refresh_handler_filters(handler: Any) -> None:
    """把 handler 最新过滤器同步给所有已挂载它的运行时.

    Args:
        handler (Any): 刚修改过 `filters` 元组的 `Handler`.

    原因：原生写线程缓存过滤器快照；`addFilter`/`removeFilter` 后必须刷新，
    否则新过滤器只影响重新挂载过的 handler. 未挂载该 handler 的运行时返回
    `False`，属正常情况.
    """
    # 快照在 protocol 锁内复制：新 logger 构建会向弱集合注册运行时，
    # 这里并发遍历会抛 "Set changed size during iteration".
    runtimes = _protocol._runtimes_snapshot()
    with _LOCK:
        runtimes.update(entry.runtime for entry in _REGISTRY.values())
    for runtime in runtimes:
        refresh = getattr(runtime, "refresh_handler_filters", None)
        if refresh is None:
            continue
        try:
            refresh(handler)
        except Exception:
            # 运行时正在关停/已 fork 时刷新可能失败；handler 自身元组已经更新，
            # 不应让一次配置变更向调用方抛异常.
            continue


def _build_entry(
    name: str,
    config: LoggerConfig,
    *,
    async_runner: Any = None,
) -> _Entry:
    """初始化一个 logger: handler、队列、写线程和 Logger 对象(不碰磁盘).

    级别分流在这里落地: 常规 handler 收 `< ERROR`, 错误 handler 收 `>= ERROR` —— 于是
    `error.log` 只装错误, 而两者共用同一条队列、同一个写线程.

    参数：`async_runner` 是可选的异步执行器入口；显式 `Runtime` 用它注入实例私有
    executor，`None` 时使用进程级默认实现.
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
        config.shutdown_timeout,
        config.worker_restarts,
        producer_batching=config.producer_batching,
        batch_size=config.producer_batch_size,
        batch_interval_ms=config.producer_flush_interval_ms,
        isolate_python_sinks=config.isolate_python_sinks,
        max_queued_bytes=config.max_queued_bytes,
        rate_limit=config.rate_limit,
        async_runner=async_runner or _dispatch_async,
    )
    # 也登记到协议层的弱集合：runtime 在发布进注册表之前，或 force 重建清空注册表
    # 之后仍可能被在途配置线程持有；handler.addFilter 必须能刷新到它们.
    _protocol._register_runtime(runtime)
    facade = _core.Logger(
        name,
        runtime,
        level=config.resolved_level(),
        with_traceback=config.traceback,
        auto_exc_info=config.auto_exc_info,
        json=config.json,
    )
    return _Entry(facade, runtime, config)


def _stop_entries_and_release_paths(
    entries: list[_Entry], timeout: float | None
) -> tuple[list[_Entry], bool]:
    """停止一批全局条目，并只归还已确认停止的路径占用.

    参数：`entries` 是本次关停的全局条目；`timeout` 是共用总预算.
    返回：仍存活的条目与是否全部干净关停.
    原因：路径必须在 writer 退出后才能复用；批量关停中某个条目失败时，
    不能把其他失败条目的占用也提前摘掉.
    """
    failed_runtimes, clean = _stop_runtimes(
        [entry.runtime for entry in entries], timeout
    )
    failed_ids = {id(runtime) for runtime in failed_runtimes}
    with _LOCK:
        for entry in entries:
            if id(entry.runtime) in failed_ids:
                continue
            _release_paths_locked(
                entry.logger.name,
                entry.config,
                owner=entry.owner or entry.logger.name,
            )
    failed_entries = [
        entry for entry in entries if id(entry.runtime) in failed_ids
    ]
    return failed_entries, clean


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
        if _runtime_has_failures(runtime):
            clean = False
    return failed, clean


def _retry_stopping_locked() -> None:
    """再尝试停掉上次超时的运行时; 还有活着的就拒绝重新启用.

    调用方必须持有 `_LIFECYCLE_LOCK`.

    Raises:
        RuntimeError: 仍有旧运行时未退出.
    """
    if not _STOPPING:
        _STOPPING_ENTRIES.clear()
        return
    entries = list(_STOPPING_ENTRIES)
    if entries:
        failed_entries, _clean = _stop_entries_and_release_paths(entries, None)
        _STOPPING[:] = [entry.runtime for entry in failed_entries]
        _STOPPING_ENTRIES[:] = failed_entries
    else:
        # 兼容内部状态只有 runtime 的旧调用；没有条目元数据时无法精确归还路径，
        # 但跨进程锁仍可在所有 writer 退出后统一释放.
        failed, _clean = _stop_runtimes(list(_STOPPING), None)
        _STOPPING[:] = failed
    if _STOPPING:
        raise RuntimeError(
            f"the previous shutdown left {len(_STOPPING)} runtime(s) running past the timeout; "
            "continuing would let two writer threads write the same log; "
            "unblock the output target first",
        )
    _release_global_instance_locks()


def _register_hooks() -> None:
    """注册 atexit 与 atfork 钩子(只注册一次)."""
    global _HOOKS_REGISTERED
    if _HOOKS_REGISTERED:
        return
    _HOOKS_REGISTERED = True
    atexit.register(shutdown)
    if hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=_reset_after_fork)


def _reset_explicit_runtimes_after_fork() -> None:
    """通知显式 Runtime 实例：子进程不能复用父进程的写线程.

    用延迟导入保持 registry 与 runtime 模块解耦（runtime 依赖 registry 的内部
    原语，反向导入会形成环）. 未使用显式 Runtime 时模块可能还没被导入，
    这里静默跳过；已导入的实例会在子进程里收敛为关闭状态.
    """
    try:
        from tracing_logger.runtime import _discard_all_after_fork
    except ImportError:
        return
    try:
        _discard_all_after_fork()
    except Exception:
        # fork 钩子里不能把异常抛回 os.fork 调用方；显式 Runtime 最坏退化为关闭，
        # 后续 get_logger 会重建，不会复用父进程的线程.
        return


def _fork_configs_snapshot() -> dict[str, LoggerConfig]:
    """返回子进程应继承的按名配置快照.

    活跃注册表条目优先于已 prune 的配置记忆；两者都要保留，否则子进程重建
    同名 logger 时会悄悄退回默认输出目标. `instance_lock` 必须原样保留：
    子进程关闭继承 fd 后应重新抢锁，不能静默放弃跨进程互斥.
    """
    with _LOCK:
        configs = dict(_PRUNED_CONFIGS)
        configs.update(
            (name, entry.config) for name, entry in _REGISTRY.items()
        )
        return configs


def _reset_after_fork() -> None:
    """Fork 之后在子进程里丢弃继承来的运行时.

    子进程没有父进程的写线程, 复用那套运行时会让 `flush()` / `shutdown()` 永久阻塞.
    单实例锁只 close 不 unlock: `flock` 的锁挂在 open file description 上, 父子共享同一个.
    """
    global _LIFECYCLE_LOCK, _LOCK, _BUILD_COND, _INFLIGHT_BUILDS, _EXCLUSIVE, _ARMED
    global _REBUILDING, _ASYNC_EXECUTOR, _ASYNC_EXECUTOR_LOCK, _FORK_CONFIGS, _FORK_FILTERS
    global _ASYNC_CONTROL_EXECUTOR, _ASYNC_CONTROL_EXECUTOR_LOCK, _many_loggers_warned
    # 父进程的 executor 线程不会复制到子进程；丢弃引用，子进程按需新建.
    _ASYNC_EXECUTOR = None
    _ASYNC_CONTROL_EXECUTOR = None
    # 父进程 fork 时如果别的线程正持有这些锁/信号量，子进程会继承一个永远解不开的
    # 对象；子进程只有当前线程，全部换成新实例.
    _ASYNC_EXECUTOR_LOCK = threading.Lock()
    _ASYNC_CONTROL_EXECUTOR_LOCK = threading.Lock()
    _FILTER_PENDING.clear()
    _protocol.reset_after_fork()
    _sink.reset_after_fork()
    # gzip 压缩在 fork 子进程里禁用 rayon 并行：父进程的全局线程池不会被复制.
    _core.after_fork()
    # 父进程 fork 时如果别的线程正持有注册表锁, 子进程会继承一个永远解不开的锁.
    _LOCK = threading.RLock()
    _LIFECYCLE_LOCK = threading.RLock()
    # 条件变量绑的是旧 _LOCK, 必须跟着换; 初始化计数与条件变量也回到初始态:
    # 父进程的初始化线程不会在子进程里继续跑, 继承下来的计数只会把子进程永远挡在门外.
    _BUILD_COND = threading.Condition(_LOCK)
    _INFLIGHT_BUILDS = 0
    _EXCLUSIVE = False
    _REBUILDING = False
    _BUILD_LOCKS.clear()
    inherited = list(_REGISTRY.values())
    # 记住父进程为每个名字选定的配置，包括已 prune 的条目. 子进程要重建 runtime，
    # 但不能换成另一套目录/级别；单实例锁句柄会在下面关闭，重建时按原配置重新抢锁.
    _FORK_CONFIGS = _fork_configs_snapshot()
    _ARMED = _DEFAULT_CONFIG is not None or bool(_FORK_CONFIGS)
    _FORK_FILTERS = {}
    for name, entry in _REGISTRY.items():
        inherited_filters = entry.logger.filters_after_fork()
        if inherited_filters:
            _FORK_FILTERS[name] = tuple(inherited_filters)
    _REGISTRY.clear()
    _clear_path_owners_locked()
    _GLOBAL_LOCK_LEASES.clear()
    _PRUNED_CONFIGS.clear()
    _IDLE_STATS.clear()
    _many_loggers_warned = False
    _reset_explicit_runtimes_after_fork()
    stopping = list(_STOPPING)
    _STOPPING.clear()
    _STOPPING_ENTRIES.clear()
    for entry in inherited:
        entry.runtime.discard_after_fork()
    for runtime in stopping:
        runtime.discard_after_fork()
    # 显式 FileSink 的父进程句柄已被重定向到 /dev/null；子进程沿用同一配置时
    # 必须重新打开自己的文件描述符，否则后续日志会写进空设备.
    reopened: set[int] = set()
    broken: set[int] = set()
    for entry in inherited:
        for item in entry.config.sinks:
            sink = getattr(item, "sink", item)
            reopen = getattr(sink, "reopen_after_fork", None)
            if callable(reopen) and id(sink) not in reopened:
                reopened.add(id(sink))
                try:
                    reopen()
                except Exception:
                    # 子进程里没有可用的父进程日志线程，不能用 logging 报错；
                    # 把这个 sink 从 fork 配置中移除，后续记录至少会走 stderr 兜底.
                    broken.add(id(sink))
    if broken:
        for name, config in list(_FORK_CONFIGS.items()):
            kept = tuple(
                item
                for item in config.sinks
                if id(getattr(item, "sink", item)) not in broken
            )
            if len(kept) != len(config.sinks):
                _FORK_CONFIGS[name] = config.override(sinks=kept)
    close_all_after_fork()


__all__ = (
    "aflush",
    "aget_logger",
    "aget_service_logger",
    "asetup_logging",
    "ashutdown",
    "flush",
    "get_handler",
    "get_handlers",
    "get_logger",
    "get_service_logger",
    "loggers",
    "prune_idle_loggers",
    "set_logger_limit",
    "setup_logging",
    "shutdown",
)
