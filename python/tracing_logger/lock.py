#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : lock.py
# @Time   : 2026/11/26

"""单实例日志锁.

同一进程内按路径复用一把锁, 跨进程由 `RawInstanceLock` 提供文件锁.
fork 子进程只关闭继承的句柄, 不释放父进程的锁.
"""

from __future__ import annotations

import os
import threading
from pathlib import Path

from tracing_logger._core import InstanceLockedError, RawInstanceLock


class InstanceLock:
    """一个日志文件的单实例锁(持有到 `release()` 或进程退出)."""

    __slots__ = ("_raw", "path")

    def __init__(self, path: Path) -> None:
        """只记路径, 不开文件(`acquire` 才碰磁盘)."""
        self.path = Path(path)
        self._raw = RawInstanceLock(str(self.path))

    @property
    def held(self) -> bool:
        """是否还持有.

        Returns:
            bool: 持有为 True.
        """
        return self._raw.held

    def acquire(self) -> None:
        """拿锁; 已被别的进程占着就抛 `InstanceLockedError`.

        Returns:
            None: 无返回值.

        Raises:
            InstanceLockedError: 别的进程占着(消息里带它的 pid).
            OSError: 建不出/开不了锁文件(目录不可写、盘不可达) —— 原样抛.
        """
        self._raw.acquire()

    def release(self) -> None:
        """放锁(幂等).

        Returns:
            None: 无返回值.

        Note:
            只由持有它的那个进程调用. fork 出来的子进程要走 `close_after_fork`.
        """
        self._raw.release()

    def close_after_fork(self) -> None:
        """Fork 之后在子进程里只 close, 不 unlock.

        Returns:
            None: 无返回值.
        """
        self._raw.close_after_fork()

    def __repr__(self) -> str:
        """调试表示：路径与当前持有状态.

        Returns:
            str: 可阅读的表示.
        """
        return f"InstanceLock(path={str(self.path)!r}, held={self.held})"


# 本进程已持有的锁: 锁文件路径 -> 锁.用于"同进程可重入".
_HELD: dict[str, InstanceLock] = {}
# 每个锁的引用计数：多个 logger 可能解析到同一锁路径.
_HELD_COUNTS: dict[str, int] = {}
_HELD_GUARD = threading.RLock()
# 每个 key 一把 RLock，只串行化同一路径的打开/flock，不阻塞其他路径的慢盘 I/O.
_KEY_LOCKS: dict[str, threading.RLock] = {}
_KEY_LOCKS_GUARD = threading.Lock()


def _key_lock(key: str) -> threading.RLock:
    """取某个路径的打开锁；调用方随后才去做磁盘 I/O."""
    with _KEY_LOCKS_GUARD:
        lock = _KEY_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _KEY_LOCKS[key] = lock
        return lock


def acquire_instance_lock(path: Path) -> InstanceLock:
    """拿一把某个路径的单实例锁(同一进程内可重入, 重复调用返回同一把).

    Args:
        path (Path): 锁文件路径.

    Returns:
        InstanceLock: 进程内共享的锁对象.

    Raises:
        InstanceLockedError: 别的进程占着.
        OSError: 建不出锁文件.
    """
    key = _key(path)
    key_lock = _key_lock(key)
    with key_lock:
        with _HELD_GUARD:
            existing = _HELD.get(key)
            if existing is not None and existing.held:
                _HELD_COUNTS[key] = _HELD_COUNTS.get(key, 1) + 1
                return existing
        lock = InstanceLock(Path(path))
        # 建目录/开文件/flock 只阻塞同一路径的其他调用者，不阻塞其他 logger 的锁.
        lock.acquire()
        with _HELD_GUARD:
            _HELD[key] = lock
            _HELD_COUNTS[key] = 1
        return lock


def release_instance_lock(path: Path) -> None:
    """放掉某个路径的锁(幂等；最后一个引用释放时才真正解锁).

    Args:
        path (Path): 锁文件路径.

    Returns:
        None: 无返回值.
    """
    key = _key(path)
    with _key_lock(key):
        with _HELD_GUARD:
            count = _HELD_COUNTS.get(key, 0)
            if count > 1:
                _HELD_COUNTS[key] = count - 1
                return
            _HELD_COUNTS.pop(key, None)
            lock = _HELD.pop(key, None)
            if lock is not None:
                lock.release()


def release_all_instance_locks() -> None:
    """放掉本进程持有的全部锁(关停时调用).

    Returns:
        None: 无返回值.
    """
    with _HELD_GUARD:
        locks = list(_HELD.values())
        _HELD.clear()
        _HELD_COUNTS.clear()
        for lock in locks:
            try:
                lock.release()
            except Exception:
                # 一个坏句柄不能阻止其余锁释放；进程退出时内核会兜底.
                continue


def close_all_after_fork() -> None:
    """Fork 之后在子进程里丢弃继承来的锁句柄(只 close, 不 unlock).

    Returns:
        None: 无返回值.
    """
    global _HELD_GUARD, _KEY_LOCKS_GUARD
    # 父进程 fork 时若别的线程正持有这把守卫, 子进程会永久阻塞;
    # 子进程只有当前线程, 换新锁.
    _HELD_GUARD = threading.RLock()
    _KEY_LOCKS.clear()
    _KEY_LOCKS_GUARD = threading.Lock()
    locks = list(_HELD.values())
    _HELD.clear()
    _HELD_COUNTS.clear()
    for lock in locks:
        try:
            lock.close_after_fork()
        except Exception:
            continue


def held_locks() -> tuple[Path, ...]:
    """本进程当前持有的锁路径(排查用).

    Returns:
        tuple[Path, ...]: 已持有的锁路径.
    """
    with _HELD_GUARD:
        return tuple(lock.path for lock in _HELD.values())


def _key(path: Path) -> str:
    r"""把路径归一成字典键(相对路径与绝对路径要落到同一把锁上).

    Note:
        刻意用 `os.path.abspath` 而不是 `Path.resolve()`: 后者会去碰文件系统, 而日志目录
        完全可能在网络盘上. 再套一层 `normcase`: Windows 路径大小写不敏感.
    """
    try:
        return os.path.normcase(os.path.abspath(os.fspath(path)))
    except (OSError, ValueError):  # pragma: no cover - 极端路径
        return str(path)


__all__ = (
    "InstanceLock",
    "InstanceLockedError",
    "acquire_instance_lock",
    "close_all_after_fork",
    "held_locks",
    "release_all_instance_locks",
    "release_instance_lock",
)
