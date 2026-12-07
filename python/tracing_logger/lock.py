#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : lock.py
# @Time   : 2026/11/26

"""单实例日志锁.

同一进程内按路径复用一把跨进程锁, 但每次 acquire 返回独立 lease/handle.
fork 子进程只关闭继承的句柄, 不释放父进程的锁.
"""

from __future__ import annotations

import os
import threading
import unicodedata
from pathlib import Path

from tracing_logger._core import InstanceLockedError, RawInstanceLock


class InstanceLock:
    """一个日志文件的单实例锁 lease(持有到 `release()` 或进程退出).

    同一路径的多个 lease 共享同一个 `RawInstanceLock`，但各自记录是否已释放.
    这样 `a.release(); a.release()` 不会提前放掉 `b` 仍持有的锁.
    """

    __slots__ = ("_raw", "_released", "_registry_owned", "path")

    def __init__(self, path: Path) -> None:
        """只记路径, 不开文件(`acquire` 才碰磁盘)."""
        self.path = Path(path)
        self._raw = RawInstanceLock(str(self.path))
        self._released = False
        self._registry_owned = False

    @classmethod
    def _shared(
        cls, path: Path, raw: RawInstanceLock, *, registry_owned: bool = False
    ) -> InstanceLock:
        """为已有 raw lock 创建独立 lease，不重复打开文件."""
        lease = cls.__new__(cls)
        lease.path = Path(path)
        lease._raw = raw
        lease._released = False
        lease._registry_owned = registry_owned
        return lease

    @property
    def held(self) -> bool:
        """是否还持有.

        Returns:
            bool: 持有为 True.
        """
        return not self._released and self._raw.held

    def acquire(self) -> None:
        """拿锁; 已被别的进程占着就抛 `InstanceLockedError`.

        Returns:
            None: 无返回值.

        Raises:
            RuntimeError: 该 lease 已释放，不能复用旧句柄.
            InstanceLockedError: 别的进程占着(消息里带它的 pid).
            OSError: 建不出/开不了锁文件(目录不可写、盘不可达) —— 原样抛.
        """
        if self._released:
            raise RuntimeError("a released InstanceLock cannot be acquired again")
        self._raw.acquire()

    def release(self) -> None:
        """放锁(幂等).

        Returns:
            None: 无返回值.

        Note:
            只由持有它的那个进程调用. fork 出来的子进程要走 `close_after_fork`.
            每个 handle 只允许释放一次；最后一个 lease 才真正解锁 raw lock.
        """
        if self._released:
            return
        key = _key(self.path)
        key_lock = _key_lock(key)
        try:
            with key_lock:
                raw_to_release: RawInstanceLock | None = None
                with _HELD_GUARD:
                    if self._released:
                        return
                    self._released = True
                    leases = _HELD_LEASES.get(key)
                    if leases is not None and self in leases:
                        leases.remove(self)
                        count = max(_HELD_COUNTS.get(key, 1) - 1, 0)
                        if count > 0:
                            _HELD_COUNTS[key] = count
                            return
                        _HELD_COUNTS.pop(key, None)
                        _HELD.pop(key, None)
                        _HELD_LEASES.pop(key, None)
                        raw_to_release = self._raw
                    else:
                        # 非注册 lease（直接构造）或已被批量释放摘账的陈旧 handle.
                        # 若注册表仍共享同一个 raw lock，不能在这里单独解锁.
                        current = _HELD.get(key)
                        if current is not None and current._raw is self._raw:
                            return
                        raw_to_release = self._raw
                if raw_to_release is not None:
                    raw_to_release.release()
        finally:
            _release_key_lock(key, key_lock)

    def close_after_fork(self) -> None:
        """Fork 之后在子进程里只 close, 不 unlock.

        Returns:
            None: 无返回值.
        """
        self._released = True
        self._raw.close_after_fork()

    def __repr__(self) -> str:
        """调试表示：路径与当前持有状态.

        Returns:
            str: 可阅读的表示.
        """
        return f"InstanceLock(path={str(self.path)!r}, held={self.held})"


# 本进程已持有的锁: 锁文件路径 -> 首个 lease.用于"同进程可重入".
_HELD: dict[str, InstanceLock] = {}
# 每个锁的引用计数：多个 logger 可能解析到同一锁路径.
_HELD_COUNTS: dict[str, int] = {}
# 每个 raw lock 的全部独立 lease；按路径释放时标记其中一个，handle 释放时精确移除.
_HELD_LEASES: dict[str, list[InstanceLock]] = {}
_HELD_GUARD = threading.RLock()
# release_all 先清账再在锁外释放 raw lock；墓碑让并发 acquire 等真正释放完成，
# 而不是在旧 raw lock 仍占着内核锁时新建句柄并收到虚假 Busy.
_RELEASING: dict[str, RawInstanceLock] = {}
_HELD_COND = threading.Condition(_HELD_GUARD)
# 每个 key 一把 RLock，只串行化同一路径的打开/flock，不阻塞其他路径的慢盘 I/O.
# 条目同时保存引用计数（`[lock, users]`）：最后一个使用者归还时删除，
# 避免按租户/请求动态命名 logger 时这张表无界增长.
_KEY_LOCKS: dict[str, list] = {}
_KEY_LOCKS_GUARD = threading.Lock()


def _key_lock(key: str) -> threading.RLock:
    """登记一次 key 锁使用，调用方必须用 `_release_key_lock` 归还.

    返回的锁在归还前不会从表里删除：引用计数保证并发 acquire/release 不会
    为同一路径拿到两个不同的锁对象，否则同进程可重入语义会被破坏.
    """
    with _KEY_LOCKS_GUARD:
        entry = _KEY_LOCKS.get(key)
        if entry is None:
            entry = [threading.RLock(), 0]
            _KEY_LOCKS[key] = entry
        entry[1] += 1
        return entry[0]


def _release_key_lock(key: str, lock: threading.RLock) -> None:
    """归还一次 key 锁使用登记；计数归零时删除条目.

    锁本身由调用方的 `with key_lock` 释放；这里只维护引用计数，
    保证条目删除时没有线程仍持有或等待这把锁.
    """
    with _KEY_LOCKS_GUARD:
        entry = _KEY_LOCKS.get(key)
        if entry is not None and entry[0] is lock:
            entry[1] -= 1
            if entry[1] == 0:
                del _KEY_LOCKS[key]


def acquire_instance_lock(
    path: Path, *, _registry: bool = False
) -> InstanceLock:
    """拿一把某个路径的单实例锁(同一进程内可重入).

    Args:
        path (Path): 锁文件路径.
        _registry (bool): 内部标记；注册表持有的 lease 可被按路径释放优先选中.

    Returns:
        InstanceLock: 独立 lease；同一路径的多次调用共享 raw lock，但可分别释放.

    Raises:
        InstanceLockedError: 别的进程占着.
        OSError: 建不出锁文件.
    """
    key = _key(path)
    while True:
        key_lock = _key_lock(key)
        try:
            with key_lock:
                with _HELD_GUARD:
                    releasing = key in _RELEASING
                    if not releasing:
                        existing = _HELD.get(key)
                        if existing is not None and existing._raw.held:
                            # 复查、lease 创建与发布必须同处一个守卫临界区。
                            # release_all 也持该守卫清账；分开操作会让它在这之间
                            # 摘掉 _HELD_LEASES，导致 append KeyError 或返回陈旧 raw.
                            lease = InstanceLock._shared(
                                Path(path), existing._raw, registry_owned=_registry
                            )
                            _HELD_LEASES[key].append(lease)
                            _HELD_COUNTS[key] = _HELD_COUNTS.get(key, 1) + 1
                            return lease
                if not releasing:
                    lock = InstanceLock(Path(path))
                    lock._registry_owned = _registry
                    # 建目录/开文件/flock 只阻塞同一路径的其他调用者，不阻塞其他 logger 的锁.
                    lock.acquire()
                    with _HELD_GUARD:
                        _HELD[key] = lock
                        _HELD_COUNTS[key] = 1
                        _HELD_LEASES[key] = [lock]
                    return lock
        finally:
            _release_key_lock(key, key_lock)
        # 不能持 key_lock 等墓碑：release_all 需要同一把 key_lock 完成 raw.release.
        with _HELD_GUARD:
            while key in _RELEASING:
                _HELD_COND.wait()


def release_instance_lock(path: Path | InstanceLock) -> None:
    """放掉某个路径的一个锁引用(幂等；最后一个引用释放时才真正解锁).

    Args:
        path (Path | InstanceLock): 锁文件路径，或注册表持有的精确 lease.
            传路径时优先释放注册表 lease，避免误放调用方直接持有的 lease.

    Returns:
        None: 无返回值.
    """
    lease = path if isinstance(path, InstanceLock) else None
    key = _key(path.path if lease is not None else path)
    key_lock = _key_lock(key)
    try:
        with key_lock:
            with _HELD_GUARD:
                leases = _HELD_LEASES.get(key)
                if not leases:
                    return
                if lease is not None:
                    if lease._released or lease not in leases:
                        return
                    selected = lease
                else:
                    selected = next(
                        (item for item in leases if item._registry_owned), leases[0]
                    )
            # InstanceLock.release 使用同一把 RLock，可重入；精确选中后再释放，
            # 不能直接 pop 首个 lease，否则混合直接/注册表持有者时会还错对象.
            selected.release()
    finally:
        _release_key_lock(key, key_lock)


def release_all_instance_locks() -> None:
    """放掉本进程持有的全部锁(关停时调用).

    Returns:
        None: 无返回值.

    Note:
        先在全局守卫内快照并清账，再在锁外释放 raw lock.
         acquire/release 的锁顺序是 key_lock -> _HELD_GUARD；这里若持
         _HELD_GUARD 调用 `release()` 会反向等待 key_lock，形成死锁.
    """
    with _HELD_GUARD:
        raw_locks: list[tuple[str, RawInstanceLock]] = []
        seen: set[int] = set()
        for key, lock in _HELD.items():
            identity = id(lock._raw)
            if identity not in seen:
                seen.add(identity)
                raw_locks.append((key, lock._raw))
                _RELEASING[key] = lock._raw
        for leases in _HELD_LEASES.values():
            for lease in leases:
                lease._released = True
        _HELD.clear()
        _HELD_COUNTS.clear()
        _HELD_LEASES.clear()
    for key, raw in raw_locks:
        key_lock = _key_lock(key)
        try:
            # 与 acquire 共用 key_lock：墓碑期间新 acquire 只会等待，不会在旧 raw
            # 仍持锁时新建句柄并收到虚假 Busy.
            with key_lock:
                try:
                    raw.release()
                except Exception:
                    # 一个坏句柄不能阻止其余锁释放；进程退出时内核会兜底.
                    continue
        finally:
            with _HELD_GUARD:
                if _RELEASING.get(key) is raw:
                    _RELEASING.pop(key, None)
                _HELD_COND.notify_all()
            _release_key_lock(key, key_lock)


def close_all_after_fork() -> None:
    """Fork 之后在子进程里丢弃继承来的锁句柄(只 close, 不 unlock).

    Returns:
        None: 无返回值.
    """
    global _HELD_GUARD, _HELD_COND, _KEY_LOCKS_GUARD
    # 父进程 fork 时若别的线程正持有这把守卫, 子进程会永久阻塞;
    # 子进程只有当前线程, 换新锁.
    _HELD_GUARD = threading.RLock()
    _HELD_COND = threading.Condition(_HELD_GUARD)
    _RELEASING.clear()
    _KEY_LOCKS.clear()
    _KEY_LOCKS_GUARD = threading.Lock()
    locks = list(_HELD.values())
    for leases in _HELD_LEASES.values():
        for lease in leases:
            lease._released = True
    _HELD.clear()
    _HELD_COUNTS.clear()
    _HELD_LEASES.clear()
    for lock in locks:
        try:
            lock.close_after_fork()
        except Exception:
            continue


def held_locks() -> tuple[Path, ...]:
    """本进程当前仍持有的锁路径(排查用).

    Returns:
        tuple[Path, ...]: 已持有的锁路径.
    """
    with _HELD_GUARD:
        found: list[Path] = []
        seen: set[int] = set()
        for lock in _HELD.values():
            identity = id(lock._raw)
            if identity in seen or not lock._raw.held:
                continue
            seen.add(identity)
            found.append(lock.path)
        return tuple(found)


def _key(path: Path) -> str:
    r"""把路径归一成字典键.

    先解析符号链接/junction 与 `..`，再统一 Unicode 归一化形式：同一底层文件
    的不同写法必须落到同一把锁上，否则别名路径可以绕过锁再拿第二次.
    解析只在拿锁时发生（每个路径一次），不在写日志热路径上.
    """
    try:
        absolute = os.path.abspath(os.fspath(path))
        try:
            resolved = os.path.realpath(absolute)
        except (OSError, ValueError):  # pragma: no cover - 极端路径
            resolved = absolute
        return os.path.normcase(unicodedata.normalize("NFC", resolved))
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
