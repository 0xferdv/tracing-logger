#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : sink.py
# @Time   : 2026/11/26

"""文件与控制台输出目标.

FileSink 支持懒打开、大小/时间轮转、归档清理和压缩. 标准 UTF-8 文件使用原生
实现; 自定义 Rotation 或彩色文件使用纯 Python 实现. ConsoleSink 负责 stderr
输出与颜色控制.
"""

from __future__ import annotations

import codecs
import contextlib
import logging
import os
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any, Final, TextIO

from tracing_logger import _core
from tracing_logger.protocol import Handler, Sink
from tracing_logger.rotation import Rotation, SizeRotation, TimeRotation, _CompositeRotation

logger: Final = logging.getLogger(__name__)

# 行分隔符: 沿用 stdlib 的行为(不强制 LF), 免得同一目录里的新旧日志一个 LF 一个 CRLF.
LINE_TERMINATOR: Final[str] = "\n"


class _PartialWriteError(OSError):
    """批写失败时携带已成功写入的记录前缀长度.

    Rust writer 读取 `successful_writes` 后避免把整个批次重复写到 stderr；
    该属性只表示完整记录前缀，不把当前失败记录算作成功.
    """

    def __init__(self, successful_writes: int, cause: BaseException) -> None:
        super().__init__(f"batch write failed after {successful_writes} record(s)")
        self.successful_writes = successful_writes
        self.__cause__ = cause


# 控制台默认上色; 文件输出目标默认不上色(ANSI 会污染 grep/编辑器), 可用 FileSink(color=True)
# 或 LoggerConfig(file_color=True) 显式开启.

_ANSI_RESET: Final[str] = "\033[0m"

#: 级别名 → 配色(空串表示不上色)
_LEVEL_STYLE: Final[dict[str, str]] = {
    "DEBUG": "\033[36m",  # 青: 细节, 平时不该出现在控制台
    "INFO": "\033[37m",  # 白: 常规输出
    "WARNING": "\033[1;33m",  # 亮黄: 要留意
    "ERROR": "\033[1;31m",  # 亮红: 出错, 整行标红
    "CRITICAL": "\033[1;37;41m",  # 白字红底: 最高优先级
}

#: 数值级别 → 级别名; 批量块已知级别时用于着色，避免依赖格式化文本里的标签.
_LEVEL_NAME_BY_NO: Final[dict[int, str]] = {
    10: "DEBUG",
    20: "INFO",
    30: "WARNING",
    40: "ERROR",
    50: "CRITICAL",
}

#: ERROR 及以上整行标红; 其余只给级别名上色
_WHOLE_LINE_LEVELS: Final[frozenset[str]] = frozenset({"ERROR", "CRITICAL"})

#: 从格式化后的行里认级别名 —— 认的是默认格式里 `[模块::行号::级别]` 那一段.
_LEVEL_IN_LINE: Final[re.Pattern[str]] = re.compile(r"::(?P<level>[A-Z]+)]")

_WINDOWS_VT_ENABLED: bool = False
# Python 回退压缩的进程级并发上限；避免每个 sink 各开 2 个任务后无限叠加.
# fork 子进程里由 `reset_after_fork()` 换成新的信号量.
_COMPRESSION_SEMAPHORE: threading.BoundedSemaphore = threading.BoundedSemaphore(8)


def reset_after_fork() -> None:
    """fork 子进程里重建进程级压缩信号量.

    父进程 fork 瞬间可能已有线程占着信号量；继承下来的计数在子进程里永远不会恢复，
    后续压缩任务会一直等不到槽位.
    """
    global _COMPRESSION_SEMAPHORE
    _COMPRESSION_SEMAPHORE = threading.BoundedSemaphore(8)


def _enable_windows_vt() -> None:
    """Windows 10+ 的 cmd 要显式打开 ANSI 解析, 否则转义序列会原样打出来(一串乱码)."""
    global _WINDOWS_VT_ENABLED
    if _WINDOWS_VT_ENABLED or os.name != "nt":
        return
    _WINDOWS_VT_ENABLED = True
    with contextlib.suppress(Exception):  # 上不了色不影响写日志
        import ctypes

        kernel32 = ctypes.windll.kernel32
        enable_virtual_terminal_processing = 0x0004
        for std_handle in (-11, -12):  # 标准输出/错误句柄
            handle = kernel32.GetStdHandle(std_handle)
            mode = ctypes.c_uint32()
            if kernel32.GetConsoleMode(handle, ctypes.byref(mode)) == 0:
                continue
            kernel32.SetConsoleMode(handle, mode.value | enable_virtual_terminal_processing)


def _color_enabled(stream: TextIO, override: bool | None = None) -> bool:
    """这个流该不该上色.

    优先级: 显式配置 > `NO_COLOR` > `FORCE_COLOR` > 是否终端.
    """
    if override is False:
        return False
    if override is True:
        _enable_windows_vt()
        return True
    if os.environ.get("NO_COLOR") is not None:
        return False
    forced = os.environ.get("FORCE_COLOR", "")
    if forced and forced != "0":
        _enable_windows_vt()
        return True
    if not hasattr(stream, "isatty"):
        return False
    try:
        if not stream.isatty():
            return False
    except Exception:  # noqa: BLE001 —— 流坏了就按不上色处理
        return False
    _enable_windows_vt()
    return True


def _colorize(line: str, level: str) -> str:
    """给一行上色: ERROR 及以上整行, 其余只给级别名."""
    style = _LEVEL_STYLE.get(level, "")
    if not style:
        return line
    if level in _WHOLE_LINE_LEVELS:
        return f"{style}{line}{_ANSI_RESET}"
    return line.replace(f"::{level}]", f"::{style}{level}{_ANSI_RESET}]", 1)


def _colorize_text(text: str) -> str:
    """从格式化后的行里认级别并上色(自定义 fmt 没有 `::LEVEL]` 时原样返回)."""
    found = _LEVEL_IN_LINE.search(text)
    return _colorize(text, found.group("level") if found else "")


def _compressed_archive_exists(target: Path) -> bool:
    """目标归档是否已以 `.gz/.zst/.lz4` 形式存在.

    另一个进程完成时间轮转并压缩后，明文目标会消失；只检查明文存在性
    会把“对方已完成”误判成“可以改名”，生成跨间隔的同名明文副本.
    """
    return any(
        target.with_name(target.name + suffix).is_file()
        for suffix in (".gz", ".zst", ".lz4")
    )


def _strip_bom(payload: bytes) -> bytes:
    """去掉增量编码器在首次编码时生成的 BOM（用于追加到已有文件）."""
    for bom in (
        codecs.BOM_UTF32_LE,
        codecs.BOM_UTF32_BE,
        codecs.BOM_UTF8,
        codecs.BOM_UTF16_LE,
        codecs.BOM_UTF16_BE,
    ):
        if payload.startswith(bom):
            return payload[len(bom) :]
    return payload


def _native_spec(rotation: Rotation | None) -> dict[str, object] | None:
    """把内置轮转策略翻译成 `_core.FileSinkCore` 的参数.

    Returns:
        dict | None: 原生参数; 自定义策略返回 None(调用方退到纯 Python 实现).
    """
    if rotation is None:
        return {"when": None, "interval": 1, "at_time": None, "utc": False, "keep": 3, "max_bytes": None}
    if isinstance(rotation, SizeRotation):
        return {
            "when": None,
            "interval": 1,
            "at_time": None,
            "utc": False,
            "keep": rotation.keep,
            "max_bytes": rotation.max_bytes,
        }
    if isinstance(rotation, TimeRotation):
        if rotation._explicit_start:
            # 原生 sink 从文件 mtime 重新锚定，无法接收调用方固定的起点；
            # 退到 Python 实现才能让 started_at 在任何 encoding/color 下都生效.
            return None
        at_time = rotation.at_time
        return {
            "when": rotation.when,
            "interval": rotation.interval,
            "at_time": (at_time.hour, at_time.minute, at_time.second) if at_time is not None else None,
            "utc": rotation.utc,
            "keep": rotation.keep,
            "max_bytes": None,
        }
    if isinstance(rotation, _CompositeRotation):
        time_rotation = next(
            (item for item in rotation.rotations if isinstance(item, TimeRotation)),
            None,
        )
        size_rotation = next(
            (item for item in rotation.rotations if isinstance(item, SizeRotation)),
            None,
        )
        if len(rotation.rotations) == (time_rotation is not None) + (size_rotation is not None):
            base = _native_spec(time_rotation)
            if base is None:
                return None
            if size_rotation is not None and size_rotation is not time_rotation:
                base["max_bytes"] = size_rotation.max_bytes
                base["keep"] = min(
                    time_rotation.keep if time_rotation is not None else size_rotation.keep,
                    size_rotation.keep,
                )
            return base
    return None


class _PythonFileSink:
    """纯 Python 输出目标: 仅用于自定义 `Rotation` 策略(原生路径覆盖不到时)."""

    def __init__(
        self,
        path: Path,
        *,
        rotation: Rotation | None,
        encoding: str,
        encoding_errors: str = "backslashreplace",
        min_level: int | None,
        max_level: int | None,
        flush_each: bool,
        buffer_size: int,
        compression: str | None,
        sync_on_flush: bool = False,
        follow_symlinks: bool = False,
        sync_each_batch: bool = False,
    ) -> None:
        """创建 Python 回退输出目标；参数见 `FileSink`."""
        # 构造时固定绝对路径：调用方随后 chdir 不能改变活动文件或协调锁的位置.
        self.path = Path(os.path.abspath(os.fspath(path)))
        self.rotation = rotation
        self.encoding = encoding
        self.encoding_errors = encoding_errors
        self.min_level = min_level
        self.max_level = max_level
        self.flush_each = flush_each
        self.buffer_size = buffer_size
        self.sync_on_flush = sync_on_flush
        self.follow_symlinks = bool(follow_symlinks)
        self.sync_each_batch = bool(sync_each_batch)
        compression = compression.strip().lower() if compression is not None else None
        if compression not in (None, "gzip", "zstd", "lz4"):
            raise ValueError(
                "compression must be None / 'gzip' / 'zstd' / 'lz4', "
                f"got {compression!r}"
            )
        self.compression = compression
        self.rollover_count = 0
        self._lock = threading.RLock()
        self._stream: TextIO | None = None
        # 尚未显式 flush 的正文；活动路径被外部删除时先丢弃旧句柄，再重放到新文件.
        # 达到 buffer_size 即 flush 并清空，保证该缓冲有界.
        self._pending_text = ""
        # 外部 unlink 后的重放可能部分写入；失败时保留未写后缀并在下次写入前重试.
        self._replay_pending = False
        self._has_written = False
        # 与 TextIOWrapper 相同的增量编码器，用于精确计算 BOM/状态ful 编码的字节数.
        self._encoder: Any = None
        self._encoder_started = False
        self._encoder_bom = False
        self._size = 0
        # 轮转失败后的退避截止时间（monotonic），避免逐条重试 rename.
        self._rotation_retry_at = 0.0
        self._last_temp_cleanup = 0.0
        # 跨进程协调锁长等待告警的节流时间（monotonic）.
        self._last_slow_lock_warn = 0.0
        # 最近轮转的后台压缩任务；大小轮转、close、flush 前会 join.
        self._compression_jobs: list[threading.Thread] = []
        # 与 jobs 对应的源归档；清理 stale 时不能删除仍在压缩的文件.
        self._compression_sources: list[Path] = []
        # 下一次成功打开是否需要按新文件 mtime 重锚时间表；
        # 外部轮转后的重开失败时保留，避免退化成每秒重试旧目标.
        self._reanchor_pending = False
        # 跨进程协调锁：与原生 sink/其他进程串行化“轮转 + 追加”.
        # 锁文件按真实路径命名，目录别名/junction 会落到同一把锁.
        self._coordination: _core.FileLock | None = None

    def matches(self, level_no: int) -> bool:
        """判断级别是否落在 `[min_level, max_level)` 内.

        Args:
            level_no (int): 标准库级别数值.

        Returns:
            bool: 接收为 True.
        """
        if self.min_level is not None and level_no < self.min_level:
            return False
        return not (self.max_level is not None and level_no >= self.max_level)

    def _remember_pending(self, payload: str) -> None:
        """记录尚未显式 flush 的正文，超过缓冲阈值后提前刷盘.

        参数：`payload` 是刚写入文本流的正文.
        返回：无.
        原因：外部删除活动路径时需要重放；阈值与文件缓冲同量级，避免无界保留字符串.
        """
        self._pending_text += payload
        if len(self._pending_text) < max(self.buffer_size, 1024):
            return
        stream = self._stream
        if stream is not None:
            stream.flush()
        self._pending_text = ""

    def _reopen_missing_locked(self) -> None:
        """活动路径消失时丢弃旧句柄并在新文件中重放未刷盘正文.

        调用方持有 `_lock` 与跨进程协调锁.
        原因：先把旧流 flush 到已 unlink 的 inode 再重开，会让缓冲记录永久丢失.
        """
        pending = self._pending_text
        self._pending_text = ""
        self._close_without_flush()
        self._reanchor_pending = True
        try:
            self._open()
        except BaseException:
            self._pending_text = pending
            self._replay_pending = True
            raise
        self._pending_text = pending
        self._replay_pending = True
        self._replay_pending_locked()

    def _replay_pending_locked(self) -> None:
        """把保留正文写到新句柄；只清除已确认写出的前缀.

        TextIO 的 `write` 返回值可精确表示本次写入的字符数；异常没有该信息时，
        当前块可能已部分落盘，保留未确认后缀可保证重试而非静默丢失.
        """
        pending = self._pending_text
        if not pending:
            self._replay_pending = False
            return
        stream = self._stream
        if stream is None:  # pragma: no cover - _open 成功时必有流
            return
        offset = 0
        try:
            while offset < len(pending):
                written = stream.write(pending[offset:])
                if written is None:
                    offset = len(pending)
                    break
                if written <= 0:
                    raise OSError("log stream write made no progress while replaying pending records")
                offset += written
        except BaseException:
            self._pending_text = pending[offset:]
            self._replay_pending = True
            raise
        self._pending_text = ""
        self._replay_pending = False
        self._has_written = True
        try:
            self._remember_pending(pending)
        except BaseException:
            self._pending_text = pending + self._pending_text
            self._replay_pending = True
            raise

    def _close_without_flush(self) -> None:
        """关闭旧流但禁止把缓冲写回旧 inode.

        用于活动路径已消失的场景；先把 fd 重定向到空设备，再让 TextIOWrapper 关闭.
        """
        stream, self._stream = self._stream, None
        self._encoder = None
        self._has_written = False
        if stream is None:
            return
        with contextlib.suppress(OSError, ValueError):
            fd = stream.fileno()
            null_fd = os.open(os.devnull, os.O_WRONLY)
            try:
                if null_fd != fd:
                    os.dup2(null_fd, fd)
            finally:
                if null_fd != fd:
                    os.close(null_fd)
        stream.close()

    def _payload_size(self, payload: str) -> int:
        """按真实 TextIOWrapper 的换行翻译与增量编码状态计算字节数.

        参数：`payload` 是即将写入的文本（含行分隔符）.
        返回：编码后的字节数；BOM 只在空文件首次写入时计入.
        原因：逐次 `payload.encode()` 会为 UTF-16/UTF-8-SIG 重复添加 BOM，
        也会丢失 ISO-2022 等状态ful 编码的跨写入状态，导致大小轮转提前触发.
        """
        translated = payload.replace(LINE_TERMINATOR, os.linesep)
        encoded = self._encoder.encode(translated)
        if not self._encoder_started:
            if not self._encoder_bom:
                encoded = _strip_bom(encoded)
            self._encoder_started = True
        return len(encoded)

    def _write_one(self, text: str, *, flush: bool, sync: bool = False) -> None:
        """写一行；`flush` 控制文本缓冲，`sync` 表示本条是否立即 fsync.

        批写路径逐条传 `sync=False`，在批末统一 flush/fsync；单条写入口才开启
        逐条持久化，避免 `sync_each_batch=True` 在轮转批次里退化成逐条 fsync.
        """
        self._open()
        payload = text + LINE_TERMINATOR
        size = 0
        if self.rotation is not None:
            size = self._payload_size(payload)
            rollovers = self.rollover_count
            if (
                self._size > 0
                and time.monotonic() >= self._rotation_retry_at
                and self.rotation.should_rollover(size=self._size + size, now=time.time())
            ):
                self.rollover()
            if self.rollover_count != rollovers:
                # 新文件的 BOM/增量编码初态可能不同，必须按重开后的编码器重新计量.
                size = self._payload_size(payload)
        stream = self._stream
        if stream is None:  # pragma: no cover
            return
        stream.write(payload)
        self._has_written = True
        if flush or sync:
            stream.flush()
            self._pending_text = ""
        else:
            self._remember_pending(payload)
        if sync:
            # durable 语义下不能吞 fsync 失败：写线程会把本批计为失败并走兜底，
            # 否则调用方会看到“成功”但数据仍可能只在页缓存里.
            os.fsync(stream.fileno())
        if self.rotation is not None:
            if flush or sync:
                self._size = os.fstat(stream.fileno()).st_size
            else:
                self._size += size

    def write(self, text: str) -> None:
        """写一行最终文本.

        Args:
            text (str): 已格式化文本.

        Returns:
            None: 无返回值.
        """
        with self._lock:
            # 先打开文件再取协调锁：锁对象在 `_open()` 里创建，反过来会让每个
            # 新进程的首条记录在锁外写入，并可能在并发轮转后落进已改名的归档.
            self._open()
            self._coordination_acquire()
            try:
                self._sync_with_disk_locked()
                self._write_one(
                    text,
                    flush=self.flush_each or self.rotation is not None,
                    sync=self.sync_each_batch,
                )
            finally:
                self._coordination_release()

    def write_many(self, texts: list[str]) -> None:
        """批量写多行.

        Args:
            texts (list[str]): 最终文本列表.

        Returns:
            None: 无返回值.
        """
        with self._lock:
            self._open()
            self._coordination_acquire()
            try:
                self._sync_with_disk_locked()
                self._write_many_locked(texts)
            finally:
                self._coordination_release()

    def _coordination_acquire(self) -> None:
        """获取跨进程协调锁（阻塞；其他进程完成本批写入/轮转后返回）."""
        lock = self._coordination
        if lock is not None:
            started = time.monotonic()
            lock.acquire()
            # 锁本身不设超时（丢日志比等待更糟），但持锁方被挂起/文件系统卡住
            # 时这里会静默等待；把长等待暴露出来，至少让运维知道有其他进程卡住了.
            waited = time.monotonic() - started
            now = time.monotonic()
            if waited >= 1.0 and now - self._last_slow_lock_warn >= 60.0:
                self._last_slow_lock_warn = now
                logger.warning(
                    "waited %.1fs for the cross-process log lock (%s); "
                    "another process may be stuck or the filesystem is slow",
                    waited,
                    self.path,
                )

    def _coordination_release(self) -> None:
        """释放跨进程协调锁；未持有时是空操作."""
        lock = self._coordination
        if lock is not None:
            lock.release()

    def _sync_with_disk_locked(self) -> None:
        """协调锁内把本进程句柄与磁盘对齐.

        另一个进程轮转后，当前句柄指向已改名的归档；继续写会把新记录写进归档，
        随后可能被 keep 清理淘汰.这里检测文件身份变化，先把本进程缓冲写到旧文件
        （数据不丢），再重新打开活动路径；身份未变时只更新记账长度.
        """
        stream = self._stream
        if stream is None:
            return
        try:
            path_stat = self.path.stat()
        except FileNotFoundError:
            # 路径已消失：不能先 flush 到旧 inode，否则未刷盘记录会永久丢失.
            self._reopen_missing_locked()
            return
        except (OSError, ValueError):
            self._close()
            self._reanchor_pending = True
            self._open()
            return
        try:
            fd_stat = os.fstat(stream.fileno())
        except (OSError, ValueError):
            # 文件被删除/句柄失效：重新打开路径（目录已在 _open 中创建），
            # 并让时间策略按新文件重锚，避免沿用已过期的轮转边界.
            self._close()
            self._reanchor_pending = True
            self._open()
            return
        if (fd_stat.st_dev, fd_stat.st_ino) != (path_stat.st_dev, path_stat.st_ino):
            self._close()
            self._reanchor_pending = True
            self._open()
            return
        if not self._has_written and self._encoder_bom and path_stat.st_size > 0:
            # 两个 fallback sink 可能都在空文件时打开；首次真正写入前若文件已非空，
            # 必须重开流，让 TextIOWrapper 抑制第二次 BOM.
            self._close()
            self._open()
            return
        if self._replay_pending:
            self._replay_pending_locked()
            return
        self._size = path_stat.st_size

    def _write_many_locked(self, texts: list[str]) -> None:
        """批量写多行；调用方持有 `self._lock`."""
        if not texts:
            return
        if self.rotation is not None or self.flush_each:
            # 轮转需要逐条精确大小；批末只 flush/fsync 一次，而不是逐行持久化.
            for index, text in enumerate(texts):
                try:
                    self._write_one(text, flush=False)
                except BaseException as error:
                    raise _PartialWriteError(index, error) from error
            if self._stream is not None and (
                self.flush_each or self.rotation is not None or self.sync_each_batch
            ):
                try:
                    self._stream.flush()
                    if self.sync_each_batch:
                        os.fsync(self._stream.fileno())
                    if self.rotation is not None:
                        self._size = os.fstat(self._stream.fileno()).st_size
                except BaseException as error:
                    # 正文已全部交给流；flush/fsync 失败不能再让上层重复整批.
                    raise _PartialWriteError(len(texts), error) from error
                self._pending_text = ""
            return
        self._open()
        payload = "".join(text + LINE_TERMINATOR for text in texts)
        stream = self._stream
        if stream is None:  # pragma: no cover
            return
        stream.write(payload)
        self._has_written = True
        if self.sync_each_batch:
            stream.flush()
            self._pending_text = ""
            os.fsync(stream.fileno())
        else:
            self._remember_pending(payload)

    def flush(self) -> None:
        """刷新缓冲并等待在途压缩完成."""
        # flush 是屏障：等待在途压缩结束，保证 flush() 返回时 .gz/.zst/.lz4 已存在；
        # 轮转写路径本身不阻塞 writer.
        with self._lock:
            self._join_compression()
            if self._stream is not None:
                self._stream.flush()
                self._pending_text = ""
                if self.sync_on_flush:
                    os.fsync(self._stream.fileno())

    def close(self) -> None:
        """关闭文件并等待压缩线程结束."""
        with self._lock:
            try:
                self._close()
            finally:
                self._stream = None
                # 不留下 helper 线程：rename/unlink 必须在进程退出前完成.
                self._join_compression()

    def discard_after_fork(self) -> None:
        """fork 子进程丢弃继承的句柄与压缩任务，不 flush 父进程数据."""
        # 子进程里没有继承的 Python 线程；join 继承的句柄会永久挂起.
        self._lock = threading.RLock()
        self._compression_jobs = []
        self._compression_sources = []
        # 协调锁句柄在 fork 后与父进程共享同一个 open file description：
        # 复用它父子之间不会互斥，子进程解锁还会连带释放父进程的锁.
        # 丢弃引用，下一次写入按路径重新打开自己的锁文件.
        self._coordination = None
        stream, self._stream = self._stream, None
        self._encoder = None
        self._pending_text = ""
        self._has_written = False
        if stream is None:
            return
        with contextlib.suppress(OSError, ValueError):
            fd = stream.fileno()
            null_fd = os.open(os.devnull, os.O_WRONLY)
            try:
                if null_fd != fd:
                    os.dup2(null_fd, fd)
            finally:
                if null_fd != fd:
                    os.close(null_fd)

    def rollover(self) -> None:
        """按策略移动归档并触发清理/压缩."""
        rotation = self.rotation
        if rotation is None:
            return
        # 大小轮转会移动已有归档序列；在途压缩必须先结束，避免移动仍在压缩的文件.
        # 时间轮转写新的时间戳名，可以继续后台压缩.
        if rotation.shifts_archives():
            self._join_compression()
        try:
            self._close()
        except OSError as err:
            logger.warning(
                "flush before rotation failed; keeping the current file and backing off: %s",
                err,
            )
            self._rotation_retry_at = time.monotonic() + 1.0
            try:
                self._open()
            except OSError:
                # 重开失败时仍上报原始 flush 错误；不能把“轮转被跳过”误报成写入成功.
                raise err
            raise err
        steps = rotation.archive_steps(self.path)
        if not rotation.shifts_archives():
            for source, target in steps:
                if (
                    source.exists()
                    and not target.exists()
                    and _compressed_archive_exists(target)
                ):
                    rotation.advance(time.time())
                    self._rotation_retry_at = 0.0
                    logger.warning(
                        "time archive already exists in compressed form (another "
                        "writer completed this rotation); advancing the schedule: "
                        "%s",
                        target,
                    )
                    self._open()
                    return
        # 目标已存在时不能 replace：会静默覆盖另一个进程/上一次崩溃留下的归档.
        # 但链式移位里，目标本身也是本轮要被移走的源（`.1 -> .2` 后
        # 才能 `current -> .1`），这类目标存在是正常的，不能跳过整次轮转.
        moving = {source for source, _target in steps}
        for source, target in steps:
            if source.exists() and target.exists() and target not in moving:
                if not rotation.shifts_archives():
                    # 时间命名下目标唯一：它已存在说明另一个进程完成了同一间隔的
                    # 轮转（例如双方同时越过边界，对方先改名）. 必须推进时间表，
                    # 否则本进程会永远卡在这个目标上、每秒重试一次.
                    rotation.advance(time.time())
                    self._rotation_retry_at = 0.0
                    logger.warning(
                        "time archive already exists (another writer completed this "
                        "rotation); advancing the schedule: %s -> %s",
                        source,
                        target,
                    )
                    self._open()
                    return
                logger.warning(
                    "rotation target already exists; skipping this rotation: %s -> %s",
                    source,
                    target,
                )
                self._rotation_retry_at = time.monotonic() + 1.0
                self._open()
                return
        # 移位前锁住本轮所有将被改名的归档.另一个进程的压缩线程持有源归档锁时
        # 整体退避：否则改名后对方仍按旧路径删除源文件，会删掉我们刚生成的 `.1`.
        archive_locks: list[_core.FileLock] = []
        try:
            for source, _target in steps:
                if source == self.path or not source.exists():
                    continue
                try:
                    lock = _core.FileLock(str(source), create=False)
                    acquired = lock.try_acquire()
                except OSError as err:
                    logger.warning(
                        "cannot lock an archive for rotation; skipping this rotation: %s - %s",
                        source,
                        err,
                    )
                    self._rotation_retry_at = time.monotonic() + 1.0
                    self._open()
                    return
                if not acquired:
                    logger.warning(
                        "archive cannot be shifted while another process compresses it; "
                        "skipping this rotation: %s",
                        source,
                    )
                    self._rotation_retry_at = time.monotonic() + 1.0
                    self._open()
                    return
                archive_locks.append(lock)
            # 加锁后重新扫描：压缩提交可能在“扫描 → 加锁”之间把 `.N` 改名成
            # 隐藏的 purging 名并生成 `.N.gz`. 计划与磁盘不一致时整次退避，
            # 下一轮按新快照移位；不能按旧计划 replace，否则会覆盖刚生成的归档.
            fresh = rotation.archive_steps(self.path)
            if fresh != steps:
                logger.warning(
                    "archive layout changed while planning rotation; retrying later: %s",
                    self.path,
                )
                self._rotation_retry_at = time.monotonic() + 1.0
                self._open()
                return
            for source, target in steps:
                if source.exists():
                    source.replace(target)
        except OSError as err:
            logger.warning(
                "rotation rename failed; keeping the current file and backing off: %s", err
            )
            self._rotation_retry_at = time.monotonic() + 1.0
            self._open()
            return
        finally:
            for lock in archive_locks:
                lock.release()
        if steps:
            self._start_compression(steps[-1][1])
        self._cleanup_temps()
        self._cleanup()
        rotation.advance(time.time())
        self.rollover_count += 1
        self._open()

    def _start_compression(self, archive: Path) -> None:
        """在 helper 线程压缩轮转归档；写路径不等待压缩.

        Note:
            并发上限或归档锁被占用时本轮放弃压缩且没有后续重试：明文归档仍完整可读，
            由 keep 清理策略正常淘汰，但“开启压缩后每个归档最终都是压缩文件”不成立.
        """
        if self.compression is None or not archive.exists():
            return
        # 回收已结束线程，同时保持 jobs/sources 一一对应.
        live_jobs: list[threading.Thread] = []
        live_sources: list[Path] = []
        for job, source in zip(self._compression_jobs, self._compression_sources):
            if job.is_alive():
                live_jobs.append(job)
                live_sources.append(source)
            else:
                job.join()
        self._compression_jobs = live_jobs
        self._compression_sources = live_sources
        if len(self._compression_jobs) >= 2:
            # 轮转快于压缩时限制 helper 线程数；保留明文归档不丢数据，
            # 由 keep 清理策略正常淘汰.
            logger.warning(
                "compression job limit reached (2); keeping this archive uncompressed: %s",
                archive,
            )
            return
        # 在协调锁内锁住源归档：其他进程移位 `.1/.2` 前会探测这把锁，
        # 压缩完成前不会把源文件改名，最终删除也就不会误删新归档.
        try:
            source_lock = _core.FileLock(str(archive), create=False)
            if not source_lock.try_acquire():
                logger.warning(
                    "archive is already being compressed by another process; "
                    "leaving it uncompressed: %s",
                    archive,
                )
                return
        except OSError as err:
            logger.warning(
                "cannot lock archive for compression (left uncompressed): %s - %s",
                archive,
                err,
            )
            return
        # 必须先占全局名额再创建线程，否则 N 个 sink 可瞬间创建约 2N 个线程.
        if not _COMPRESSION_SEMAPHORE.acquire(blocking=False):
            logger.warning(
                "global compression job limit reached (8); keeping this archive uncompressed: %s",
                archive,
            )
            source_lock.release()
            return
        thread = threading.Thread(
            target=self._compress_archive,
            args=(archive, source_lock, True),
            name="tracing-log-compress",
            daemon=True,
        )
        try:
            thread.start()
        except RuntimeError as err:
            logger.warning(
                "compression thread failed to start; compressing synchronously: %s - %s",
                archive,
                err,
            )
            self._compress_archive(archive, source_lock, True)
            return
        self._compression_jobs.append(thread)
        self._compression_sources.append(archive)

    def _join_compression(self) -> None:
        """等待当前所有后台压缩任务结束."""
        jobs, self._compression_jobs = self._compression_jobs, []
        self._compression_sources = []
        for job in jobs:
            job.join()

    def _compress_archive(
        self,
        archive: Path,
        source_lock: _core.FileLock | None = None,
        owns_permit: bool = False,
    ) -> None:
        """压缩轮转归档：Rust 侧复用持锁句柄压缩并改名，放锁后删除待删源文件.

        原因：Windows 的字节范围锁对同一文件的其他句柄同样生效，Python 再按路径
        打开源文件会读到 `ERROR_LOCK_VIOLATION`；压缩必须在 `_core` 内复用持锁
        句柄完成，源文件在锁内改名，删除在锁外按唯一路径进行.
        """
        purge: Path | None = None
        try:
            if source_lock is not None:
                result = self._compress_locked(archive, source_lock, owns_permit)
                if result is not None:
                    _target, purge = result
        finally:
            if source_lock is not None:
                source_lock.release()
            if owns_permit:
                _COMPRESSION_SEMAPHORE.release()
        if purge is not None:
            with contextlib.suppress(OSError):
                purge.unlink()

    def _compress_locked(
        self, archive: Path, source_lock: _core.FileLock, owns_permit: bool = False
    ) -> tuple[Path, Path] | None:
        """在持锁状态下压缩；返回 `(压缩目标, 待删源路径)`，失败返回 `None`."""
        codec = self.compression
        if codec is None or not archive.exists():
            # permit 由 `_compress_archive` 统一释放；这里不能再释放，否则
            # compression=None 或归档提前消失会触发 BoundedSemaphore 的重复释放.
            return None
        if not owns_permit and not _COMPRESSION_SEMAPHORE.acquire(blocking=False):
            logger.warning(
                "global compression job limit reached (8); keeping this archive uncompressed: %s",
                archive,
            )
            return None
        try:
            target, purge = source_lock.compress(codec)
            return Path(target), Path(purge)
        except Exception as err:  # noqa: BLE001 - 压缩失败时保留明文归档
            logger.warning(
                "archive compression failed (source file kept): %s - %s", archive, err
            )
            return None
        finally:
            if not owns_permit:
                _COMPRESSION_SEMAPHORE.release()

    def _cleanup_temps(self) -> None:
        """清理超过一小时的压缩临时文件与待删归档（崩溃残留）."""
        now = time.monotonic()
        if now - self._last_temp_cleanup < 60.0:
            return
        self._last_temp_cleanup = now
        cutoff = time.time() - 3600
        prefix = self.path.name + "."
        purge_prefix = "." + self.path.name + "."
        try:
            entries = list(self.path.parent.iterdir())
        except OSError:
            return
        for candidate in entries:
            is_temp = candidate.name.startswith(prefix) and candidate.name.endswith(".tmp")
            is_purge = candidate.name.startswith(purge_prefix) and candidate.name.endswith(
                ".purging"
            )
            if not (is_temp or is_purge):
                continue
            try:
                if candidate.is_file() and candidate.stat().st_mtime < cutoff:
                    candidate.unlink()
            except OSError as err:
                logger.warning(
                    "failed to clean a compression temp file (skipped): %s - %s",
                    candidate,
                    err,
                )

    def _cleanup(self) -> None:
        """按 keep 删除过期归档."""
        rotation = self.rotation
        if rotation is None:
            return
        existing = rotation.archives(self.path)
        active = set(self._compression_sources)
        for path in rotation.stale(self.path, existing):
            if path in active:
                continue
            # 与压缩/移位同协议：拿不到归档锁说明另一个进程正在压缩或准备移位，
            # 本轮保留，下一轮再清理. 锁持有到删除完成，避免探测后对方立刻接手.
            try:
                lock = _core.FileLock(str(path), create=False)
            except FileNotFoundError:
                continue
            except OSError as err:
                logger.warning(
                    "cannot lock an old archive for cleanup (skipped): %s - %s",
                    path,
                    err,
                )
                continue
            try:
                if not lock.try_acquire():
                    continue
                try:
                    path.unlink(missing_ok=True)
                except OSError as err:
                    logger.warning(
                        "failed to remove an old archive (skipped): %s - %s", path, err
                    )
            finally:
                lock.release()

    def _open(self) -> None:
        """懒打开活动文件；默认拒绝符号链接.

        Note:
            检测到活动文件被其他进程轮转时，调用方先置 `_reanchor_pending`：
            时间策略按新文件 mtime 重算边界；正常懒打开仍只锚定一次.
            打开失败时标志保留，下一批重试仍然重锚.
            这是检查后打开的尽力防护；检查与 `os.open` 之间仍有竞态，
            POSIX 侧额外用 `O_NOFOLLOW` 兜底叶子路径，父目录链接/junction
            不在检查范围内. 高安全场景应把日志目录放在受控位置.
        """
        if self._stream is not None:
            return
        reanchor = self._reanchor_pending
        if not self.follow_symlinks and self.path.is_symlink():
            # POSIX 侧还有 O_NOFOLLOW 兜底；Windows 没有等价打开标志，
            # 必须在打开前显式拒绝，否则预置链接会把日志写到目录之外.
            raise OSError(
                f"refusing to follow a symbolic link at {self.path}; "
                "set follow_symlinks=True to allow it"
            )
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self._coordination is None:
            # 与原生 sink 相同的锁文件命名：只解析父目录（别名/junction 共用一把锁），
            # 叶文件名保持配置原样.
            # 不能 realpath 叶文件：Windows 会在打开句柄后返回它**此刻**的名字，
            # 若另一进程恰在首次打开期间把 app.log 轮转成 app.log.1，就会推导出
            # .app.log.1.wlock，从此与其他进程使用不同的锁，写入/轮转不再互斥.
            resolved_dir = Path(os.path.realpath(self.path.parent))
            self._coordination = _core.FileLock(
                str(resolved_dir / f".{self.path.name}.wlock")
            )
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            stat = None
        self._size = stat.st_size if stat is not None else 0
        if self.rotation is not None:
            try:
                if reanchor:
                    # 新活动文件不存在时用当前时间，保证计划落在未来.
                    self.rotation.reanchor(stat.st_mtime if stat is not None else time.time())
                elif stat is not None:
                    self.rotation.on_open(stat.st_mtime)
            except Exception as err:  # noqa: BLE001
                logger.warning(
                    "failed to restore the rotation schedule from file mtime (skipped): %s",
                    err,
                )
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        if os.name == "posix" and not self.follow_symlinks:
            flags |= os.O_NOFOLLOW
        fd = os.open(self.path, flags, 0o600)
        self._stream = open(  # noqa: SIM115 - 生命周期由 close()/fork 收尾管理
            fd,
            "a",
            encoding=self.encoding,
            errors=self.encoding_errors,
            buffering=self.buffer_size,
        )
        self._encoder = codecs.getincrementalencoder(self.encoding)(
            errors=self.encoding_errors
        )
        # 追加到非空文件时 TextIOWrapper 不会重复写 BOM；增量编码器默认会写，
        # 首次计量时按同样规则剥掉.
        self._encoder_bom = stat is None or stat.st_size == 0
        self._encoder_started = False
        self._has_written = False
        if os.name == "posix":
            with contextlib.suppress(OSError):
                self.path.chmod(0o600)
        # 只有成功打开才消费重锚意图；失败保留到下一批.
        self._reanchor_pending = False

    def _close(self) -> None:
        """flush 并关闭当前文件句柄；flush/close 错误向上抛出."""
        stream, self._stream = self._stream, None
        self._encoder = None
        if stream is None:
            return
        try:
            stream.flush()
            if self.sync_on_flush:
                os.fsync(stream.fileno())
        finally:
            stream.close()
            self._pending_text = ""
            self._has_written = False


class FileSink:
    """文件输出目标: 懒打开 + 按策略轮转 + 清理超量归档.

    默认使用原生实现(写线程里不取 GIL); 自定义 `Rotation` 时使用 Python 实现.
    """

    def __init__(
        self,
        path: Path,
        *,
        rotation: Rotation | None = None,
        encoding: str = "utf-8",
        encoding_errors: str = "backslashreplace",
        min_level: int | None = None,
        max_level: int | None = None,
        flush_each: bool = True,
        buffer_size: int = 64 * 1024,
        compression: str | None = None,
        color: bool = False,
        sync_on_flush: bool = False,
        follow_symlinks: bool = False,
        sync_each_batch: bool = False,
    ) -> None:
        """创建文件输出目标；参数决定轮转、编码、压缩、缓冲与安全选项."""
        # 原生与回退实现都使用构造时解析的绝对路径，避免 chdir 后文件/锁分叉.
        self.path = Path(os.path.abspath(os.fspath(path)))
        self.rotation = rotation
        self.encoding = encoding
        self.encoding_errors = encoding_errors
        self.min_level = min_level
        self.max_level = max_level
        self.flush_each = flush_each
        self.buffer_size = buffer_size
        self.sync_on_flush = bool(sync_on_flush)
        self.follow_symlinks = bool(follow_symlinks)
        self.sync_each_batch = bool(sync_each_batch)
        compression = compression.strip().lower() if compression is not None else None
        if compression not in (None, "gzip", "zstd", "lz4"):
            raise ValueError(
                "compression must be None / 'gzip' / 'zstd' / 'lz4', "
                f"got {compression!r}"
            )
        self.compression = compression
        self.color = bool(color)
        self.matches_all_levels = min_level is None and max_level is None
        self._native: _core.FileSinkCore | None = None
        self._impl: _PythonFileSink | None = None
        self._open()

    def _open(self) -> None:
        """按当前参数创建原生或 Python 文件实现；fork 子进程重建时复用."""
        spec = _native_spec(self.rotation)
        # ANSI 着色在 Python 包装层完成；彩色文件走 Python 实现，
        # 避免原生核心绕过 write_many 导致颜色丢失.
        if (
            spec is not None
            and _core.encoding_supported(self.encoding)
            and _core.encoding_errors_supported(self.encoding_errors)
            and not self.color
        ):
            self._native = _core.FileSinkCore(
                str(self.path),
                encoding=self.encoding,
                encoding_errors=self.encoding_errors,
                min_level=self.min_level,
                max_level=self.max_level,
                flush_each=self.flush_each,
                buffer_size=self.buffer_size,
                compression=self.compression,
                sync_on_flush=self.sync_on_flush,
                follow_symlinks=self.follow_symlinks,
                sync_each_batch=self.sync_each_batch,
                **spec,
            )
        else:
            self._impl = _PythonFileSink(
                self.path,
                rotation=self.rotation,
                encoding=self.encoding,
                encoding_errors=self.encoding_errors,
                min_level=self.min_level,
                max_level=self.max_level,
                flush_each=self.flush_each,
                buffer_size=self.buffer_size,
                compression=self.compression,
                sync_on_flush=self.sync_on_flush,
                follow_symlinks=self.follow_symlinks,
                sync_each_batch=self.sync_each_batch,
            )

    def reopen_after_fork(self) -> None:
        """fork 子进程里重新打开输出文件.

        父进程的句柄已被 `discard_after_fork()` 重定向到 `/dev/null`；
        子进程要沿用同一路径，必须新建自己的文件描述符，不能继续用继承的 writer.
        """
        self._native = None
        self._impl = None
        self._open()

    def matches(self, level_no: int) -> bool:
        """按级别区间过滤(默认全收).

        Args:
            level_no (int): 标准库级别数值.

        Returns:
            bool: 接收为 True.
        """
        if self._native is not None:
            return self._native.matches(level_no)
        assert self._impl is not None
        return self._impl.matches(level_no)

    def write(self, text: str) -> None:
        """写一行; 需要时先轮转.

        Args:
            text (str): 已格式化文本.

        Returns:
            None: 无返回值.
        """
        if self.color:
            text = _colorize_text(text)
        if self._native is not None:
            self._native.write(text)
            return
        assert self._impl is not None
        self._impl.write(text)

    def write_many(self, texts: list[str]) -> None:
        """批量写多行.

        Args:
            texts (list[str]): 已格式化文本列表.

        Returns:
            None: 无返回值.
        """
        if not texts:
            return
        if self.color:
            texts = [_colorize_text(text) for text in texts]
        self._write_many_uncolored(texts)

    def write_block(self, level_no: int, block: str) -> None:
        """写一批同级别文本；级别由 writer 直接给出，不依赖 fmt 的文本结构.

        Args:
            level_no (int): 块内统一级别（已由 logger 过滤）.
            block (str): 以 ``\\n`` 分隔的多行文本，不含末尾换行.

        Returns:
            None: 无返回值.

        原因：彩色文件此前只能从格式化后的文本正则反推级别，自定义 `fmt` 不含
        ``::LEVEL]`` 时会静默失去颜色；批次携带的数值级别才可靠.
        """
        if not block:
            return
        texts = block.split("\n")
        if not texts:
            return
        if self.color:
            level_name = _LEVEL_NAME_BY_NO.get(level_no)
            if level_name is not None:
                texts = [_colorize(text, level_name) for text in texts]
        self._write_many_uncolored(texts)

    def _write_many_uncolored(self, texts: list[str]) -> None:
        """批量写已处理颜色的文本（调用方负责着色策略）."""
        if not texts:
            return
        if self._native is not None:
            self._native.write_many(texts)
            return
        assert self._impl is not None
        self._impl.write_many(texts)

    def flush(self) -> None:
        """把缓冲刷盘(未打开时什么也不做)."""
        if self._native is not None:
            self._native.flush()
            return
        assert self._impl is not None
        self._impl.flush()

    def close(self) -> None:
        """关掉文件句柄(可再次打开)."""
        if self._native is not None:
            self._native.close()
            return
        assert self._impl is not None
        self._impl.close()

    def discard_after_fork(self) -> None:
        """Fork 子进程里丢弃继承来的句柄(不 flush)."""
        if self._native is not None:
            self._native.discard_after_fork()
            return
        assert self._impl is not None
        self._impl.discard_after_fork()

    @property
    def rollover_count(self) -> int:
        """轮转次数(健康检查用).

        Returns:
            int: 当前累计轮转次数.
        """
        if self._native is not None:
            return self._native.rollover_count
        assert self._impl is not None
        return self._impl.rollover_count


class ConsoleSink:
    """控制台输出目标: 默认写 stderr.

    只有这里上色: 颜色是转义序列, 写进文件会污染 grep 与编辑器, 所以 `FileSink` 不加色;
    重定向到文件/管道时这里也不加(靠 `NO_COLOR` / 非终端判断).
    """

    # 告诉原生 writer 可以跳过逐条 Python matches 调用；控制台接收所有级别，
    # 级别过滤已由 logger 自己完成.
    matches_all_levels = True

    def __init__(self, stream: TextIO | None = None, *, color: bool | None = None) -> None:
        """创建控制台输出目标；参数 `stream` 默认 stderr，`color` 默认自动判断."""
        self.stream: TextIO = sys.stderr if stream is None else stream
        self._color: bool = _color_enabled(self.stream, color)

    @staticmethod
    def matches(level_no: int) -> bool:
        """控制台默认全收(级别过滤已由 logger 自己做一遍).

        Args:
            level_no (int): 标准库级别数值(忽略).

        Returns:
            bool: 固定为 True.
        """
        del level_no
        return True

    def _render_line(self, text: str) -> str:
        """上色一行; 没有颜色时原样返回."""
        if not self._color:
            return text
        found = _LEVEL_IN_LINE.search(text)
        return _colorize(text, found.group("level") if found else "")

    def write(self, text: str) -> None:
        """写一行并立即刷新(交互场景看重可见性).

        Args:
            text (str): 已格式化文本.

        Returns:
            None: 无返回值.
        """
        if self._color:
            text = self._render_line(text)
        self.stream.write(self._safe_text(text + LINE_TERMINATOR))
        self.stream.flush()

    def _safe_text(self, payload: str) -> str:
        """把整批文本按流的编码预检一次，避免 UnicodeEncodeError 造成半批写入."""
        encoding = getattr(self.stream, "encoding", None) or "utf-8"
        try:
            payload.encode(encoding)
        except UnicodeEncodeError:
            # 用可逆转义而不是 "?"，否则控制台日志会不可恢复地丢失非 ASCII 字符.
            return payload.encode(encoding, "backslashreplace").decode(encoding)
        return payload

    def write_block(self, level_no: int, block: str) -> None:
        """写一批同级别文本合并成的多行块.

        原生 writer 在批次内级别一致时优先调用这里：一次 Python 调用携带整批
        文本，避免为每一行创建一个 Python str. 开启颜色时退回逐行着色.

        Args:
            level_no (int): 块内统一级别（已由 logger 过滤）.
            block (str): 以 `\\n` 分隔的多行文本，不含末尾换行.

        Returns:
            None: 无返回值.
        """
        if not block:
            return
        if self._color:
            level_name = _LEVEL_NAME_BY_NO.get(level_no)
            if level_name is not None:
                # 自定义 fmt 可能不含级别标签；批次已告诉我们是同一级别，
                # 直接用数值级别着色，不再从文本正则反推.
                payload = "".join(
                    _colorize(text, level_name) + LINE_TERMINATOR
                    for text in block.split("\n")
                )
                self.stream.write(self._safe_text(payload))
                self.stream.flush()
                return
            self.write_many(block.split("\n"))
            return
        self.stream.write(
            self._safe_text(
                "".join(text + LINE_TERMINATOR for text in block.split("\n"))
            )
        )
        self.stream.flush()

    def write_many(self, texts: list[str]) -> None:
        """批量写, 每批只刷新一次.

        Args:
            texts (list[str]): 已格式化文本列表.

        Returns:
            None: 无返回值.

        控制台仍然实时可见: 写线程拿到一批就立刻写入并 flush; 这里只是去掉了每行一次的
        `write`/`flush` 系统调用, 高吞吐时不会再被控制台拖成逐行 I/O.
        """
        if not texts:
            return
        if not self._color:
            payload = "".join(text + LINE_TERMINATOR for text in texts)
        else:
            payload = "".join(self._render_line(text) + LINE_TERMINATOR for text in texts)
        self.stream.write(self._safe_text(payload))
        self.stream.flush()

    def flush(self) -> None:
        """刷新输出流."""
        self.stream.flush()

    def close(self) -> None:
        """控制台输出目标不拥有流的所有权, 关闭时只刷新."""
        self.flush()


__all__ = ("ConsoleSink", "FileSink", "Handler", "Sink")
