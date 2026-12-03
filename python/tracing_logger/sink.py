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

import contextlib
import gzip
import logging
import os
import re
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Final, TextIO

from tracing_logger import _core
from tracing_logger.protocol import Handler, Sink
from tracing_logger.rotation import Rotation, SizeRotation, TimeRotation, _CompositeRotation

logger: Final = logging.getLogger(__name__)

# 行分隔符: 沿用 stdlib 的行为(不强制 LF), 免得同一目录里的新旧日志一个 LF 一个 CRLF.
LINE_TERMINATOR: Final[str] = "\n"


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

#: ERROR 及以上整行标红; 其余只给级别名上色
_WHOLE_LINE_LEVELS: Final[frozenset[str]] = frozenset({"ERROR", "CRITICAL"})

#: 从格式化后的行里认级别名 —— 认的是默认格式里 `[模块::行号::级别]` 那一段.
_LEVEL_IN_LINE: Final[re.Pattern[str]] = re.compile(r"::(?P<level>[A-Z]+)]")

_WINDOWS_VT_ENABLED: bool = False
# Python 回退压缩的进程级并发上限；避免每个 sink 各开 2 个任务后无限叠加.
_COMPRESSION_SEMAPHORE: Final[threading.BoundedSemaphore] = threading.BoundedSemaphore(8)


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


def _new_private_temp(archive: Path, extension: str) -> Path:
    """创建唯一的 0600 压缩临时文件.

    确定性的 `<archive>.tmp` 会让两个轮转者互相截断；`mkstemp` 由内核保证唯一性，
    POSIX 下默认 0600，Windows 使用目录 ACL.
    """
    fd, name = tempfile.mkstemp(
        prefix=archive.name + extension + ".",
        suffix=".tmp",
        dir=archive.parent,
    )
    os.close(fd)
    return Path(name)


def _payload_size(payload: str, encoding: str) -> int:
    """计算文本落到文件后的字节数，包含文本层对行尾的翻译.

    Windows 的 TextIO 会把写入的 ``\\n`` 翻译成 ``\\r\\n``；不能为了算大小先
    ``replace`` 出一份新字符串，直接按换行数量补差值即可.
    """
    size = len(payload.encode(encoding, "replace"))
    if os.linesep != LINE_TERMINATOR:
        size += payload.count(LINE_TERMINATOR) * (len(os.linesep) - len(LINE_TERMINATOR))
    return size


def _require_compression_module(codec: str) -> None:
    """校验 Python 回退输出目标所需的可选 codec 模块（原生输出目标已内置）."""
    try:
        if codec == "zstd":
            import zstandard  # noqa: F401
        else:
            import lz4.frame  # noqa: F401
    except ImportError as err:
        raise ValueError(
            f"the Python fallback target for compression={codec!r} requires "
            f"the {codec} codec library: {err}",
        ) from None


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
        encoding_errors: str = "replace",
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
        self.path = path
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
        if compression in ("zstd", "lz4"):
            _require_compression_module(compression)
        self.rollover_count = 0
        self._lock = threading.RLock()
        self._stream: TextIO | None = None
        self._size = 0
        # 轮转失败后的退避截止时间（monotonic），避免逐条重试 rename.
        self._rotation_retry_at = 0.0
        self._last_temp_cleanup = 0.0
        # 最近轮转的后台压缩任务；大小轮转、close、flush 前会 join.
        self._compression_jobs: list[threading.Thread] = []
        # 与 jobs 对应的源归档；清理 stale 时不能删除仍在压缩的文件.
        self._compression_sources: list[Path] = []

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

    def _write_one(self, text: str, *, flush: bool) -> None:
        """写一行；参数 `text` 是最终文本，`flush` 表示写后是否刷缓冲."""
        self._open()
        payload = text + LINE_TERMINATOR
        size = 0
        if self.rotation is not None:
            size = _payload_size(payload, self.encoding)
            if (
                self._size > 0
                and time.monotonic() >= self._rotation_retry_at
                and self.rotation.should_rollover(size=self._size + size, now=time.time())
            ):
                self.rollover()
        stream = self._stream
        if stream is None:  # pragma: no cover
            return
        stream.write(payload)
        if flush:
            stream.flush()
            if self.sync_each_batch:
                with contextlib.suppress(OSError, ValueError):
                    os.fsync(stream.fileno())
        if self.rotation is not None:
            self._size += size

    def write(self, text: str) -> None:
        """写一行最终文本.

        Args:
            text (str): 已格式化文本.

        Returns:
            None: 无返回值.
        """
        with self._lock:
            self._write_one(text, flush=self.flush_each)

    def write_many(self, texts: list[str]) -> None:
        """批量写多行.

        Args:
            texts (list[str]): 最终文本列表.

        Returns:
            None: 无返回值.
        """
        with self._lock:
            self._write_many_locked(texts)

    def _write_many_locked(self, texts: list[str]) -> None:
        """批量写多行；调用方持有 `self._lock`."""
        if not texts:
            return
        if self.rotation is not None or self.flush_each:
            # 轮转需要逐条精确大小；批末只 flush 一次，而不是逐行 flush.
            for text in texts:
                self._write_one(text, flush=False)
            if self.flush_each and self._stream is not None:
                self._stream.flush()
                if self.sync_each_batch:
                    with contextlib.suppress(OSError, ValueError):
                        os.fsync(self._stream.fileno())
            return
        self._open()
        payload = "".join(text + LINE_TERMINATOR for text in texts)
        stream = self._stream
        if stream is None:  # pragma: no cover
            return
        stream.write(payload)

    def flush(self) -> None:
        """刷新缓冲并等待在途压缩完成."""
        # flush 是屏障：等待在途压缩结束，保证 flush() 返回时 .gz/.zst/.lz4 已存在；
        # 轮转写路径本身不阻塞 writer.
        with self._lock:
            self._join_compression()
            if self._stream is not None:
                self._stream.flush()
                if self.sync_on_flush:
                    with contextlib.suppress(OSError, ValueError):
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
        stream, self._stream = self._stream, None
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
            self._open()
            return
        steps = rotation.archive_steps(self.path)
        # 目标已存在时不能 replace：会静默覆盖另一个进程/上一次崩溃留下的归档.
        # 但链式移位里，目标本身也是本轮要被移走的源（`.1 -> .2` 后
        # 才能 `current -> .1`），这类目标存在是正常的，不能跳过整次轮转.
        moving = {source for source, _target in steps}
        for source, target in steps:
            if source.exists() and target.exists() and target not in moving:
                logger.warning(
                    "rotation target already exists; skipping this rotation: %s -> %s",
                    source,
                    target,
                )
                self._rotation_retry_at = time.monotonic() + 1.0
                self._open()
                return
        try:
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
        if steps:
            self._start_compression(steps[-1][1])
        self._cleanup_temps()
        self._cleanup()
        rotation.advance(time.time())
        self.rollover_count += 1
        self._open()

    def _start_compression(self, archive: Path) -> None:
        """在 helper 线程压缩轮转归档；写路径不等待压缩."""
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
        thread = threading.Thread(
            target=self._compress_archive,
            args=(archive,),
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
            self._compress_archive(archive)
            return
        self._compression_jobs.append(thread)
        self._compression_sources.append(archive)

    def _join_compression(self) -> None:
        """等待当前所有后台压缩任务结束."""
        jobs, self._compression_jobs = self._compression_jobs, []
        self._compression_sources = []
        for job in jobs:
            job.join()

    def _compress_archive(self, archive: Path) -> None:
        """压缩一个轮转归档（仅 Python 回退输出目标）."""
        codec = self.compression
        if codec is None or not archive.exists():
            return
        if not _COMPRESSION_SEMAPHORE.acquire(blocking=False):
            logger.warning(
                "global compression job limit reached (8); keeping this archive uncompressed: %s",
                archive,
            )
            return
        extension = {"gzip": ".gz", "zstd": ".zst", "lz4": ".lz4"}[codec]
        target = archive.with_name(archive.name + extension)
        try:
            # 唯一临时名：两个轮转者不会互相截断对方的 .tmp.
            temporary = _new_private_temp(archive, extension)
            try:
                # 编解码器流式处理：把多 GB 归档读成一个 bytes 会占用 2–3 倍归档大小的内存，
                # 在受限容器里可能 OOM.
                if codec == "gzip":
                    with open(archive, "rb") as source, gzip.open(temporary, "wb") as target_file:
                        shutil.copyfileobj(source, target_file, length=1 << 20)
                elif codec == "zstd":
                    import zstandard  # type: ignore[import-not-found]

                    size = archive.stat().st_size
                    compressor = zstandard.ZstdCompressor(write_content_size=True, threads=2)
                    with open(archive, "rb") as source, open(temporary, "wb") as target_file:
                        # 把源大小写进 header，一次性解码器无需额外提示.
                        compressor.copy_stream(source, target_file, size=size)
                else:
                    import lz4.frame  # type: ignore[import-not-found]

                    with open(archive, "rb") as source, lz4.frame.open(temporary, "wb") as target_file:
                        shutil.copyfileobj(source, target_file, length=1 << 20)
                with open(temporary, "rb+") as handle:
                    os.fsync(handle.fileno())
                # replace 原子覆盖目标；不要提前 unlink，否则 replace 失败会毁掉旧归档.
                temporary.replace(target)
                try:
                    archive.unlink()
                except FileNotFoundError:
                    pass
                except OSError:
                    # 与原生 sink 的失败处理一致：只保留一份归档.
                    with contextlib.suppress(OSError):
                        target.unlink()
                    raise
            except Exception as err:  # noqa: BLE001 - 压缩失败时保留明文归档
                with contextlib.suppress(OSError):
                    temporary.unlink(missing_ok=True)
                logger.warning(
                    "archive compression failed (source file kept): %s - %s", archive, err
                )
        finally:
            _COMPRESSION_SEMAPHORE.release()

    def _cleanup_temps(self) -> None:
        """清理超过一小时的压缩临时文件（崩溃残留）."""
        now = time.monotonic()
        if now - self._last_temp_cleanup < 60.0:
            return
        self._last_temp_cleanup = now
        cutoff = time.time() - 3600
        prefix = self.path.name + "."
        try:
            entries = list(self.path.parent.iterdir())
        except OSError:
            return
        for candidate in entries:
            if not candidate.name.startswith(prefix) or not candidate.name.endswith(".tmp"):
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
            try:
                path.unlink(missing_ok=True)
            except OSError as err:
                logger.warning(
                    "failed to remove an old archive (skipped): %s - %s", path, err
                )

    def _open(self) -> None:
        """懒打开活动文件；Unix 默认拒绝符号链接."""
        if self._stream is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            stat = None
        self._size = stat.st_size if stat is not None else 0
        if stat is not None and self.rotation is not None:
            try:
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
        if os.name == "posix":
            with contextlib.suppress(OSError):
                self.path.chmod(0o600)

    def _close(self) -> None:
        """flush 并关闭当前文件句柄；flush/close 错误向上抛出."""
        stream, self._stream = self._stream, None
        if stream is None:
            return
        try:
            stream.flush()
            if self.sync_on_flush:
                with contextlib.suppress(OSError, ValueError):
                    os.fsync(stream.fileno())
        finally:
            stream.close()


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
        encoding_errors: str = "replace",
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
        self.path = Path(path)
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
        spec = _native_spec(rotation)
        self._native: _core.FileSinkCore | None = None
        self._impl: _PythonFileSink | None = None
        # ANSI 着色在 Python 包装层完成；彩色文件走 Python 实现，
        # 避免原生核心绕过 write_many 导致颜色丢失.
        if spec is not None and _core.encoding_supported(encoding) and not self.color:
            self._native = _core.FileSinkCore(
                str(self.path),
                encoding=encoding,
                min_level=min_level,
                max_level=max_level,
                flush_each=flush_each,
                buffer_size=buffer_size,
                compression=compression,
                sync_on_flush=self.sync_on_flush,
                follow_symlinks=self.follow_symlinks,
                sync_each_batch=self.sync_each_batch,
                **spec,
            )
        else:
            self._impl = _PythonFileSink(
                self.path,
                rotation=rotation,
                encoding=encoding,
                encoding_errors=encoding_errors,
                min_level=min_level,
                max_level=max_level,
                flush_each=flush_each,
                buffer_size=buffer_size,
                compression=compression,
                sync_on_flush=self.sync_on_flush,
                follow_symlinks=self.follow_symlinks,
                sync_each_batch=self.sync_each_batch,
            )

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
            return payload.encode(encoding, "replace").decode(encoding, "replace")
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
        del level_no  # 级别已在 logger 侧过滤；着色由行内级别标签决定.
        if not block:
            return
        if self._color:
            self.write_many(block.splitlines())
            return
        self.stream.write(self._safe_text(block))
        if not block.endswith("\n"):
            self.stream.write("\n")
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
