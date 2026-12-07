"""同一组写入契约同时跑 native 与 Python fallback 两个实现.

架构评审发现同一语义存在 Rust 原生 ``FileSinkCore`` 与 ``_PythonFileSink``
两套实现（轮转、压缩、flush/close、协调锁）。这里用同一组场景锁住两者行为：
任何一侧语义漂移都会在 CI 里以相同断言失败，而不是等线上才发现.

``color=True`` 是仓库既有的“强制 Python 回退”开关；其余参数保持两边一致.
"""

from __future__ import annotations

import gzip
import sys
from pathlib import Path

import pytest

# 源码树直接运行：python/ 下的包目录优先于已安装副本.
_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl

BACKENDS = ("native", "fallback")


@pytest.fixture(autouse=True)
def clean_logging():
    """每个用例前后重置全局注册表，避免 logger 名/配置串扰."""
    tl.shutdown(timeout=10)
    yield
    tl.shutdown(timeout=10)


def _make_sink(path: Path, backend: str, **options) -> tl.FileSink:
    """按 backend 构造同参数的 sink；fallback 用 color=True 强制 Python 实现."""
    return tl.FileSink(path, color=(backend == "fallback"), **options)


def _read_payload(path: Path) -> str:
    """读取明文或 gzip 归档（压缩任务可能因并发上限保留明文）."""
    if path.name.endswith(".gz"):
        return gzip.decompress(path.read_bytes()).decode("utf-8")
    return path.read_text(encoding="utf-8")


def _collect_lines(directory: Path, stem: str) -> list[str]:
    """收集活动文件与所有归档里的行（忽略隐藏的 .wlock）."""
    lines: list[str] = []
    for candidate in sorted(directory.iterdir()):
        if not candidate.is_file() or not candidate.name.startswith(stem):
            continue
        lines.extend(_read_payload(candidate).splitlines())
    return lines


def test_fallback_rotation_flush_failure_is_propagated(tmp_path, monkeypatch):
    path = tmp_path / "flush-rollover.log"
    sink = tl.FileSink(path, color=True, rotation=tl.SizeRotation(max_bytes=8, keep=2))
    sink.write("before")
    impl = sink._impl
    original_stream = impl._stream

    class FailingFlush:
        def __getattr__(self, name):
            return getattr(original_stream, name)

        def flush(self):
            raise OSError("injected rotation flush failure")

    impl._stream = FailingFlush()
    try:
        with pytest.raises(OSError, match="injected rotation flush"):
            impl.write("x" * 20)
        assert impl.rollover_count == 0
        assert impl._stream is not None
    finally:
        current = impl._stream
        if current is not None and current is not original_stream:
            current.close()
        impl._stream = None


def test_fallback_close_propagates_fsync_failure(tmp_path, monkeypatch):
    sink = tl.FileSink(tmp_path / "fsync.log", color=True, sync_on_flush=True)
    sink.write("payload")
    sink._impl._stream.flush()

    def fail_fsync(fd):
        raise OSError("injected fsync failure")

    monkeypatch.setattr("tracing_logger.sink.os.fsync", fail_fsync)
    try:
        with pytest.raises(OSError, match="injected fsync"):
            sink.close()
    finally:
        # 内部 close 已关闭流，仅清理资源；不能再次调用会注入失败的 flush.
        sink._impl._join_compression()


def test_fallback_compression_permit_precedes_thread_start(tmp_path, monkeypatch):
    import importlib

    sink_module = importlib.import_module("tracing_logger.sink")
    events = []

    class Permit:
        def acquire(self, blocking=False):
            events.append("permit")
            return True

        def release(self):
            events.append("release")

    real_thread = sink_module.threading.Thread

    class CheckedThread(real_thread):
        def start(self):
            assert events == ["permit"]
            events.append("start")
            raise RuntimeError("force synchronous fallback")

    monkeypatch.setattr(sink_module, "_COMPRESSION_SEMAPHORE", Permit())
    monkeypatch.setattr(sink_module.threading, "Thread", CheckedThread)
    sink = tl.FileSink(
        tmp_path / "permit.log", color=True,
        rotation=tl.SizeRotation(max_bytes=1, keep=2), compression="gzip",
    )
    try:
        sink.write("payload")
        sink.write("trigger rotation")
        assert events == ["permit", "start", "release"]
    finally:
        sink.close()


def test_fallback_stateful_encoding_recounts_bom_after_rotation(tmp_path):
    path = tmp_path / "utf16.log"
    sink = tl.FileSink(
        path, color=True, encoding="utf-16",
        rotation=tl.SizeRotation(max_bytes=16, keep=20),
    )
    lines = [f"line-{index}" for index in range(12)]
    try:
        for line in lines:
            sink.write(line)
    finally:
        sink.close()
    # 每份新归档都必须有独立 BOM，且不能因沿用旧编码器尺寸而漏写/重复.
    for archive in sorted(tmp_path.glob("utf16.log*")):
        assert archive.read_bytes().startswith((b"\xff\xfe", b"\xfe\xff"))
    assert sorted(line for archive in tmp_path.glob("utf16.log*")
                  for line in archive.read_text(encoding="utf-16").splitlines()) == sorted(lines)


@pytest.mark.parametrize("backend", BACKENDS)
def test_size_rotation_conserves_every_record(tmp_path, backend):
    """轮转不得丢行：活动文件 + 归档的行集合必须与写入完全一致."""
    path = tmp_path / "contract.log"
    sink = _make_sink(
        path,
        backend,
        rotation=tl.SizeRotation(max_bytes=512, keep=200),
        flush_each=False,
    )
    lines = [f"line-{index:04d} " + "x" * 40 for index in range(200)]
    for line in lines:
        sink.write(line)
    sink.close()

    collected = _collect_lines(tmp_path, path.name)
    assert len(collected) == len(lines)
    assert sorted(collected) == sorted(lines)


@pytest.mark.parametrize("backend", BACKENDS)
def test_compression_conserves_every_record(tmp_path, backend):
    """压缩只是表示形式：解压后的行集合必须不变，且不残留临时文件."""
    path = tmp_path / "contract-compress.log"
    sink = _make_sink(
        path,
        backend,
        rotation=tl.SizeRotation(max_bytes=1024, keep=200),
        compression="gzip",
        flush_each=False,
    )
    lines = [f"compressed-{index:04d} " + "y" * 50 for index in range(300)]
    for line in lines:
        sink.write(line)
    sink.close()

    collected = _collect_lines(tmp_path, path.name)
    assert len(collected) == len(lines)
    assert sorted(collected) == sorted(lines)
    assert not list(tmp_path.glob("*.purging"))


@pytest.mark.parametrize("backend", BACKENDS)
def test_flush_then_close_then_reopen(tmp_path, backend):
    """flush 立即落盘；close 后再次写入必须重新打开并追加，而不是失败或截断."""
    path = tmp_path / "contract-reopen.log"
    sink = _make_sink(path, backend, flush_each=False)
    sink.write("first")
    sink.flush()
    assert path.read_text(encoding="utf-8").splitlines() == ["first"]

    sink.close()
    sink.write("second")
    sink.close()
    assert path.read_text(encoding="utf-8").splitlines() == ["first", "second"]


@pytest.mark.skipif(sys.platform != "linux", reason="RLIMIT_MEMLOCK is a Linux interface")
def test_failed_uring_setup_falls_back_to_append(tmp_path):
    """io_uring 注册固定缓冲失败时，退回 buffered 必须保留 O_APPEND.

    回归：`UringWriter::new` 曾在 register_buffers 之前清除共享 open file
    description 的 O_APPEND；注册因 memlock 失败后 BufWriter 从位置 0 写入，
    覆盖已有记录.
    2 MiB 限额足够创建 ring、不足以注册 4 MiB 固定缓冲，可稳定触发该回退.
    """
    import resource

    path = tmp_path / "fallback-append.log"
    path.write_text("first\n", encoding="utf-8")
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_MEMLOCK)
        resource.setrlimit(resource.RLIMIT_MEMLOCK, (2 * 1024 * 1024, hard))
    except (OSError, ValueError):
        pytest.skip("cannot lower RLIMIT_MEMLOCK in this environment")
    try:
        sink = tl.FileSink(path, flush_each=False)
        sink.write("second")
        sink.close()
    finally:
        resource.setrlimit(resource.RLIMIT_MEMLOCK, (soft, hard))

    assert path.read_text(encoding="utf-8").splitlines() == ["first", "second"]


@pytest.mark.parametrize("backend", BACKENDS)
def test_unopenable_path_raises_instead_of_dropping(tmp_path, backend):
    """路径不可打开时必须抛 OSError，而不是静默丢弃；上层据此触发 stderr 兜底."""
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    path = blocker / "nested.log"

    sink = _make_sink(path, backend, flush_each=True)
    with pytest.raises(OSError):
        sink.write("payload")


@pytest.mark.skipif(
    sys.platform != "win32",
    reason="只有 Windows 在目标文件被打开且未授权删除共享时拒绝 rename/替换",
)
@pytest.mark.parametrize("backend", BACKENDS)
def test_rotation_rename_failure_keeps_writing_without_losing_records(tmp_path, backend):
    """rename 失败只允许跳过本次轮转；当前文件继续写，任何记录都不能丢或重复."""
    path = tmp_path / f"locked-{backend}.log"
    sink = _make_sink(
        path,
        backend,
        rotation=tl.SizeRotation(max_bytes=256, keep=4),
        flush_each=False,
    )
    sink.write("seed")
    sink.flush()

    # 用不共享删除权限的句柄占住 `.1`：本进程的 rename 也会得到 sharing violation.
    archive = path.with_name(path.name + ".1")
    archive.write_bytes(b"occupied")
    holder = archive.open("rb")
    try:
        lines = [f"record-{index:03d} " + "x" * 40 for index in range(60)]
        for line in lines:
            sink.write(line)
        sink.flush()
        sink.close()
        # 注入必须真的生效：被占住的 `.1` 既不能被移走，也不能被覆盖.
        # 如果 CPython 的句柄意外允许删除共享，这里会失败并提示注入失效.
        assert archive.read_bytes() == b"occupied"
    finally:
        holder.close()

    collected = _collect_lines(tmp_path, path.name)
    for line in lines:
        assert collected.count(line) == 1, line
