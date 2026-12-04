"""时间轮转重锚与组合清理顺序的回归用例.

覆盖 P0-1（多进程时间轮转输家永不推进）、P1-5（组合 keep 按 mtime 排序）
与 P1-6（原生/Python 实现因 `started_at` 而行为不同）.
"""

from __future__ import annotations

import os
import sys
import time
import types
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl
from tracing_logger.rotation import SizeRotation, TimeRotation, _CompositeRotation
from tracing_logger.sink import FileSink, _PythonFileSink


@pytest.fixture(autouse=True)
def clean_logging():
    tl.shutdown(timeout=10)
    yield
    tl.shutdown(timeout=10)


def _python_sink(path: Path, rotation: TimeRotation) -> _PythonFileSink:
    """按 FileSink 的默认参数构造纯 Python 实现（测试直接观察轮转状态）."""
    return _PythonFileSink(
        path,
        rotation=rotation,
        encoding="utf-8",
        min_level=None,
        max_level=None,
        flush_each=True,
        buffer_size=64 * 1024,
        compression=None,
    )


def test_reanchor_moves_expired_schedule_into_future():
    """重锚必须把停在过去的计划推到未来，而不是沿用旧边界."""
    rotation = TimeRotation("S")
    rotation.rollover_at = time.time() - 5
    rotation.reanchor(time.time())
    assert rotation.rollover_at > time.time()


def test_sync_identity_change_reanchors(tmp_path, monkeypatch):
    """检测到句柄与路径身份不一致时，重开必须带上重锚标志."""
    path = tmp_path / "app.log"
    sink = _python_sink(path, TimeRotation("S"))
    try:
        sink.write("before")
        sink.rotation.rollover_at = time.time() - 1
        # 伪造“路径现在指向另一个 inode”，无需真的让第二个写入者改名；
        # Windows 上 Python 句柄没有 FILE_SHARE_DELETE，无法用两个 Python sink
        # 复现真实改名，但身份比较与重锚接线是同一段代码.
        monkeypatch.setattr(
            os,
            "fstat",
            # pytest 的捕获插件在 teardown 也会调用 os.fstat(...).st_size，
            # 替身必须保留该字段，否则失败会伪装成产品缺陷.
            lambda _fd: types.SimpleNamespace(
                st_dev=123_456_789, st_ino=987_654_321, st_size=0
            ),
        )
        sink._sync_with_disk_locked()  # noqa: SLF001 - 直接验证重开分支
        assert sink.rotation.rollover_at > time.time()
    finally:
        sink.close()


@pytest.mark.skipif(os.name != "posix", reason="Windows Python 句柄不允许 rename 打开中的文件")
def test_external_rotation_reanchors_the_loser(tmp_path):
    """另一个写入者完成轮转后，输家重新打开并推进计划，不再每秒重试."""
    path = tmp_path / "app.log"
    winner = _python_sink(path, TimeRotation("S"))
    loser = _python_sink(path, TimeRotation("S"))
    try:
        # 两个 sink 都先打开同一个 inode 并写入，随后再让两边的时间表同时过期，
        # 模拟“边界到达时两个进程都持有旧文件句柄”.
        winner.write("winner-open")
        loser.write("loser-open")
        winner.rotation.rollover_at = time.time() - 1
        loser.rotation.rollover_at = time.time() - 1
        winner.write("winner-roll")
        assert winner.rollover_count == 1
        archives = winner.rotation.archives(path)
        assert len(archives) == 1
        assert archives[0].read_text(encoding="utf-8").splitlines() == [
            "winner-open",
            "loser-open",
        ]

        before = time.time()
        loser.write("loser-after")
        # 重锚后的计划必须落在未来；记录写进新的活动文件，而不是第二个归档.
        assert loser.rotation.rollover_at > before
        assert loser.rollover_count == 0
        assert winner.rotation.archives(path) == archives
        assert path.read_text(encoding="utf-8").splitlines() == [
            "winner-roll",
            "loser-after",
        ]
    finally:
        winner.close()
        loser.close()


def test_time_target_exists_advances_instead_of_retrying(tmp_path):
    """时间命名的目标已存在时视为对方已完成轮转：推进计划，不计错误."""
    path = tmp_path / "app.log"
    rotation = TimeRotation("S")
    sink = _python_sink(path, rotation)
    try:
        sink.write("before")
        rotation.rollover_at = time.time() - 1
        target = rotation.archive_steps(path)[0][1]
        target.write_text("other writer's archive", encoding="utf-8")

        sink.rollover()

        assert rotation.rollover_at > time.time()
        assert sink.rollover_count == 0
        assert target.read_text(encoding="utf-8") == "other writer's archive"
        assert path.read_text(encoding="utf-8").splitlines() == ["before"]
    finally:
        sink.close()


def test_time_target_compressed_elsewhere_advances(tmp_path):
    """目标已被对方压缩成 `.gz` 时同样视为完成，不能生成跨间隔明文副本."""
    path = tmp_path / "app.log"
    rotation = TimeRotation("S")
    sink = _python_sink(path, rotation)
    try:
        sink.write("before")
        rotation.rollover_at = time.time() - 1
        target = rotation.archive_steps(path)[0][1]
        target.with_name(target.name + ".gz").write_bytes(b"compressed")

        sink.rollover()

        assert rotation.rollover_at > time.time()
        assert sink.rollover_count == 0
        assert not target.exists()
        assert path.read_text(encoding="utf-8").splitlines() == ["before"]
    finally:
        sink.close()


def test_explicit_started_at_forces_python_implementation(tmp_path):
    """调用方固定起点时必须走 Python 实现，encoding/color 不能改变边界语义."""
    explicit = TimeRotation("S", started_at=time.time() - 60)
    sink = FileSink(tmp_path / "explicit.log", rotation=explicit)
    try:
        assert sink._native is None
        assert sink._impl is not None
    finally:
        sink.close()

    automatic = FileSink(tmp_path / "automatic.log", rotation=TimeRotation("S"))
    try:
        assert automatic._native is not None
    finally:
        automatic.close()


def test_composite_cleanup_orders_time_archives_by_logical_stamp(tmp_path):
    """组合清理按归档名中的时间戳排序，mtime 被篡改也不会删错."""
    path = tmp_path / "app.log"
    rotation = _CompositeRotation(
        [TimeRotation("S", keep=2), SizeRotation(max_bytes=1024, keep=2)],
        keep=2,
    )
    older = tmp_path / "app.log.2026-01-01_00-00-00"
    newer = tmp_path / "app.log.2026-01-01_00-00-01"
    oldest = tmp_path / "app.log.2026-01-01_00-00-02"
    # 让逻辑上最新的归档拥有最旧的 mtime：按 mtime 排序会误删它.
    oldest.write_text("oldest-but-logically-newest", encoding="utf-8")
    older.write_text("older", encoding="utf-8")
    newer.write_text("newer", encoding="utf-8")
    now = time.time()
    older.touch()
    newer.touch()
    times = {older: now - 300, newer: now - 200, oldest: now - 900}
    for item, stamp in times.items():
        os.utime(item, (stamp, stamp))

    stale = rotation.stale(path, [older, newer, oldest])
    # 保留逻辑上最新的两份（newer、oldest），删除 older.
    assert stale == [older]


def test_composite_cleanup_uses_mtime_for_size_archives(tmp_path):
    """大小命名的归档没有逻辑时间，退回 mtime；混合候选仍能整体截断."""
    path = tmp_path / "app.log"
    rotation = _CompositeRotation(
        [TimeRotation("S", keep=3), SizeRotation(max_bytes=1024, keep=3)],
        keep=2,
    )
    stamped_old = tmp_path / "app.log.2026-01-01_00-00-00"
    stamped_new = tmp_path / "app.log.2026-12-03_00-00-00"
    numbered = tmp_path / "app.log.1"
    for item in (stamped_old, stamped_new, numbered):
        item.write_text(item.name, encoding="utf-8")
    now = time.time()
    os.utime(stamped_old, (now - 500, now - 500))
    os.utime(stamped_new, (now - 300, now - 300))
    os.utime(numbered, (now - 100, now - 100))

    # 顺序: numbered（mtime 最新） > stamped_new（12-03） > stamped_old（01-01）.
    assert rotation.stale(path, [stamped_old, stamped_new, numbered]) == [stamped_old]
