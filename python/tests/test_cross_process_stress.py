"""多进程共享同一日志文件的可靠性压测.

评审把“跨进程协调只覆盖本库写者、缺少持续压测”列为结构性问题。
这个用例让 3 个独立进程同时对同一个日志文件做“写入 + 大小轮转 + gzip 压缩”，
最后按 tag 统计每个进程的 300 行是否一条不少.

只依赖公共 API，且不启用 instance_lock：这正是设计允许的多写者模式
（跨进程 `.wlock` 协调）。
"""

from __future__ import annotations

import gzip
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

_CHILD_SCRIPT = r"""
import sys
from pathlib import Path

import tracing_logger as tl

path = Path(sys.argv[1])
tag = sys.argv[2]
config = tl.LoggerConfig(
    base_path=path.parent,
    name=tag,
    files=False,
    console=False,
    when=None,
    fmt="%(message)s",
    sinks=(
        tl.FileSink(
            path,
            rotation=tl.SizeRotation(max_bytes=16384, keep=200),
            compression="gzip",
            flush_each=False,
        ),
    ),
)
tl.setup_logging(config)
log = tl.get_logger(tag)
for index in range(300):
    log.info("%s-%04d %s", tag, index, "x" * 60)
ok = log.flush(timeout=60)
tl.shutdown(timeout=60)
print("OK" if ok else "FLUSH-FAILED")
"""


def _read_payload(path: Path) -> str:
    if path.name.endswith(".gz"):
        return gzip.decompress(path.read_bytes()).decode("utf-8")
    return path.read_text(encoding="utf-8")


def _collect_lines(directory: Path, stem: str) -> list[str]:
    lines: list[str] = []
    for candidate in sorted(directory.iterdir()):
        if not candidate.is_file() or not candidate.name.startswith(stem):
            continue
        # 压缩临时文件是半成品，不参与计数；调用方会单独断言它们不存在.
        if ".purging" in candidate.name or candidate.name.endswith(".tmp"):
            continue
        lines.extend(_read_payload(candidate).splitlines())
    return lines


def test_three_processes_share_rotation_without_losing_records(tmp_path):
    """多进程并发轮转/压缩后，每个进程的记录数必须完整."""
    path = tmp_path / "stress.log"
    tags = ["proc-a", "proc-b", "proc-c"]

    env = dict(os.environ)
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = (
        str(_PACKAGE_ROOT)
        if not existing
        else str(_PACKAGE_ROOT) + os.pathsep + existing
    )
    children = [
        subprocess.Popen(
            [sys.executable, "-c", _CHILD_SCRIPT, str(path), tag],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for tag in tags
    ]
    try:
        for child in children:
            stdout, stderr = child.communicate(timeout=180)
            assert child.returncode == 0, stderr
            assert "OK" in stdout, (stdout, stderr)
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()

    lines = _collect_lines(tmp_path, path.name)
    files = sorted(candidate.name for candidate in tmp_path.iterdir() if candidate.is_file())
    # 三个子进程都已 shutdown：不允许还留着压缩临时文件，否则计数就不可信.
    transient = [name for name in files if ".purging" in name or name.endswith(".tmp")]
    assert not transient, transient
    # 旁路锁只能属于活动日志路径. 若出现 `.stress.log.1.wlock` / `.alock`，
    # 说明某个进程在轮转改名期间解析了叶文件，拿到了归档名的锁，
    # 此后与所有其他写者不再互斥（这正是曾经整段丢归档的根因）.
    sidecars = [name for name in files if name.endswith((".wlock", ".alock"))]
    assert sorted(sidecars) == [".stress.log.alock", ".stress.log.wlock"], sidecars
    for tag in tags:
        own = [line for line in lines if tag in line]
        assert len(own) == 300, (tag, len(own), len(lines), files)


_TIME_CHILD_SCRIPT = r"""
import sys
import time
from pathlib import Path

import tracing_logger as tl

path = Path(sys.argv[1])
tag = sys.argv[2]
seconds = float(sys.argv[3])
sink = tl.FileSink(path, rotation=tl.TimeRotation("S", keep=60), flush_each=False)
config = tl.LoggerConfig(
    base_path=path.parent,
    name=tag,
    files=False,
    console=False,
    when=None,
    fmt="%(message)s",
    sinks=(sink,),
)
tl.setup_logging(config)
log = tl.get_logger(tag)
deadline = time.time() + seconds
index = 0
while time.time() < deadline:
    log.info("%s-%05d", tag, index)
    index += 1
    time.sleep(0.01)
ok = log.flush(timeout=30)
sink_ok = tl.shutdown(timeout=30)
native = sink._native  # noqa: SLF001 - 压测需要读取轮转错误计数
errors = native.rollover_errors if native is not None else -1
print(f"{'OK' if ok and sink_ok else 'FAILED'} {index} {sink.rollover_count} {errors}")
"""


def test_two_processes_share_time_rotation_and_converge(tmp_path):
    """两个进程同时按秒轮转同一文件：不丢记录、归档名单调、无轮转错误.

    这是 P0-1 的回归用例。修复前，输掉轮转竞争的进程时间表永久停在过去，
    每秒都会尝试一次已存在的目标（`rollover_errors` 持续增长），且归档时间戳
    不再前进；修复后它按新活动文件重新锚定，冲突不再计为错误。
    """
    path = tmp_path / "stress-time.log"
    tags = ["time-a", "time-b"]
    env = dict(os.environ)
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = (
        str(_PACKAGE_ROOT)
        if not existing
        else str(_PACKAGE_ROOT) + os.pathsep + existing
    )
    children = [
        subprocess.Popen(
            [sys.executable, "-c", _TIME_CHILD_SCRIPT, str(path), tag, "4"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for tag in tags
    ]
    reported: dict[str, tuple[int, int, int]] = {}
    try:
        for tag, child in zip(tags, children):
            stdout, stderr = child.communicate(timeout=180)
            assert child.returncode == 0, stderr
            line = next(
                (item for item in stdout.splitlines() if item.startswith(("OK", "FAILED"))),
                None,
            )
            assert line is not None, (stdout, stderr)
            status, written, rollovers, errors = line.split()
            assert status == "OK", (stdout, stderr)
            reported[tag] = (int(written), int(rollovers), int(errors))
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()

    lines = _collect_lines(tmp_path, path.name)
    for tag in tags:
        assert len([line for line in lines if tag in line]) == reported[tag][0], tag
        # 冲突被正确视为“对方已完成本次轮转”，不应累计成轮转错误.
        assert reported[tag][2] == 0, (tag, reported[tag])

    stamps = []
    for candidate in tmp_path.iterdir():
        if not candidate.is_file():
            continue
        if candidate.name.startswith(path.name + ".") and not candidate.name.endswith(
            (".wlock", ".alock")
        ):
            suffix = candidate.name[len(path.name) + 1 :]
            stamps.append((datetime.strptime(suffix, "%Y-%m-%d_%H-%M-%S"), candidate))
    # 同一秒只能有一个归档（另一个进程的 rename 必须被识别为已完成而不是覆盖）.
    assert len({stamp for stamp, _ in stamps}) == len(stamps), [name for _stamp, name in stamps]
    ordered = [stamp for stamp, _ in sorted(stamps)]
    assert ordered == sorted(ordered), ordered
    assert sum(item[1] for item in reported.values()) >= 2, reported
