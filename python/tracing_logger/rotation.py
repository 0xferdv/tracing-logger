#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : rotation.py
# @Time   : 2026/11/26

"""轮转策略.

提供按大小、按时间和组合轮转. 策略只计算是否切换、归档路径和保留计划,
实际的 rename/unlink/压缩由输出目标执行.
"""

from __future__ import annotations

import datetime
import math
import re
import time
from abc import ABC, abstractmethod
from collections.abc import Sequence
from pathlib import Path
from typing import Final

from tracing_logger.config import BOUNDARY_WHEN, LoggerConfig

# 各粒度的秒数与归档后缀; 后缀沿用既有命名, 历史清理脚本才能识别.
_UNIT_SECONDS: Final[dict[str, int]] = {"S": 1, "M": 60, "H": 3600, "D": 86_400}
_SUFFIX_BY_WHEN: Final[dict[str, str]] = {
    "S": "%Y-%m-%d_%H-%M-%S",
    "M": "%Y-%m-%d_%H-%M",
    "H": "%Y-%m-%d_%H",
    "D": "%Y-%m-%d",
    "MIDNIGHT": "%Y-%m-%d",
}
_WEEK_SUFFIX: Final[str] = "%Y-%m-%d"

# 归档名里"时间戳"部分的匹配规则(自己写过的才认, 免得误删同目录别人的文件).
_ARCHIVE_RE_BY_WHEN: Final[dict[str, re.Pattern[str]]] = {
    "S": re.compile(r"^\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}$", re.ASCII),
    "M": re.compile(r"^\d{4}-\d{2}-\d{2}_\d{2}-\d{2}$", re.ASCII),
    "H": re.compile(r"^\d{4}-\d{2}-\d{2}_\d{2}$", re.ASCII),
    "D": re.compile(r"^\d{4}-\d{2}-\d{2}$", re.ASCII),
    "MIDNIGHT": re.compile(r"^\d{4}-\d{2}-\d{2}$", re.ASCII),
}
_WEEK_RE: Final[re.Pattern[str]] = re.compile(r"^\d{4}-\d{2}-\d{2}$", re.ASCII)

# 大小轮转归档名的后缀, 如 `.7`.
_SIZE_SUFFIX_RE: Final[re.Pattern[str]] = re.compile(r"^\.([1-9]\d*)$", re.ASCII)

# 归档可选的压缩后缀; 轮转扫描/编号必须忽略它, 否则压缩后的归档认不出来.
_COMPRESSION_SUFFIXES: Final[tuple[str, ...]] = (".gz", ".zst", ".lz4")


def _strip_compression(name: str) -> str:
    """去掉归档名的压缩后缀(`app.log.1.zst` -> `app.log.1`)."""
    for suffix in _COMPRESSION_SUFFIXES:
        if name.endswith(suffix):
            return name[: -len(suffix)]
    return name


# 历史版本留下的归档名, 如 `.1.1` / `.7.1`: 每次轮转都往文件名后面再追加一个 `.1`.
# 新编号规则认不出它们, 不处理就会永远留在目录里; 也不能并进 `archives()` 参与上移,
# 否则会与新的 `<file>.<n>` 撞名.
_LEGACY_SIZE_SUFFIX_RE: Final[re.Pattern[str]] = re.compile(r"^\.[1-9]\d*\.1$", re.ASCII)


class Rotation(ABC):
    """轮转策略抽象接口.

    Note:
        与 `compression` 同用时, 压缩后的文件名是 `archive_steps()` 返回目标再加
        `.gz` / `.zst` / `.lz4`.自定义策略的 `archives()` / `stale()` 必须把压缩后缀
        算进去, 否则 `keep` 清理看不到压缩归档.
    """

    @abstractmethod
    def should_rollover(self, *, size: int, now: float) -> bool:
        """当前文件是否该切了.

        Args:
            size (int): 当前文件字节数.
            now (float): 当前时间戳(便于测试注入).

        Returns:
            bool: 该切为 True.
        """
        ...

    @abstractmethod
    def on_open(self, started_at: float) -> None:
        """文件已存在时, 用它的 mtime 续算下一次边界.

        Args:
            started_at (float): 现有文件的最后修改时间戳.

        Returns:
            None: 无返回值.
        """
        ...

    @abstractmethod
    def archive_steps(self, file_path: Path) -> list[tuple[Path, Path]]:
        """归档的改名计划, 按列表顺序执行.

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[tuple[Path, Path]]: `(原路径, 新路径)` 列表.
        """
        ...

    @abstractmethod
    def stale(self, file_path: Path, existing: Sequence[Path]) -> list[Path]:
        """从现有归档里挑出该删的(最旧的超量部分).

        Args:
            file_path (Path): 当前日志文件.
            existing (Sequence[Path]): 目录里已存在的归档文件.

        Returns:
            list[Path]: 待删除的归档路径.
        """
        ...

    @abstractmethod
    def archives(self, file_path: Path) -> list[Path]:
        """列出目录里属于该文件、且像本策略写出来的归档.

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[Path]: 归档路径列表.
        """
        ...

    def shifts_archives(self) -> bool:
        """`archive_steps()` 是否会移动已有归档.

        纯时间轮转每次写到新的时间戳文件名, 不会碰旧归档, 因此压缩可以在后台继续;
        大小轮转要整体上移 `.1/.2`, 必须先等压缩完成. 自定义策略默认按 True 处理(保守).

        Returns:
            bool: 需要先等压缩完成再轮转为 True.
        """
        return True

    def reanchor(self, started_at: float) -> None:
        """活动文件被其他进程轮转后, 按新文件 mtime 重算时间边界.

        Args:
            started_at (float): 新活动文件的最后修改时间戳.

        Returns:
            None: 无返回值.

        Note:
            默认空实现: 只有持有绝对时间表的策略 (时间/组合) 需要重锚;
            自定义策略可覆盖. 这与 `on_open` 的"只锚定一次"不同 ——
            重锚只应发生在检测到文件身份变化时.
        """
        del started_at

    @abstractmethod
    def advance(self, now: float) -> None:
        """切完之后更新内部的时间安排(纯大小策略什么都不用做).

        Args:
            now (float): 切发生的时刻.

        Returns:
            None: 无返回值.
        """
        ...


class SizeRotation(Rotation):
    """按大小轮转: 超过上限就切, 归档 `.1` 最新、数字越大越旧."""

    def __init__(self, *, max_bytes: int, keep: int) -> None:
        """记录大小上限与保留份数.

        Args:
            max_bytes (int): 单文件字节上限, 必须 > 0.
            keep (int): 保留份数, 必须 > 0.

        Raises:
            ValueError: 参数不是正整数.
        """
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes <= 0:
            raise ValueError(f"max_bytes must be a positive integer, got {max_bytes!r}")
        if isinstance(keep, bool) or not isinstance(keep, int) or keep <= 0:  # type: ignore[redundant-expr]
            raise ValueError(f"keep must be a positive integer, got {keep!r}")
        self.max_bytes = max_bytes
        self.keep = keep

    def should_rollover(self, *, size: int, now: float) -> bool:
        """大小达到上限就切(不看时间).

        Args:
            size (int): 当前文件字节数.
            now (float): 当前时间戳(本策略忽略).

        Returns:
            bool: 达到上限为 True.
        """
        del now  # 接口统一, 这里用不上
        return size >= self.max_bytes

    def on_open(self, started_at: float) -> None:
        """纯大小策略不依赖文件时间, 空实现(接口统一).

        Args:
            started_at (float): 现有文件 mtime(忽略).

        Returns:
            None: 无返回值.
        """
        del self, started_at

    def archive_steps(self, file_path: Path) -> list[tuple[Path, Path]]:
        """把已有归档整体上移一位, 再把当前文件变成 `.1`.

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[tuple[Path, Path]]: `(原路径, 新路径)` 列表.

        Note:
            顺序很重要: 从最大的序号往下移, 否则会自己覆盖自己.
        """
        steps: list[tuple[Path, Path]] = []
        for archive in reversed(self.archives(file_path)):
            number = self._index_of(archive)
            if number is None:
                continue
            suffix = next((item for item in _COMPRESSION_SUFFIXES if archive.name.endswith(item)), "")
            steps.append((archive, archive.with_name(f"{file_path.name}.{number + 1}{suffix}")))
        # 最后一步才是"当前文件 -> .1" —— 少了它等于每次轮转什么都不归档
        # （文件一直原地追加）.
        steps.append((file_path, file_path.with_name(f"{file_path.name}.1")))
        return steps

    def stale(self, file_path: Path, existing: Sequence[Path]) -> list[Path]:
        """按序号排序, 保留最新的 `keep` 份, 返回该删的(数字最大的最旧).

        Args:
            file_path (Path): 当前日志文件.
            existing (Sequence[Path]): 目录中已有归档.

        Returns:
            list[Path]: 待删除归档.

        Note:
            历史版本留下的 `<file>.<n>.1` 归档也算进 `keep` 配额: 新编号占满配额时全部删除;
            还有空位时按 mtime 保留最新的几份, 其余删除 —— 它们一定比新编号的归档旧.
        """
        indexed = [(self._index_of(item), item) for item in existing]
        valid = [(number, path) for number, path in indexed if number is not None]
        valid.sort(key=lambda pair: pair[0])  # `.1` 最新, 数字越大越旧
        survivors = valid[: self.keep]
        stale = [path for number, path in valid[self.keep :]]
        slots = max(self.keep - len(survivors), 0)
        legacy = sorted(self._legacy_scan(file_path), key=self._mtime, reverse=True)
        stale.extend(legacy[slots:])
        return stale

    def archives(self, file_path: Path) -> list[Path]:
        """列出目录里属于该文件的归档(按序号升序).

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[Path]: 归档路径列表; 目录不存在时为空.
        """
        return sorted(
            self._scan(file_path),
            key=lambda item: self._index_of(item) or 0,
        )

    def advance(self, now: float) -> None:
        """纯大小策略没有时间安排, 空实现(接口统一).

        Args:
            now (float): 切发生时刻(忽略).

        Returns:
            None: 无返回值.
        """
        del self, now

    @staticmethod
    def _scan(file_path: Path) -> list[Path]:
        """扫目录, 返回匹配 `<file>.<n>` 的文件."""
        directory = file_path.parent
        if not directory.exists():
            return []
        prefix = file_path.name + "."
        found: list[Path] = []
        for candidate in directory.iterdir():
            if not candidate.name.startswith(prefix):
                continue
            if not candidate.is_file():
                continue
            # 注意切片要保留点: 匹配的是 `.1` 这种后缀, 不是裸数字.
            rest = _strip_compression(candidate.name[len(file_path.name) :])
            if _SIZE_SUFFIX_RE.match(rest):
                found.append(candidate)
        return found

    @staticmethod
    def _legacy_scan(file_path: Path) -> list[Path]:
        """扫目录, 返回历史版本写的 `<file>.<n>.1` 归档."""
        directory = file_path.parent
        if not directory.exists():
            return []
        prefix = file_path.name + "."
        found: list[Path] = []
        for candidate in directory.iterdir():
            if not candidate.is_file():
                continue
            rest = _strip_compression(candidate.name[len(file_path.name) :])
            if candidate.name.startswith(prefix) and _LEGACY_SIZE_SUFFIX_RE.match(rest):
                found.append(candidate)
        return found

    @staticmethod
    def _mtime(path: Path) -> float:
        """取修改时间; 文件刚被别的进程删掉时按最旧处理."""
        try:
            return path.stat().st_mtime
        except OSError:
            return 0.0

    @staticmethod
    def _index_of(path: Path) -> int | None:
        """取归档序号; 不是本策略写的归档返回 None."""
        stem = _strip_compression(path.name).rsplit(".", 1)
        if len(stem) != 2:
            return None
        matched = _SIZE_SUFFIX_RE.match(f".{stem[1]}")
        return int(matched.group(1)) if matched else None


class TimeRotation(Rotation):
    """按时间轮转: 到达下一个边界就切, 归档名带间隔起点时间."""

    def __init__(
        self,
        when: str,
        *,
        interval: int = 1,
        at_time: datetime.time | None = None,
        utc: bool = False,
        keep: int = 3,
        started_at: float | None = None,
    ) -> None:
        """计算第一次的切换时刻.

        Args:
            when (str): 归一化后的粒度(`S/M/H/D/MIDNIGHT/W0..W6`).
            interval (int, optional): 粒度倍数, 默认 1.
            at_time (datetime.time | None, optional): MIDNIGHT/周模式下的触发时刻.
            utc (bool, optional): 是否按 UTC 计算.
            keep (int, optional): 保留份数.
            started_at (float | None, optional): 以这个时间作为"起点"算首个边界;
                不传则用当前时间(落盘侧传文件的 mtime, 这样重启后不会重置安排).

        Raises:
            ValueError: 粒度不在白名单里.
        """
        if not isinstance(when, str):
            raise ValueError(f"when must be a string, got {type(when).__name__}")
        if isinstance(interval, bool) or not isinstance(interval, int) or interval <= 0:  # type: ignore[redundant-expr]
            raise ValueError(f"interval must be a positive integer, got {interval!r}")
        if isinstance(keep, bool) or not isinstance(keep, int) or keep <= 0:  # type: ignore[redundant-expr]
            raise ValueError(f"keep must be a positive integer, got {keep!r}")
        if at_time is not None and not isinstance(at_time, datetime.time):
            raise ValueError(
                f"at_time must be datetime.time, got {type(at_time).__name__}"
            )
        if not isinstance(utc, bool):
            raise ValueError(f"utc must be a bool, got {type(utc).__name__}")
        if started_at is not None and (
            isinstance(started_at, bool) or not isinstance(started_at, (int, float))
        ):
            raise ValueError(
                f"started_at must be a number, got {type(started_at).__name__}"
            )
        if started_at is not None and not math.isfinite(started_at):
            raise ValueError("started_at must be finite")
        if when not in _UNIT_SECONDS and when not in BOUNDARY_WHEN:
            raise ValueError(f"unsupported rotation granularity: {when!r}")
        if when in BOUNDARY_WHEN and interval != 1:
            # compute_rollover 的边界分支不读 interval;
            # 静默忽略会让"每两天/每两周"变成每天/每周.
            raise ValueError(
                "MIDNIGHT/W* interval must be 1; "
                "use when='D' + interval for day/week multiples, "
                f"got {interval}",
            )
        self.when = when
        self.interval = interval
        self.at_time = at_time
        self.utc = utc
        self.keep = keep
        self._anchored = started_at is not None
        # 显式 started_at 表示调用方要求固定边界（测试/迁移场景）;
        # 原生 sink 不接受初始 rollover_at, 这类实例必须走 Python 实现,
        # 否则 encoding/color 会悄悄改变边界计算.
        self._explicit_start = started_at is not None
        self._step = self._step_seconds(when, interval)
        self._weekday = int(when[1]) if when.startswith("W") else None
        self._suffix = _WEEK_SUFFIX if self._weekday is not None else _SUFFIX_BY_WHEN[when]
        self._matcher = _WEEK_RE if self._weekday is not None else _ARCHIVE_RE_BY_WHEN[when]
        self.rollover_at = self.compute_rollover(time.time() if started_at is None else started_at)

    def should_rollover(self, *, size: int, now: float) -> bool:
        """到达切换时刻就切(不看大小).

        Args:
            size (int): 当前文件字节数(忽略).
            now (float): 当前时间戳.

        Returns:
            bool: 到达切换时刻为 True.
        """
        del size  # 接口统一, 这里用不上
        return now >= self.rollover_at

    def on_open(self, started_at: float) -> None:
        """文件已存在时, 以它的 mtime 续算下次边界(重启不重置轮转安排).

        Args:
            started_at (float): 现有文件的最后修改时间戳.
        """
        if self._anchored or started_at <= 0:
            return
        self._anchored = True
        self.rollover_at = self.compute_rollover(started_at)

    def reanchor(self, started_at: float) -> None:
        """按新活动文件的 mtime 重算下一次边界(外部轮转后).

        Args:
            started_at (float): 新活动文件的最后修改时间戳; `<= 0` 表示不可用.

        Note:
            多进程写同一路径时, 输掉轮转竞争的进程只能看到 inode 变化;
            不重锚会让 `rollover_at` 永久停在过去, 每批都重试并失败.
            起点取"新文件 mtime 与当前时间中的较大者", 保证计划落在未来;
            mtime 恰好落在边界上时再推一秒, 避免下一批立即触发.
        """
        now = time.time()
        base = max(started_at, now) if started_at > 0 else now
        next_at = self.compute_rollover(base)
        if next_at <= now:
            next_at = self.compute_rollover(now + 1.0)
        self._anchored = True
        self.rollover_at = next_at

    def archive_steps(self, file_path: Path) -> list[tuple[Path, Path]]:
        """归档到"间隔起点时间"对应的名字.

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[tuple[Path, Path]]: 单步改名计划.

        Note:
            用间隔起点而不是"切的那一刻": 10 点这一小时的日志就应该落在 `.2026-10-10_10`,
            不会因为切得晚了一分钟就叫成 11 点.
        """
        start = self._interval_start(self.rollover_at)
        return [(file_path, file_path.with_name(f"{file_path.name}.{self._format(start)}"))]

    def stale(self, file_path: Path, existing: Sequence[Path]) -> list[Path]:
        """按归档名里的时间排序, 删掉最旧的超量部分.

        Args:
            file_path (Path): 当前日志文件.
            existing (Sequence[Path]): 目录中已有归档.

        Returns:
            list[Path]: 待删除归档.

        Note:
            归档名带时间戳, 清理必须显式按解析出的时间排序; 目录遍历顺序不等于新旧顺序.
        """
        stamped = [(self._parse(item), item) for item in existing]
        valid = [(moment, path) for moment, path in stamped if moment is not None]
        valid.sort(key=lambda pair: pair[0], reverse=True)  # 从新到旧
        return [path for moment, path in valid[self.keep :]]

    def archives(self, file_path: Path) -> list[Path]:
        """列出目录里属于该文件、且名字像本策略归档的文件.

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[Path]: 归档路径; 目录不存在时为空.
        """
        directory = file_path.parent
        if not directory.exists():
            return []
        prefix = file_path.name + "."
        found: list[Path] = []
        for candidate in directory.iterdir():
            if not candidate.is_file():
                continue
            name = candidate.name
            if not name.startswith(prefix):
                continue
            rest = _strip_compression(name[len(prefix) :])
            if self._matcher.match(rest):
                found.append(candidate)
        return found

    def shifts_archives(self) -> bool:
        """时间归档用新时间戳命名, 不需要移动旧归档.

        Returns:
            bool: 固定为 False.
        """
        return False

    def advance(self, now: float) -> None:
        """切完之后算出下一次的切换时刻(含 DST 校正).

        Args:
            now (float): 本次切换时刻.

        Returns:
            None: 无返回值.
        """
        # 组合轮转中由“大小”触发时, 落盘侧也会调用 advance(now).现在还没到边界时
        # 重排计划会把下一次时间轮转推后一个完整 step; 大小轮转更频繁时, 时间轮转就
        # 永远不会触发.只有真正越过边界才允许重排.
        if now < self.rollover_at:
            return
        next_at = self.compute_rollover(now)
        if next_at <= now:
            # 极端时钟回拨时仍保证严格未来；不能再按固定 step 累加，否则 DST
            # 切换日会再次偏离本地墙钟边界.
            next_at = self.compute_rollover(now + 1.0)
        self.rollover_at = next_at

    def compute_rollover(self, current: float) -> float:
        """算出"当前时间之后的下一个边界".

        Args:
            current (float): 起始时间戳.

        Returns:
            float: 下一个切换时刻的时间戳.

        Note:
            非边界粒度(S/M/H/D)就是"当前 + 间隔"; `MIDNIGHT` / `W*` 要先对齐到当天/当周的目标
            时刻, 并处理"今天已经过了那个时刻"的情况 —— 这段逻辑与 stdlib 的
            `TimedRotatingFileHandler.computeRollover` 同源.
        """
        return self._compute_rollover(current, None)

    def _compute_rollover(
        self, current: float, tzinfo: datetime.tzinfo | None
    ) -> float:
        """按本地墙钟计算边界；`tzinfo` 仅供确定性时区测试注入.

        参数：`current` 是起始时间戳；`tzinfo` 为 `None` 时使用进程本地时区.
        返回：严格晚于 `current` 的下一边界时间戳.
        原因：DST 切换日的 00:00 相隔 23/25 小时，直接加减 86400 会早切或晚切一小时.
        """
        if self.when not in BOUNDARY_WHEN:
            return current + self._step
        at_time = self.at_time or datetime.time(0, 0, 0)
        if self.utc:
            moment = datetime.datetime.fromtimestamp(current, datetime.UTC)
            candidate = datetime.datetime.combine(moment.date(), at_time, datetime.UTC)
            if self._weekday is not None:
                days = (self._weekday - moment.weekday()) % 7
                if days == 0 and candidate.timestamp() <= current:
                    days = 7
                candidate += datetime.timedelta(days=days)
            elif candidate.timestamp() <= current:
                candidate += datetime.timedelta(days=1)
            return candidate.timestamp()

        if tzinfo is None:
            moment = datetime.datetime.fromtimestamp(current)

            def boundary_for(day: datetime.date) -> float:
                return datetime.datetime.combine(day, at_time).timestamp()

        else:
            moment = datetime.datetime.fromtimestamp(current, tzinfo)

            def boundary_for(day: datetime.date) -> float:
                return datetime.datetime.combine(day, at_time, tzinfo).timestamp()

        candidate_at = boundary_for(moment.date())
        days = 0
        if self._weekday is not None:
            days = (self._weekday - moment.weekday()) % 7
            if days == 0 and candidate_at <= current:
                days = 7
        if candidate_at > current:
            return boundary_for(moment.date() + datetime.timedelta(days=days))
        if self._weekday is None:
            return boundary_for(moment.date() + datetime.timedelta(days=1))
        return boundary_for(moment.date() + datetime.timedelta(days=days))

    def _interval_start(self, rollover_at: float) -> float:
        """该区间开始的时间戳(用于归档命名)."""
        if self.when not in BOUNDARY_WHEN or self.utc:
            return rollover_at - self._step
        # MIDNIGHT/W* 是墙钟边界：夏令时切换日的间隔是 23/25 小时，直接减 step 会把
        # 春季归档标成前一天、S/M/H 差一小时.按本地日期回退一天/一周再定位 at_time.
        moment = datetime.datetime.fromtimestamp(rollover_at)
        days = 7 if self._weekday is not None else 1
        previous_date = moment.date() - datetime.timedelta(days=days)
        at_time = self.at_time or datetime.time(0, 0, 0)
        previous = datetime.datetime.combine(previous_date, at_time)
        return time.mktime(previous.timetuple())

    def _format(self, stamp: float) -> str:
        """按粒度格式化时间戳."""
        return time.strftime(self._suffix, time.gmtime(stamp) if self.utc else time.localtime(stamp))

    def _parse(self, path: Path) -> float | None:
        """解析归档名里的时间戳; 解析不出返回 None."""
        prefix = _strip_compression(path.name).rsplit(".", 1)
        if len(prefix) != 2:
            return None
        try:
            parsed = datetime.datetime.strptime(prefix[1], self._suffix)
        except ValueError:
            return None
        if self.utc:
            return parsed.replace(tzinfo=datetime.UTC).timestamp()
        return parsed.timestamp()

    @staticmethod
    def _step_seconds(when: str, interval: int) -> int:
        """粒度 + 倍数换算成秒(周是 7 天)."""
        if when.startswith("W"):
            return 86_400 * 7 * interval
        unit = _UNIT_SECONDS.get(when, 86_400)  # MIDNIGHT 按天
        return unit * interval


def build_rotation(config: LoggerConfig) -> Rotation | None:
    """按配置初始化轮转策略.

    时间与大小可以同时给: 谁先满足谁先切(落盘侧会按顺序问两个策略).

    Args:
        config (LoggerConfig): 日志配置(只读轮转相关字段).

    Returns:
        Rotation | None: 需要的策略; 两者都没配时返回 None(单文件追加).

    Example:
        ```
        build_rotation(LoggerConfig(when="D", keep=7))                  # 只按天
        build_rotation(LoggerConfig(when=None, max_bytes=10 << 20))     # 只按大小
        ```
    """
    rotations: list[Rotation] = []
    if config.when is not None:
        rotations.append(
            TimeRotation(
                config.when,
                interval=config.interval,
                at_time=config.at_time,
                utc=config.utc,
                keep=config.keep,
            ),
        )
    if config.max_bytes is not None:
        rotations.append(SizeRotation(max_bytes=config.max_bytes, keep=config.keep))
    if not rotations:
        return None
    if len(rotations) == 1:
        return rotations[0]
    return _CompositeRotation(rotations, keep=config.keep)


class _CompositeRotation(Rotation):
    """把多个策略合成一个: 任一满足就切, 命名与推进交给触发的那一个.

    `should_rollover` 与 `archive_steps` 必须成对、紧接着调用(落盘侧就是这么用的) ——
    前者记下"这次是谁触发的", 后者据此决定归档怎么命名:
    时间触发 → 归档名带时间戳; 大小触发 → 归档名按 `.1/.2` 上移.
    """

    def __init__(self, rotations: list[Rotation], *, keep: int | None = None) -> None:
        """保存子策略.

        Args:
            rotations (list[Rotation]): 至少一个子策略.
            keep (int | None): 组合后的总归档配额；不传时取子策略的 keep.

        Raises:
            ValueError: 列表为空，或 keep 不是正整数.
        """
        if not rotations:
            raise ValueError(
                "_CompositeRotation requires at least one child rotation"
            )
        if keep is None:
            keep = min(
                (getattr(item, "keep", 3) for item in rotations),
                default=3,
            )
        if isinstance(keep, bool) or not isinstance(keep, int) or keep <= 0:
            raise ValueError(f"keep must be a positive integer, got {keep!r}")
        self.rotations = rotations
        self.keep = keep
        self._triggered: Rotation | None = None

    def should_rollover(self, *, size: int, now: float) -> bool:
        """任一策略满足就切, 并记下是谁触发的.

        Args:
            size (int): 当前文件字节数.
            now (float): 当前时间戳.

        Returns:
            bool: 任一子策略要求切换为 True.
        """
        for item in self.rotations:
            if item.should_rollover(size=size, now=now):
                self._triggered = item
                return True
        self._triggered = None
        return False

    def on_open(self, started_at: float) -> None:
        """把"文件已存在"的锚点转给所有子策略(大小策略是空操作).

        Args:
            started_at (float): 现有文件 mtime.

        Returns:
            None: 无返回值.
        """
        for item in self.rotations:
            item.on_open(started_at)

    def reanchor(self, started_at: float) -> None:
        """外部轮转后把重锚转给所有子策略(大小策略是空操作).

        Args:
            started_at (float): 新活动文件的最后修改时间戳.

        Returns:
            None: 无返回值.
        """
        for item in self.rotations:
            item.reanchor(started_at)

    def archive_steps(self, file_path: Path) -> list[tuple[Path, Path]]:
        """用触发者自己的命名规则.

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[tuple[Path, Path]]: 改名计划.
        """
        trigger = self._triggered or self.rotations[0]
        return trigger.archive_steps(file_path)

    def stale(self, file_path: Path, existing: Sequence[Path]) -> list[Path]:
        """按组合总配额清理，而不是让每个子策略各保留一份 keep.

        Args:
            file_path (Path): 当前日志文件.
            existing (Sequence[Path]): 目录中已有归档.

        Returns:
            list[Path]: 待删除归档.
        """
        candidates: set[Path] = set(existing)
        for item in self.rotations:
            legacy_scan = getattr(item, "_legacy_scan", None)
            if callable(legacy_scan):
                candidates.update(legacy_scan(file_path))

        def logical_stamp(path: Path) -> float:
            """时间戳命名按解析出的时刻排序; 解析失败(大小命名)退回 mtime."""
            for item in self.rotations:
                if isinstance(item, TimeRotation):
                    moment = item._parse(path)
                    if moment is not None:
                        return moment
            return SizeRotation._mtime(path)

        ordered = sorted(candidates, key=logical_stamp, reverse=True)
        return ordered[self.keep :]

    def shifts_archives(self) -> bool:
        """看这次触发的是时间还是大小策略; 时间触发不需要移动旧归档.

        Returns:
            bool: 需要移动旧归档为 True.
        """
        trigger = self._triggered or self.rotations[0]
        return not isinstance(trigger, TimeRotation)

    def advance(self, now: float) -> None:
        """把各策略的时间安排往前推(大小策略是空操作).

        Args:
            now (float): 本次切换时刻.

        Returns:
            None: 无返回值.
        """
        # 大小触发时不能顺带推进时间策略: 否则每次大小轮转都会重置下一次时间边界,
        # 大小轮转比时间粒度更频繁时时间轮转永远不会触发.
        if isinstance(self._triggered, SizeRotation):
            return
        for item in self.rotations:
            item.advance(now)

    def archives(self, file_path: Path) -> list[Path]:
        """列出所有策略认得的归档(去重).

        Args:
            file_path (Path): 当前日志文件.

        Returns:
            list[Path]: 归档路径.
        """
        found: list[Path] = []
        seen: set[Path] = set()
        for item in self.rotations:
            for path in item.archives(file_path):
                if path not in seen:
                    seen.add(path)
                    found.append(path)
        return found


__all__ = ("Rotation", "SizeRotation", "TimeRotation", "build_rotation")
