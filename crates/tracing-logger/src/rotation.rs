//! 轮转策略：何时切、归档叫什么、保留哪些.
//!
//! - 时间轮转：S/M/H/D/MIDNIGHT/W0..W6，支持 at_time、UTC 和本地 DST 修正；
//! - 大小轮转：`.1` 最新，向 `.N` 顺移，同时清理历史 `.N.1`；
//! - 组合轮转：时间或大小先到先切，`triggered` 记录本次由谁触发.
//!
//! 所有路径计算都使用同一套 `Path` 组件，避免字符串拼接在带点目录名/压缩后缀时
//! 误判归档序号.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use jiff::{
    civil::{Date, DateTime, Time},
    tz::{AmbiguousOffset, TimeZone},
    Span, Timestamp,
};

use crate::compress::{strip_suffix, with_extension};

/// 一天的秒数；
/// 时间轮转的最小换算单位.
const DAY_SECONDS: i64 = 86_400;

/// 把 Unix 秒与纳秒转换为 `jiff` 时间戳.
///
/// 参数：`seconds` 是 epoch 秒；`nanos` 是纳秒部分.
/// 返回：有效时间戳；超出 `jiff` 表示范围时为 `None`.
fn timestamp_from_parts(seconds: i64, nanos: i32) -> Option<Timestamp> {
    Timestamp::new(seconds, nanos).ok()
}

/// 时间轮转的内部粒度分类.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum TimeVariant {
    /// 每秒：`when="S"`.
    Second,
    /// 每分钟：`when="M"`.
    Minute,
    /// 每小时：`when="H"`.
    Hour,
    /// 每 N 天：`when="D"`.
    Day,
    /// 每天固定时刻：`when="MIDNIGHT"`（名字沿用标准库）.
    Midnight,
    /// 每周固定星期与时刻：`when="W0".."W6"`.
    Week,
}

impl TimeVariant {
    /// 解析粒度标签.
    ///
    /// 参数：`when` 是已去空白并转大写的配置值.
    /// 返回值：粒度与（仅 `W*`）星期号；
    /// 未知标签返回 `None`.
    fn parse(when: &str) -> Option<(Self, Option<u32>)> {
        Some(match when {
            "S" => (Self::Second, None),
            "M" => (Self::Minute, None),
            "H" => (Self::Hour, None),
            "D" => (Self::Day, None),
            "MIDNIGHT" => (Self::Midnight, None),
            other if other.starts_with('W') && other.len() == 2 => {
                let day = other[1..].parse::<u32>().ok()?;
                if day > 6 {
                    return None;
                }
                (Self::Week, Some(day))
            }
            _ => return None,
        })
    }

    /// 返回一个 `interval` 对应的秒数.
    ///
    /// 参数：`interval` 是粒度倍数.
    /// 返回值：秒数；
    /// 仅用于非边界粒度，边界粒度由日历计算.
    fn step_seconds(self, interval: i64) -> Option<i64> {
        let multiplier = match self {
            Self::Second => 1,
            Self::Minute => 60,
            Self::Hour => 3_600,
            Self::Day | Self::Midnight => DAY_SECONDS,
            Self::Week => DAY_SECONDS.checked_mul(7)?,
        };
        interval.checked_mul(multiplier)
    }

    /// 是否按日历边界触发（午夜/每周），而不是“当前 + 间隔”.
    fn is_boundary(self) -> bool {
        matches!(self, Self::Midnight | Self::Week)
    }

    /// 归档名中的时间戳格式.
    ///
    /// 返回：`strftime` 模板；
    /// 天/午夜/周只精确到日期，同一天多次触发会得到同一名字.
    fn suffix(self) -> &'static str {
        match self {
            Self::Second => "%Y-%m-%d_%H-%M-%S",
            Self::Minute => "%Y-%m-%d_%H-%M",
            Self::Hour => "%Y-%m-%d_%H",
            Self::Day | Self::Midnight | Self::Week => "%Y-%m-%d",
        }
    }
}

/// 时间轮转状态.
///
/// `rollover_at` 是绝对 UNIX 秒，重启时可由文件 mtime 锚定，避免“每次启动都从当前
/// 时间重新计时”导致轮转周期漂移.`MIDNIGHT`/`W*` 是边界模式，其余是“当前 + step”.
#[derive(Clone, Debug)]
pub struct TimeRotation {
    /// 归一化后的粒度标签，如 `S`、`H`、`MIDNIGHT`、`W0`.
    pub when: String,
    /// 粒度倍数；边界粒度只允许 1.
    pub interval: i64,
    /// 边界模式的触发时刻（时、分、秒）.
    pub at_time: (u8, u8, u8),
    /// 是否使用 UTC 而不是本地时间.
    pub utc: bool,
    /// 保留的归档数量.
    pub keep: usize,
    /// 内部粒度分类；
    /// 不对外暴露.
    variant: TimeVariant,
    /// `W*` 模式的目标星期号（0=周一）.
    weekday: Option<u32>,
    /// 非边界粒度的一个间隔秒数；
    /// 边界粒度也保留该值供清理逻辑参考.
    step: i64,
    /// 是否已经用文件 mtime 锚定过首次计划.
    anchored: bool,
    /// 下一次轮转的绝对 UNIX 秒.
    pub rollover_at: f64,
}

impl TimeRotation {
    /// 返回归一化后的粒度标签.
    pub fn when(&self) -> &str {
        &self.when
    }

    /// 返回粒度倍数.
    pub const fn interval(&self) -> i64 {
        self.interval
    }

    /// 返回边界模式的触发时刻.
    pub const fn at_time(&self) -> (u8, u8, u8) {
        self.at_time
    }

    /// 返回是否使用 UTC.
    pub const fn utc(&self) -> bool {
        self.utc
    }

    /// 返回保留的归档数量.
    pub const fn keep(&self) -> usize {
        self.keep
    }

    /// 返回下一次轮转的绝对 UNIX 秒.
    pub const fn rollover_at(&self) -> f64 {
        self.rollover_at
    }

    /// 解析并校验时间轮转配置.
    ///
    /// 参数：`when` 是粒度标签；`interval` 是倍数；`at_time` 是边界触发时刻；
    /// `utc` 决定时区；
    /// `keep` 是保留归档数
    /// `started_at` 用于锚定首次计划.
    /// 返回值：轮转状态，首次轮转时间已按 `started_at` 或当前时间算好.
    /// 错误：粒度不支持、倍数为非正、`keep` 为 0、边界粒度倍数不为 1、时刻越界.
    /// 原因：构造期完成全部校验，运行期 `should_rollover` 只做时间比较.
    pub fn new(
        when: &str,
        interval: i64,
        at_time: Option<(u8, u8, u8)>,
        utc: bool,
        keep: usize,
        started_at: Option<f64>,
    ) -> Result<Self, String> {
        if interval <= 0 {
            return Err(format!(
                "interval must be a positive integer, got {interval}"
            ));
        }
        if keep == 0 {
            return Err("keep must be a positive integer, got 0".to_string());
        }
        let normalized = when.trim().to_ascii_uppercase();
        let (variant, weekday) = TimeVariant::parse(&normalized)
            .ok_or_else(|| format!("unsupported rotation granularity: {when:?}"))?;
        if variant.is_boundary() && interval != 1 {
            return Err(format!(
                "interval must be 1 for MIDNIGHT / W0..W6, got {interval}; use when='D' + interval for multi-day/week rotation"
            ));
        }
        let at_time = at_time.unwrap_or((0, 0, 0));
        if at_time.0 > 23 || at_time.1 > 59 || at_time.2 > 59 {
            return Err("at_time hour/minute/second is out of range".to_string());
        }
        let started_at = started_at.unwrap_or_else(now_secs);
        if !started_at.is_finite() {
            return Err("started_at must be finite".to_string());
        }
        let step = variant
            .step_seconds(interval)
            .ok_or_else(|| "rotation interval is too large".to_string())?;
        let mut rotation = Self {
            when: normalized,
            interval,
            at_time,
            utc,
            keep,
            variant,
            weekday,
            step,
            anchored: false,
            rollover_at: 0.0,
        };
        rotation.rollover_at = rotation.compute_rollover(started_at);
        if !rotation.rollover_at.is_finite() || rotation.rollover_at <= started_at {
            return Err("rotation schedule cannot advance from started_at".to_string());
        }
        Ok(rotation)
    }

    /// 时间策略不关心大小；
    /// `now` 由调用方传入，批量写时每批只取一次时钟.
    pub fn should_rollover(&self, _size: u64, now: f64) -> bool {
        now.is_finite() && self.rollover_at.is_finite() && now >= self.rollover_at
    }

    /// 用现有文件的 mtime 锚定轮转计划.
    /// 只在首次打开时生效一次.
    pub fn on_open(&mut self, started_at: f64) {
        if self.anchored || !started_at.is_finite() || started_at <= 0.0 {
            return;
        }
        self.anchored = true;
        let next = self.compute_rollover(started_at);
        self.rollover_at = if next.is_finite() && next > started_at {
            next
        } else {
            f64::MAX
        };
    }

    /// 外部轮转导致活动文件身份变化后，按新文件的 mtime 重算下一次边界.
    ///
    /// 参数：`started_at` 是新活动文件的 mtime（Unix 秒），`0` 表示不可用.
    /// 原因：多进程写同一路径时，输掉轮转竞争的进程只能观察到 inode 变化；
    /// 若沿用旧 `rollover_at`，它会永远认定自己该轮转并每秒重试一次，
    /// 既无法归档也无法自行恢复.
    /// 这里以“新文件 mtime 与当前时间中的较大者”为起点，
    /// 保证计划严格落在未来；mtime 不可用时退回当前时间.
    pub fn reanchor(&mut self, started_at: f64) {
        let now = now_secs();
        let base = if started_at.is_finite() && started_at > 0.0 {
            started_at.max(now)
        } else {
            now
        };
        let mut next = self.compute_rollover(base);
        if !next.is_finite() || next <= now {
            next = self.compute_rollover(now + 1.0);
        }
        self.anchored = true;
        self.rollover_at = if next.is_finite() && next > now {
            next
        } else {
            f64::MAX
        };
    }

    /// 时间轮转只需要把活动文件改名成带时间戳的归档，不移动历史归档.
    pub fn archive_steps(&self, file_path: &Path) -> Vec<(PathBuf, PathBuf)> {
        let start = self.interval_start();
        let stamp = self.format_stamp(start);
        vec![(file_path.to_path_buf(), with_suffix(file_path, &stamp))]
    }

    /// 当前间隔的起点，用于归档命名.
    ///
    /// 非边界粒度（S/M/H/D）的边界是“起点 + step”的绝对时间，直接减 step 就是真实
    /// 起点；
    /// MIDNIGHT/W* 是墙钟边界，夏令时切换日的间隔是 23/25 小时，不能直接减
    /// `step`，否则春季会把归档标成前一天、S/M/H 会差一小时.
    /// 这里按本地墙钟回退
    /// 一天/一周再定位 at_time.
    fn interval_start(&self) -> f64 {
        if !self.variant.is_boundary() || self.utc {
            return self.rollover_at - self.step as f64;
        }
        let seconds = self.rollover_at.floor() as i64;
        let nanos = ((self.rollover_at - self.rollover_at.floor()) * 1_000_000_000.0) as i32;
        let Some(timestamp) = timestamp_from_parts(seconds, nanos) else {
            return self.rollover_at - self.step as f64;
        };
        let current = timestamp.to_zoned_datetime(TimeZone::system());
        let days = if self.weekday.is_some() { 7_i64 } else { 1_i64 };
        let Some(previous_date) = current.date().checked_sub(Span::new().days(days)).ok() else {
            return self.rollover_at - self.step as f64;
        };
        let at_time = Time::midnight()
            .with()
            .hour(i8::try_from(self.at_time.0).unwrap_or(0))
            .minute(i8::try_from(self.at_time.1).unwrap_or(0))
            .second(i8::try_from(self.at_time.2).unwrap_or(0))
            .build();
        let Ok(at_time) = at_time else {
            return self.rollover_at - self.step as f64;
        };
        let previous = previous_date.to_datetime(at_time);
        self.naive_to_timestamp(previous)
            .unwrap_or(self.rollover_at - self.step as f64)
    }

    /// 计算下一次轮转时间，并把 DST 造成的本地偏移变化折算进去.
    ///
    /// 非边界模式直接 `now + step`；
    /// 边界模式按本地/UTC 的时分秒计算下一个目标时刻.
    /// 本地时间在夏令时切换时偏移会变，必须用 offset 差修正，否则每天/每周的触发点
    /// 会漂移一小时.
    pub fn advance(&mut self, now: f64) {
        // 组合轮转里由“大小”触发时, FileSink 也会调用 advance(now).
        // 如果现在还没到当前时间边界, 重排计划会把下一次时间轮转推后一个完整 step.
        if !now.is_finite() || now < self.rollover_at {
            return;
        }
        if !self.variant.is_boundary() {
            // 非边界粒度用代数跳步，避免秒级计划落后多年时逐秒循环.
            let elapsed = now - self.rollover_at;
            let steps = (elapsed / self.step as f64).floor();
            let mut next = self.rollover_at + steps * self.step as f64;
            if next <= now {
                next += self.step as f64;
            }
            self.rollover_at = if next.is_finite() && next > now {
                next
            } else {
                f64::MAX
            };
            return;
        }
        // 边界粒度直接按目标时区计算 now 之后的下一个墙钟时刻，
        // 每次都重新解析 DST，不能用固定秒数循环推进.
        let next = self.compute_rollover(now);
        self.rollover_at = if next.is_finite() && next > now {
            next
        } else {
            f64::MAX
        };
    }

    /// 计算从 `current` 起算的下一个轮转绝对时间.
    ///
    /// 参数：`current` 是当前 UNIX 秒.
    /// 返回值：非边界粒度返回 `current + step`，边界粒度返回下一个目标时刻.
    /// 原因：边界模式按墙钟时分秒触发，不能简单加固定秒数.
    pub fn compute_rollover(&self, current: f64) -> f64 {
        let timezone = if self.utc {
            TimeZone::UTC
        } else {
            TimeZone::system()
        };
        self.compute_rollover_with_zone(current, &timezone)
    }

    /// 在显式时区中计算下一个边界，供确定性 DST 测试复用.
    fn compute_rollover_with_zone(&self, current: f64, timezone: &TimeZone) -> f64 {
        if !current.is_finite() {
            return f64::NAN;
        }
        if !self.variant.is_boundary() {
            return current + self.step as f64;
        }
        let seconds = current.floor() as i64;
        let nanos = ((current - current.floor()) * 1_000_000_000.0) as i32;
        let Some(timestamp) = timestamp_from_parts(seconds, nanos) else {
            return f64::NAN;
        };
        let datetime = timezone.to_datetime(timestamp);
        let target_time = match Time::midnight()
            .with()
            .hour(i8::try_from(self.at_time.0).unwrap_or(0))
            .minute(i8::try_from(self.at_time.1).unwrap_or(0))
            .second(i8::try_from(self.at_time.2).unwrap_or(0))
            .build()
        {
            Ok(time) => time,
            Err(_) => return current + self.step as f64,
        };
        let current_day = i64::from(datetime.weekday().to_monday_zero_offset());
        let mut days_to_wait = match self.weekday {
            Some(target) => (i64::from(target) - current_day + 7) % 7,
            None => 0,
        };
        for _ in 0..2 {
            let Ok(target_date) = datetime.date().checked_add(Span::new().days(days_to_wait))
            else {
                return f64::NAN;
            };
            let target_naive = target_date.to_datetime(target_time);
            if let Some(next) = Self::naive_to_schedule_timestamp_in_zone(target_naive, timezone) {
                if next > current {
                    return next;
                }
            }
            // 正好落在边界上时取下一个周期；周模式必须跳一周，日模式跳一天.
            days_to_wait += if self.weekday.is_some() { 7 } else { 1 };
        }
        f64::NAN
    }

    /// 把时间戳格式化为归档名中的时间部分.
    ///
    /// 参数：`timestamp` 是 Unix 秒（浮点）.
    /// 返回值：`strftime` 文本；
    /// 时区转换失败时回退 `1970-01-01`，保证目录扫描仍可继续.
    fn format_stamp(&self, timestamp: f64) -> String {
        let seconds = timestamp.floor() as i64;
        let nanos = ((timestamp - timestamp.floor()) * 1_000_000_000.0) as i32;
        let pattern = self.variant.suffix();
        let Some(timestamp) = timestamp_from_parts(seconds, nanos) else {
            return "1970-01-01".to_string();
        };
        let timezone = if self.utc {
            TimeZone::UTC
        } else {
            TimeZone::system()
        };
        timezone
            .to_datetime(timestamp)
            .strftime(pattern)
            .to_string()
    }

    /// 解析任意受支持粒度的归档时间戳.
    ///
    /// 只按当前 `variant` 解析会让配置从 `H` 改成 `D`（或 `M` 改成 `H`）之后的旧归档
    /// 全部“隐身”：`archives()` 看不到它们，`stale()` 也就永远不会按 `keep` 清理，
    /// 磁盘占用无上限增长.
    /// 这里按从细到粗依次尝试.
    fn parse_any_stamp(&self, suffix: &str) -> Option<f64> {
        // 归档名可能来自不同粒度配置；
        // 按从细到粗解析，兼容切换粒度后的旧文件.
        const PATTERNS: [&str; 3] = ["%Y-%m-%d_%H-%M-%S", "%Y-%m-%d_%H-%M", "%Y-%m-%d_%H"];
        for pattern in PATTERNS {
            if let Ok(naive) = DateTime::strptime(pattern, suffix) {
                return self.naive_to_timestamp(naive);
            }
        }
        let date = Date::strptime("%Y-%m-%d", suffix).ok()?;
        self.naive_to_timestamp(date.to_datetime(Time::midnight()))
    }

    /// 把本地/UTC 的朴素时间转换为 Unix 秒.
    ///
    /// 参数：`naive` 是已解析的日历时间.
    /// 返回值：Unix 秒；
    /// 本地时间落入 DST 跳变空洞时返回 `None`.
    /// 原因：模糊时间（回拨）取较早一次，与归档命名“尽量不重复”的取舍一致.
    fn naive_to_timestamp(&self, naive: DateTime) -> Option<f64> {
        let timezone = if self.utc {
            TimeZone::UTC
        } else {
            TimeZone::system()
        };
        naive_to_timestamp_with_zone(naive, &timezone)
    }

    /// 计算轮转计划时解析朴素时间；DST 空洞取兼容的较晚时刻.
    ///
    /// 参数：`naive` 是目标日历时间；`timezone` 是解析时区.
    /// 返回：可调度的 Unix 秒；时区数据异常时返回 `None`.
    /// 原因：计划不能落在不存在的 02:30，使用 `compatible` 映射到 03:30；
    /// 模糊时间仍取较早一次，避免同一归档区间重复.
    fn naive_to_schedule_timestamp_in_zone(naive: DateTime, timezone: &TimeZone) -> Option<f64> {
        let ambiguous = timezone.to_ambiguous_zoned_datetime(naive);
        let timestamp = match ambiguous.offset() {
            AmbiguousOffset::Unambiguous { .. } => ambiguous.unambiguous().ok()?,
            AmbiguousOffset::Fold { .. } => ambiguous.earlier().ok()?,
            AmbiguousOffset::Gap { .. } => ambiguous.compatible().ok()?,
        };
        Some(timestamp.timestamp().as_second() as f64)
    }

    /// 解析归档路径名中的逻辑时间戳.
    ///
    /// 参数：`file_path` 是活动日志路径，用于剥离 `<file>.` 前缀；
    /// `path` 是候选归档.
    /// 返回值：归档名可解析为时间戳时返回 Unix 秒，否则返回 `None`.
    /// 原因：组合轮转的 `keep` 清理需要把时间戳命名与大小命名放在同一顺序轴上，
    /// 只有能解析出时刻的归档才有确定的新旧关系.
    pub fn stamp_of(&self, file_path: &Path, path: &Path) -> Option<f64> {
        let (_, base) = split_path(file_path);
        let prefix = format!("{base}.");
        let name = path.file_name()?.to_str()?;
        let suffix = name.strip_prefix(&prefix)?;
        let (stamp, _) = strip_suffix(suffix);
        self.parse_any_stamp(stamp)
    }

    /// 扫描目录中属于该活动文件的时间戳归档.
    ///
    /// 参数：`file_path` 是活动日志路径.
    /// 返回值：后缀能解析为时间戳的归档路径；
    /// 目录不可读时为空.
    pub fn archives(&self, file_path: &Path) -> Vec<PathBuf> {
        let (directory, base) = split_path(file_path);
        let Some(directory) = directory else {
            return Vec::new();
        };
        let prefix = format!("{base}.");
        let mut found = Vec::new();
        let Ok(entries) = fs::read_dir(directory) else {
            return found;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some(suffix) = name.strip_prefix(&prefix) else {
                continue;
            };
            let (stamp, _) = strip_suffix(suffix);
            if self.parse_any_stamp(stamp).is_some() {
                found.push(path);
            }
        }
        found
    }

    /// 按 `keep` 选出需要删除的最旧归档.
    ///
    /// 参数：`_file_path` 未使用，保留统一签名；
    /// `existing` 是候选归档.
    /// 返回值：超过保留数量的归档，按时间从旧到新.
    pub fn stale(&self, _file_path: &Path, existing: &[PathBuf]) -> Vec<PathBuf> {
        let (_, base) = split_path(_file_path);
        let prefix = format!("{base}.");
        let mut stamped: Vec<(f64, PathBuf)> = existing
            .iter()
            .filter_map(|path| {
                let name = path.file_name()?.to_str()?;
                let suffix = name.strip_prefix(&prefix)?;
                let (stamp, _) = strip_suffix(suffix);
                Some((self.parse_any_stamp(stamp)?, path.clone()))
            })
            .collect();
        stamped.sort_by(|left, right| {
            right
                .0
                .partial_cmp(&left.0)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        stamped
            .into_iter()
            .skip(self.keep)
            .map(|(_, path)| path)
            .collect()
    }
}

/// 在指定时区解析朴素日历时间，并保留既有 DST 语义.
///
/// 参数：`naive` 是不带时区的日历时间；`timezone` 是解析目标时区.
/// 返回：Unix 秒；DST 空洞返回 `None`，模糊时间取较早一次.
/// 原因：`chrono` 的 `LocalResult` 语义需要显式迁移到 `jiff`，避免春季空洞被
/// 静默夹到有效时刻，或秋季模糊时间被解析成较晚的一次.
fn naive_to_timestamp_with_zone(naive: DateTime, timezone: &TimeZone) -> Option<f64> {
    let ambiguous = timezone.to_ambiguous_zoned_datetime(naive);
    let timestamp = match ambiguous.offset() {
        AmbiguousOffset::Unambiguous { .. } => ambiguous.unambiguous().ok()?,
        AmbiguousOffset::Fold { .. } => ambiguous.earlier().ok()?,
        AmbiguousOffset::Gap { .. } => return None,
    };
    Some(timestamp.timestamp().as_second() as f64)
}

/// 当前 Unix 秒（浮点）.
///
/// 返回值：自 epoch 起的秒数；
/// 时钟早于 epoch 时返回 0.
fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0)
}

/// 拆分活动文件路径为目录与文件名.
///
/// 参数：`path` 是活动日志路径.
/// 返回值：`(父目录, UTF-8 文件名)`；
/// 裸相对文件的父目录归一为 `.`，非 UTF-8 基名返回 `None`，避免 lossy 匹配误删其他命名空间.
fn split_path(path: &Path) -> (Option<&Path>, String) {
    let Some(base) = path.file_name().and_then(|name| name.to_str()) else {
        return (None, String::new());
    };
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .or_else(|| Some(Path::new(".")));
    (parent, base.to_owned())
}

/// 在完整文件名后追加 `.suffix`，返回同目录新路径.
///
/// 原因：归档名必须以原文件名为前缀，不能用 `with_extension`，否则 `app.log` 会被
/// 截成 `app.1`，与活动文件不再是同一命名族.
fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".");
    name.push(suffix);
    path.with_file_name(name)
}

/// 生成 `<file>.<index>` 归档路径.
fn with_index(path: &Path, index: u64) -> PathBuf {
    with_suffix(path, &index.to_string())
}

/// 计算归档改名的目标路径，并保留压缩后缀（`app.log.1.zst` -> `app.log.2.zst`）.
fn with_index_like(source: &Path, file_path: &Path, index: u64) -> PathBuf {
    let target = with_index(file_path, index);
    match source
        .file_name()
        .and_then(|name| name.to_str())
        .map(strip_suffix)
        .and_then(|(_, codec)| codec)
    {
        Some(codec) => with_extension(&target, codec),
        None => target,
    }
}

/// 大小轮转：单文件达到 `max_bytes` 后切到 `.1`，旧归档整体后移.
#[derive(Clone, Debug)]
pub struct SizeRotation {
    /// 单文件大小上限，达到后轮转.
    pub max_bytes: u64,
    /// 保留的编号归档数量.
    pub keep: usize,
}

impl SizeRotation {
    /// 文件大小是否达到上限；
    /// 时间参数未使用.
    pub fn should_rollover(&self, size: u64, _now: f64) -> bool {
        size >= self.max_bytes
    }

    /// 生成“从旧到新”的改名步骤.
    ///
    /// 参数：`file_path` 是活动日志路径.
    /// 返回值：`(源, 目标)` 列表，最后一步是活动文件改成 `.1`.
    /// 错误：无；超出 `keep` 或下一序号无法表示的归档被忽略，由后续 `stale` 清理.
    /// 原因：一次轮转最多移动 `keep` 个旧归档；否则异常多的编号文件会在轮转时同时
    /// 打开大量句柄，导致轮转永久退避.忽略的极端名称不能阻塞正常轮转.
    pub fn archive_steps(&self, file_path: &Path) -> Vec<(PathBuf, PathBuf)> {
        let keep = u64::try_from(self.keep).unwrap_or(u64::MAX);
        let mut archives = self.scan_limited(file_path, false, Some(keep));
        archives.sort_by_key(|path| self.index_of(path).unwrap_or(0));
        let mut steps = Vec::with_capacity(archives.len().saturating_add(1));
        for archive in archives.into_iter().rev() {
            let Some(number) = self.index_of(&archive) else {
                continue;
            };
            let Some(next) = number.checked_add(1) else {
                continue;
            };
            // 目标基于原始文件名构造：`<file>.<n+1>`，不能变成 `<file>.<n>.<n+1>`；
            // 压缩归档保留自己的后缀.
            let target = with_index_like(&archive, file_path, next);
            steps.push((archive, target));
        }
        steps.push((file_path.to_path_buf(), with_index(file_path, 1)));
        steps
    }

    /// 扫描数字编号归档（`.1`、`.2`、`.3.zst` 等）.
    pub fn archives(&self, file_path: &Path) -> Vec<PathBuf> {
        self.scan(file_path, false)
    }

    /// 扫描历史版本的双扩展名归档（`<file>.<n>.1`）.
    ///
    /// 原因：旧实现曾把 `.1` 当作轮转序号再追加后缀；
    /// 升级后必须能找到并清理这些
    /// 文件，否则 `keep` 只约束新格式，旧归档会永久占盘.
    fn legacy(&self, file_path: &Path) -> Vec<PathBuf> {
        self.scan(file_path, true)
    }

    /// 扫描目录中匹配当前活动文件的编号归档.
    ///
    /// 参数：`file_path` 是活动日志路径；
    /// `legacy` 选择历史双扩展名格式.
    /// 返回值：同目录下符合前缀与后缀规则的普通文件.
    /// 原因：只认本策略写过的名字，避免误删同目录其他日志.
    fn scan(&self, file_path: &Path, legacy: bool) -> Vec<PathBuf> {
        self.scan_limited(file_path, legacy, None)
    }

    /// 扫描编号不超过 `max_index` 的归档；`None` 表示不限制.
    ///
    /// 参数：`file_path` 是活动日志路径；`legacy` 选择历史格式；
    /// `max_index` 是本次轮转愿意移动的最大编号.
    /// 返回值：匹配且编号受控的普通文件.
    /// 原因：轮转只需要移动保留窗口内的归档，不能为了构造步骤收集全部异常文件.
    fn scan_limited(&self, file_path: &Path, legacy: bool, max_index: Option<u64>) -> Vec<PathBuf> {
        let (directory, base) = split_path(file_path);
        let Some(directory) = directory else {
            return Vec::new();
        };
        let prefix = format!("{base}.");
        let mut found = Vec::new();
        let Ok(entries) = fs::read_dir(directory) else {
            return found;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some(rest) = name.strip_prefix(&prefix) else {
                continue;
            };
            let matches = if legacy {
                is_legacy_suffix(rest)
            } else {
                is_size_suffix(rest)
            };
            if !matches {
                continue;
            }
            if max_index.is_some_and(|limit| self.index_of(&path).is_none_or(|index| index > limit))
            {
                continue;
            }
            found.push(path);
        }
        found
    }

    /// 按编号和 `keep` 选出过期归档.
    ///
    /// 参数：`file_path` 是活动日志路径；
    /// `existing` 是已发现的归档.
    /// 返回值：超出保留数量应删除的文件.
    /// 原因：编号归档按序号保留，旧版本的“双扩展名”归档按 mtime 补足剩余槽位.
    /// 注意：编号大于 `keep` 的稀疏归档也属于过期项，否则它们会阻塞有限的移位窗口.
    pub fn stale(&self, file_path: &Path, existing: &[PathBuf]) -> Vec<PathBuf> {
        let mut valid: Vec<(u64, PathBuf)> = existing
            .iter()
            .filter_map(|path| Some((self.index_of(path)?, path.clone())))
            .collect();
        valid.sort_by_key(|(number, _)| *number);
        let survivors = valid
            .iter()
            .filter(|(number, _)| *number <= u64::try_from(self.keep).unwrap_or(u64::MAX))
            .count()
            .min(self.keep);
        let keep = u64::try_from(self.keep).unwrap_or(u64::MAX);
        let mut stale: Vec<PathBuf> = valid
            .into_iter()
            .enumerate()
            .filter(|(position, (number, _))| *number > keep || *position >= self.keep)
            .map(|(_, (_, path))| path)
            .collect();
        let slots = self.keep.saturating_sub(survivors);
        let mut legacy = self.legacy(file_path);
        legacy.sort_by(|left, right| {
            mtime(right)
                .partial_cmp(&mtime(left))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        stale.extend(legacy.into_iter().skip(slots));
        stale
    }

    /// 解析归档路径末尾的数字编号.
    ///
    /// 参数：`path` 是归档路径，压缩后缀可存在.
    /// 返回值：编号；
    /// 文件名不是纯数字结尾时返回 `None`.
    pub fn index_of(&self, path: &Path) -> Option<u64> {
        let name = path.file_name()?.to_str()?;
        let (name, _) = strip_suffix(name);
        let (_, rest) = name.rsplit_once('.')?;
        if rest.is_empty() || !rest.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let number = rest.parse().ok()?;
        (number > 0).then_some(number)
    }
}

/// 判断字符串是否为当前格式的编号后缀（可带压缩后缀）.
///
/// 参数：`rest` 是去掉 `<file>.` 前缀后的部分.
/// 返回值：去掉压缩后缀后全为 ASCII 数字则为 `true`.
fn is_size_suffix(rest: &str) -> bool {
    let (rest, _) = strip_suffix(rest);
    !rest.is_empty()
        && rest.bytes().all(|byte| byte.is_ascii_digit())
        && rest.parse::<u64>().is_ok_and(|number| number > 0)
}

/// 判断字符串是否为历史版本的双扩展名后缀（`<n>.1`，可带压缩后缀）.
///
/// 参数：`rest` 是去掉 `<file>.` 前缀后的部分.
/// 返回值：形如 `12.1` / `12.1.zst` 时为 `true`.
fn is_legacy_suffix(rest: &str) -> bool {
    let (rest, _) = strip_suffix(rest);
    let Some(number) = rest.strip_suffix(".1") else {
        return false;
    };
    !number.is_empty()
        && number.bytes().all(|byte| byte.is_ascii_digit())
        && number.parse::<u64>().is_ok_and(|number| number > 0)
}

/// 读取文件修改时间（Unix 秒）.
///
/// 参数：`path` 是归档路径.
/// 返回值：mtime；
/// 文件已被其他进程删除或时间不可用时返回 0（按最旧处理）.
/// 原因：清理历史双扩展名归档时没有其他可比较的顺序，mtime 是唯一可用信号.
fn mtime(path: &Path) -> f64 {
    fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0)
}

/// 组合轮转的触发原因.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    /// 本次轮转由时间边界触发.
    Time,
    /// 本次轮转由文件大小触发.
    Size,
}

/// 轮转策略组合.
///
/// `Composite` 的 `triggered` 必须由 `should_rollover` 写入：`archive_steps` 依据它决定
/// 用时间戳命名还是数字序号命名，二者不能混用，否则归档清理会认错文件.
#[derive(Clone, Debug)]
pub enum Rotation {
    /// 仅按时间轮转.
    Time(TimeRotation),
    /// 仅按大小轮转.
    Size(SizeRotation),
    /// 时间与大小组合，任一条件满足即轮转.
    Composite {
        /// 时间子策略.
        time: Option<TimeRotation>,
        /// 大小子策略.
        size: Option<SizeRotation>,
        /// 上一次 `should_rollover` 记录的触发原因.
        triggered: Option<Trigger>,
    },
}

impl Rotation {
    /// 判断是否需要轮转，并记录触发原因.
    ///
    /// 参数：`size` 是活动文件当前大小；
    /// `now` 是当前 UNIX 秒.
    /// 返回值：需要轮转时为 `true`.
    /// 原因：组合策略要先知道触发源，才能决定归档用时间戳还是数字编号.
    pub fn should_rollover(&mut self, size: u64, now: f64) -> bool {
        match self {
            Self::Time(rotation) => rotation.should_rollover(size, now),
            Self::Size(rotation) => rotation.should_rollover(size, now),
            Self::Composite {
                time,
                size: size_rotation,
                triggered,
            } => {
                if let Some(rotation) = time.as_ref() {
                    if rotation.should_rollover(size, now) {
                        *triggered = Some(Trigger::Time);
                        return true;
                    }
                }
                if let Some(rotation) = size_rotation.as_ref() {
                    if rotation.should_rollover(size, now) {
                        *triggered = Some(Trigger::Size);
                        return true;
                    }
                }
                *triggered = None;
                false
            }
        }
    }

    /// 用文件 mtime 锚定时间轮转计划；
    /// 只对时间子策略生效.
    ///
    /// 参数：`started_at` 是活动文件创建/最后修改时间（Unix 秒）.
    /// 原因：锚定后重启不会把“每 5 分钟切一次”重置成“从当前时刻重新计时”，
    /// 避免轮转周期逐步漂移.
    pub fn on_open(&mut self, started_at: f64) {
        match self {
            Self::Time(rotation) => rotation.on_open(started_at),
            Self::Size(_) => {}
            Self::Composite { time, .. } => {
                if let Some(rotation) = time {
                    rotation.on_open(started_at);
                }
            }
        }
    }

    /// 活动文件被其他进程轮转后，按新文件 mtime 重算时间边界.
    ///
    /// 参数：`started_at` 是新活动文件的 mtime（Unix 秒）.
    /// 原因：只有时间子策略持有需要重锚的绝对时间表；
    /// 大小策略按字节数判断，与文件身份无关.
    pub fn reanchor(&mut self, started_at: f64) {
        match self {
            Self::Time(rotation) => rotation.reanchor(started_at),
            Self::Size(_) => {}
            Self::Composite { time, .. } => {
                if let Some(rotation) = time {
                    rotation.reanchor(started_at);
                }
            }
        }
    }

    /// 本轮归档是否使用“唯一时间戳名”、不会移动已有归档.
    ///
    /// 返回值：时间触发时为 `true`.
    /// 原因：这种命名下“目标已存在”只可能是另一个进程已经完成了同一间隔的轮转，
    /// 本进程应当推进时间表而不是无限退避重试.
    pub fn time_named(&self) -> bool {
        match self {
            Self::Time(_) => true,
            Self::Size(_) => false,
            Self::Composite {
                time, triggered, ..
            } => time.is_some() && !matches!(triggered, Some(Trigger::Size)),
        }
    }

    /// 生成归档改名步骤.
    ///
    /// 参数：`file_path` 是活动日志路径.
    /// 返回值：`(源, 目标)` 列表，调用方按顺序执行.
    /// 原因：组合策略根据 `triggered` 选择命名方式，两种命名不能混用.
    pub fn archive_steps(&self, file_path: &Path) -> Vec<(PathBuf, PathBuf)> {
        match self {
            Self::Time(rotation) => rotation.archive_steps(file_path),
            Self::Size(rotation) => rotation.archive_steps(file_path),
            Self::Composite {
                time,
                size,
                triggered,
            } => match triggered {
                Some(Trigger::Size) => size
                    .as_ref()
                    .map(|rotation| rotation.archive_steps(file_path))
                    .unwrap_or_default(),
                _ => time
                    .as_ref()
                    .map(|rotation| rotation.archive_steps(file_path))
                    .unwrap_or_else(|| {
                        size.as_ref()
                            .map(|rotation| rotation.archive_steps(file_path))
                            .unwrap_or_default()
                    }),
            },
        }
    }

    /// 返回 true 表示 `archive_steps` 会移动已有归档.
    /// 只有这种移动才需要等待在途压缩；
    /// 纯时间轮转每次写新的时间戳名，不需要等.
    pub fn shifts_archives(&self) -> bool {
        match self {
            Self::Time(_) => false,
            Self::Size(_) => true,
            Self::Composite {
                time,
                size,
                triggered,
            } => match triggered {
                Some(Trigger::Size) => true,
                Some(Trigger::Time) => false,
                // triggered 为空时 archive_steps 会优先用时间策略命名.
                None => time.is_none() && size.is_some(),
            },
        }
    }

    /// 选出所有子策略认为过期的归档，并去重.
    pub fn stale(&self, file_path: &Path, existing: &[PathBuf]) -> Vec<PathBuf> {
        let mut stale = match self {
            Self::Time(rotation) => rotation.stale(file_path, existing),
            Self::Size(rotation) => rotation.stale(file_path, existing),
            Self::Composite { time, size, .. } => {
                // 组合策略的 keep 是全目录的总预算，而不是每个子策略各一份.
                let keep = time
                    .as_ref()
                    .map(|rotation| rotation.keep)
                    .into_iter()
                    .chain(size.as_ref().map(|rotation| rotation.keep))
                    .min()
                    .unwrap_or(3);
                let mut candidates: Vec<PathBuf> = existing.to_vec();
                if let Some(rotation) = size {
                    candidates.extend(rotation.legacy(file_path));
                }
                candidates.sort_by(|left, right| {
                    // 时间戳命名按解析出的时刻排序；大小命名解析不出时刻时退回 mtime，
                    // 这样备份恢复/压缩造成的 mtime 变化不会打乱时间归档的新旧顺序.
                    let stamp = |path: &Path| -> f64 {
                        time.as_ref()
                            .and_then(|rotation| rotation.stamp_of(file_path, path))
                            .unwrap_or_else(|| mtime(path))
                    };
                    stamp(right)
                        .partial_cmp(&stamp(left))
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
                candidates.dedup();
                candidates.into_iter().skip(keep).collect()
            }
        };
        // 组合策略下时间/大小两个子策略可能对同一路径都给出过期判断；
        // 去重后避免
        // 同一文件被删除两次（第二次必然 NotFound）和重复告警.
        stale.sort();
        stale.dedup();
        stale
    }

    /// 汇总所有子策略能识别的归档；
    /// 组合策略下去重.
    pub fn archives(&self, file_path: &Path) -> Vec<PathBuf> {
        match self {
            Self::Time(rotation) => rotation.archives(file_path),
            Self::Size(rotation) => rotation.archives(file_path),
            Self::Composite { time, size, .. } => {
                let mut found = Vec::new();
                if let Some(rotation) = time {
                    for path in rotation.archives(file_path) {
                        if !found.contains(&path) {
                            found.push(path);
                        }
                    }
                }
                if let Some(rotation) = size {
                    for path in rotation.archives(file_path) {
                        if !found.contains(&path) {
                            found.push(path);
                        }
                    }
                }
                found
            }
        }
    }

    /// 轮转完成后推进计划.
    ///
    /// 参数：`now` 是轮转发生时间.
    /// 原因：大小触发不能顺带重排时间边界，否则组合轮转的时间轮转会被无限后推.
    pub fn advance(&mut self, now: f64) {
        match self {
            Self::Time(rotation) => rotation.advance(now),
            Self::Size(_) => {}
            Self::Composite {
                time, triggered, ..
            } => {
                // 只有时间策略自己触发时才推进时间表；
                // 大小触发只影响文件编号，
                // 不能顺带重排时间边界（否则组合轮转的时间轮转会一直被后推）.
                if !matches!(triggered, Some(Trigger::Size)) {
                    if let Some(rotation) = time {
                        rotation.advance(now);
                    }
                }
            }
        }
    }
}

/// 根据配置构造轮转策略.
///
/// 参数：`when` 是时间粒度；
/// `interval` 是倍数
/// `at_time` 是边界时刻
/// `utc` 是时区开关
/// `keep` 是保留数量；
/// `max_bytes` 是大小上限.
/// 返回值：未配置任何轮转时返回 `None`.
/// 错误：`keep` 为 0、`max_bytes` 为 0，或时间策略参数非法.
pub fn build(
    when: Option<&str>,
    interval: i64,
    at_time: Option<(u8, u8, u8)>,
    utc: bool,
    keep: usize,
    max_bytes: Option<u64>,
) -> Result<Option<Rotation>, String> {
    if max_bytes == Some(0) {
        return Err("max_bytes must be > 0; 0 would rotate on every record".to_string());
    }
    if (when.is_some() || max_bytes.is_some()) && keep == 0 {
        return Err("keep must be > 0".to_string());
    }
    let time = match when {
        Some(when) => Some(TimeRotation::new(when, interval, at_time, utc, keep, None)?),
        None => None,
    };
    let size = max_bytes.map(|max_bytes| SizeRotation { max_bytes, keep });
    match (time, size) {
        (None, None) => Ok(None),
        (Some(rotation), None) => Ok(Some(Rotation::Time(rotation))),
        (None, Some(rotation)) => Ok(Some(Rotation::Size(rotation))),
        (Some(time), Some(size)) => Ok(Some(Rotation::Composite {
            time: Some(time),
            size: Some(size),
            triggered: None,
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn size_rotation_ignores_zero_suffixes() {
        let rotation = SizeRotation {
            max_bytes: 1024,
            keep: 3,
        };
        assert_eq!(rotation.index_of(Path::new("app.log.0")), None);
        assert_eq!(rotation.index_of(Path::new("app.log.0.gz")), None);
        assert!(!is_size_suffix("0"));
        assert!(!is_legacy_suffix("0.1"));
        assert_eq!(rotation.index_of(Path::new("app.log.1")), Some(1));
        assert_eq!(rotation.index_of(Path::new("app.log.1.gz")), Some(1));
    }

    #[test]
    fn size_rotation_steps_are_bounded_by_keep() {
        let dir =
            std::env::temp_dir().join(format!("tracing-rotation-bounded-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("test operation failed");
        let path = dir.join("app.log");
        for number in 1..=8 {
            fs::write(dir.join(format!("app.log.{number}")), b"archive")
                .expect("test operation failed");
        }
        let rotation = SizeRotation {
            max_bytes: 1024,
            keep: 3,
        };

        let steps = rotation.archive_steps(&path);
        assert_eq!(
            steps.len(),
            4,
            "keep=3 permits at most three shifts plus the active file"
        );
        assert_eq!(
            steps,
            vec![
                (dir.join("app.log.3"), dir.join("app.log.4")),
                (dir.join("app.log.2"), dir.join("app.log.3")),
                (dir.join("app.log.1"), dir.join("app.log.2")),
                (path.clone(), dir.join("app.log.1")),
            ]
        );
        // 完整扫描仍用于 keep 清理，不能因为轮转步骤限界而隐藏超保留下标.
        assert_eq!(rotation.archives(&path).len(), 8);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn size_rotation_steps_ignore_unrepresentable_successor() {
        let dir =
            std::env::temp_dir().join(format!("tracing-rotation-overflow-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("test operation failed");
        let path = dir.join("app.log");
        fs::write(dir.join("app.log.1"), b"archive").expect("test operation failed");
        fs::write(dir.join(format!("app.log.{}", u64::MAX)), b"archive")
            .expect("test operation failed");
        fs::write(
            dir.join("app.log.999999999999999999999999999999"),
            b"archive",
        )
        .expect("test operation failed");
        let rotation = SizeRotation {
            max_bytes: 1024,
            keep: usize::MAX,
        };

        let steps = rotation.archive_steps(&path);
        assert_eq!(
            steps,
            vec![
                (dir.join("app.log.1"), dir.join("app.log.2")),
                (path, dir.join("app.log.1")),
            ]
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn time_rotation_preserves_public_configuration_fields() {
        let mut rotation = TimeRotation::new("S", 1, None, false, 3, Some(1_700_000_000.0))
            .expect("test operation failed");
        rotation.when = "H".to_string();
        rotation.interval = 2;
        rotation.at_time = (1, 2, 3);
        rotation.utc = true;
        rotation.keep = 9;
        rotation.rollover_at = f64::NAN;

        assert_eq!(rotation.when(), "H");
        assert_eq!(rotation.interval(), 2);
        assert_eq!(rotation.at_time(), (1, 2, 3));
        assert!(rotation.utc());
        assert_eq!(rotation.keep(), 9);
        assert!(rotation.rollover_at().is_nan());
        assert!(!rotation.should_rollover(0, 1_700_000_001.0));
    }

    #[test]
    fn time_advance_before_boundary_keeps_schedule() {
        let now = 1_700_000_000.0_f64;
        let mut rotation =
            TimeRotation::new("D", 1, None, true, 7, Some(now)).expect("test operation failed");
        let planned = rotation.rollover_at();
        // 模拟大小轮转在时间边界之前触发：不能把下一次时间轮转推后.
        rotation.advance(now + 3_600.0);
        assert_eq!(rotation.rollover_at(), planned);
    }

    // Miri 隔离模式不提供真实时钟，依赖当前时间的用例留在普通测试中.
    #[cfg(not(miri))]
    #[test]
    fn reanchor_moves_expired_schedule_into_future() {
        let mut rotation =
            TimeRotation::new("S", 1, None, false, 3, None).expect("test operation failed");
        rotation.rollover_at = now_secs() - 5.0;
        rotation.reanchor(now_secs());
        // 重锚必须严格落在未来，否则下一批会立刻再次触发轮转.
        assert!(rotation.rollover_at() > now_secs());
    }

    #[cfg(not(miri))]
    #[test]
    fn reanchor_uses_file_mtime_when_it_is_ahead_of_now() {
        let mut rotation =
            TimeRotation::new("S", 1, None, false, 3, None).expect("test operation failed");
        let started = now_secs() + 30.0;
        rotation.reanchor(started);
        // 新文件 mtime 在未来时以它为锚点，避免把计划拉回当前秒.
        assert!(rotation.rollover_at() >= started);
    }

    #[cfg(not(miri))]
    #[test]
    fn midnight_archive_uses_current_local_day_at_exact_boundary() {
        let today = Timestamp::now()
            .to_zoned_datetime(TimeZone::system())
            .date();
        let started_at =
            naive_to_timestamp_with_zone(today.to_datetime(Time::midnight()), &TimeZone::system())
                .expect("test operation failed");
        let rotation = TimeRotation::new("MIDNIGHT", 1, None, false, 7, Some(started_at))
            .expect("test operation failed");
        let steps = rotation.archive_steps(Path::new("app.log"));
        let expected = today.to_string();
        assert_eq!(
            steps[0].1,
            std::path::PathBuf::from(format!("app.log.{expected}"))
        );
    }

    #[test]
    fn local_timestamp_parsing_preserves_dst_gap_and_fold_semantics() {
        use jiff::civil::date;

        let timezone =
            TimeZone::posix("EST5EDT,M3.2.0/2,M11.1.0/2").expect("test operation failed");
        let gap = date(2024, 3, 10).at(2, 30, 0, 0);
        assert_eq!(naive_to_timestamp_with_zone(gap, &timezone), None);

        let fold = date(2024, 11, 3).at(1, 30, 0, 0);
        assert_eq!(
            naive_to_timestamp_with_zone(fold, &timezone),
            Some(1_730_611_800.0)
        );
    }

    #[test]
    fn midnight_schedule_handles_spring_fall_gap_and_exact_boundary() {
        let timezone =
            TimeZone::posix("EST5EDT,M3.2.0/2,M11.1.0/2").expect("test operation failed");
        let rotation = TimeRotation::new("MIDNIGHT", 1, None, false, 7, Some(1.0))
            .expect("test operation failed");

        // 春季午夜发生在跳时之前，仍是 EST（05:00Z）.
        assert_eq!(
            rotation.compute_rollover_with_zone(1_710_003_600.0, &timezone),
            1_710_046_800.0
        );
        // 春季跳时后的 03:30 必须按 EDT 解析为 07:30Z，不能按固定秒数多加一小时.
        let after_gap = TimeRotation::new("MIDNIGHT", 1, Some((3, 30, 0)), false, 7, Some(1.0))
            .expect("test operation failed");
        assert_eq!(
            after_gap.compute_rollover_with_zone(1_710_003_600.0, &timezone),
            1_710_055_800.0
        );
        // 秋季：周日当地 00:00 仍在回拨前，按 EDT 解析为 04:00Z.
        assert_eq!(
            rotation.compute_rollover_with_zone(1_730_563_200.0, &timezone),
            1_730_606_400.0
        );
        // 正好等于边界时取下一个周期，而不是生成空归档.
        assert_eq!(
            rotation.compute_rollover_with_zone(1_710_046_800.0, &timezone),
            1_710_129_600.0
        );

        let gap = TimeRotation::new("MIDNIGHT", 1, Some((2, 30, 0)), false, 7, Some(1.0))
            .expect("test operation failed");
        // 不存在的 02:30 映射到兼容的 03:30（07:30Z）.
        assert_eq!(
            gap.compute_rollover_with_zone(1_710_003_600.0, &timezone),
            1_710_055_800.0
        );
    }

    #[test]
    fn advance_handles_huge_timestamps_without_spinning() {
        let mut rotation =
            TimeRotation::new("S", 1, None, true, 3, Some(1.0)).expect("test operation failed");
        rotation.advance(f64::MAX);
        assert_eq!(rotation.rollover_at, f64::MAX);

        let started = 1.0e300;
        assert!(TimeRotation::new("S", 1, None, true, 3, Some(started)).is_err());
    }

    #[test]
    fn composite_size_trigger_does_not_postpone_time_rotation() {
        let now = 1_700_000_000.0_f64;
        let time =
            TimeRotation::new("D", 1, None, true, 7, Some(now)).expect("test operation failed");
        let planned = time.rollover_at();
        let mut rotation = Rotation::Composite {
            time: Some(time),
            size: Some(SizeRotation {
                max_bytes: 1024,
                keep: 7,
            }),
            triggered: Some(Trigger::Size),
        };
        rotation.advance(now + 3_600.0);
        match &rotation {
            Rotation::Composite {
                time: Some(time), ..
            } => assert_eq!(time.rollover_at(), planned),
            _ => unreachable!(),
        }
    }
}
