//! 记录类型：生产者和 sink 之间传递的不可变单元.
//!
//! `message` 已经是渲染后的文本；
//! `fields` 只给 tracing/JSON sink 使用.
//! 文本与字段 key 使用 `Arc<str>`，clone 只增加引用计数，不复制字符串.
//!
//! 记录一旦进入队列就不再修改；
//! sink 只能读.
//! 这样 writer 不需要对单条记录加锁，也不会因下游阻塞而反向锁住生产者.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use smallvec::SmallVec;

use crate::level::Level;

/// 静态字符串 intern 缓存的容量上限.
///
/// 只缓存 `&'static str`；
/// 常见程序里的日志字面量样式有限，
/// 4096 条足以覆盖且内存有界.
const STATIC_CACHE_MAX: usize = 4096;

/// 每线程本地静态字符串缓存的槽位数.
///
/// 一个线程通常会反复执行若干固定调用点；
/// 256 个槽位足以覆盖常见字面量数量，超出时由直接映射覆盖旧项，
/// 不会无限增长.
const LOCAL_STATIC_SLOTS: usize = 256;

/// 全局静态字符串缓存：`(ptr, len)` → 共享文本.
type StaticCache = Mutex<HashMap<(usize, usize), Arc<str>>>;

static STATIC_CACHE: OnceLock<StaticCache> = OnceLock::new();

/// 线程本地缓存：最近命中的项 + 直接映射槽位表.
///
/// 典型线程只有少量 target/module/file；把 last 与 slots 放在同一个
/// `RefCell` 里，`intern_static` 每次只做一次 TLS 访问.
struct LocalStatics {
    last: Option<(usize, usize, Arc<str>)>,
    slots: [Option<(usize, usize, Arc<str>)>; LOCAL_STATIC_SLOTS],
}

thread_local! {
    static LOCAL_STATICS: RefCell<LocalStatics> = const {
        RefCell::new(LocalStatics {
            last: None,
            slots: [const { None }; LOCAL_STATIC_SLOTS],
        })
    };
}

/// 计算直接映射槽位.
///
/// 参数：`key` 是静态字符串的 `(ptr, len)`.
/// 返回值：`[0, LOCAL_STATIC_SLOTS)` 内的槽位下标.
/// 原因：命中路径不能退化成线性扫描；
/// 静态字符串地址稳定且通常对齐，右移去掉对齐位后再混入长度，
/// 避免连续字面量只占相邻槽位.
fn static_slot(key: (usize, usize)) -> usize {
    let mixed = (key.0 >> 3) ^ key.1.wrapping_mul(0x9E37_79B1);
    mixed & (LOCAL_STATIC_SLOTS - 1)
}

/// 把 `&'static str` 转换为共享 `Arc<str>`，同一字面量只分配一次.
///
/// 参数：`text` 必须是 `'static` 字面量或泄漏的静态字符串.
/// 返回值：指向缓存项的 `Arc<str>`；后续调用只增加引用计数.
/// 原因：`Arc::<str>::from(&str)` 每次都会分配；
/// 日志字面量地址在进程生命周期内稳定，
/// 可以用 `(ptr, len)` 安全区分并复用同一份 `Arc`.
/// 缓存有 `STATIC_CACHE_MAX` 上限，溢出时整体清空，
/// 不会无限增长.
///
/// 安全边界：动态 `&str` 不能传入；
/// 动态文本请直接构造 `Arc<str>`/`String`，或使用批量入口.
#[must_use]
pub fn intern_static(text: &'static str) -> Arc<str> {
    let key = (text.as_ptr() as usize, text.len());
    let slot = static_slot(key);
    let cached = LOCAL_STATICS.with(|cell| {
        let cache = cell.borrow();
        if let Some((ptr, len, arc)) = cache.last.as_ref() {
            if *ptr == key.0 && *len == key.1 {
                return Some(Arc::clone(arc));
            }
        }
        match &cache.slots[slot] {
            Some((ptr, len, arc)) if *ptr == key.0 && *len == key.1 => Some(Arc::clone(arc)),
            _ => None,
        }
    });
    if let Some(arc) = cached {
        return arc;
    }
    let cache = STATIC_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let arc = if let Some(arc) = map.get(&key) {
        Arc::clone(arc)
    } else {
        let arc: Arc<str> = Arc::from(text);
        if map.len() >= STATIC_CACHE_MAX {
            map.clear();
        }
        map.insert(key, Arc::clone(&arc));
        arc
    };
    drop(map);
    remember_static(key, &arc);
    arc
}

/// 把新解析到的静态字符串写回线程本地缓存.
///
/// 参数：`key` 是静态字符串的 `(ptr, len)`，`arc` 是共享文本.
/// 原因：槽位冲突时直接覆盖旧项；
/// 旧项仍由全局缓存持有，后续命中会重新写回，不会产生错误复用.
fn remember_static(key: (usize, usize), arc: &Arc<str>) {
    let slot = static_slot(key);
    LOCAL_STATICS.with(|cell| {
        let mut cache = cell.borrow_mut();
        cache.last = Some((key.0, key.1, Arc::clone(arc)));
        cache.slots[slot] = Some((key.0, key.1, Arc::clone(arc)));
    });
}

/// 结构化字段值，供 tracing 适配器和 JSON sink 使用.
#[derive(Clone, Debug, PartialEq)]
pub enum FieldValue {
    /// 共享字符串.
    Str(Arc<str>),
    /// 有符号整数.
    I64(i64),
    /// 无符号整数.
    U64(u64),
    /// 浮点数; 允许 NaN/Inf.
    F64(f64),
    /// 布尔值.
    Bool(bool),
}

impl std::fmt::Display for FieldValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FieldValue::Str(value) => formatter.write_str(value),
            FieldValue::I64(value) => write!(formatter, "{value}"),
            FieldValue::U64(value) => write!(formatter, "{value}"),
            FieldValue::F64(value) => write!(formatter, "{value}"),
            FieldValue::Bool(value) => write!(formatter, "{value}"),
        }
    }
}

/// 一个结构化字段.
#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    /// 字段名.
    pub key: Arc<str>,
    /// 字段值.
    pub value: FieldValue,
}

impl Field {
    /// 创建字段.
    ///
    /// 参数：`key` 是字段名；
    /// `value` 是字段值.
    /// 返回值：拥有所有权的字段.
    pub fn new(key: impl Into<Arc<str>>, value: impl Into<FieldValue>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }
}

impl From<&str> for FieldValue {
    /// 把借用字符串复制进 `Arc<str>`；
    /// 仅在构造字段时发生一次分配.
    fn from(value: &str) -> Self {
        FieldValue::Str(Arc::from(value))
    }
}

impl From<String> for FieldValue {
    /// 接管调用方已有的 `String`，避免再复制一份正文.
    fn from(value: String) -> Self {
        FieldValue::Str(Arc::from(value))
    }
}

impl From<Arc<str>> for FieldValue {
    /// 共享已有字符串，适用于高频重复的字段值.
    fn from(value: Arc<str>) -> Self {
        FieldValue::Str(value)
    }
}

impl From<i64> for FieldValue {
    /// 有符号整数按原值保存，不做窄化.
    fn from(value: i64) -> Self {
        FieldValue::I64(value)
    }
}

impl From<u64> for FieldValue {
    /// 无符号整数与 `i64` 分开保存，避免超过 `i64::MAX` 时截断.
    fn from(value: u64) -> Self {
        FieldValue::U64(value)
    }
}

impl From<f64> for FieldValue {
    /// 浮点保持原值；
    /// `NaN`/`Inf` 由下游格式化策略处理.
    fn from(value: f64) -> Self {
        FieldValue::F64(value)
    }
}

impl From<bool> for FieldValue {
    /// 布尔值直接保存，序列化时输出 `true`/`false`.
    fn from(value: bool) -> Self {
        FieldValue::Bool(value)
    }
}

/// 取当前墙钟时间.
///
/// Linux 使用 `CLOCK_REALTIME_COARSE`：日志时间戳通常只需要毫秒级精度，
/// 粗粒度时钟避免每条记录走完整的 `clock_gettime` 路径；其他平台回退标准时钟.
#[cfg(target_os = "linux")]
#[inline]
fn now_system_time() -> SystemTime {
    let mut timespec = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY：timespec 是本地有效输出缓冲区；CLOCK_REALTIME_COARSE 只读取时钟.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_REALTIME_COARSE, &mut timespec) };
    if result == 0 && timespec.tv_sec >= 0 {
        return SystemTime::UNIX_EPOCH
            + std::time::Duration::from_secs(timespec.tv_sec as u64)
            + std::time::Duration::from_nanos(timespec.tv_nsec as u64);
    }
    SystemTime::now()
}

#[cfg(not(target_os = "linux"))]
#[inline]
fn now_system_time() -> SystemTime {
    SystemTime::now()
}

/// 调用点元数据.
///
/// `timestamp` 在 `Record::new` 时采样；
/// 内置文件/控制台 sink 不消费它，保留是给自定义
/// sink 和 tracing 适配器使用.
/// 模块路径/文件/行号都是可选的，缺省不分配.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metadata {
    /// 路由 target.
    pub target: Arc<str>,
    /// Rust 模块路径.
    pub module_path: Option<Arc<str>>,
    /// 源文件.
    pub file: Option<Arc<str>>,
    /// 源文件行号.
    pub line: Option<u32>,
    /// 事件时间戳.
    pub timestamp: SystemTime,
}

impl Metadata {
    /// 用当前时间创建元数据.
    ///
    /// 参数：`target` 是路由目标.
    /// 返回值：不含调用点位置的元数据.
    pub fn new(target: impl Into<Arc<str>>) -> Self {
        Self {
            target: target.into(),
            module_path: None,
            file: None,
            line: None,
            timestamp: now_system_time(),
        }
    }

    /// 补充调用点位置.
    ///
    /// 参数：`module_path`/`file`/`line` 均可为 `None`.
    /// 返回值：链式返回自身.
    pub fn with_location(
        mut self,
        module_path: Option<Arc<str>>,
        file: Option<Arc<str>>,
        line: Option<u32>,
    ) -> Self {
        self.module_path = module_path;
        self.file = file;
        self.line = line;
        self
    }
}

/// 一条日志记录.
///
/// 大小约 184 字节（64 位平台，字段内联容量 2）.
/// 不装箱是为了避免生产者热路径多一次
/// 堆分配；
/// 队列满时单槽移动成本仍可控.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    /// 严重级别.
    pub level: Level,
    /// 已格式化的最终文本.
    pub message: Arc<str>,
    /// 调用点与时间元数据.
    pub metadata: Metadata,
    /// 大多数 tracing 事件只有 0–2 个字段.
    /// 内联容量 2 让常见情况不分配堆内存，同时把
    /// 队列槽从容量 4 的约 264B 降到约 184B；
    /// 纯文本记录（十亿行路径）不再为四个空字段
    /// 槽付出搬移成本.
    pub fields: SmallVec<[Field; 2]>,
}

impl Record {
    /// 用当前时间创建记录.
    ///
    /// 参数：`level` 是级别；
    /// `message` 是最终文本.
    /// 返回值：无 target、无字段的记录.
    pub fn new(level: Level, message: impl Into<Arc<str>>) -> Self {
        Self {
            level,
            message: message.into(),
            metadata: Metadata::new(""),
            fields: SmallVec::new(),
        }
    }

    /// 用指定 target 和当前时间创建记录.
    ///
    /// 参数：
    /// - `level`：严重级别；
    /// - `message`：已渲染的最终文本；
    /// - `target`：路由目标，调用方通常直接克隆 logger 名.
    ///
    /// 返回值：target 已就位的记录.
    /// 原因：[`Self::new`] 先分配空 target、再经 [`Self::with_target`] 覆盖，
    /// 每条记录会多一次无意义的 `Arc<str>` 分配与释放；
    /// 高频单条日志路径用本构造函数直接一步到位.
    pub fn new_with_target(level: Level, message: impl Into<Arc<str>>, target: Arc<str>) -> Self {
        Self::new_with_target_at(level, message, target, now_system_time())
    }

    /// 用调用方给定的时间戳创建记录.
    ///
    /// 参数：`timestamp` 是事件发生时间；
    /// 其余同 [`Self::new_with_target`].
    /// 返回值：target 与时间戳已就位的记录.
    /// 原因：runtime 已判定当前 sink 不需要时间戳时，
    /// 生产者跳过 `clock_gettime`，用 [`SystemTime::UNIX_EPOCH`] 占位.
    pub(crate) fn new_with_target_at(
        level: Level,
        message: impl Into<Arc<str>>,
        target: Arc<str>,
        timestamp: SystemTime,
    ) -> Self {
        Self {
            level,
            message: message.into(),
            metadata: Metadata {
                target,
                module_path: None,
                file: None,
                line: None,
                timestamp,
            },
            fields: SmallVec::new(),
        }
    }

    /// 设置路由 target.
    ///
    /// 参数：`target` 是 tracing target 或逻辑来源名.
    /// 返回值：链式返回自身，便于构造时串联.
    pub fn with_target(mut self, target: impl Into<Arc<str>>) -> Self {
        self.metadata.target = target.into();
        self
    }

    /// 设置调用点位置.
    ///
    /// 参数：`module_path`/`file`/`line` 均可为 `None`，缺省时不分配字符串.
    /// 返回值：链式返回自身.
    /// 原因：只有模板或自定义 sink 需要位置信息时才填充，纯文本路径保持空值.
    pub fn with_location(
        mut self,
        module_path: Option<Arc<str>>,
        file: Option<Arc<str>>,
        line: Option<u32>,
    ) -> Self {
        self.metadata.module_path = module_path;
        self.metadata.file = file;
        self.metadata.line = line;
        self
    }

    /// 追加一个结构化字段.
    ///
    /// 参数：`field` 是字段名与值的组合.
    /// 返回值：链式返回自身.
    /// 容量：`SmallVec` 内联 2 个字段，超过后按需堆分配，不预估上限.
    pub fn with_field(mut self, field: Field) -> Self {
        self.fields.push(field);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Miri 隔离模式不提供真实时钟，带时间戳的用例留在普通测试中.
    #[cfg(not(miri))]
    #[test]
    fn new_with_target_sets_message_and_target() {
        let target: Arc<str> = Arc::from("svc");
        let record = Record::new_with_target(Level::Info, "hello", Arc::clone(&target));
        assert_eq!(&*record.message, "hello");
        assert_eq!(&*record.metadata.target, "svc");
        assert!(record.metadata.module_path.is_none());
        assert!(record.fields.is_empty());
        // target 必须是共享同一个 Arc，而不是又复制了一份字符串.
        assert!(Arc::ptr_eq(&record.metadata.target, &target));
    }

    #[test]
    fn intern_static_reuses_the_same_arc() {
        const LITERAL: &str = "interned-static-message";
        let first = intern_static(LITERAL);
        let second = intern_static(LITERAL);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(&*first, LITERAL);
    }

    // 夹具需要 400 个进程生命周期字符串，刻意泄漏；Miri 的泄漏检查不适用于该用例.
    #[cfg(not(miri))]
    #[test]
    fn intern_static_cycles_past_local_slots_without_wrong_reuse() {
        // 400 > LOCAL_STATIC_SLOTS，必然发生直接映射冲突；
        // 冲突只能淘汰本地副本，不能把 A 的文本当成 B 返回.
        let texts: Vec<&'static str> = (0..400)
            .map(|index| {
                Box::leak(format!("static-cycle-{index}").into_boxed_str()) as &'static str
            })
            .collect();
        for _ in 0..2 {
            for text in &texts {
                let first = intern_static(text);
                let second = intern_static(text);
                assert!(Arc::ptr_eq(&first, &second));
                assert_eq!(&*first, *text);
            }
        }
    }
}
