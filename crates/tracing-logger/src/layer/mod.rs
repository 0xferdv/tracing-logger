//! `tracing_subscriber::Layer` 适配.
//!
//! 数据流：`tracing::Event` -> 按 target 前缀路由到核心 `Logger` -> 非阻塞入队 ->
//! 核心 writer 线程写 sink.layer 本身不做 I/O、不阻塞发送线程.
//!
//! 线程安全：
//! - 路由表用 `ArcSwap` 发布，reader 无锁；
//!   写路由用 `rcu`，避免并发更新互相覆盖.
//! - `IN_LAYER` 是线程本地递归保护；
//!   `is_writer_thread()` 阻止 sink 在 writer 内再次
//!   触发同一条日志管线.
//! - layer 的 `on_event` 使用 `Logger::log_record`；队列满时背压等待，
//!   不会丢事件，但会在调用线程上阻塞. 异步运行时应按吞吐配置队列容量.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::{intern_static, Field, FieldValue, Level, Logger, Record};
use arc_swap::ArcSwap;
use tracing::field::{Field as TracingField, Visit};
use tracing::subscriber::Interest;
use tracing::{Event, Level as TracingLevel, Metadata as TracingMetadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

thread_local! {
    /// 当前线程是否正在 layer 内处理事件.
    /// 用于阻断“日志 sink 又触发 tracing”造成的递归.
    static IN_LAYER: Cell<bool> = const { Cell::new(false) };
}

/// 进入 layer 的 RAII 守卫；
/// drop 时清除线程本地标记.
struct LayerGuard;

impl Drop for LayerGuard {
    /// 无论正常返回还是 panic 展开都清除标记，避免线程后续事件被永久丢弃.
    fn drop(&mut self) {
        IN_LAYER.with(|flag| flag.set(false));
    }
}

/// 前缀路由节点.
///
/// 按 UTF-8 字节建 trie，查找成本只与 target 长度有关，不再随路由条数线性增长.
#[derive(Default)]
struct RouteNode {
    /// 恰好以前缀结尾的 logger.
    logger: Option<Arc<Logger>>,
    /// 下一字节对应的子树.
    children: HashMap<u8, RouteNode>,
}

impl RouteNode {
    /// 插入一条前缀路由.
    ///
    /// 参数：`prefix` 是路由键；`logger` 是对应 logger.
    /// 返回值：无；相同键由调用方先更新 `routes`，这里只重建索引.
    fn insert(&mut self, prefix: &str, logger: Arc<Logger>) {
        let mut node = self;
        for byte in prefix.bytes() {
            node = node.children.entry(byte).or_default();
        }
        node.logger = Some(logger);
    }
}

/// 路由表.
///
/// `exact` 处理精确 target 的 O(1) 查找；其余目标走前缀 trie，按最长前缀匹配.
/// 匹配要求 target 等于前缀，或剩余部分以 `.`/`::`/`/` 开头，避免 `app` 误匹配
/// `application`.
#[derive(Default)]
struct RouteTable {
    /// 保留插入顺序的路由列表，供更新与控制路径使用.
    routes: Vec<(String, Arc<Logger>)>,
    /// 精确 target 索引.
    exact: HashMap<String, Arc<Logger>>,
    /// 最长前缀索引.
    prefix_root: RouteNode,
    /// 无路由命中时使用的 logger.
    fallback: Option<Arc<Logger>>,
}

impl RouteTable {
    /// 从路由列表与 fallback 重建索引.
    ///
    /// 参数：`routes` 是路由列表；`fallback` 是兜底 logger.
    /// 返回值：可直接发布的不可变路由快照.
    fn new(routes: Vec<(String, Arc<Logger>)>, fallback: Option<Arc<Logger>>) -> Self {
        let mut exact = HashMap::with_capacity(routes.len());
        let mut prefix_root = RouteNode::default();
        for (prefix, logger) in &routes {
            exact.insert(prefix.clone(), Arc::clone(logger));
            prefix_root.insert(prefix, Arc::clone(logger));
        }
        Self {
            routes,
            exact,
            prefix_root,
            fallback,
        }
    }

    /// 按最长前缀查找目标 logger.
    ///
    /// 参数：`target` 是 tracing 事件的 target.
    /// 返回值：命中的 logger；没有路由命中时返回 fallback.
    /// 匹配规则：完全相等，或剩余部分以 `.`/`::`/`/` 开头，避免 `app` 误匹配
    /// `application`.
    fn find(&self, target: &str) -> Option<Arc<Logger>> {
        if let Some(logger) = self.exact.get(target) {
            return Some(Arc::clone(logger));
        }
        let bytes = target.as_bytes();
        let mut node = &self.prefix_root;
        let mut best = None;
        let mut depth = 0usize;
        for byte in bytes {
            let Some(next) = node.children.get(byte) else {
                break;
            };
            node = next;
            depth += 1;
            if let Some(logger) = &node.logger {
                let boundary = depth == bytes.len()
                    || matches!(bytes[depth], b'.' | b'/')
                    || (bytes[depth] == b':' && bytes.get(depth + 1) == Some(&b':'));
                if boundary {
                    best = Some(logger);
                }
            }
        }
        best.map(Arc::clone)
            .or_else(|| self.fallback.as_ref().map(Arc::clone))
    }

    /// 收集路由表中所有 logger（按指针去重）.
    ///
    /// 返回值：`flush_all`/`close_all` 需要遍历的去重 logger 列表.
    /// 原因：用指针 `HashSet` 去重，控制路径从 O(R²) 降为 O(R).
    fn loggers(&self) -> Vec<Arc<Logger>> {
        let mut seen =
            HashSet::with_capacity(self.routes.len() + usize::from(self.fallback.is_some()));
        let mut loggers =
            Vec::with_capacity(self.routes.len() + usize::from(self.fallback.is_some()));
        for (_, logger) in &self.routes {
            if seen.insert(Arc::as_ptr(logger)) {
                loggers.push(Arc::clone(logger));
            }
        }
        if let Some(fallback) = &self.fallback {
            if seen.insert(Arc::as_ptr(fallback)) {
                loggers.push(Arc::clone(fallback));
            }
        }
        loggers
    }
}

/// layer 构造器.
///
/// `max_level` 是“最低严重度”：INFO 接收 INFO/WARN/ERROR；
/// TRACE/DEBUG 默认被过滤.
/// 核心 logger 自己的 level 还会再过滤一次，两者取更严格的一方.
pub struct TracingLayerBuilder {
    /// 按 target 前缀路由的 logger；
    /// 构建时按长度降序排序.
    routes: Vec<(String, Arc<Logger>)>,
    /// 无路由命中时使用的 logger.
    fallback: Option<Arc<Logger>>,
    /// layer 自身的数值级别上限.
    max_level: AtomicU8,
    /// 是否把 tracing target 写入消息.
    include_target: bool,
    /// 是否把事件字段追加到消息.
    include_fields: bool,
    /// 是否收集 span 链.
    include_spans: bool,
}

impl TracingLayerBuilder {
    /// 创建默认构造器：Info 级别，包含 target、字段与 span.
    pub fn new() -> Self {
        Self {
            routes: Vec::new(),
            fallback: None,
            max_level: AtomicU8::new(level_value(TracingLevel::INFO)),
            include_target: true,
            include_fields: true,
            include_spans: true,
        }
    }

    /// 路由一个 target：精确匹配，或 `crate` / `crate.module` / `crate/module` 前缀.
    pub fn route(mut self, target: impl Into<String>, logger: Arc<Logger>) -> Self {
        self.routes.push((target.into(), logger));
        self
    }

    /// 设置无路由匹配时的兜底 logger.
    ///
    /// 参数：`logger` 是兜底目标；
    /// 不设置时未匹配事件计入 `no_route` 并丢弃.
    pub fn fallback(mut self, logger: Arc<Logger>) -> Self {
        self.fallback = Some(logger);
        self
    }

    /// 设置 layer 自身的级别上限；
    /// 高于该级别的事件在进入路由前被过滤.
    pub fn max_level(mut self, level: TracingLevel) -> Self {
        self.max_level = AtomicU8::new(level_value(level));
        self
    }

    /// 是否把 tracing target 写入格式化文本.
    pub fn include_target(mut self, include: bool) -> Self {
        self.include_target = include;
        self
    }

    /// 是否把事件字段追加到消息末尾.
    pub fn include_fields(mut self, include: bool) -> Self {
        self.include_fields = include;
        self
    }

    /// 是否收集当前 span 链并写入消息前缀.
    pub fn include_spans(mut self, include: bool) -> Self {
        self.include_spans = include;
        self
    }

    /// 构造 layer.
    ///
    /// 返回值：可克隆的 layer 句柄，路由按 target 长度降序排列以保证最长前缀优先.
    pub fn build(self) -> TracingLayer {
        let mut routes = self.routes;
        routes.sort_by_key(|entry| std::cmp::Reverse(entry.0.len()));
        let table = RouteTable::new(routes, self.fallback);
        TracingLayer {
            inner: Arc::new(LayerInner {
                routes: ArcSwap::from_pointee(table),
                max_level: self.max_level,
                include_target: self.include_target,
                include_fields: self.include_fields,
                include_spans: self.include_spans,
                stats: LayerStats::default(),
            }),
        }
    }
}

impl Default for TracingLayerBuilder {
    /// 等价于 `TracingLayerBuilder::new()`.
    fn default() -> Self {
        Self::new()
    }
}

/// layer 的共享内部状态.
struct LayerInner {
    /// 无锁发布的路由表；
    /// 运行期可整体替换.
    routes: ArcSwap<RouteTable>,
    /// layer 级别上限.
    max_level: AtomicU8,
    /// 是否包含 target.
    include_target: bool,
    /// 是否包含字段.
    include_fields: bool,
    /// 是否包含 span 链.
    include_spans: bool,
    /// 计数器与最近告警.
    stats: LayerStats,
}

/// 可克隆的 layer 句柄；
/// clone 共享路由、级别和统计.
///
/// 应用可以保留一个句柄用于运行期改路由、`flush_all`/`close_all`，另一个 clone 装进
/// subscriber.
/// 路由变更对已经注册的 callsite 立即生效，因为 `register_callsite` 始终
/// 返回 `sometimes`.
#[derive(Clone)]
pub struct TracingLayer {
    inner: Arc<LayerInner>,
}

impl TracingLayer {
    /// 返回 layer 构造器.
    pub fn builder() -> TracingLayerBuilder {
        TracingLayerBuilder::new()
    }

    /// 新增或替换一条 target 路由；
    /// 对已注册 callsite 立即生效.
    ///
    /// 参数：`target` 是前缀或精确匹配键；
    /// `logger` 是目标 logger.
    pub fn set_route(&self, target: impl Into<String>, logger: Arc<Logger>) {
        let target = target.into();
        // `load_full() + store()` 会丢失并发更新；
        // `rcu` 基于最新路由表重试，
        // 多个线程在启动/热重载时改同一 layer 不会互相覆盖.
        self.inner.routes.rcu(move |current| {
            let mut routes = current.routes.clone();
            if let Some(existing) = routes.iter_mut().find(|(key, _)| key == &target) {
                existing.1 = Arc::clone(&logger);
            } else {
                routes.push((target.clone(), Arc::clone(&logger)));
            }
            routes.sort_by_key(|entry| std::cmp::Reverse(entry.0.len()));
            Arc::new(RouteTable::new(routes, current.fallback.clone()))
        });
    }

    /// 删除一条 target 路由.
    ///
    /// 参数：`target` 必须与注册时的键完全一致.
    pub fn remove_route(&self, target: &str) {
        self.inner.routes.rcu(|current| {
            let routes: Vec<_> = current
                .routes
                .iter()
                .filter(|(key, _)| key != target)
                .cloned()
                .collect();
            Arc::new(RouteTable::new(routes, current.fallback.clone()))
        });
    }

    /// 设置或清除兜底 logger；
    /// `None` 表示未匹配事件直接丢弃.
    pub fn set_fallback(&self, logger: Option<Arc<Logger>>) {
        self.inner
            .routes
            .rcu(|current| Arc::new(RouteTable::new(current.routes.clone(), logger.clone())));
    }

    /// 调整 layer 级别上限；
    /// 对后续事件立即生效.
    pub fn set_max_level(&self, level: TracingLevel) {
        self.inner
            .max_level
            .store(level_value(level), Ordering::Release);
    }

    /// 读取 layer 的累计计数快照.
    pub fn stats(&self) -> LayerStatsSnapshot {
        self.inner.stats.snapshot()
    }

    /// flush 所有被路由的 logger；
    /// 任一超时返回 false.timeout 是共享 deadline，不是 N×timeout.
    pub fn flush_all(&self, timeout: Duration) -> bool {
        let deadline = deadline_after(timeout);
        let mut ok = true;
        for logger in self.inner.routes.load_full().loggers() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            ok &= logger.flush(remaining);
        }
        ok
    }

    /// close 所有被路由的 logger（排空 + flush + stop），共用同一个 deadline.
    pub fn close_all(&self, timeout: Duration) -> bool {
        let deadline = deadline_after(timeout);
        let mut ok = true;
        for logger in self.inner.routes.load_full().loggers() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            ok &= logger.close(remaining);
        }
        ok
    }

    /// layer 级过滤：`max_level` 是最低严重度，高于它的事件直接丢弃.
    ///
    /// 参数：`metadata` 是 tracing 事件元数据.
    /// 返回值：事件严重度达到 layer 门限时为 `true`.
    fn accepts(&self, metadata: &TracingMetadata<'_>) -> bool {
        // `max_level` 是最低严重度，与 `tracing_subscriber::filter::LevelFilter` 一致：
        // INFO 接收 INFO/WARN/ERROR；
        // WARN 只接收 WARN/ERROR.
        level_value(*metadata.level()) >= self.inner.max_level.load(Ordering::Acquire)
    }

    /// 把一条 tracing 事件转换成核心记录并入队.
    ///
    /// 参数：`event` 是 tracing 事件；
    /// `ctx` 用于读取 span 作用域.
    /// 原因：先做廉价过滤（layer 级别、路由、核心 logger 级别），再做字段访问、
    /// span 收集和整行渲染，避免被过滤事件放大 CPU.
    fn forward<S>(&self, event: &Event<'_>, ctx: Context<'_, S>)
    where
        S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    {
        self.inner.stats.seen.fetch_add(1, Ordering::Relaxed);
        if !self.accepts(event.metadata()) {
            // 级别可能在 enabled 之后、on_event 之前变化；此时仍要拒绝，
            // 但 filtered 已由 enabled 记账，避免同一事件重复计数.
            return;
        }
        let target = event.metadata().target();
        let Some(logger) = self.inner.routes.load().find(target) else {
            self.inner.stats.no_route.fetch_add(1, Ordering::Relaxed);
            return;
        };
        // 先查目标 logger 的级别/关闭状态，再做字段访问、span 收集和整行渲染.
        // 目标被过滤时这些工作全部是浪费，高流量下会直接放大 CPU.
        let level = map_level(*event.metadata().level());
        if !logger.enabled(level) {
            self.inner
                .stats
                .core_rejected
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        let mut visitor = EventVisitor::new(self.inner.include_fields);
        event.record(&mut visitor);

        // 上面已检查 logger 根级别；
        // span/字段只影响渲染，放在廉价过滤之后.
        let mut span_names = Vec::new();
        if self.inner.include_spans && event.is_contextual() {
            if let Some(scope) = ctx.event_scope(event) {
                for span in scope.from_root() {
                    span_names.push(span.name().to_string());
                }
            }
        }
        let message = visitor.message.unwrap_or_default();
        // target 与消息/字段使用同一转义规则；同一份转义结果同时用于文本和 metadata，
        // 避免下游 sink 从 metadata 重新注入控制字符.
        let escaped_target = escape_text(target);
        let text = self.render(
            level,
            &escaped_target,
            &message,
            &visitor.fields,
            &span_names,
        );
        // 直接带 target 构造，避免先分配空 target 再覆盖；
        // tracing 事件高频，和 Logger::log 走同一条零冗余路径.
        let mut record = Record::new_with_target(level, Arc::from(text), Arc::from(escaped_target));
        if let Some(module_path) = event.metadata().module_path() {
            record.metadata.module_path = Some(intern_static(module_path));
        }
        if let Some(file) = event.metadata().file() {
            record.metadata.file = Some(intern_static(file));
        }
        record.metadata.line = event.metadata().line();
        for (key, value) in visitor.fields {
            record.fields.push(Field::new(key, value));
        }
        if !span_names.is_empty() {
            record
                .fields
                .push(Field::new("span", span_names.join(" > ")));
        }
        // 队列满时背压等待；事件不会因队列满被丢弃.
        if logger.log_record(record) {
            self.inner.stats.forwarded.fetch_add(1, Ordering::Relaxed);
        } else {
            self.inner
                .stats
                .core_rejected
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// 拼出最终的文本行；
    /// 字段与 span 名都做控制字符转义.
    ///
    /// 参数：`level` 是映射后的核心级别；`target` 是已转义的 tracing target；`message` 是事件消息；
    /// `fields` 是事件字段；
    /// `spans` 是 span 链.
    /// 返回值：可直接入队的单行文本.
    fn render(
        &self,
        level: Level,
        target: &str,
        message: &str,
        fields: &[(String, FieldValue)],
        spans: &[String],
    ) -> String {
        let mut text = String::with_capacity(64 + message.len() + fields.len() * 16);
        if self.inner.include_target {
            text.push_str(level.as_str());
            text.push(' ');
            text.push_str(target);
            text.push(':');
        } else {
            text.push_str(level.as_str());
        }
        if !message.is_empty() {
            text.push(' ');
            push_escaped(&mut text, message);
        }
        if self.inner.include_fields {
            for (key, value) in fields {
                text.push(' ');
                push_escaped(&mut text, key);
                text.push('=');
                match value {
                    FieldValue::Str(value) => push_escaped(&mut text, value),
                    other => {
                        let _ = write!(text, "{other}");
                    }
                }
            }
        }
        if self.inner.include_spans && !spans.is_empty() {
            text.push_str(" span=");
            for (index, span) in spans.iter().enumerate() {
                if index > 0 {
                    text.push_str(" > ");
                }
                push_escaped(&mut text, span);
            }
        }
        text
    }
}

impl<S> Layer<S> for TracingLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    /// 始终返回 `sometimes`，把级别判断留给 `enabled`.
    ///
    /// 原因：返回 `never` 会让整个 subscriber（包括其他 layer）关闭该 callsite，
    /// 也会让运行期修改 `max_level` 失效.
    fn register_callsite(&self, _metadata: &'static TracingMetadata<'static>) -> Interest {
        // 始终返回 sometimes：Layer 返回 never 会让整个 subscriber（包括其他 layer）
        // 关闭该 callsite，也会让运行期 max_level 修改失效.
        // 级别检查放在 enabled.
        Interest::sometimes()
    }

    /// layer 级过滤；
    /// 与 `TracingLayer::accepts` 使用同一套门限.
    fn enabled(&self, metadata: &TracingMetadata<'_>, _ctx: Context<'_, S>) -> bool {
        if self.accepts(metadata) {
            true
        } else if metadata.is_event() {
            // 级别过滤发生在 enabled，on_event 不会收到被过滤事件；
            // span 也会经过 enabled，但 filtered 的公共语义只统计事件.
            self.inner.stats.filtered.fetch_add(1, Ordering::Relaxed);
            false
        } else {
            true
        }
    }

    /// 事件入口：递归保护 + panic 隔离.
    ///
    /// 原因：writer 内的 sink 不能再次进入同一条管线；
    /// 线程本地 `IN_LAYER` 额外防止
    /// 非 writer 线程（例如 layer 自己触发）递归.
    /// panic 被隔离并计数，不能让 tracing 适配层拖垮业务线程.
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        // writer 内的 sink 不能再次进入同一条管线；
        // 线程本地 IN_LAYER 额外防止非
        // writer 线程（例如 layer 自己触发）递归.
        // 两者都在入队前检查.
        if crate::is_writer_thread() {
            self.inner.stats.reentrant.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if IN_LAYER.with(|flag| flag.replace(true)) {
            self.inner.stats.reentrant.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let _guard = LayerGuard;
        let result = panic::catch_unwind(AssertUnwindSafe(|| self.forward(event, ctx)));
        if result.is_err() {
            self.inner
                .stats
                .layer_panics
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// `Instant + Duration` 在极端 timeout 下会 panic；
/// SDK 不应因调用方传入
/// `Duration::MAX` 而崩溃.
///
/// 参数：`timeout` 是调用方预算.
/// 返回值：饱和后的 deadline；
/// 溢出时退化为约 10 年.
fn deadline_after(timeout: Duration) -> std::time::Instant {
    let now = std::time::Instant::now();
    now.checked_add(timeout)
        .unwrap_or_else(|| now + Duration::from_secs(10 * 365 * 24 * 3600))
}

/// 把 tracing 级别映射为可比较的数值（越大越严重）.
///
/// 参数：`level` 是 tracing 级别.
/// 返回值：1..5 的单调值，用于 layer 级过滤.
fn level_value(level: TracingLevel) -> u8 {
    match level {
        TracingLevel::TRACE => 1,
        TracingLevel::DEBUG => 2,
        TracingLevel::INFO => 3,
        TracingLevel::WARN => 4,
        TracingLevel::ERROR => 5,
    }
}

/// 把 tracing 级别映射为核心 `Level`.
///
/// 参数：`level` 是 tracing 级别.
/// 返回值：TRACE/DEBUG 都映射为 `Debug`，因为本 crate 不暴露 TRACE.
fn map_level(level: TracingLevel) -> Level {
    match level {
        TracingLevel::TRACE | TracingLevel::DEBUG => Level::Debug,
        TracingLevel::INFO => Level::Info,
        TracingLevel::WARN => Level::Warning,
        TracingLevel::ERROR => Level::Error,
    }
}

/// 把消息/字段中的控制字符转义后追加到输出.
///
/// 参数：`output` 是目标文本；
/// `value` 是 tracing 消息或字段值.
/// 原因：与 Python 格式化路径保持同一套注入防护：换行会伪造新日志行，ESC 会污染
/// 终端配色（甚至执行控制序列）.
fn push_escaped(output: &mut String, value: &str) {
    // C0/DEL 是绝大多数注入源；非 ASCII 再扫一遍 C1 控制字符.
    let needs_escape = value.bytes().any(|byte| byte < 0x20 || byte == 0x7f)
        || value.chars().any(|ch| ch.is_control() && !ch.is_ascii());
    if !needs_escape {
        output.push_str(value);
        return;
    }
    for ch in value.chars() {
        match ch {
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push('\t'),
            '\x1b' => output.push_str("\\x1b"),
            other if other.is_control() => {
                let _ = write!(output, "\\u{{{:x}}}", other as u32);
            }
            other => output.push(other),
        }
    }
}

/// 返回按注入防护规则转义后的独立文本.
///
/// 参数：`value` 是 tracing target 等需要同时写入消息和 metadata 的原始文本.
/// 返回值：CR/LF/ESC/C0/C1 已转义的新字符串.
fn escape_text(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    push_escaped(&mut output, value);
    output
}

/// tracing 事件访问器：提取 `message` 与结构化字段.
struct EventVisitor {
    /// `message` 字段的文本；
    /// 没有该字段时为 `None`.
    message: Option<String>,
    /// 其余字段，保序.
    fields: Vec<(String, FieldValue)>,
    /// 是否收集非 `message` 字段；
    /// 关闭时只取消息.
    collect_fields: bool,
}

impl EventVisitor {
    /// 创建访问器.
    ///
    /// 参数：`collect_fields` 决定是否保留非 `message` 字段.
    fn new(collect_fields: bool) -> Self {
        Self {
            message: None,
            fields: Vec::with_capacity(4),
            collect_fields,
        }
    }
}

impl Visit for EventVisitor {
    /// 记录字符串字段；
    /// `message` 单独保存.
    fn record_str(&mut self, field: &TracingField, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else if self.collect_fields {
            self.fields
                .push((field.name().to_string(), FieldValue::Str(Arc::from(value))));
        }
    }

    /// 记录 `Debug` 字段；
    /// 先格式化再按字符串保存.
    fn record_debug(&mut self, field: &TracingField, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        } else if self.collect_fields {
            let text = format!("{value:?}");
            self.fields
                .push((field.name().to_string(), FieldValue::Str(Arc::from(text))));
        }
    }

    /// 记录有符号整数字段；
    /// 保留原值，避免转字符串后再解析.
    fn record_i64(&mut self, field: &TracingField, value: i64) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else if self.collect_fields {
            self.fields
                .push((field.name().to_string(), FieldValue::I64(value)));
        }
    }

    /// 记录无符号整数字段；
    /// 超过 `i64::MAX` 时仍可正确保存.
    fn record_u64(&mut self, field: &TracingField, value: u64) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else if self.collect_fields {
            self.fields
                .push((field.name().to_string(), FieldValue::U64(value)));
        }
    }

    /// 记录浮点字段；
    /// `NaN`/`Inf` 原样保存.
    fn record_f64(&mut self, field: &TracingField, value: f64) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else if self.collect_fields {
            self.fields
                .push((field.name().to_string(), FieldValue::F64(value)));
        }
    }

    /// 记录布尔字段.
    fn record_bool(&mut self, field: &TracingField, value: bool) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else if self.collect_fields {
            self.fields
                .push((field.name().to_string(), FieldValue::Bool(value)));
        }
    }
}

/// layer 的原子计数器；
/// 所有字段只用于观测，使用 Relaxed.
#[derive(Default)]
struct LayerStats {
    /// 进入 layer 的事件数.
    seen: AtomicU64,
    /// 被 layer 级别过滤的事件数.
    filtered: AtomicU64,
    /// 无路由且无兜底而丢弃的事件数.
    no_route: AtomicU64,
    /// 重入被抑制的事件数.
    reentrant: AtomicU64,
    /// 成功转交给 logger 的事件数.
    forwarded: AtomicU64,
    /// 被核心 logger 拒绝的事件数.
    core_rejected: AtomicU64,
    /// 格式化/转发过程中的 panic 次数.
    layer_panics: AtomicU64,
}

/// layer 的只读计数快照. 所有计数使用 Relaxed, 仅用于观测.
#[derive(Clone, Debug, Default)]
pub struct LayerStatsSnapshot {
    /// 进入 layer 的事件数.
    pub seen: u64,
    /// 被级别或 callsite 过滤的事件数.
    pub filtered: u64,
    /// 无路由且无兜底而丢弃的事件数.
    pub no_route: u64,
    /// 在 layer 内回写日志而被抑制的事件数.
    pub reentrant: u64,
    /// 成功转交给 logger 的事件数.
    pub forwarded: u64,
    /// 被 logger 自身级别或队列拒绝的事件数.
    pub core_rejected: u64,
    /// 格式化/写入过程中的 panic 次数；
    /// panic 被隔离，不影响后续事件.
    pub layer_panics: u64,
}

impl LayerStats {
    /// 复制一份只读计数快照.
    ///
    /// 返回值：各计数器的 Relaxed 读取；
    /// 不保证跨字段严格一致，只用于观测.
    fn snapshot(&self) -> LayerStatsSnapshot {
        LayerStatsSnapshot {
            seen: self.seen.load(Ordering::Relaxed),
            filtered: self.filtered.load(Ordering::Relaxed),
            no_route: self.no_route.load(Ordering::Relaxed),
            reentrant: self.reentrant.load(Ordering::Relaxed),
            forwarded: self.forwarded.load(Ordering::Relaxed),
            core_rejected: self.core_rejected.load(Ordering::Relaxed),
            layer_panics: self.layer_panics.load(Ordering::Relaxed),
        }
    }
}
