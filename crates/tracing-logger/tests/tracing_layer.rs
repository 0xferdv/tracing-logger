//! tracing Layer integration tests; enabled by `cargo test --features tracing`.
#![cfg(feature = "tracing")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use tracing::Dispatch;
use tracing_logger::TracingLayer;
use tracing_logger::{
    FieldValue, Level, Logger, LoggerBuilder, Record, Sink, SinkConfig, SinkError,
};
use tracing_subscriber::layer::SubscriberExt;

#[derive(Default)]
struct CaptureSink {
    records: Mutex<Vec<Record>>,
    flushes: AtomicUsize,
    closes: AtomicUsize,
}

impl CaptureSink {
    fn records(&self) -> Vec<Record> {
        self.records.lock().expect("test operation failed").clone()
    }
}

impl Sink for CaptureSink {
    fn write(&self, record: &Record) -> Result<(), SinkError> {
        self.records
            .lock()
            .expect("test operation failed")
            .push(record.clone());
        Ok(())
    }

    fn flush(&self) -> Result<(), SinkError> {
        self.flushes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn close(&self) -> Result<(), SinkError> {
        self.closes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

fn logger_with(name: &str, level: Level, sink: Arc<CaptureSink>) -> Arc<Logger> {
    Arc::new(
        LoggerBuilder::new(name)
            .level(level)
            .queue_size(8192)
            .add_sink(SinkConfig::new("capture", sink))
            .build()
            .expect("logger"),
    )
}

fn build_dispatch(layer: &TracingLayer) -> Dispatch {
    Dispatch::new(tracing_subscriber::registry().with(layer.clone()))
}

#[test]
fn routes_message_fields_and_level() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::debug!(target: "demo", "hidden");
        tracing::info!(target: "demo", amount = 7, ok = true, "hello");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 1, "{records:?}");
    let record = &records[0];
    assert_eq!(record.level, Level::Info);
    assert_eq!(&*record.metadata.target, "demo");
    assert!(record.message.contains("INFO demo: hello"));
    assert!(record.message.contains("amount=7"));
    assert!(record.message.contains("ok=true"));
    assert!(record.metadata.file.is_some());
    assert!(record
        .fields
        .iter()
        .any(|field| { field.key.as_ref() == "amount" && field.value == FieldValue::I64(7) }));
    let stats = layer.stats();
    assert_eq!(stats.forwarded, 1);
    assert_eq!(stats.no_route, 0);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn level_filter_drops_lower_events_before_the_sink() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .max_level(tracing::Level::WARN)
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "demo", "filtered");
        tracing::warn!(target: "demo", "kept");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].level, Level::Warning);
    assert_eq!(layer.stats().seen, 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn no_route_and_fallback_are_counted() {
    let routed = Arc::new(CaptureSink::default());
    let fallback = Arc::new(CaptureSink::default());
    let routed_logger = logger_with("routed", Level::Info, routed.clone());
    let fallback_logger = logger_with("fallback", Level::Info, fallback.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&routed_logger))
        .fallback(Arc::clone(&fallback_logger))
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "demo", "routed");
        tracing::info!(target: "other", "fallback");
    });
    assert!(routed_logger.flush(Duration::from_secs(5)));
    assert!(fallback_logger.flush(Duration::from_secs(5)));
    assert_eq!(routed.lock_records(), 1);
    assert_eq!(fallback.lock_records(), 1);
    assert_eq!(layer.stats().no_route, 0);
    assert!(routed_logger.close(Duration::from_secs(5)));
    assert!(fallback_logger.close(Duration::from_secs(5)));

    let missing = TracingLayer::builder()
        .route(
            "demo",
            logger_with("only", Level::Info, Arc::new(CaptureSink::default())),
        )
        .build();
    let missing_dispatch = build_dispatch(&missing);
    tracing::dispatcher::with_default(&missing_dispatch, || {
        tracing::info!(target: "unknown", "nowhere");
    });
    assert_eq!(missing.stats().no_route, 1);
}

trait LockRecords {
    fn lock_records(&self) -> usize;
}

impl LockRecords for Arc<CaptureSink> {
    fn lock_records(&self) -> usize {
        self.records.lock().expect("test operation failed").len()
    }
}

#[test]
fn span_names_are_attached_to_the_record() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        let outer = tracing::info_span!("request", id = 1);
        outer.in_scope(|| {
            let inner = tracing::info_span!("db");
            inner.in_scope(|| tracing::info!(target: "demo", "inside"));
        });
    });
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert!(
        record.message.contains("span=request > db"),
        "{}",
        record.message
    );
    assert!(record.fields.iter().any(|field| {
        field.key.as_ref() == "span" && field.value == FieldValue::Str(Arc::from("request > db"))
    }));
    assert!(logger.close(Duration::from_secs(5)));
}

struct RecursiveSink {
    dispatch: Mutex<Option<Dispatch>>,
    records: Mutex<Vec<Record>>,
}

impl Sink for RecursiveSink {
    fn write(&self, record: &Record) -> Result<(), SinkError> {
        let dispatch = self.dispatch.lock().expect("test operation failed").clone();
        if let Some(dispatch) = dispatch {
            tracing::dispatcher::with_default(&dispatch, || {
                tracing::info!(target: "demo", "nested from sink");
            });
        }
        self.records
            .lock()
            .expect("test operation failed")
            .push(record.clone());
        Ok(())
    }
}

#[test]
fn writer_thread_recursion_is_blocked() {
    let sink = Arc::new(RecursiveSink {
        dispatch: Mutex::new(None),
        records: Mutex::new(Vec::new()),
    });
    let logger = Arc::new(
        LoggerBuilder::new("demo")
            .level(Level::Info)
            .queue_size(64)
            .add_sink(SinkConfig::new("recursive", sink.clone()))
            .build()
            .expect("test operation failed"),
    );
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .build();
    let dispatch = build_dispatch(&layer);
    *sink.dispatch.lock().expect("test operation failed") = Some(dispatch.clone());
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "demo", "outer");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.records.lock().expect("test operation failed").len(), 1);
    assert!(layer.stats().reentrant >= 1, "{:?}", layer.stats());
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn concurrent_emitters_preserve_all_events() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .build();
    let dispatch = build_dispatch(&layer);
    let mut handles = Vec::new();
    for worker in 0..4 {
        let dispatch = dispatch.clone();
        handles.push(thread::spawn(move || {
            tracing::dispatcher::with_default(&dispatch, || {
                for index in 0..500 {
                    tracing::info!(target: "demo", worker, index, "concurrent");
                }
            });
        }));
    }
    for handle in handles {
        handle.join().expect("test operation failed");
    }
    assert!(layer.flush_all(Duration::from_secs(10)));
    assert_eq!(sink.lock_records(), 2000);
    assert_eq!(layer.stats().forwarded, 2000);
    assert!(layer.close_all(Duration::from_secs(10)));
}

#[test]
fn multiline_messages_are_escaped_and_flush_close_work() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "demo", "line1\nline2");
    });
    assert!(layer.flush_all(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 1);
    assert!(records[0].message.contains("line1\\nline2"));
    assert!(!records[0].message.contains('\n'));
    assert!(layer.close_all(Duration::from_secs(5)));
    assert!(sink.closes.load(Ordering::Relaxed) >= 1);
}

#[test]
fn queue_full_backpressures_without_dropping_events() {
    struct SlowSink;
    impl Sink for SlowSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            thread::sleep(Duration::from_millis(5));
            Ok(())
        }
    }

    let logger = Arc::new(
        LoggerBuilder::new("demo")
            .level(Level::Info)
            .queue_size(1)
            .add_sink(SinkConfig::new("slow", Arc::new(SlowSink)))
            .build()
            .expect("test operation failed"),
    );
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        for index in 0..100 {
            tracing::info!(target: "demo", "event-{index}");
        }
    });
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(logger.snapshot().emitted.iter().sum::<u64>(), 100);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn concurrent_route_updates_do_not_lose_routes() {
    let layer = TracingLayer::builder().build();
    let dispatch = build_dispatch(&layer);
    let mut loggers = Vec::new();
    let mut sinks = Vec::new();
    let mut handles = Vec::new();
    for index in 0..8 {
        let sink = Arc::new(CaptureSink::default());
        let logger = logger_with(&format!("route-{index}"), Level::Info, sink.clone());
        sinks.push(sink);
        loggers.push(Arc::clone(&logger));
        let layer = layer.clone();
        handles.push(thread::spawn(move || {
            layer.set_route(format!("route-{index}"), logger);
        }));
    }
    for handle in handles {
        handle.join().expect("test operation failed");
    }
    tracing::dispatcher::with_default(&dispatch, || {
        for index in 0..8 {
            // `tracing` requires a constant target, so spell the eight cases out.
            match index {
                0 => tracing::info!(target: "route-0", "event"),
                1 => tracing::info!(target: "route-1", "event"),
                2 => tracing::info!(target: "route-2", "event"),
                3 => tracing::info!(target: "route-3", "event"),
                4 => tracing::info!(target: "route-4", "event"),
                5 => tracing::info!(target: "route-5", "event"),
                6 => tracing::info!(target: "route-6", "event"),
                _ => tracing::info!(target: "route-7", "event"),
            }
        }
    });
    for (index, logger) in loggers.iter().enumerate() {
        assert!(logger.flush(Duration::from_secs(5)));
        assert_eq!(sinks[index].lock_records(), 1, "route {index} was lost");
    }
    assert_eq!(layer.stats().no_route, 0, "{:?}", layer.stats());
    for logger in loggers.iter() {
        assert!(logger.close(Duration::from_secs(5)));
    }
}

#[test]
fn runtime_route_updates_are_visible() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder().build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "demo", "before");
    });
    assert_eq!(layer.stats().no_route, 1);
    layer.set_route("demo", Arc::clone(&logger));
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "demo", "after");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.lock_records(), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn target_is_escaped_like_messages_and_fields() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder()
        .fallback(Arc::clone(&logger))
        .build();
    let dispatch = build_dispatch(&layer);
    let target = "bad\r\n\x1b[31mtarget\x01";
    // tracing target 必须是静态字符串；用 Box::leak 仅为构造这条恶意 callsite.
    let target: &'static str = Box::leak(target.to_string().into_boxed_str());
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target, "safe");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 1);
    assert!(!records[0].message.contains(['\r', '\n', '\x1b', '\x01']));
    assert!(
        records[0]
            .message
            .contains("bad\\r\\n\\x1b[31mtarget\\u{1}"),
        "{:?}",
        records[0].message
    );
    assert!(!records[0]
        .metadata
        .target
        .contains(['\r', '\n', '\x1b', '\x01']));
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn filtered_counter_excludes_spans() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Info, sink.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .max_level(tracing::Level::WARN)
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        let _span = tracing::info_span!("not-an-event").entered();
        tracing::info!(target: "demo", "filtered");
        tracing::warn!(target: "demo", "kept");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(layer.stats().filtered, 1);
    assert_eq!(layer.stats().seen, 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn max_level_can_be_changed_at_runtime() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with("demo", Level::Debug, sink.clone());
    let layer = TracingLayer::builder()
        .route("demo", Arc::clone(&logger))
        .max_level(tracing::Level::INFO)
        .build();
    let dispatch = build_dispatch(&layer);
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::debug!(target: "demo", "hidden");
        tracing::info!(target: "demo", "visible");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.lock_records(), 1);
    layer.set_max_level(tracing::Level::DEBUG);
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::debug!(target: "demo", "now visible");
    });
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.lock_records(), 2);
    assert!(logger.close(Duration::from_secs(5)));
}
