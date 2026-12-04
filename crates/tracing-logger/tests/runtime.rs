use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime};

use tracing_logger::{
    BuildError, FileSink, FileSinkOptions, Level, Logger, LoggerBuilder, Record, Rotation, Sink,
    SinkConfig, SinkError, SizeRotation,
};

#[derive(Default)]
struct CaptureSink {
    records: Mutex<Vec<Record>>,
    flushes: AtomicUsize,
    closes: AtomicUsize,
}

impl CaptureSink {
    fn count(&self) -> usize {
        self.records.lock().unwrap().len()
    }

    fn records(&self) -> Vec<Record> {
        self.records.lock().unwrap().clone()
    }
}

impl Sink for CaptureSink {
    fn write(&self, record: &Record) -> Result<(), SinkError> {
        self.records.lock().unwrap().push(record.clone());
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

/// 纯文本测试 sink：声明不需要时间戳，验证生产者跳过时钟采样.
#[derive(Default)]
struct NoTimestampSink {
    records: Mutex<Vec<Record>>,
}

impl Sink for NoTimestampSink {
    fn needs_timestamp(&self) -> bool {
        false
    }

    fn write(&self, record: &Record) -> Result<(), SinkError> {
        self.records.lock().unwrap().push(record.clone());
        Ok(())
    }
}

struct FailSink;
impl Sink for FailSink {
    fn write(&self, _record: &Record) -> Result<(), SinkError> {
        Err(SinkError::new("intentional failure"))
    }
}

struct PanicSink;

impl Sink for PanicSink {
    fn write(&self, _record: &Record) -> Result<(), SinkError> {
        panic!("intentional sink panic");
    }
}

struct SlowSink {
    delay: Duration,
}

impl Sink for SlowSink {
    fn write(&self, _record: &Record) -> Result<(), SinkError> {
        thread::sleep(self.delay);
        Ok(())
    }
}

fn logger_with(sink: Arc<dyn Sink>, queue_size: usize) -> Logger {
    LoggerBuilder::new("test")
        .queue_size(queue_size)
        .add_sink(SinkConfig::new("capture", sink))
        .build()
        .expect("build logger")
}

#[test]
fn logs_in_order_and_filters_levels() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("test")
        .level(Level::Info)
        .add_sink(SinkConfig::new("capture", sink.clone()))
        .build()
        .unwrap();
    assert!(!logger.log(Level::Debug, "hidden"));
    assert!(logger.log(Level::Info, "first"));
    assert!(logger.log(Level::Error, "second"));
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 2);
    assert_eq!(&*records[0].message, "first");
    assert_eq!(records[0].level, Level::Info);
    assert_eq!(&*records[0].metadata.target, "test");
    assert_eq!(&*records[1].message, "second");
    assert_eq!(records[1].level, Level::Error);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn rate_limit_applies_backpressure_instead_of_dropping() {
    // rate=1 时第二条记录要等到下一个秒窗口，但必须最终被接受；
    // 旧实现直接返回 false，调用方会看到记录被静默丢弃.
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("rate-wait")
        .rate_limit(1)
        .add_sink(SinkConfig::new("capture", sink.clone()))
        .build()
        .unwrap();
    assert!(logger.log(Level::Info, "first"));
    assert!(logger.log(Level::Info, "second"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.count(), 2);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn preformatted_block_larger_than_rate_limit_is_accepted() {
    // 块行数大于每秒配额时按窗口分段等待，而不是整块永久拒收.
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("rate-block")
        .rate_limit(2)
        .add_sink(SinkConfig::new("capture", sink.clone()))
        .build()
        .unwrap();
    assert_eq!(
        logger.log_preformatted_block(Level::Info, "one\ntwo\nthree"),
        3
    );
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 3);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn default_sink_receives_real_timestamp() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with(sink.clone(), 64);
    assert!(logger.log(Level::Info, "with-time"));
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 1);
    assert!(records[0].metadata.timestamp > SystemTime::UNIX_EPOCH);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn sink_opt_out_of_timestamp_skips_producer_clock() {
    let sink = Arc::new(NoTimestampSink::default());
    let logger = LoggerBuilder::new("no-time")
        .add_sink(SinkConfig::new("text", sink.clone()))
        .build()
        .unwrap();
    assert!(logger.log(Level::Info, "text-only"));
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].metadata.timestamp, SystemTime::UNIX_EPOCH);
    drop(records);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn flush_is_a_barrier() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with(sink.clone(), 1024);
    for index in 0..500 {
        assert!(logger.log(Level::Info, format!("record-{index}")));
    }
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.count(), 500);
    assert!(sink.flushes.load(Ordering::Relaxed) >= 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn close_drains_and_rejects_new_records() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with(sink.clone(), 1024);
    for index in 0..300 {
        logger.log(Level::Info, format!("record-{index}"));
    }
    assert!(logger.close(Duration::from_secs(5)));
    assert_eq!(sink.count(), 300);
    assert_eq!(sink.closes.load(Ordering::Relaxed), 1);
    assert!(!logger.alive());
    assert!(!logger.log(Level::Info, "after close"));
}

#[test]
fn full_queue_backpressures_without_losing_records() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("test")
        .queue_size(1)
        .add_sink(SinkConfig::new("capture", sink.clone()))
        .build()
        .unwrap();
    for index in 0..200 {
        logger.log(Level::Info, format!("record-{index}"));
    }
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.count(), 200);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn slow_writer_backpressures_producers() {
    let sink = Arc::new(SlowSink {
        delay: Duration::from_millis(1),
    });
    let logger = LoggerBuilder::new("test")
        .queue_size(2)
        .add_sink(SinkConfig::new("slow", sink))
        .build()
        .unwrap();
    for index in 0..50 {
        assert!(logger.log(Level::Info, format!("record-{index}")));
    }
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn sink_errors_and_panics_are_isolated() {
    let capture = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("test")
        .add_sink(SinkConfig::new("fail", Arc::new(FailSink)))
        .add_sink(SinkConfig::new("panic", Arc::new(PanicSink)))
        .add_sink(SinkConfig::new("capture", capture.clone()))
        .build()
        .unwrap();
    assert!(logger.log(Level::Info, "one"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.alive());
    assert_eq!(capture.count(), 1);
    let snapshot = logger.snapshot();
    assert!(snapshot.write_errors >= 1);
    assert!(snapshot.sink_panics >= 1);
    let fail = snapshot
        .sinks
        .iter()
        .find(|sink| sink.name == "fail")
        .unwrap();
    let panics = snapshot
        .sinks
        .iter()
        .find(|sink| sink.name == "panic")
        .unwrap();
    assert!(fail.errors >= 1);
    assert!(panics.panics >= 1);
    assert!(logger.log(Level::Info, "two"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(capture.count(), 2);
    assert!(logger.close(Duration::from_secs(5)));
    let snapshot = logger.snapshot();
    assert_eq!(snapshot.queued_records, 0, "{snapshot:?}");
    assert_eq!(snapshot.queued_bytes, 0, "{snapshot:?}");
}

#[test]
fn concurrent_producers_preserve_all_records() {
    let capture = Arc::new(CaptureSink::default());
    let logger = logger_with(capture.clone(), 8192);
    let mut handles = Vec::new();
    for worker in 0..4 {
        let logger = logger.clone();
        handles.push(thread::spawn(move || {
            for index in 0..500 {
                assert!(logger.log(Level::Info, format!("worker-{worker}-{index}")));
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert!(logger.flush(Duration::from_secs(10)));
    assert_eq!(capture.count(), 2000);
    assert!(logger.close(Duration::from_secs(10)));
}

#[test]
fn dynamic_sink_addition_routes_later_records() {
    let first = Arc::new(CaptureSink::default());
    let logger = logger_with(first.clone(), 1024);
    for index in 0..10 {
        logger.log(Level::Info, format!("before-{index}"));
    }
    assert!(logger.flush(Duration::from_secs(5)));
    let second = Arc::new(CaptureSink::default());
    logger.add_sink(SinkConfig::new("second", second.clone()));
    for index in 0..10 {
        logger.log(Level::Info, format!("after-{index}"));
    }
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(first.count(), 20);
    assert!(second.count() >= 10, "second sink saw {}", second.count());
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn adding_timestamp_sink_turns_capture_back_on() {
    let text = Arc::new(NoTimestampSink::default());
    let logger = LoggerBuilder::new("late-time")
        .add_sink(SinkConfig::new("text", text.clone()))
        .build()
        .unwrap();
    assert!(logger.log(Level::Info, "before"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(
        text.records.lock().unwrap()[0].metadata.timestamp,
        SystemTime::UNIX_EPOCH
    );

    let timed = Arc::new(CaptureSink::default());
    logger.add_sink(SinkConfig::new("timed", timed.clone()));
    assert!(logger.log(Level::Info, "after"));
    assert!(logger.flush(Duration::from_secs(5)));
    let records = timed.records();
    assert_eq!(records.len(), 1);
    assert!(records[0].metadata.timestamp > SystemTime::UNIX_EPOCH);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn sink_level_ranges_split_streams() {
    let low = Arc::new(CaptureSink::default());
    let high = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("split")
        .add_sink(SinkConfig::new("low", low.clone()).levels(None, Some(Level::Error)))
        .add_sink(SinkConfig::new("high", high.clone()).levels(Some(Level::Error), None))
        .build()
        .unwrap();
    logger.log(Level::Info, "info");
    logger.log(Level::Error, "error");
    logger.log(Level::Critical, "critical");
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(low.count(), 1);
    assert_eq!(high.count(), 2);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn public_types_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Logger>();
    assert_send_sync::<SinkConfig>();
    assert_send_sync::<tracing_logger::FileSink>();
    assert_send_sync::<tracing_logger::ConsoleSink>();
}

#[test]
fn logger_drop_flushes_without_explicit_close() {
    let sink = Arc::new(CaptureSink::default());
    {
        let logger = logger_with(sink.clone(), 128);
        for index in 0..100 {
            logger.log(Level::Info, format!("record-{index}"));
        }
    }
    // Last Logger handle dropped: worker drains, flushes and closes on disconnect.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.closes.load(Ordering::Relaxed) == 0 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.count(), 100);
    assert_eq!(sink.closes.load(Ordering::Relaxed), 1);
}

#[test]
fn log_many_uses_one_batch_and_preserves_order() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with(sink.clone(), 1024);
    let records: Vec<Record> = (0..100)
        .map(|index| Record::new(Level::Info, format!("many-{index}")))
        .collect();
    assert_eq!(logger.log_many(records), 100);
    assert!(logger.flush(Duration::from_secs(5)));
    let captured = sink.records();
    assert_eq!(captured.len(), 100);
    assert_eq!(&*captured[0].message, "many-0");
    assert_eq!(&*captured[99].message, "many-99");
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn concurrent_add_sink_does_not_lose_updates() {
    let first = Arc::new(CaptureSink::default());
    let logger = logger_with(first.clone(), 8192);
    let mut sinks = Vec::new();
    let mut handles = Vec::new();
    for index in 0..16 {
        let sink = Arc::new(CaptureSink::default());
        sinks.push(Arc::clone(&sink));
        let logger = logger.clone();
        handles.push(thread::spawn(move || {
            logger.add_sink(SinkConfig::new(format!("sink-{index}"), sink));
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    logger.log(Level::Info, "after-concurrent-add");
    assert!(logger.flush(Duration::from_secs(5)));
    for sink in sinks.iter() {
        assert_eq!(sink.count(), 1, "a concurrently added sink was lost");
    }
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn flush_from_the_writers_own_sink_returns_instead_of_deadlocking() {
    struct SelfFlushingSink {
        logger: Mutex<Option<Logger>>,
    }
    impl Sink for SelfFlushingSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            let logger = self.logger.lock().unwrap().clone();
            if let Some(logger) = logger {
                // Must be rejected immediately (same writer); enqueueing would wait forever.
                assert!(!logger.flush(Duration::from_secs(5)));
            }
            Ok(())
        }
    }

    let sink = Arc::new(SelfFlushingSink {
        logger: Mutex::new(None),
    });
    let logger = LoggerBuilder::new("test")
        .queue_size(16)
        .add_sink(SinkConfig::new("self-flush", sink.clone()))
        .build()
        .unwrap();
    *sink.logger.lock().unwrap() = Some(logger.clone());
    assert!(logger.log(Level::Info, "one"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn logging_from_the_writers_own_sink_is_counted_as_reentrant() {
    struct RecursiveSink {
        logger: Mutex<Option<Logger>>,
    }
    impl Sink for RecursiveSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            if let Some(logger) = self.logger.lock().unwrap().clone() {
                assert!(!logger.log(Level::Info, "nested"));
            }
            Ok(())
        }
    }

    let sink = Arc::new(RecursiveSink {
        logger: Mutex::new(None),
    });
    let logger = LoggerBuilder::new("test")
        .queue_size(16)
        .add_sink(SinkConfig::new("recursive", sink.clone()))
        .build()
        .unwrap();
    *sink.logger.lock().unwrap() = Some(logger.clone());
    assert!(logger.log(Level::Info, "outer"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.log(Level::Info, "outer"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn close_succeeds_even_when_stop_cannot_enter_a_full_queue() {
    let sink = Arc::new(SlowSink {
        delay: Duration::from_millis(20),
    });
    let logger = LoggerBuilder::new("test")
        .queue_size(1)
        .add_sink(SinkConfig::new("slow", sink))
        .build()
        .unwrap();
    for index in 0..50 {
        logger.log(Level::Info, format!("record-{index}"));
    }
    assert!(logger.close(Duration::from_secs(5)));
    assert!(!logger.alive());
}

#[test]
fn duplicate_dynamic_sink_name_is_rejected() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with(sink.clone(), 64);
    assert!(!logger.try_add_sink(SinkConfig::new("capture", sink)));
    assert_eq!(logger.snapshot().sinks.len(), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn close_reports_flush_failure_instead_of_masking_it() {
    struct FlushFailSink;
    impl Sink for FlushFailSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            Ok(())
        }
        fn flush(&self) -> Result<(), SinkError> {
            Err(SinkError::new("flush failed"))
        }
    }

    let logger = LoggerBuilder::new("test")
        .queue_size(64)
        .add_sink(SinkConfig::new("flush-fail", Arc::new(FlushFailSink)))
        .build()
        .unwrap();
    assert!(logger.log(Level::Info, "one"));
    assert!(!logger.close(Duration::from_secs(5)));
    assert!(!logger.alive());
    // 幂等 close / stopped 之后的 flush 都必须保留第一次关停的真实结果，不能粉饰成成功.
    assert!(!logger.close(Duration::from_secs(5)));
    assert!(!logger.flush(Duration::from_secs(5)));
}

#[test]
fn set_sinks_closes_removed_sinks_and_rejects_duplicate_names() {
    let first = Arc::new(CaptureSink::default());
    let logger = logger_with(first.clone(), 64);
    let second = Arc::new(CaptureSink::default());
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new("second", second.clone())]));
    // close 由 writer 线程异步执行；
    // 等待它发生.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while first.closes.load(Ordering::Relaxed) == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        first.closes.load(Ordering::Relaxed),
        1,
        "a sink explicitly handed over to close_removed must be closed"
    );

    // 重名表必须整表拒绝，不能安装两个同名 sink.
    logger.set_sinks(vec![
        SinkConfig::new("dup", Arc::new(CaptureSink::default())),
        SinkConfig::new("dup", Arc::new(CaptureSink::default())),
    ]);
    let snapshot = logger.snapshot();
    assert_eq!(snapshot.sinks.len(), 1);
    assert_eq!(snapshot.sinks[0].name, "second");

    logger.log(Level::Info, "after");
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(second.count() >= 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn set_sinks_does_not_close_removed_sink_by_default() {
    let first = Arc::new(CaptureSink::default());
    let logger = logger_with(first.clone(), 64);
    let second = Arc::new(CaptureSink::default());
    assert!(logger.set_sinks(vec![SinkConfig::new("second", second)]));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(
        first.closes.load(Ordering::Relaxed),
        0,
        "the creator owns a shared sink; default replacement must not close it"
    );
    assert!(logger.close(Duration::from_secs(5)));
    assert_eq!(first.closes.load(Ordering::Relaxed), 0);
}

#[test]
fn set_sinks_from_writer_thread_is_rejected() {
    struct ControlSink {
        logger: Mutex<Option<Arc<Logger>>>,
        accepted: AtomicUsize,
    }
    impl Sink for ControlSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            let logger = self.logger.lock().unwrap().clone();
            if let Some(logger) = logger {
                let replacement = SinkConfig::new("other", Arc::new(CaptureSink::default()));
                if !logger.set_sinks(vec![replacement]) {
                    self.accepted.fetch_add(1, Ordering::Relaxed);
                }
            }
            Ok(())
        }
    }
    let sink = Arc::new(ControlSink {
        logger: Mutex::new(None),
        accepted: AtomicUsize::new(0),
    });
    let logger = LoggerBuilder::new("writer-guard")
        .queue_size(64)
        .add_sink(SinkConfig::new("control", sink.clone()))
        .build()
        .unwrap();
    *sink.logger.lock().unwrap() = Some(Arc::new(logger.clone()));
    assert!(logger.log(Level::Info, "one"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.accepted.load(Ordering::Relaxed), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn file_sink_level_bounds_apply_through_sink_config() {
    let dir = std::env::temp_dir().join(format!("tracing-level-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("level.log");
    let sink = FileSink::new(
        &path,
        FileSinkOptions {
            min_level: Some(Level::Error.as_i32()),
            ..Default::default()
        },
    )
    .unwrap();
    let logger = LoggerBuilder::new("level-bounds")
        .queue_size(64)
        .add_sink(SinkConfig::new("file", Arc::new(sink)))
        .build()
        .unwrap();
    logger.log(Level::Info, "should-be-filtered");
    logger.log(Level::Error, "kept");
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.close(Duration::from_secs(5)));
    let text = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(!text.contains("should-be-filtered"), "{text}");
    assert!(text.contains("kept"), "{text}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn failed_rotation_backoff_applies_within_one_batch() {
    let dir = std::env::temp_dir().join(format!("tracing-backoff-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("app.log");
    for index in 1..=3 {
        std::fs::write(dir.join(format!("app.log.{index}")), b"x").unwrap();
    }
    // .4 是目录，使 .3 -> .4 的目标“已存在”，触发轮转跳过 + 退避.
    std::fs::create_dir_all(dir.join("app.log.4")).unwrap();
    let sink = FileSink::new(
        &path,
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 1,
                keep: 10,
            })),
            flush_each: false,
            ..Default::default()
        },
    )
    .unwrap();
    let texts: Vec<String> = (0..100)
        .map(|index| format!("record-{index:03}-abcdefghij"))
        .collect();
    let refs: Vec<&str> = texts.iter().map(String::as_str).collect();
    let _ = sink.write_many(&refs);
    let warnings = sink.take_warnings();
    let retries = warnings
        .iter()
        .filter(|warning| warning.contains("rotation target already exists"))
        .count();
    assert!(
        retries <= 2,
        "rotation failure was retried per record within one batch ({retries} times): {warnings:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sink_config_validation_rejects_empty_names_and_inverted_levels() {
    let sink = Arc::new(CaptureSink::default());
    match LoggerBuilder::new("bad-name")
        .queue_size(64)
        .add_sink(SinkConfig::new("  ", sink))
        .build()
    {
        Err(BuildError::InvalidSink(_)) => {}
        _ => panic!("empty sink name must be rejected"),
    }
    match LoggerBuilder::new("bad-levels")
        .queue_size(64)
        .add_sink(
            SinkConfig::new("x", Arc::new(CaptureSink::default()))
                .levels(Some(Level::Warning), Some(Level::Info)),
        )
        .build()
    {
        Err(BuildError::InvalidSink(_)) => {}
        _ => panic!("min_level >= max_level must be rejected"),
    }

    let logger = logger_with(Arc::new(CaptureSink::default()), 64);
    assert!(!logger.try_add_sink(SinkConfig::new(" ", Arc::new(CaptureSink::default()))));
    assert!(!logger.try_add_sink(
        SinkConfig::new("y", Arc::new(CaptureSink::default()))
            .levels(Some(Level::Warning), Some(Level::Info))
    ));
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn queue_byte_budget_accepts_oversized_payloads_and_releases_after_close() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("budget")
        .queue_size(16)
        .max_queued_bytes(1024)
        .add_sink(SinkConfig::new("capture", sink.clone()))
        .build()
        .unwrap();

    assert!(logger.log(Level::Info, "x".repeat(4096)));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.count(), 1);
    let snapshot = logger.snapshot();
    assert_eq!(snapshot.queue_byte_capacity, 1024);
    assert_eq!(snapshot.queued_bytes, 0, "{snapshot:?}");

    assert!(logger.log(Level::Info, "small"));
    assert!(logger.close(Duration::from_secs(5)));
    let snapshot = logger.snapshot();
    assert_eq!(snapshot.queued_records, 0, "{snapshot:?}");
    assert_eq!(snapshot.queued_bytes, 0, "{snapshot:?}");
}

#[test]
fn reusable_record_batch_submits_and_clears() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("batch-api")
        .queue_size(64)
        .max_queued_bytes(1 << 20)
        .add_sink(SinkConfig::new(
            "capture",
            Arc::clone(&sink) as Arc<dyn Sink>,
        ))
        .build()
        .unwrap();

    let mut batch = logger.batch();
    for index in 0..100 {
        batch.push(Record::new(Level::Info, format!("batch-{index}")));
    }
    assert_eq!(logger.log_batch(&mut batch), 100);
    assert!(batch.is_empty());
    assert_eq!(batch.bytes(), 0);

    for index in 0..20 {
        batch.push(Record::new(Level::Warning, format!("second-{index}")));
    }
    assert_eq!(logger.log_batch(&mut batch), 20);
    assert!(logger.close(Duration::from_secs(5)));
    assert_eq!(sink.count(), 120);
}

#[test]
fn batch_producer_flushes_on_size_and_drop_and_sets_target() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("batch-producer")
        .level(Level::Info)
        .queue_size(1024)
        .add_sink(SinkConfig::new(
            "capture",
            Arc::clone(&sink) as Arc<dyn Sink>,
        ))
        .build()
        .unwrap();

    {
        let mut producer = logger.batch_producer_with_size(4);
        assert!(!producer.log(Level::Debug, "filtered"));
        for index in 0..10 {
            assert!(producer.log(Level::Info, format!("producer-{index}")));
        }
        // 两次 4 条自动提交，剩下 2 条在本地.
        assert_eq!(producer.accepted(), 8);
        assert_eq!(producer.len(), 2);
        assert_eq!(producer.flush(), 2);
        assert_eq!(producer.accepted(), 10);
    }
    {
        // Drop 负责提交余数，不必显式 flush.
        let mut producer = logger.batch_producer_with_size(64);
        assert!(producer.log(Level::Info, "drop-me"));
    }
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 11);
    assert_eq!(&*records[0].message, "producer-0");
    assert_eq!(&*records[0].metadata.target, "batch-producer");
    assert_eq!(&*records[10].message, "drop-me");
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn log_static_reuses_interned_text_and_sets_target() {
    const LITERAL: &str = "a-static-log-line";
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("static-log")
        .level(Level::Info)
        .add_sink(SinkConfig::new(
            "capture",
            Arc::clone(&sink) as Arc<dyn Sink>,
        ))
        .build()
        .unwrap();

    assert!(logger.log_static(Level::Info, LITERAL));
    assert!(logger.log_static(Level::Info, LITERAL));
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 2);
    assert_eq!(&*records[0].message, LITERAL);
    assert_eq!(&*records[0].metadata.target, "static-log");
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn preformatted_block_writes_lines_with_one_enqueue() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("block-api")
        .queue_size(16)
        .max_queued_bytes(1 << 20)
        .add_sink(SinkConfig::new(
            "capture",
            Arc::clone(&sink) as Arc<dyn Sink>,
        ))
        .build()
        .unwrap();

    assert_eq!(logger.log_preformatted_block(Level::Info, ""), 0);
    assert_eq!(
        logger.log_preformatted_block(Level::Info, "first\nsecond\nthird\n"),
        3
    );
    assert!(logger.close(Duration::from_secs(5)));
    let records = sink.records();
    assert_eq!(records.len(), 3, "{records:?}");
    assert_eq!(records[0].message.as_ref(), "first");
    assert_eq!(records[2].message.as_ref(), "third");
}

#[test]
fn close_waits_for_producers_and_loses_no_accepted_records() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("close-gate")
        .queue_size(1_000_000)
        .max_queued_bytes(1 << 30)
        .add_sink(SinkConfig::new(
            "capture",
            Arc::clone(&sink) as Arc<dyn Sink>,
        ))
        .build()
        .unwrap();

    let mut producers = Vec::new();
    for worker in 0..4 {
        let logger = logger.clone();
        producers.push(thread::spawn(move || {
            let mut index = 0usize;
            while logger.log(Level::Info, format!("w{worker}-{index}")) {
                index += 1;
            }
        }));
    }
    thread::sleep(Duration::from_millis(30));
    let closed = logger.close(Duration::from_secs(10));
    for producer in producers {
        producer.join().unwrap();
    }
    assert!(closed, "close must drain producers before Stop");
    let snapshot = logger.snapshot();
    let emitted: u64 = snapshot.emitted.iter().sum();
    assert_eq!(emitted as usize, sink.count(), "{snapshot:?}");
}

#[test]
fn queue_budget_limits_reject_unrepresentable_sizes() {
    let sink = || SinkConfig::new("capture", Arc::new(CaptureSink::default()) as Arc<dyn Sink>);
    assert!(matches!(
        LoggerBuilder::new("too-many")
            .queue_size(usize::MAX / 2)
            .add_sink(sink())
            .build(),
        Err(BuildError::QueueTooLarge)
    ));
    assert!(matches!(
        LoggerBuilder::new("too-large-bytes")
            .queue_size(16)
            .max_queued_bytes(usize::MAX)
            .add_sink(sink())
            .build(),
        Err(BuildError::QueueBytesTooLarge)
    ));
}
