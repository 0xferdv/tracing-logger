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
        self.records.lock().expect("test operation failed").len()
    }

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
        self.records
            .lock()
            .expect("test operation failed")
            .push(record.clone());
        Ok(())
    }
}

struct FailSink;
impl Sink for FailSink {
    fn write(&self, _record: &Record) -> Result<(), SinkError> {
        Err(SinkError::new("intentional failure"))
    }
}

struct FailOnceSink {
    calls: AtomicUsize,
    seen: Mutex<Vec<String>>,
}

impl Sink for FailOnceSink {
    fn write(&self, record: &Record) -> Result<(), SinkError> {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        if call == 0 {
            return Err(SinkError::new("fail first record"));
        }
        self.seen
            .lock()
            .expect("test operation failed")
            .push(record.message.to_string());
        Ok(())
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

struct BlockingSink {
    started: std::sync::mpsc::Sender<()>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Sink for BlockingSink {
    fn write(&self, _record: &Record) -> Result<(), SinkError> {
        let _ = self.started.send(());
        let _ = self.release.lock().expect("test operation failed").recv();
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
        .expect("test operation failed");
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
        .expect("test operation failed");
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
        .expect("test operation failed");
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
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "text-only"));
    assert!(logger.flush(Duration::from_secs(5)));
    let records = sink.records.lock().expect("test operation failed");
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
fn close_timeout_still_publishes_final_result_when_writer_exits() {
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let logger = LoggerBuilder::new("close-timeout")
        .queue_size(8)
        .add_sink(SinkConfig::new(
            "blocking",
            Arc::new(BlockingSink {
                started: started_tx,
                release: std::sync::Mutex::new(release_rx),
            }),
        ))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "blocked"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("test operation failed");
    assert!(!logger.close(Duration::ZERO));
    release_tx.send(()).expect("test operation failed");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while logger.alive() && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(!logger.alive());
    assert!(logger.flush(Duration::from_secs(5)));
}

#[test]
fn full_queue_backpressures_without_losing_records() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("test")
        .queue_size(1)
        .add_sink(SinkConfig::new("capture", sink.clone()))
        .build()
        .expect("test operation failed");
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
        .expect("test operation failed");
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
        .expect("test operation failed");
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
        .expect("test operation failed");
    let panics = snapshot
        .sinks
        .iter()
        .find(|sink| sink.name == "panic")
        .expect("test operation failed");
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
fn default_batch_write_continues_after_first_error() {
    let sink = Arc::new(FailOnceSink {
        calls: AtomicUsize::new(0),
        seen: Mutex::new(Vec::new()),
    });
    let logger = logger_with(sink.clone(), 64);
    let records = vec![
        Record::new(Level::Info, "first"),
        Record::new(Level::Info, "second"),
    ];
    assert_eq!(logger.log_many(records), 2);
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.calls.load(Ordering::Relaxed), 2);
    assert_eq!(
        &*sink.seen.lock().expect("test operation failed"),
        &["second".to_string()]
    );
    assert!(logger.close(Duration::from_secs(5)));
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
        handle.join().expect("test operation failed");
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
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "before"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(
        text.records.lock().expect("test operation failed")[0]
            .metadata
            .timestamp,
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
fn replacing_timestamp_sink_with_text_sink_disables_capture() {
    let timed = Arc::new(CaptureSink::default());
    let logger = logger_with(timed, 64);
    let text = Arc::new(NoTimestampSink::default());
    assert!(logger.set_sinks(vec![SinkConfig::new("text", text.clone())]));
    assert!(logger.log(Level::Info, "text-only"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(
        text.records.lock().expect("test operation failed")[0]
            .metadata
            .timestamp,
        SystemTime::UNIX_EPOCH
    );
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
        .expect("test operation failed");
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
        handle.join().expect("test operation failed");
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
            let logger = self.logger.lock().expect("test operation failed").clone();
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
        .expect("test operation failed");
    *sink.logger.lock().expect("test operation failed") = Some(logger.clone());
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
            if let Some(logger) = self.logger.lock().expect("test operation failed").clone() {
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
        .expect("test operation failed");
    *sink.logger.lock().expect("test operation failed") = Some(logger.clone());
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
        .expect("test operation failed");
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
        .expect("test operation failed");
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
fn removed_sink_drop_panic_is_isolated() {
    struct DropPanicSink;
    impl Sink for DropPanicSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            Ok(())
        }
    }
    impl Drop for DropPanicSink {
        fn drop(&mut self) {
            panic!("intentional drop panic");
        }
    }

    let logger = logger_with(Arc::new(DropPanicSink), 64);
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "replacement",
        Arc::new(CaptureSink::default()),
    )]));
    assert!(!logger.flush(Duration::from_secs(5)));
    assert!(logger.alive());
    assert!(logger.snapshot().sink_panics >= 1);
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
            let logger = self.logger.lock().expect("test operation failed").clone();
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
        .expect("test operation failed");
    *sink.logger.lock().expect("test operation failed") = Some(Arc::new(logger.clone()));
    assert!(logger.log(Level::Info, "one"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.accepted.load(Ordering::Relaxed), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn file_sink_level_bounds_apply_through_sink_config() {
    let dir = std::env::temp_dir().join(format!("tracing-level-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("test operation failed");
    let path = dir.join("level.log");
    let sink = FileSink::new(
        &path,
        FileSinkOptions {
            min_level: Some(Level::Error.as_i32()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    let logger = LoggerBuilder::new("level-bounds")
        .queue_size(64)
        .add_sink(SinkConfig::new("file", Arc::new(sink)))
        .build()
        .expect("test operation failed");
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
    std::fs::create_dir_all(&dir).expect("test operation failed");
    let path = dir.join("app.log");
    for index in 1..=3 {
        std::fs::write(dir.join(format!("app.log.{index}")), b"x").expect("test operation failed");
    }
    // .4 是目录，使 .3 -> .4 的目标“已存在”，触发轮转跳过 + 退避.
    std::fs::create_dir_all(dir.join("app.log.4")).expect("test operation failed");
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
    .expect("test operation failed");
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
        .expect("test operation failed");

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
        .expect("test operation failed");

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
        .expect("test operation failed");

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
        .expect("test operation failed");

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
        .expect("test operation failed");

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
        .expect("test operation failed");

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
        producer.join().expect("test operation failed");
    }
    assert!(closed, "close must drain producers before Stop");
    let snapshot = logger.snapshot();
    let emitted: u64 = snapshot.emitted.iter().sum();
    assert_eq!(emitted as usize, sink.count(), "{snapshot:?}");
}

/// 首条写入阻塞，用来精确控制旧表记录、控制消息与替换的先后顺序.
struct GatedSink {
    started: std::sync::mpsc::Sender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    records: Mutex<Vec<String>>,
    closes_after_writes: AtomicUsize,
    flushes: AtomicUsize,
}

impl GatedSink {
    fn new() -> (
        Arc<Self>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let sink = Arc::new(Self {
            started: started_tx,
            release: Mutex::new(release_rx),
            records: Mutex::new(Vec::new()),
            closes_after_writes: AtomicUsize::new(0),
            flushes: AtomicUsize::new(0),
        });
        (sink, started_rx, release_tx)
    }
}

impl Sink for GatedSink {
    fn write(&self, record: &Record) -> Result<(), SinkError> {
        let mut records = self.records.lock().expect("test operation failed");
        if records.is_empty() {
            let _ = self.started.send(());
            let _ = self.release.lock().expect("test operation failed").recv();
        }
        records.push(record.message.to_string());
        Ok(())
    }

    fn flush(&self) -> Result<(), SinkError> {
        self.flushes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn close(&self) -> Result<(), SinkError> {
        self.closes_after_writes.store(
            self.records.lock().expect("test operation failed").len(),
            Ordering::Relaxed,
        );
        Ok(())
    }
}

#[test]
fn flush_covers_records_already_bound_to_a_retired_table() {
    let (old, started_rx, release_tx) = GatedSink::new();
    let new = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("retired-flush")
        .queue_size(8)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "first"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    assert!(logger.log(Level::Info, "old-tail"));
    assert!(logger.set_sinks(vec![SinkConfig::new("new", new.clone())]));
    release_tx.send(()).expect("release writer");
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(
        &*old.records.lock().expect("test operation failed"),
        &["first".to_string(), "old-tail".to_string()]
    );
    assert_eq!(
        old.flushes.load(Ordering::Relaxed),
        1,
        "flush skipped the retired table"
    );
    assert!(logger.close(Duration::from_secs(5)));
}

struct BlockingMessage {
    started: std::sync::mpsc::Sender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl From<BlockingMessage> for Arc<str> {
    fn from(message: BlockingMessage) -> Self {
        let _ = message.started.send(());
        let _ = message
            .release
            .lock()
            .expect("test operation failed")
            .recv();
        Arc::from("late-old-record")
    }
}

#[test]
fn removed_sink_close_waits_for_a_registered_old_table_producer() {
    let old = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("producer-close-race")
        .queue_size(8)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let producer_logger = logger.clone();
    let producer = thread::spawn(move || {
        producer_logger.log(
            Level::Info,
            BlockingMessage {
                started: started_tx,
                release: Mutex::new(release_rx),
            },
        )
    });
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("producer did not load the old table");
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    // CloseSink 已经能到达 writer，但旧表生产者尚未完成消息转换与发送.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while old.closes.load(Ordering::Relaxed) != 0 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        old.closes.load(Ordering::Relaxed),
        0,
        "close ran before the old producer sent"
    );
    release_tx.send(()).expect("release producer");
    assert!(producer.join().expect("producer panicked"));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(old.count(), 1);
    assert_eq!(old.closes.load(Ordering::Relaxed), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn flush_deduplicates_a_sink_shared_by_current_and_retired_tables() {
    let (shared, started_rx, release_tx) = GatedSink::new();
    let logger = LoggerBuilder::new("dedup-flush")
        .queue_size(8)
        .add_sink(SinkConfig::new("old", shared.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "first"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    assert!(logger.log(Level::Info, "old-tail"));
    assert!(logger.set_sinks(vec![SinkConfig::new("new", shared.clone())]));
    release_tx.send(()).expect("release writer");
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(shared.flushes.load(Ordering::Relaxed), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn close_removed_waits_for_old_table_producers_and_flushes() {
    let (old, started_rx, release_tx) = GatedSink::new();
    let logger = LoggerBuilder::new("retired-close")
        .queue_size(8)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "first"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    assert!(logger.log(Level::Info, "old-tail"));
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default())
    )]));
    release_tx.send(()).expect("release writer");
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(
        old.closes_after_writes.load(Ordering::Relaxed),
        2,
        "close raced an old-table write"
    );
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn second_stop_during_drain_waits_for_the_final_result() {
    let (gate, started_rx, release_tx) = GatedSink::new();
    let logger = LoggerBuilder::new("second-stop")
        .queue_size(64)
        .add_sink(SinkConfig::new("gate", gate))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "first"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    for index in 0..10 {
        assert!(logger.log(Level::Info, format!("tail-{index}")));
    }
    assert!(!logger.close(Duration::ZERO));
    let second_logger = logger.clone();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let second = thread::spawn(move || {
        done_tx
            .send(second_logger.close(Duration::from_secs(5)))
            .expect("send close result");
    });
    // 第一条 Stop 已入队；等到第二条 Stop 也进入 FIFO 再释放 writer.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while logger.pending() < 12 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(logger.pending() >= 12);
    release_tx.send(()).expect("release writer");
    assert!(done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("second close timed out"));
    second.join().expect("second close worker");
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn full_queue_defers_removed_sink_close_until_a_later_flush() {
    let (old, started_rx, release_tx) = GatedSink::new();
    let logger = LoggerBuilder::new("pending-close")
        .queue_size(1)
        .max_queued_bytes(1 << 20)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "first"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    assert!(logger.log(Level::Info, "queued"));
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default())
    )]));
    assert_eq!(old.closes_after_writes.load(Ordering::Relaxed), 0);
    release_tx.send(()).expect("release writer");
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(
        old.closes_after_writes.load(Ordering::Relaxed),
        2,
        "full-queue close was never retried"
    );
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn full_queue_defers_removed_sink_close_until_logger_close() {
    let (old, started_rx, release_tx) = GatedSink::new();
    let logger = LoggerBuilder::new("pending-close-stop")
        .queue_size(1)
        .max_queued_bytes(1 << 20)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "first"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    assert!(logger.log(Level::Info, "queued"));
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    release_tx.send(()).expect("release writer");
    assert!(logger.close(Duration::from_secs(5)));
    assert_eq!(
        old.closes_after_writes.load(Ordering::Relaxed),
        2,
        "final close did not retry the pending close"
    );
}

#[test]
fn oversized_string_capacity_is_charged_to_the_queue_budget() {
    let (gate, started_rx, release_tx) = GatedSink::new();
    let logger = LoggerBuilder::new("capacity-budget")
        .queue_size(8)
        .max_queued_bytes(1024)
        .add_sink(SinkConfig::new("gate", gate))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "first"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    let mut block = String::with_capacity(1 << 20);
    block.push_str("tiny");
    assert_eq!(logger.log_preformatted_block(Level::Info, block), 1);
    assert!(
        logger.snapshot().queued_bytes < (1 << 20),
        "retained capacity was not shrunk before budgeting"
    );
    release_tx.send(()).expect("release writer");
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn log_many_stops_consuming_an_infinite_iterator_after_close() {
    let logger = logger_with(Arc::new(CaptureSink::default()), 8);
    assert!(logger.close(Duration::from_secs(5)));
    let mut pulls = 0usize;
    let accepted = logger.log_many(std::iter::from_fn(|| {
        pulls += 1;
        Some(Record::new(Level::Info, "unreachable"))
    }));
    assert_eq!(accepted, 0);
    assert_eq!(pulls, 0, "closed log_many consumed the iterator");
}

#[test]
fn public_record_batch_push_is_locally_bounded() {
    let logger = logger_with(Arc::new(CaptureSink::default()), 4096);
    let mut batch = logger.batch();
    let mut accepted = 0usize;
    for index in 0..4096 {
        if batch.try_push(Record::new(Level::Info, format!("row-{index}"))) {
            accepted += 1;
        }
    }
    assert!(
        accepted <= 512,
        "push bypassed the local record limit: {accepted}"
    );
    assert_eq!(
        batch.rejected(),
        0,
        "try_push reports rejection only to its caller"
    );
    batch.push(Record::new(Level::Info, "x".repeat(16 * 1024 * 1024)));
    assert_eq!(
        batch.rejected(),
        1,
        "compatible push records limit rejections"
    );
    assert!(batch.bytes() <= 4 * 1024 * 1024);
    batch.clear();
    assert!(batch.try_push(Record::new(Level::Info, "x".repeat(3 * 1024 * 1024))));
    assert!(!batch.try_push(Record::new(Level::Info, "x".repeat(3 * 1024 * 1024))));
    assert!(!batch.try_push(Record::new(Level::Info, "x".repeat(16 * 1024 * 1024))));
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn batch_producer_rejects_oversized_records_in_empty_batches() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("producer-oversize")
        .queue_size(16)
        .max_queued_bytes(1024)
        .add_sink(SinkConfig::new("capture", sink.clone()))
        .build()
        .expect("test operation failed");
    let mut producer = logger.batch_producer();
    assert!(!producer.log(Level::Info, "x".repeat(2048)));
    assert!(producer.is_empty());
    assert!(producer.log(Level::Info, "small"));
    assert_eq!(producer.flush(), 1);
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.count(), 1);
    assert!(logger.close(Duration::from_secs(5)));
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

#[test]
fn readding_a_sink_cancels_its_pending_close_before_worker_runs() {
    for use_add in [true, false] {
        let (old, started_rx, release_tx) = GatedSink::new();
        let new = Arc::new(CaptureSink::default());
        let logger = LoggerBuilder::new("cancel-pending-close")
            .queue_size(8)
            .add_sink(SinkConfig::new("old", old.clone()))
            .build()
            .expect("test operation failed");
        assert!(logger.log(Level::Info, "block"));
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("writer did not start");
        assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new("new", new.clone(),)]));
        let readded = SinkConfig::new("old-again", old.clone());
        assert!(if use_add {
            logger.try_add_sink(readded)
        } else {
            logger.set_sinks(vec![SinkConfig::new("new", new.clone()), readded])
        });
        release_tx.send(()).expect("release writer");

        assert!(logger.log(Level::Info, "after-readd"));
        assert!(logger.flush(Duration::from_secs(5)));
        assert_eq!(
            old.closes_after_writes.load(Ordering::Relaxed),
            0,
            "worker closed a sink that was active in the newly published table"
        );
        assert_eq!(
            &*old.records.lock().expect("test operation failed"),
            &["block".to_string(), "after-readd".to_string()]
        );
        assert!(logger.close(Duration::from_secs(5)));
    }
}

#[test]
fn readding_a_sink_during_its_close_callback_is_rejected() {
    struct BlockingCloseSink {
        started: std::sync::mpsc::Sender<()>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
        closes: AtomicUsize,
    }

    impl Sink for BlockingCloseSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            Ok(())
        }

        fn close(&self) -> Result<(), SinkError> {
            let _ = self.started.send(());
            let _ = self.release.lock().expect("test operation failed").recv();
            self.closes.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let old = Arc::new(BlockingCloseSink {
        started: started_tx,
        release: Mutex::new(release_rx),
        closes: AtomicUsize::new(0),
    });
    let logger = LoggerBuilder::new("close-readd-race")
        .queue_size(8)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not enter close");

    assert!(
        !logger.try_add_sink(SinkConfig::new("old-again", old.clone())),
        "a sink whose close callback is running must not become active again"
    );
    assert_eq!(logger.snapshot().sinks.len(), 1);
    assert_eq!(logger.snapshot().sinks[0].name, "new");
    release_tx.send(()).expect("release close");
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(old.closes.load(Ordering::Relaxed), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn flush_retains_retired_file_sink_until_its_buffer_is_flushed() {
    struct SignalSink {
        wrote: Mutex<std::sync::mpsc::Sender<()>>,
    }

    impl Sink for SignalSink {
        fn needs_timestamp(&self) -> bool {
            false
        }

        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            let _ = self.wrote.lock().expect("test operation failed").send(());
            Ok(())
        }
    }

    let dir = std::env::temp_dir().join(format!(
        "tracing-retired-file-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("test operation failed");
    let path = dir.join("old.log");
    let old = FileSink::new(
        &path,
        FileSinkOptions {
            flush_each: false,
            io_backend: tracing_logger::IoBackend::Buffered,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    let (wrote_tx, wrote_rx) = std::sync::mpsc::channel();
    let logger = LoggerBuilder::new("retired-file-flush")
        .queue_size(8)
        .add_sink(SinkConfig::new("old", Arc::new(old.clone())))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "retired-buffered-record"));
    assert!(logger.set_sinks(vec![SinkConfig::new(
        "new",
        Arc::new(SignalSink {
            wrote: Mutex::new(wrote_tx),
        }),
    )]));
    assert!(logger.log(Level::Info, "new-marker"));
    wrote_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not process the new table");

    // 此时旧表最后一条消息已处理并释放最后一个消息 Arc；旧实现只剩 Weak，flush 会漏掉它.
    assert!(logger.flush(Duration::from_secs(5)));
    let text = std::fs::read_to_string(&path).expect("test operation failed");
    assert!(text.contains("retired-buffered-record"), "{text}");
    assert!(logger.close(Duration::from_secs(5)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retired_table_retention_is_bounded_and_recovers_after_flush() {
    let sink = Arc::new(CaptureSink::default());
    let logger = logger_with(sink.clone(), 8);
    let mut accepted = 0usize;
    for _ in 0..2048 {
        if !logger.set_sinks(vec![SinkConfig::new("capture", sink.clone())]) {
            break;
        }
        accepted += 1;
    }
    assert!(accepted > 0, "the first replacement was rejected");
    assert!(
        accepted < 2048,
        "retired tables were retained without a bound"
    );
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.set_sinks(vec![SinkConfig::new("capture", sink.clone())]));
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn flush_barrier_drop_panic_is_reported_before_ack() {
    struct DropPanicSink {
        drops: Arc<AtomicUsize>,
    }

    impl Sink for DropPanicSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            Ok(())
        }
    }

    impl Drop for DropPanicSink {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
            panic!("intentional barrier table drop panic");
        }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let logger = LoggerBuilder::new("barrier-drop-panic")
        .queue_size(8)
        .add_sink(SinkConfig::new(
            "old",
            Arc::new(DropPanicSink {
                drops: Arc::clone(&drops),
            }),
        ))
        .build()
        .expect("test operation failed");
    assert!(logger.set_sinks(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    assert!(!logger.flush(Duration::from_secs(5)));
    assert!(logger.alive(), "barrier Drop panic killed the writer");
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    assert!(logger.snapshot().sink_panics >= 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn final_barrier_drop_panic_makes_close_fail_without_killing_writer_first() {
    struct DropPanicSink {
        drops: Arc<AtomicUsize>,
    }

    impl Sink for DropPanicSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            Ok(())
        }
    }

    impl Drop for DropPanicSink {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
            panic!("intentional final table drop panic");
        }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let logger = LoggerBuilder::new("final-drop-panic")
        .queue_size(8)
        .add_sink(SinkConfig::new(
            "old",
            Arc::new(DropPanicSink {
                drops: Arc::clone(&drops),
            }),
        ))
        .build()
        .expect("test operation failed");
    assert!(logger.set_sinks(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    assert!(!logger.close(Duration::from_secs(5)));
    assert!(!logger.alive());
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    assert!(!logger.close(Duration::from_secs(5)));
}

#[test]
fn pending_close_deduplicates_the_same_arc_under_different_names() {
    let old = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("pending-close-dedup")
        .queue_size(8)
        .add_sink(SinkConfig::new("old-a", old.clone()))
        .add_sink(SinkConfig::new("old-b", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    assert!(logger.flush(Duration::from_secs(5)));
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(old.closes.load(Ordering::Relaxed), 1);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn pending_close_failure_is_included_in_flush_ack_and_retried() {
    struct FailCloseOnceSink {
        closes: AtomicUsize,
        writes: AtomicUsize,
        started: std::sync::mpsc::Sender<()>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Sink for FailCloseOnceSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            if self.writes.fetch_add(1, Ordering::Relaxed) == 0 {
                let _ = self.started.send(());
                let _ = self.release.lock().expect("test operation failed").recv();
            }
            Ok(())
        }

        fn close(&self) -> Result<(), SinkError> {
            if self.closes.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(SinkError::new("first close fails"))
            } else {
                Ok(())
            }
        }
    }

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let old = Arc::new(FailCloseOnceSink {
        closes: AtomicUsize::new(0),
        writes: AtomicUsize::new(0),
        started: started_tx,
        release: Mutex::new(release_rx),
    });
    let logger = LoggerBuilder::new("pending-close-ack")
        .queue_size(1)
        .max_queued_bytes(1 << 20)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "block"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    assert!(logger.log(Level::Info, "queued"));
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    // 队列已满，CloseSink 唤醒消息无法入队；首次 close 必须由下面的 Flush 屏障执行.
    release_tx.send(()).expect("release writer");
    assert!(!logger.flush(Duration::from_secs(5)));
    assert_eq!(old.closes.load(Ordering::Relaxed), 1);
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(old.closes.load(Ordering::Relaxed), 2);
    assert!(logger.close(Duration::from_secs(5)));
}

#[test]
fn pending_close_failure_is_included_in_finished_close_result() {
    struct FailCloseOnceSink {
        closes: AtomicUsize,
        writes: AtomicUsize,
        started: std::sync::mpsc::Sender<()>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Sink for FailCloseOnceSink {
        fn write(&self, _record: &Record) -> Result<(), SinkError> {
            if self.writes.fetch_add(1, Ordering::Relaxed) == 0 {
                let _ = self.started.send(());
                let _ = self.release.lock().expect("test operation failed").recv();
            }
            Ok(())
        }

        fn close(&self) -> Result<(), SinkError> {
            if self.closes.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(SinkError::new("first close fails"))
            } else {
                Ok(())
            }
        }
    }

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let old = Arc::new(FailCloseOnceSink {
        closes: AtomicUsize::new(0),
        writes: AtomicUsize::new(0),
        started: started_tx,
        release: Mutex::new(release_rx),
    });
    let logger = LoggerBuilder::new("pending-close-finished")
        .queue_size(1)
        .max_queued_bytes(1 << 20)
        .add_sink(SinkConfig::new("old", old.clone()))
        .build()
        .expect("test operation failed");
    assert!(logger.log(Level::Info, "block"));
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("writer did not start");
    assert!(logger.log(Level::Info, "queued"));
    assert!(logger.set_sinks_with_close_removed(vec![SinkConfig::new(
        "new",
        Arc::new(CaptureSink::default()),
    )]));
    release_tx.send(()).expect("release writer");
    assert!(!logger.close(Duration::from_secs(5)));
    assert_eq!(old.closes.load(Ordering::Relaxed), 2);
    assert!(!logger.alive());
    assert!(!logger.close(Duration::from_secs(5)));
    assert!(!logger.flush(Duration::from_secs(5)));
}
