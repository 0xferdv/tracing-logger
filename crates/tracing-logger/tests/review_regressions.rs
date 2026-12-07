//! 代码审查中假阳性用例的强化回归。
//!
//! 这些测试独立于原有用例，分别证明 io_uring 后端确实被使用、close 与生产者
//! 竞态不是空跑，以及 rate_limit 确实产生等待而不是仅靠最终条数通过。

use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use tracing_logger::{
    FileSink, FileSinkOptions, IoBackend, Level, LoggerBuilder, Record, Rotation, Sink, SinkConfig,
    SinkError, SizeRotation,
};

#[derive(Default)]
struct CaptureSink {
    records: Mutex<Vec<Record>>,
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
}

fn environment_restricted(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::OutOfMemory
            | std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::Unsupported
    )
}

#[test]
fn forced_io_uring_reports_the_real_backend_after_writes() {
    if !IoBackend::uring_supported() {
        return;
    }
    let dir = std::env::temp_dir().join(format!(
        "tracing-logger-review-uring-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("test operation failed")
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("test operation failed");
    let path = dir.join("strict.log");
    let sink = match FileSink::new(
        path.clone(),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 128,
                keep: 4,
            })),
            io_backend: IoBackend::Uring,
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    ) {
        Ok(sink) => sink,
        Err(error)
            if error.contains("out of memory")
                || error.contains("permission denied")
                || error.contains("not supported") =>
        {
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
        Err(error) => panic!("forced io_uring setup failed: {error}"),
    };

    for index in 0..40 {
        if let Err(error) = sink.write(&format!("strict-{index:03}")) {
            if environment_restricted(&error) {
                sink.close();
                let _ = std::fs::remove_dir_all(&dir);
                return;
            }
            panic!("unexpected io_uring write error: {error}");
        }
    }
    if let Err(error) = sink.flush() {
        if environment_restricted(&error) {
            sink.close();
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
        panic!("unexpected io_uring flush error: {error}");
    }
    // 仅检查写出的条数会让“强制 Uring 静默回退 Buffered”也通过。
    assert_eq!(sink.io_backend_label(), "io_uring");
    sink.close();

    let mut total = 0usize;
    for entry in std::fs::read_dir(&dir).expect("test operation failed") {
        let entry = entry.expect("test operation failed");
        if !entry.path().is_file() || entry.file_name().to_string_lossy().ends_with(".wlock") {
            continue;
        }
        total += std::fs::read_to_string(entry.path())
            .expect("test operation failed")
            .lines()
            .filter(|line| !line.is_empty())
            .count();
    }
    assert_eq!(total, 40);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn fork_child_discards_parent_buffer_before_writing() {
    let dir = std::env::temp_dir().join(format!(
        "tracing-logger-review-fork-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("test operation failed")
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("test operation failed");
    let path = dir.join("fork.log");
    let sink = FileSink::new(
        path.clone(),
        FileSinkOptions {
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    // 这批数据只存在于父进程用户态缓冲里；子进程不能把它重放一次.
    sink.write("parent-pending").expect("test operation failed");

    // SAFETY：fork 只复制进程；子进程分支只操作独立复制出来的 sink 状态，
    // 最后用 _exit 跳过父进程的测试收尾.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork failed");
    if pid == 0 {
        sink.discard_after_fork();
        let ok = sink.write("child").is_ok() && sink.flush().is_ok();
        sink.close();
        // SAFETY：_exit 不运行 atexit 或 Rust 析构，只结束当前子进程.
        unsafe { libc::_exit(if ok { 0 } else { 1 }) };
    }

    let mut status = 0;
    // SAFETY：pid 是刚才 fork 出来的子进程，status 指向调用期间有效的整数.
    let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
    assert_eq!(waited, pid, "waitpid failed");
    assert!(libc::WIFEXITED(status), "child did not exit normally");
    assert_eq!(libc::WEXITSTATUS(status), 0, "child writes failed");

    sink.write("parent-after").expect("test operation failed");
    sink.flush().expect("test operation failed");
    sink.close();
    let text = std::fs::read_to_string(&path).expect("test operation failed");
    assert_eq!(
        text.matches("parent-pending").count(),
        1,
        "parent buffer must be written exactly once"
    );
    assert_eq!(text.matches("child").count(), 1);
    assert_eq!(text.matches("parent-after").count(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn partial_write_retries_only_the_unwritten_suffix() {
    fn child(rotation: bool, backend: IoBackend) -> i32 {
        let dir = std::env::temp_dir().join(format!(
            "tracing-logger-review-partial-{}-{rotation}-{}",
            std::process::id(),
            match backend {
                IoBackend::Buffered => "buffered",
                IoBackend::Uring => "uring",
                IoBackend::Auto => "auto",
            }
        ));
        std::fs::create_dir_all(&dir).expect("test operation failed");
        let path = dir.join("app.log");
        let sink = FileSink::new(
            path.clone(),
            FileSinkOptions {
                rotation: rotation.then_some(Rotation::Size(SizeRotation {
                    max_bytes: 1024,
                    keep: 3,
                })),
                io_backend: backend,
                flush_each: true,
                line_break: Some("\n".to_string()),
                ..Default::default()
            },
        )
        .expect("test operation failed");
        let limit = libc::rlimit {
            rlim_cur: 4,
            rlim_max: 4,
        };
        // SAFETY：limit 在调用期间有效；只修改隔离子进程的资源限制.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limit) }, 0);
        // SAFETY：signal 只注册进程级信号处理，不访问 Rust 内存.
        unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
        assert!(sink.write("abcdefgh").is_err());
        assert_eq!(
            std::fs::read(&path).expect("test operation failed"),
            b"abcd"
        );

        let limit = libc::rlimit {
            rlim_cur: 1024 * 1024,
            rlim_max: 1024 * 1024,
        };
        // SAFETY：limit 在调用期间有效.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limit) }, 0);
        sink.write("next").expect("test operation failed");
        sink.flush().expect("test operation failed");
        sink.close();
        let text = std::fs::read_to_string(&path).expect("test operation failed");
        let ok = text == "abcdefgh\nnext\n";
        let _ = std::fs::remove_dir_all(dir);
        if ok {
            0
        } else {
            2
        }
    }

    let mut backends = vec![IoBackend::Buffered];
    if IoBackend::uring_supported() {
        backends.push(IoBackend::Uring);
    }
    for backend in backends {
        for rotation in [false, true] {
            // SAFETY：fork 只复制进程；子进程立即进入隔离场景并以 _exit 结束.
            let pid = unsafe { libc::fork() };
            assert!(pid >= 0, "fork failed");
            if pid == 0 {
                // SAFETY：_exit 不运行 atexit 或 Rust 析构，只结束当前子进程.
                unsafe { libc::_exit(child(rotation, backend)) };
            }
            let mut status = 0;
            // SAFETY：pid 是当前子进程，status 在调用期间有效.
            assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
            assert!(libc::WIFEXITED(status));
            assert_eq!(libc::WEXITSTATUS(status), 0, "partial write corrupted");
        }
    }
}

#[cfg(unix)]
#[test]
fn flush_after_external_unlink_replays_pending_bytes() {
    let dir = std::env::temp_dir().join(format!(
        "tracing-logger-review-unlink-flush-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("test operation failed");
    let path = dir.join("app.log");
    let sink = FileSink::new(
        path.clone(),
        FileSinkOptions {
            flush_each: false,
            buffer_size: 1024,
            // 重放缓冲只保留“尚未交给后端”的字节；io_uring/IOCP 每批都会排空，
            // 这里固定 buffered 后端才能稳定覆盖 unlink 前的待写数据.
            io_backend: IoBackend::Buffered,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    sink.write("first").expect("test operation failed");
    std::fs::remove_file(&path).expect("test operation failed");
    sink.flush().expect("flush must reopen the missing path");
    sink.write("second").expect("test operation failed");
    sink.close();
    assert_eq!(
        std::fs::read_to_string(&path).expect("test operation failed"),
        "first\nsecond\n"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn persistent_write_failure_keeps_replay_buffer_bounded() {
    use std::os::unix::fs::symlink;

    let dir =
        std::env::temp_dir().join(format!("tracing-logger-review-full-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("test operation failed");
    let path = dir.join("full.log");
    symlink("/dev/full", &path).expect("test operation failed");
    let sink = FileSink::new(
        path.clone(),
        FileSinkOptions {
            flush_each: false,
            buffer_size: 1024,
            follow_symlinks: true,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    let payload = "x".repeat(1024 * 1024);
    let mut failures = 0;
    for _ in 0..20 {
        if sink.write(&payload).is_err() {
            failures += 1;
        }
    }
    assert_eq!(failures, 20);
    assert!(sink.current_size() <= 17 * 1024 * 1024);
    assert!(sink.close_checked().is_err());
    assert!(sink.close_checked().is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn relative_path_is_fixed_across_chdir() {
    const CHILD_ENV: &str = "TRACING_LOGGER_CHDIR_PROBE";
    if std::env::var_os(CHILD_ENV).is_some() {
        let dir = std::env::temp_dir().join(format!(
            "tracing-logger-review-chdir-{}",
            std::process::id()
        ));
        let a = dir.join("a");
        let b = dir.join("b");
        std::fs::create_dir_all(&a).expect("test operation failed");
        std::fs::create_dir_all(&b).expect("test operation failed");
        let original = std::env::current_dir().expect("test operation failed");
        std::env::set_current_dir(&a).expect("test operation failed");
        let sink =
            FileSink::new("app.log", FileSinkOptions::default()).expect("test operation failed");
        sink.write("first").expect("test operation failed");
        std::env::set_current_dir(&b).expect("test operation failed");
        sink.write("second").expect("test operation failed");
        sink.close();
        std::env::set_current_dir(original).expect("test operation failed");
        assert_eq!(
            std::fs::read_to_string(a.join("app.log"))
                .expect("test operation failed")
                .lines()
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(!b.join("app.log").exists());
        assert!(a.join(".app.log.wlock").exists());
        assert!(!b.join(".app.log.wlock").exists());
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    let output =
        std::process::Command::new(std::env::current_exe().expect("test operation failed"))
            .args([
                "--exact",
                "relative_path_is_fixed_across_chdir",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .output()
            .expect("spawn chdir probe");
    assert!(
        output.status.success(),
        "chdir probe failed: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn close_race_has_accepted_records_and_preserves_every_one() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("review-close-race")
        .queue_size(1024)
        .add_sink(SinkConfig::new("capture", sink.clone() as Arc<dyn Sink>))
        .build()
        .expect("test operation failed");

    const PRODUCERS: usize = 4;
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let mut producers = Vec::new();
    for worker in 0..PRODUCERS {
        let logger = logger.clone();
        let ready_tx = ready_tx.clone();
        let release_rx = Arc::clone(&release_rx);
        producers.push(thread::spawn(move || {
            assert!(logger.log(Level::Info, format!("accepted-{worker}")));
            ready_tx.send(()).expect("test operation failed");
            // 主线程确认这些记录已接收后才开始 close，随后释放后续发送尝试。
            release_rx
                .lock()
                .expect("test operation failed")
                .recv()
                .expect("test operation failed");
            for index in 0..64 {
                if !logger.log(Level::Info, format!("racing-{worker}-{index}")) {
                    break;
                }
            }
        }));
    }
    drop(ready_tx);

    for _ in 0..PRODUCERS {
        ready_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("producer did not enter the test before close");
    }
    let (closed_tx, closed_rx) = mpsc::channel();
    let closing_logger = logger.clone();
    let closer = thread::spawn(move || {
        closed_tx
            .send(closing_logger.close(Duration::from_secs(10)))
            .expect("test operation failed");
    });
    for _ in 0..PRODUCERS {
        release_tx.send(()).expect("test operation failed");
    }
    assert!(closed_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("close did not finish"));
    closer.join().expect("test operation failed");
    for producer in producers {
        producer.join().expect("test operation failed");
    }

    let snapshot = logger.snapshot();
    let emitted: usize = snapshot.emitted.iter().sum::<u64>() as usize;
    let records = sink.records();
    assert!(
        emitted >= PRODUCERS,
        "test raced before any accepted record"
    );
    assert_eq!(records.len(), emitted, "{snapshot:?}");
}

#[test]
fn rate_limit_waits_across_windows_and_keeps_all_records() {
    let sink = Arc::new(CaptureSink::default());
    let logger = LoggerBuilder::new("review-rate-limit")
        .rate_limit(1)
        .add_sink(SinkConfig::new("capture", sink.clone() as Arc<dyn Sink>))
        .build()
        .expect("test operation failed");

    let started = Instant::now();
    for index in 0..3 {
        assert!(logger.log(Level::Info, format!("limited-{index}")));
    }
    let elapsed = started.elapsed();
    // 三条记录跨两个秒窗口；即使第一条恰好在窗口末尾，总耗时也至少约一秒。
    assert!(elapsed >= Duration::from_millis(900), "elapsed={elapsed:?}");
    assert!(logger.flush(Duration::from_secs(5)));
    assert_eq!(sink.records().len(), 3);
    assert!(logger.close(Duration::from_secs(5)));
}
