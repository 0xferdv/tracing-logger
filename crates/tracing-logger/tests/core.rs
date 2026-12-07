use std::env;
use std::fs;
#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
use std::io::Read;
#[cfg(feature = "compression-gzip")]
use std::path::Path;
use std::path::PathBuf;
use std::process;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
use tracing_logger::Compression;
use tracing_logger::{
    build, FileSink, FileSinkOptions, IoBackend, Rotation, SizeRotation, TimeRotation,
};

fn temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let dir = env::temp_dir().join(format!("tracing-native-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-zstd",
    feature = "compression-lz4"
))]
fn decode(codec: Compression, bytes: &[u8]) -> Vec<u8> {
    match codec {
        Compression::Gzip => {
            let mut out = Vec::new();
            flate2::read::MultiGzDecoder::new(bytes)
                .read_to_end(&mut out)
                .expect("gunzip");
            out
        }
        Compression::Zstd => zstd::stream::decode_all(bytes).expect("unzstd"),
        Compression::Lz4 => {
            let mut out = Vec::new();
            lz4_flex::frame::FrameDecoder::new(bytes)
                .read_to_end(&mut out)
                .expect("unlz4");
            out
        }
    }
}

#[cfg(feature = "compression")]
#[test]
fn compression_roundtrips_for_every_codec() {
    for codec in [Compression::Gzip, Compression::Zstd, Compression::Lz4] {
        let dir = temp_dir("codec");
        let source = dir.join("app.log.1");
        let payload = b"hello compression\nsecond line\n";
        fs::write(&source, payload).expect("write source");
        let archive = codec.compress_file(&source).expect("compress");
        assert!(!source.exists(), "plain archive must be removed");
        assert!(archive.exists(), "compressed archive must exist");
        assert_eq!(
            decode(codec, &fs::read(&archive).expect("test operation failed")),
            payload
        );
        let _ = fs::remove_dir_all(&dir);
    }
}

#[test]
fn composite_keep_orders_time_archives_by_logical_stamp() {
    let dir = temp_dir("composite-keep");
    let path = dir.join("app.log");
    fs::write(&path, b"").expect("active file");
    let older = dir.join("app.log.2026-01-01_00-00-00");
    let newer = dir.join("app.log.2026-12-03_00-00-00");
    fs::write(&older, b"older").expect("older archive");
    fs::write(&newer, b"newer").expect("newer archive");
    // 故意把逻辑上更旧的归档 mtime 设为最新：按 mtime 排序会删错文件.
    let now = SystemTime::now();
    fs::File::options()
        .write(true)
        .open(&older)
        .expect("open older")
        .set_modified(now + Duration::from_secs(600))
        .expect("touch older");
    fs::File::options()
        .write(true)
        .open(&newer)
        .expect("open newer")
        .set_modified(now - Duration::from_secs(600))
        .expect("touch newer");

    let rotation = build(Some("S"), 1, None, false, 1, Some(1024))
        .expect("build rotation")
        .expect("rotation exists");
    let stale = rotation.stale(&path, &[older.clone(), newer.clone()]);
    assert_eq!(stale, vec![older]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn build_selects_time_size_and_composite() {
    assert!(build(None, 1, None, false, 3, None)
        .expect("test operation failed")
        .is_none());
    match build(Some("H"), 1, None, false, 3, None).expect("test operation failed") {
        Some(Rotation::Time(_)) => {}
        other => panic!("expected time rotation, got {other:?}"),
    }
    match build(None, 1, None, false, 3, Some(1024)).expect("test operation failed") {
        Some(Rotation::Size(_)) => {}
        other => panic!("expected size rotation, got {other:?}"),
    }
    match build(Some("D"), 1, None, false, 3, Some(1024)).expect("test operation failed") {
        Some(Rotation::Composite { .. }) => {}
        other => panic!("expected composite rotation, got {other:?}"),
    }
    // max_bytes=0 / keep=0 会让每条记录都轮转并把归档删光，必须在构造期拒绝.
    assert!(build(None, 1, None, false, 3, Some(0)).is_err());
    assert!(build(None, 1, None, false, 0, Some(1024)).is_err());
}

#[test]
fn invalid_size_rotation_and_empty_paths_are_rejected() {
    let dir = temp_dir("invalid");
    let bad_rotation = FileSink::new(
        dir.join("bad.log"),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 0,
                keep: 3,
            })),
            ..Default::default()
        },
    );
    assert!(bad_rotation.is_err());
    let bad_keep = FileSink::new(
        dir.join("bad.log"),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 1024,
                keep: 0,
            })),
            ..Default::default()
        },
    );
    assert!(bad_keep.is_err());
    assert!(FileSink::new(
        dir.join("huge-buffer.log"),
        FileSinkOptions {
            buffer_size: usize::MAX,
            ..Default::default()
        },
    )
    .is_err());
    assert!(FileSink::new("", FileSinkOptions::default()).is_err());
    assert!(FileSink::new(
        dir.join("empty-break.log"),
        FileSinkOptions {
            line_break: Some(String::new()),
            ..Default::default()
        },
    )
    .is_err());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rotation_rename_failure_keeps_writing_to_the_active_file() {
    let dir = temp_dir("rotation-blocked");
    let path = dir.join("app.log");
    let sink = FileSink::new(
        path.clone(),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 64,
                keep: 5,
            })),
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    // 第一条写入活动文件；
    // 之后的目标 `.1` 被目录占住，rename 必然失败.
    sink.write(&"a".repeat(100)).expect("test operation failed");
    fs::create_dir_all(dir.join("app.log.1")).expect("test operation failed");
    for index in 0..5 {
        // 旧实现这里全部 Err（文件 sink 永久停写）；
        // 修复后必须继续写入当前文件.
        sink.write(&format!("blocked-{index}"))
            .expect("rotation failure must not stop logging");
    }
    sink.flush().expect("test operation failed");
    let text = fs::read_to_string(&path).expect("test operation failed");
    assert_eq!(
        text.lines().count(),
        6,
        "active file must keep receiving records"
    );
    assert!(sink.rollover_errors() >= 1);
    sink.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn size_rotation_keep_releases_shifted_archive_locks() {
    let dir = temp_dir("rotation-keep");
    let path = dir.join("app.log");
    let sink = FileSink::new(
        path.clone(),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 8,
                keep: 3,
            })),
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");

    for _ in 0..10 {
        sink.write("1234567890").expect("test operation failed");
    }
    sink.flush().expect("test operation failed");
    sink.close();

    let archive_count = fs::read_dir(&dir)
        .expect("read temp dir")
        .map(|entry| entry.expect("read dir entry").file_name())
        .filter(|name| {
            name.to_str().is_some_and(|name| {
                name.strip_prefix("app.log.")
                    .is_some_and(|suffix| suffix.parse::<u64>().is_ok())
            })
        })
        .count();
    assert!(
        archive_count <= 3,
        "keep=3 must remove shifted archives, found {archive_count}"
    );
    assert!(path.exists(), "active file must remain after rotation");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rotation_buffer_flush_preserves_the_existing_file_size() {
    let dir = temp_dir("rotation-buffer-size");
    let path = dir.join("app.log");
    fs::write(&path, vec![b'x'; 700 * 1024]).expect("test operation failed");
    let sink = FileSink::new(
        path,
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 1024 * 1024,
                keep: 3,
            })),
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    let line = "y".repeat(1024);
    let texts: Vec<&str> = (0..600).map(|_| line.as_str()).collect();
    sink.write_many(&texts).expect("test operation failed");
    sink.flush().expect("test operation failed");
    assert!(
        sink.rollover_count() >= 1,
        "intermediate buffer flushes must not reset the accumulated size"
    );
    sink.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn size_rotation_cleans_archives_outside_a_reduced_keep_window() {
    let dir = temp_dir("rotation-keep-shrink");
    let path = dir.join("app.log");
    fs::write(&path, b"x").expect("test operation failed");
    fs::write(dir.join("app.log.4"), b"stale").expect("test operation failed");
    let sink = FileSink::new(
        path.clone(),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 8,
                keep: 3,
            })),
            flush_each: true,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    sink.write("1234567890").expect("test operation failed");
    assert_eq!(
        sink.rollover_count(),
        1,
        "stale .4 must not block rotation: {:?}",
        sink.take_warnings()
    );
    assert!(!dir.join("app.log.4").exists());
    sink.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rotation_names_and_shift_flags() {
    let dir = temp_dir("rotation");
    let path = dir.join("app.log");
    let time = Rotation::Time(
        TimeRotation::new("H", 1, None, false, 2, Some(1_700_000_000.0))
            .expect("test operation failed"),
    );
    let steps = time.archive_steps(&path);
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].0, path);
    assert!(steps[0]
        .1
        .file_name()
        .expect("test operation failed")
        .to_string_lossy()
        .starts_with("app.log."));
    assert!(!time.shifts_archives());

    let size = Rotation::Size(SizeRotation {
        max_bytes: 1024,
        keep: 2,
    });
    assert!(size.shifts_archives());
    fs::write(&path, b"payload").expect("test operation failed");
    let steps = size.archive_steps(&path);
    assert!(steps.iter().any(|(source, _)| source == &path));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sink_filters_levels() {
    let dir = temp_dir("levels");
    let sink = FileSink::new(
        dir.join("error.log"),
        FileSinkOptions {
            min_level: Some(40),
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    sink.write_at(20, "info").expect("test operation failed");
    assert_eq!(sink.current_size(), 0);
    assert!(!dir.join("error.log").exists());
    sink.write_at(40, "error").expect("test operation failed");
    sink.flush().expect("test operation failed");
    assert_eq!(
        fs::read_to_string(dir.join("error.log")).expect("test operation failed"),
        "error\n"
    );
    sink.close();
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "compression-gzip")]
fn count_records(dir: &Path, prefix: &str, decoder: Compression) -> usize {
    let mut total = 0;
    for entry in fs::read_dir(dir).expect("test operation failed") {
        let path = entry.expect("test operation failed").path();
        let name = path
            .file_name()
            .expect("test operation failed")
            .to_string_lossy()
            .to_string();
        if !name.starts_with(prefix) {
            continue;
        }
        let text = if name.ends_with(".gz") {
            String::from_utf8(decode(
                decoder,
                &fs::read(&path).expect("test operation failed"),
            ))
            .expect("test operation failed")
        } else {
            fs::read_to_string(&path).expect("test operation failed")
        };
        total += text.lines().filter(|line| !line.is_empty()).count();
    }
    total
}

#[cfg(feature = "compression-gzip")]
#[test]
fn sink_rotates_compresses_and_keeps_every_record() {
    let dir = temp_dir("sink");
    let sink = FileSink::new(
        dir.join("app.log"),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 32 * 1024,
                keep: 50,
            })),
            compression: Some(Compression::Gzip),
            flush_each: false,
            line_break: Some("\n".to_string()),
            // 本用例只验证轮转与压缩。并行测试会同时申请 io_uring 固定缓冲，
            // 8 MiB memlock 的 runner 上可能触发一次环境性回退告警；后端行为
            // 由 `io_uring_backend_rotates_and_keeps_every_record` 单独覆盖.
            io_backend: IoBackend::Buffered,
            ..Default::default()
        },
    )
    .expect("test operation failed");
    for index in 0..2000 {
        sink.write(&format!("record-{index:04} {}", "x".repeat(80)))
            .expect("test operation failed");
    }
    sink.flush().expect("test operation failed");
    let warnings = sink.take_warnings();
    assert!(warnings.is_empty(), "unexpected warnings: {warnings:?}");
    sink.close();
    assert_eq!(count_records(&dir, "app.log", Compression::Gzip), 2000);
    assert!(dir.join("app.log.1.gz").exists());
    let _ = fs::remove_dir_all(&dir);
}

/// 判断 io_uring 失败是否来自宿主环境限制.
///
/// 参数：`error` 是 io_uring 初始化或提交返回的错误.
/// 返回：ENOMEM/EPERM/Unsupported 等受限 CI 沙箱常见错误为 true.
/// 原因：强制 `Uring` 的后端是懒打开的，`uring_setup` 可能到第一次
/// `write` 才执行；测试不能把沙箱限制当成实现回归.
fn io_uring_environment_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::OutOfMemory
            | std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::Unsupported
    )
}

#[test]
fn io_uring_backend_rotates_and_keeps_every_record() {
    // 只在 Linux 上实际执行；其他平台的强制 io_uring 会在创建时被拒绝.
    if !IoBackend::uring_supported() {
        return;
    }
    let dir = temp_dir("uring-rotation");
    // 受限 CI 沙箱可能拒绝 io_uring_setup；此时绕过用例，而不是把环境限制当成回归.
    let Ok(sink) = FileSink::new(
        dir.join("uring-rotate.log"),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 128,
                keep: 8,
            })),
            io_backend: IoBackend::Uring,
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    ) else {
        let _ = fs::remove_dir_all(&dir);
        return;
    };
    let mut restricted = false;
    for index in 0..100 {
        match sink.write(&format!("uring-{index:03}")) {
            Ok(()) => {}
            Err(error) if io_uring_environment_error(&error) => {
                restricted = true;
                break;
            }
            Err(error) => panic!("unexpected io_uring write error: {error}"),
        }
    }
    if restricted {
        sink.close();
        let _ = fs::remove_dir_all(&dir);
        return;
    }
    if let Err(error) = sink.flush() {
        if io_uring_environment_error(&error) {
            sink.close();
            let _ = fs::remove_dir_all(&dir);
            return;
        }
        panic!("unexpected io_uring flush error: {error}");
    }
    sink.close();

    let mut total = 0usize;
    for entry in fs::read_dir(&dir).expect("test operation failed") {
        let path = entry.expect("test operation failed").path();
        let name = path
            .file_name()
            .expect("test operation failed")
            .to_string_lossy()
            .to_string();
        if !path.is_file() || name.ends_with(".wlock") {
            continue;
        }
        total += fs::read_to_string(&path)
            .expect("test operation failed")
            .lines()
            .filter(|line| !line.is_empty())
            .count();
    }
    assert_eq!(total, 100);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn explicit_flush_can_fsync_when_durability_is_requested() {
    let dir = temp_dir("fsync");
    let sink = FileSink::new(
        dir.join("durable.log"),
        FileSinkOptions {
            flush_each: false,
            sync_on_flush: true,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    sink.write_many(&["first", "second", "third"])
        .expect("test operation failed");
    sink.flush().expect("test operation failed");
    assert_eq!(
        fs::read_to_string(dir.join("durable.log")).expect("test operation failed"),
        "first\nsecond\nthird\n"
    );
    sink.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sink_is_safe_to_share_between_threads() {
    let dir = temp_dir("threads");
    let sink = FileSink::new(
        dir.join("app.log"),
        FileSinkOptions {
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    let mut handles = Vec::new();
    for worker in 0..4 {
        let sink = sink.clone();
        handles.push(thread::spawn(move || {
            for index in 0..500 {
                sink.write(&format!("worker-{worker} record-{index}"))
                    .expect("test operation failed");
            }
        }));
    }
    for handle in handles {
        handle.join().expect("test operation failed");
    }
    sink.flush().expect("test operation failed");
    sink.close();
    let text = fs::read_to_string(dir.join("app.log")).expect("test operation failed");
    assert_eq!(text.lines().count(), 2000);
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn symlink_log_path_requires_explicit_opt_in() {
    use std::os::unix::fs::symlink;

    let dir = temp_dir("symlink");
    let target = dir.join("target.log");
    fs::write(&target, b"existing\n").expect("test operation failed");
    let link = dir.join("app.log");
    symlink(&target, &link).expect("test operation failed");

    let sink = FileSink::new(
        link.clone(),
        FileSinkOptions {
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    assert!(
        sink.write("must-not-follow").is_err(),
        "default sink must reject symlink targets"
    );

    let allowed = FileSink::new(
        link,
        FileSinkOptions {
            follow_symlinks: true,
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    allowed.write("followed").expect("test operation failed");
    allowed.flush().expect("test operation failed");
    let text = fs::read_to_string(&target).expect("test operation failed");
    assert!(text.contains("followed"), "{text}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn io_backend_labels_and_buffered_fallback() {
    assert_eq!(IoBackend::from_label("auto"), Some(IoBackend::Auto));
    assert_eq!(IoBackend::from_label("BUFFERED"), Some(IoBackend::Buffered));
    assert_eq!(IoBackend::from_label("io_uring"), Some(IoBackend::Uring));
    assert_eq!(IoBackend::from_label("bogus"), None);

    let dir = temp_dir("io-backend");
    let path = dir.join("app.log");
    let sink = FileSink::new(
        &path,
        FileSinkOptions {
            io_backend: IoBackend::Buffered,
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )
    .expect("test operation failed");
    sink.write("buffered backend")
        .expect("test operation failed");
    sink.flush().expect("test operation failed");
    assert!(fs::read_to_string(&path)
        .expect("test operation failed")
        .contains("buffered backend"));

    if !IoBackend::uring_supported() {
        assert!(
            FileSink::new(
                dir.join("uring.log"),
                FileSinkOptions {
                    io_backend: IoBackend::Uring,
                    ..Default::default()
                },
            )
            .is_err(),
            "unsupported platforms must reject forced io_uring"
        );
    }
    let _ = fs::remove_dir_all(&dir);
}
