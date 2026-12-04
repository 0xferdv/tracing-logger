//! High-volume file-sink benchmark.
//!
//! Run with: `cargo run --release --example bench_file -- [records]`
//!
//! The default is 1,000,000 records.  This is a throughput smoke test, not a micro-benchmark:
//! it includes formatting, the bounded queue, writer batching, rotation checks and file I/O.

use std::env;
use std::fs;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing_logger::{
    FileSink, FileSinkOptions, Level, LoggerBuilder, Rotation, SinkConfig, SizeRotation,
};

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let count: usize = env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(1_000_000);
    let dir = env::temp_dir().join(format!("tracing-bench-file-{}", std::process::id()));
    fs::create_dir_all(&dir)?;
    let path = dir.join("bench.log");
    let sink = FileSink::new(
        &path,
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 64 * 1024 * 1024,
                keep: 3,
            })),
            flush_each: false,
            buffer_size: 256 * 1024,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )?;
    let logger = LoggerBuilder::new("bench-file")
        .level(Level::Info)
        .queue_size(65_536)
        .add_sink(SinkConfig::new("file", Arc::new(sink)))
        .build()?;

    let payload = "x".repeat(80);
    let started = Instant::now();
    for index in 0..count {
        logger.log(Level::Info, format!("record={index} payload={payload}"));
    }
    let enqueue = started.elapsed();
    let flushed = logger.flush(Duration::from_secs(60));
    let total = started.elapsed();
    let size = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    println!(
        "records={count} enqueue={enqueue:?} total={total:?} rate={:.0}/s flushed={flushed} \
         size={size} alive={}",
        count as f64 / total.as_secs_f64(),
        logger.alive()
    );
    logger.close(Duration::from_secs(30));
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}
