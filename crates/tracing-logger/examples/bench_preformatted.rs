//! Preformatted-message FileSink benchmark.
//!
//! Unlike `bench_file`, the producer does not call `format!`; it only clones a
//! shared `Arc<str>`. This isolates queue/writer/FileSink overhead.

use std::env;
use std::fs;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing_logger::{FileSink, FileSinkOptions, Level, LoggerBuilder, SinkConfig};

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let count: usize = env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(2_000_000);
    let dir = env::temp_dir().join(format!("tracing-bench-preformatted-{}", std::process::id()));
    fs::create_dir_all(&dir)?;
    let path = dir.join("bench.log");
    let sink = FileSink::new(
        &path,
        FileSinkOptions {
            rotation: None,
            flush_each: false,
            buffer_size: 256 * 1024,
            ..Default::default()
        },
    )?;
    let logger = LoggerBuilder::new("bench-preformatted")
        .level(Level::Info)
        .queue_size(65_536)
        .add_sink(SinkConfig::new("file", Arc::new(sink)))
        .build()?;
    let message: Arc<str> = Arc::from("hello benchmark");

    let started = Instant::now();
    for _ in 0..count {
        logger.log(Level::Info, Arc::clone(&message));
    }
    let flushed = logger.flush(Duration::from_secs(60));
    let elapsed = started.elapsed();
    let size = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    println!(
        "records={count} elapsed={elapsed:?} rate={:.0}/s flushed={flushed} size={size}",
        count as f64 / elapsed.as_secs_f64(),
    );
    logger.close(Duration::from_secs(30));
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}
