use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::Dispatch;
use tracing_logger::TracingLayer;
use tracing_logger::{Level, LoggerBuilder, Record, Sink, SinkConfig, SinkError};
use tracing_subscriber::layer::SubscriberExt;

struct NullSink;

impl Sink for NullSink {
    fn write(&self, _record: &Record) -> Result<(), SinkError> {
        Ok(())
    }
}

fn logger(name: &str, queue_size: usize) -> Arc<tracing_logger::Logger> {
    Arc::new(
        LoggerBuilder::new(name)
            .level(Level::Info)
            .queue_size(queue_size)
            .add_sink(SinkConfig::new("null", Arc::new(NullSink)))
            .build()
            .expect("logger"),
    )
}

fn main() {
    let count = 1_000_000usize;

    let direct = logger("direct", count + 16);
    let started = Instant::now();
    for _ in 0..count {
        std::hint::black_box(direct.log(Level::Info, "hello benchmark"));
    }
    let direct_elapsed = started.elapsed();
    direct.flush(Duration::from_secs(30));

    let traced = logger("traced", count + 16);
    let layer = TracingLayer::builder()
        .route("bench", Arc::clone(&traced))
        .build();
    let dispatch: Dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
    let started = Instant::now();
    tracing::dispatcher::with_default(&dispatch, || {
        for index in 0..count {
            tracing::info!(target: "bench", index, "hello benchmark");
        }
    });
    let traced_elapsed = started.elapsed();
    traced.flush(Duration::from_secs(30));

    let rate = |elapsed: Duration| count as f64 / elapsed.as_secs_f64();
    println!(
        "direct : {:?} ({:.0} events/s)\ntracing: {:?} ({:.0} events/s)\noverhead ratio: {:.2}x",
        direct_elapsed,
        rate(direct_elapsed),
        traced_elapsed,
        rate(traced_elapsed),
        traced_elapsed.as_secs_f64() / direct_elapsed.as_secs_f64()
    );

    direct.close(Duration::from_secs(10));
    traced.close(Duration::from_secs(10));
}
