//! 生产端热路径基准.
//!
//! 目标：把“记一条日志”的固定成本从端到端路径里拆出来，分别测量
//! 级别过滤快路径与入队（含格式化前的最小工作）成本.
//!
//! 测量口径：
//! - `emit/null`：每轮 1024 条 Infinity 级别记录，批量入队后 flush，
//!   只累计入队时间段；队列上限高于批量，flush 让队列不会在轮间饱和.
//!   若 writer 跟不上，生产者会按背压等待——这里量到的是“允许背压时的
//!   生产者成本”，与线上“绝不丢日志”的语义一致.
//! - `emit/filtered`：级别被门限挡掉的路径，不入队、不触碰 writer.
//!
//! 共享开发机与共享 CI runner 的绝对数字只作 advisory；硬门禁（例如
//! 10% 回归阈值）必须在专用 runner 上跑，且以 criterion 的统计对比为准，
//! 不能拿单次样本判断.

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use tracing_logger::{Level, Logger, LoggerBuilder, Record, Sink, SinkConfig, SinkError};

/// 不做任何工作的 sink：把基准聚焦在生产者路径上.
struct NullSink;

impl Sink for NullSink {
    fn write(&self, _record: &Record) -> Result<(), SinkError> {
        Ok(())
    }
}

/// 每轮批量入队的记录数；必须小于队列容量，避免轮内饱和.
const BATCH: usize = 1024;

/// 构造一个只挂 NullSink 的 logger.
fn build_logger(name: &str, level: Level, queue_size: usize) -> Arc<Logger> {
    Arc::new(
        LoggerBuilder::new(name)
            .level(level)
            .queue_size(queue_size)
            .add_sink(SinkConfig::new("null", Arc::new(NullSink)))
            .build()
            .expect("bench logger must build"),
    )
}

/// 入队路径：批量 emit + flush，只累计 emit 时间段.
fn bench_emit(c: &mut Criterion) {
    let mut group = c.benchmark_group("emit");
    group.throughput(Throughput::Elements(BATCH as u64));
    for &queue_size in &[2 * BATCH, 8 * BATCH] {
        let logger = build_logger("bench-emit", Level::Info, queue_size);
        group.bench_with_input(
            BenchmarkId::new("null_sink", queue_size),
            &queue_size,
            |bencher, _| {
                bencher.iter_custom(|iterations| {
                    let mut measured = Duration::ZERO;
                    for _ in 0..iterations {
                        let started = Instant::now();
                        for _ in 0..BATCH {
                            black_box(logger.log(Level::Info, "hello benchmark"));
                        }
                        measured += started.elapsed();
                        // flush 不计入测量：它只用来把队列清空，避免跨轮饱和.
                        logger.flush(Duration::from_secs(30));
                    }
                    measured
                });
            },
        );
        logger.close(Duration::from_secs(10));
    }
    group.finish();
}

/// 级别过滤路径：低于门限的记录不格式化、不入队.
fn bench_filtered(c: &mut Criterion) {
    let mut group = c.benchmark_group("emit");
    group.throughput(Throughput::Elements(1));
    let logger = build_logger("bench-filtered", Level::Warning, BATCH);
    group.bench_function("filtered", |bencher| {
        bencher.iter(|| black_box(logger.log(Level::Info, "filtered away")));
    });
    group.finish();
    logger.close(Duration::from_secs(10));
}

criterion_group!(benches, bench_emit, bench_filtered);
criterion_main!(benches);
