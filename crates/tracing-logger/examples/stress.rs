//! 吞吐压测入口.
//!
//! 用法：
//! `cargo run --release --example stress -- --records 5000000 --threads 1
//!  --message prebuilt --sink null`
//!
//! 参数：
//! - `--records`：记录条数；
//! - `--threads`：生产者线程数；
//! - `--queue`：有界队列容量；
//! - `--payload`：每条消息的字节数；
//! - `--sink null|file`：只测运行时管道，或写入临时目录；
//! - `--compression gzip|zstd|lz4`：文件归档压缩（`--sink file` 时生效）；
//! - `--message prebuilt|static|format|batch|producer|block`：消息生成方式：
//!   `prebuilt` 复用 `Arc<str>`；`static` 用 `log_static`；`format` 计入调用方
//!   `format!` 成本；`batch` 手写 `RecordBatch`；`producer` 用 `BatchProducer`；
//!   `block` 走预格式化多行块；
//! - `--warmup`：计时前先跑多少条热身（默认 100000）.
//!
//! 口径：
//! - `producer_rate`：所有生产线程完成入队尝试的速率，不含最后 flush；
//! - `pipeline_rate`：从开始到 flush 完成的端到端速率，按实际入队条数计算；
//! - `format` 模式把 `format!` 成本算进生产者；它只到百万级，不能代表库热路径；
//! - `file` 落点受磁盘带宽约束：5M/s × 80B ≈ 400MB/s，机械盘/SMR 不可能达到.
//!   文件模式看 `producer_rate`（队列吸收阶段）与 `pipeline_rate`（实际落盘）之差；
//! - 5M 基线以 `--sink null --message prebuilt` 的单线程 `producer_rate` 判定.
//!
//! 这个程序只用于压测，不参与 Python 打包.

use std::env;
use std::fs;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use tracing_logger::{
    Compression, FileSink, FileSinkOptions, Level, Logger, LoggerBuilder, Record, Rotation,
    SinkConfig, SizeRotation, MAX_QUEUE_SIZE,
};

/// 预格式化消息池大小.
///
/// 压测要测“入队/落盘”而不是 `format!`；
/// 预生成 64 条定长消息循环使用，
/// 生产者每条只做一次 `Arc` 克隆.
const PREBUILT_POOL: usize = 64;
/// 单条日志的目标吞吐基线.
const BASELINE_PER_SECOND: f64 = 5_000_000.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MessageMode {
    /// 预格式化 `Arc<str>`，单条 `log`，测热路径.
    Prebuilt,
    /// `&'static str` + `log_static`，测零分配字面量路径.
    Static,
    /// 调用方 `format!`，测格式化成本.
    Format,
    /// 手写 `RecordBatch` + `log_batch`.
    Batch,
    /// `BatchProducer`，每线程本地批次.
    Producer,
    /// 预格式化多行块.
    Block,
}

struct Options {
    records: usize,
    threads: usize,
    queue: usize,
    payload: usize,
    file: bool,
    compression: Option<Compression>,
    message: MessageMode,
    warmup: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            records: 5_000_000,
            threads: 1,
            queue: 262_144,
            payload: 80,
            file: false,
            compression: None,
            message: MessageMode::Prebuilt,
            warmup: 100_000,
        }
    }
}

fn parse_mode(value: &str) -> Option<MessageMode> {
    match value {
        "prebuilt" => Some(MessageMode::Prebuilt),
        "static" => Some(MessageMode::Static),
        "format" => Some(MessageMode::Format),
        "batch" => Some(MessageMode::Batch),
        "producer" => Some(MessageMode::Producer),
        "block" => Some(MessageMode::Block),
        _ => None,
    }
}

fn parse() -> Options {
    let mut options = Options::default();
    let args: Vec<String> = env::args().skip(1).collect();
    let mut index = 0;
    while index + 1 < args.len() {
        let key = args[index].as_str();
        let value = args[index + 1].as_str();
        match key {
            "--records" => options.records = value.parse().unwrap_or(options.records),
            "--threads" => options.threads = value.parse::<usize>().unwrap_or(1).max(1),
            "--queue" => options.queue = value.parse().unwrap_or(options.queue),
            "--payload" => options.payload = value.parse::<usize>().unwrap_or(80).max(1),
            "--sink" => options.file = value != "null",
            "--compression" => options.compression = Compression::from_label(value),
            "--message" => {
                if let Some(mode) = parse_mode(value) {
                    options.message = mode;
                }
            }
            "--warmup" => options.warmup = value.parse().unwrap_or(options.warmup),
            _ => {}
        }
        index += 2;
    }
    options.queue = options.queue.clamp(1, MAX_QUEUE_SIZE);
    options
}

/// 生成 `payload` 字节的定长数字文本，全部在计时区外完成.
fn prebuilt_payloads(payload: usize) -> Vec<Arc<str>> {
    (0..PREBUILT_POOL)
        .map(|slot| Arc::<str>::from(format!("{slot:0width$}", width = payload)))
        .collect()
}

/// 生成同样内容的 `&'static str` 池，用于测 `log_static` 的零分配路径.
///
/// `Box::leak` 只发生 64 次，压测进程退出时由 OS 回收.
fn static_payloads(payload: usize) -> Vec<&'static str> {
    (0..PREBUILT_POOL)
        .map(|slot| {
            let text: &'static str =
                Box::leak(format!("{slot:0width$}", width = payload).into_boxed_str());
            text
        })
        .collect()
}

/// 单个生产者的工作描述.
struct ProducerArgs {
    logger: Logger,
    mode: MessageMode,
    payloads: Arc<Vec<Arc<str>>>,
    static_payloads: Arc<Vec<&'static str>>,
    payload: usize,
    records: usize,
    barrier: Arc<Barrier>,
}

/// 按 `mode` 跑完一个生产者的记录，返回实际入队条数.
///
/// 热身由 `main` 在计时前串行执行，所有生产者从同一起点开始.
fn produce(args: ProducerArgs) -> usize {
    let ProducerArgs {
        logger,
        mode,
        payloads,
        static_payloads,
        payload,
        records,
        barrier,
    } = args;
    barrier.wait();
    run_records(&logger, mode, &payloads, &static_payloads, payload, records)
}

/// 按指定方式提交 `records` 条记录.
fn run_records(
    logger: &Logger,
    mode: MessageMode,
    payloads: &[Arc<str>],
    static_payloads: &[&'static str],
    payload: usize,
    records: usize,
) -> usize {
    match mode {
        MessageMode::Prebuilt => {
            let mut accepted = 0usize;
            for index in 0..records {
                let message = Arc::clone(&payloads[index % payloads.len()]);
                if logger.log(Level::Info, message) {
                    accepted += 1;
                }
            }
            accepted
        }
        MessageMode::Static => {
            // 64 条字面量轮转：线程本地缓存应全部命中，
            // 不再回落到全局 `Mutex`.
            let mut accepted = 0usize;
            for index in 0..records {
                let message = static_payloads[index % static_payloads.len()];
                if logger.log_static(Level::Info, message) {
                    accepted += 1;
                }
            }
            accepted
        }
        MessageMode::Format => {
            let mut accepted = 0usize;
            for index in 0..records {
                // 故意保留调用方格式化成本，用于和 prebuilt 对比.
                let message = format!("{index:0width$}", width = payload);
                if logger.log(Level::Info, message) {
                    accepted += 1;
                }
            }
            accepted
        }
        MessageMode::Batch => {
            // 复用批次对象；目标 target 只分配一次，避免把空 target 分配混进批处理成本.
            let target: Arc<str> = Arc::from(logger.name());
            let mut batch = logger.batch();
            let mut accepted = 0usize;
            for index in 0..records {
                let message = Arc::clone(&payloads[index % payloads.len()]);
                batch.push(Record::new_with_target(
                    Level::Info,
                    message,
                    Arc::clone(&target),
                ));
                if batch.len() >= 512 {
                    accepted += logger.log_batch(&mut batch);
                }
            }
            accepted += logger.log_batch(&mut batch);
            accepted
        }
        MessageMode::Producer => {
            // 每线程一个 BatchProducer；压测用 512/批，
            // 与手写 RecordBatch 路径同口径.
            let mut producer = logger.batch_producer_with_size(512);
            for index in 0..records {
                let message = Arc::clone(&payloads[index % payloads.len()]);
                producer.log(Level::Info, message);
            }
            producer.flush();
            producer.accepted()
        }
        MessageMode::Block => {
            // 每块 4096 行：既让一次 channel 操作摊薄到多行，
            // 又让单块成本远低于 8 MiB 上限.
            const ROWS_PER_BLOCK: usize = 4096;
            let line = format!("{:0width$}", 0, width = payload);
            let mut accepted = 0usize;
            let mut remaining = records;
            while remaining > 0 {
                let rows = remaining.min(ROWS_PER_BLOCK);
                let mut block = String::with_capacity(rows * (line.len() + 1));
                for _ in 0..rows {
                    block.push_str(&line);
                    block.push('\n');
                }
                accepted += logger.log_preformatted_block(Level::Info, block);
                remaining -= rows;
            }
            accepted
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let options = parse();
    let dir = env::temp_dir().join(format!("tracing-stress-{}", std::process::id()));
    fs::create_dir_all(&dir)?;

    let file_sink = if options.file {
        Some(Arc::new(FileSink::new(
            dir.join("stress.log"),
            FileSinkOptions {
                rotation: Some(Rotation::Size(SizeRotation {
                    max_bytes: 64 * 1024 * 1024,
                    keep: 3,
                })),
                flush_each: false,
                buffer_size: 256 * 1024,
                compression: options.compression,
                line_break: Some("\n".to_string()),
                ..Default::default()
            },
        )?))
    } else {
        None
    };

    let mut builder = LoggerBuilder::new("stress")
        .level(Level::Info)
        .queue_size(options.queue);
    if let Some(file_sink) = &file_sink {
        builder = builder.add_sink(SinkConfig::new("file", file_sink.clone()));
    } else {
        builder = builder.add_sink(SinkConfig::new("null", Arc::new(NullSink)));
    }
    let logger = builder.build()?;

    let payloads = Arc::new(prebuilt_payloads(options.payload));
    let static_payloads = Arc::new(static_payloads(options.payload));
    // 热身放在计时区外：让 writer、分配器和文件系统进入稳态，
    // 但不把热身条数算进 producer_rate.
    if options.warmup > 0 {
        let warm = run_records(
            &logger,
            options.message,
            &payloads,
            &static_payloads,
            options.payload,
            options.warmup,
        );
        let _ = logger.flush(Duration::from_secs(120));
        if warm != options.warmup {
            eprintln!("warning: warmup accepted {warm}/{}", options.warmup);
        }
    }
    let barrier = Arc::new(Barrier::new(options.threads));
    let per_thread = options.records / options.threads;
    let extra = options.records % options.threads;

    let started = Instant::now();
    let mut handles = Vec::with_capacity(options.threads);
    for index in 0..options.threads {
        let records = per_thread + usize::from(index < extra);
        let args = ProducerArgs {
            logger: logger.clone(),
            mode: options.message,
            payloads: Arc::clone(&payloads),
            static_payloads: Arc::clone(&static_payloads),
            payload: options.payload,
            records,
            barrier: Arc::clone(&barrier),
        };
        handles.push(thread::spawn(move || produce(args)));
    }
    let mut accepted = 0usize;
    for handle in handles {
        accepted += handle.join().map_err(|_| "producer thread panicked")?;
    }
    let producer_elapsed = started.elapsed();
    let flush_started = Instant::now();
    let flushed = logger.flush(Duration::from_secs(120));
    let flush_elapsed = flush_started.elapsed();
    let total_elapsed = started.elapsed();
    let snapshot = logger.snapshot();
    let rollovers = file_sink
        .as_ref()
        .map(|sink| sink.rollover_count())
        .unwrap_or(0);
    let active_size = file_sink
        .as_ref()
        .map(|sink| sink.current_size())
        .unwrap_or(0);

    let producer_rate = options.records as f64 / producer_elapsed.as_secs_f64();
    let pipeline_rate = accepted as f64 / total_elapsed.as_secs_f64();
    // 5M 基线只对 prebuilt 单条路径有定义：
    // 其他模式测的是批量、预格式化或分配成本，不能用同一门槛判定.
    let baseline_label = if options.message == MessageMode::Prebuilt {
        if producer_rate >= BASELINE_PER_SECOND && accepted == options.records {
            "met"
        } else {
            "below"
        }
    } else {
        "n/a"
    };
    // 热身也经过 sink；报告里扣掉，避免 sink_writes 比 accepted 多.
    let sink_writes = snapshot
        .sinks
        .iter()
        .map(|sink| sink.writes)
        .sum::<u64>()
        .saturating_sub(options.warmup as u64);

    println!(
        "records={} threads={} payload={} queue={} sink={} message={:?} \
         accepted={accepted} producer={producer_elapsed:?} flush={flush_elapsed:?} \
         total={total_elapsed:?} producer_rate={producer_rate:.0}/s pipeline_rate={pipeline_rate:.0}/s \
         baseline_5m={} pending={} \
         flushed={flushed} rollovers={rollovers} active_size={active_size} \
         sink_writes={}",
        options.records,
        options.threads,
        options.payload,
        options.queue,
        if options.file { "file" } else { "null" },
        options.message,
        baseline_label,
        snapshot.pending,
        sink_writes,
    );

    logger.close(Duration::from_secs(60));
    let _ = fs::remove_dir_all(&dir);

    if !flushed {
        return Err(format!("stress flush failed: accepted={accepted}").into());
    }
    if accepted != options.records {
        eprintln!(
            "note: {} records were rejected before enqueue; pipeline_rate covers accepted records only",
            options.records - accepted
        );
    }
    Ok(())
}

struct NullSink;

impl tracing_logger::Sink for NullSink {
    fn write(&self, _record: &Record) -> Result<(), tracing_logger::SinkError> {
        Ok(())
    }

    /// 空落点不需要逐条分发：覆盖默认实现，
    /// 让压测测到的是运行时管道而不是 NullSink 的循环.
    fn write_batch(&self, _records: &[&Record]) -> Result<(), tracing_logger::SinkError> {
        Ok(())
    }

    fn write_preformatted_block(
        &self,
        _level: Level,
        _block: &str,
    ) -> Result<(), tracing_logger::SinkError> {
        Ok(())
    }
}
