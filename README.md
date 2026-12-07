<h1 align="center">tracing-logger</h1>

<p align="center">High-performance Python logging framework · bounded queue · rotation · compression · async · health metrics</p>

<p align="center">
  <a href="https://www.python.org/">
    <img src="https://img.shields.io/badge/Python-%3E%3D3.12-blue.svg" alt="Python >= 3.12">
  </a>
  <a href="https://pypi.org/project/tracing-logger/">
    <img src="https://img.shields.io/pypi/v/tracing-logger.svg" alt="PyPI version">
  </a>
  <a href="https://github.com/0xferdv/tracing-logger/actions/workflows/ci.yml">
    <img src="https://github.com/0xferdv/tracing-logger/actions/workflows/ci.yml/badge.svg" alt="CI">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT">
  </a>
  <img src="https://img.shields.io/badge/platform-Windows%20%7C%20Linux-lightgrey.svg" alt="Platform">
  <img src="https://img.shields.io/badge/abi3-py312-blue.svg" alt="abi3-py312">
</p>

<p align="center">
  <a href="README.zh.md">简体中文</a> · <strong>English</strong>
</p>

Python logging usually formats and writes to handlers on caller threads, so a slow
handler directly slows every caller. tracing-logger moves records to a bounded queue and
a dedicated writer; file I/O, rotation, compression, and health counters run in the
background.

The hot path is an abi3 native extension with familiar calls: `LoggerConfig`,
`getLogger`, `info`/`exception`, async `a*`, `catch`/`acatch`, and health snapshots.
Caller threads format and enqueue without opening files or taking a global lock.

## ✨ Features

- **One entry point**: `basicConfig`, `getLogger`, and `setup_logging`, plus
  `debug` / `info` / `warning` / `error` / `critical` / `exception`. Levels can be names
  or numbers.
- **Producers never touch disk**: `log.info()` filters the level, captures the caller,
  formats `%` arguments, and enqueues. Each logger gets a bounded queue and a writer
  thread by default.
- **Bounded queues, no silent drops**: `queue_size` limits records and
  `max_queued_bytes` limits estimated bytes. When a budget is full, producers wait
  (releasing the GIL) until the writer catches up; `rate_limit` throttles producers the
  same way. Records are never discarded to make room.
- **Internal batching**: the public API stays `log.info` / `log.warning` / `log.error`.
  `log_batch=True` is just a keyword argument on `log.info`, off by default. There is no
  separate batch API.
- **Rotation and compression**: rotate by time (`S/M/H/D/MIDNIGHT/W*`) or size. gzip,
  zstd, and lz4 compress archives on a background thread.
- **Async**: `ainfo`, `aflush`, `asetup_logging`, and `ashutdown`. Every async emission
  is dispatched to a bounded executor, so a full queue backpressures the awaiting task
  without blocking the event loop or exhausting asyncio's default thread pool.
- **JSON and tracebacks**: `json=True` emits JSON Lines. `exception()` attaches the
  current traceback, and both console and file output keep physical newlines.
- **Observability and safety**: `health()` exposes queue, writer, delivery, and failure
  counters; plus an instance lock, per-process file isolation, Unix `0600`, and
  `O_NOFOLLOW` by default. The package has no network client or telemetry.

## 🚀 Quick Start

### Requirements

- Python 3.12+. Wheels use `abi3-py312`, so one platform wheel covers CPython 3.12,
  3.13, and 3.14.
- Windows x64 and Linux x86_64 wheels are covered by CI; the Linux aarch64 wheel is
  cross-built for manylinux_2_17 and smoke-tested during release preparation.
- The native extension needs no compiler or extra Python packages at runtime; gzip,
  zstd, and lz4 are compiled in, including for Python fallback sinks. `zstandard` and
  `lz4` are only used by the test suite to decompress archives.

### Install

The package is published on [PyPI](https://pypi.org/project/tracing-logger/):

```bash
# Latest 0.1.x
pip install tracing-logger

# Pinned version
pip install tracing-logger==0.1.2
```

`pip` selects the wheel for your platform: Windows x64, Linux x86_64, or Linux aarch64
(glibc >= 2.17). Verify the install:

```python
import tracing_logger
print(tracing_logger.__version__)  # 0.1.2
```

Offline or pinned installs can use the wheels attached to
[GitHub Releases](https://github.com/0xferdv/tracing-logger/releases/tag/v0.1.2):

```bash
# Windows x64
pip install tracing_logger-0.1.2-cp312-abi3-win_amd64.whl

# Linux x86_64
pip install tracing_logger-0.1.2-cp312-abi3-manylinux2014_x86_64.manylinux_2_17_x86_64.whl

# Linux aarch64
pip install tracing_logger-0.1.2-cp312-abi3-manylinux2014_aarch64.manylinux_2_17_aarch64.whl
```

### Minimal example

`basicConfig` and `getLogger` are the primary entry points. `getLogger` is an alias for
`get_logger`; `basicConfig` and `setup_logging` share the same configuration and registry.
`basicConfig()` also accepts stdlib-style keywords (`file_name`, `level`, `format`,
`stream`, `handlers`); `file_mode` must stay `"a"` and `style` must stay `"%"`.

```python
from tracing_logger import LoggerConfig, basicConfig, getLogger, flush, shutdown

basicConfig(
    LoggerConfig(
        base_path="logs",
        name="billing",
        level="INFO",
        when="D",          # daily rotation; None disables time-based rotation
        keep=7,
        console=True,
        compression="zstd",
    )
)

log = getLogger("billing")
log.info("order %s created", "A-1001")
log.warning("downstream latency=%dms", 350)

try:
    1 / 0
except ZeroDivisionError:
    log.exception("payment failed")  # includes the current traceback

flush()        # drain the queue and flush every sink
shutdown()     # stop all loggers; atexit also calls it; idempotent
```

Default output:

```text
logs/billing.log        # < ERROR
logs/billing_error.log  # >= ERROR
```

With the default logger name `run`, the error file is `error.log`. With
`console=True`, records are also written to stderr. Log files open lazily: creating a config
or logger does not open a log file, and directories and files are created on the first
write. `instance_lock=True` is the exception: acquiring the cross-process lock creates
`<log file>.lock` (and its parent directory if needed) during logger assembly.

### Everyday calls

Use `log.info` / `log.warning` / `log.error` / `log(...)` directly. There is no need to
change call sites for throughput:

```python
log.info("order %s created", order_id)
log.warning("queue depth=%d", depth)

try:
    charge(order)
except PaymentError:
    log.error("charge failed")      # includes the traceback inside except

log.log("INFO", "custom level")     # level name or number
log.log(30, "warning by number")
```

### Standard library `logging` bridge

Existing `logging.getLogger(...)` call sites can keep their hierarchy, filters, formatters,
and `propagate` behavior while using the tracing-logger writer pipeline:

```python
import logging
from tracing_logger import LoggerConfig, TracingHandler

handler = TracingHandler(LoggerConfig.for_service("app"))
handler.setFormatter(logging.Formatter("%(levelname)s:%(name)s:%(message)s"))
logging.basicConfig(handlers=[handler], level=logging.INFO)

logging.getLogger("app.worker").info("order %s created", order_id)
```

`TracingHandler` calls the standard library formatter once and enqueues the resulting text
without applying the core `fmt` again. It works with `logging.config.dictConfig`,
`logging.config.fileConfig`, `LoggerAdapter`, `exc_info`, and `stack_info`. Set
`structured=True` to forward dynamic `LogRecord` attributes as JSON extra fields.

For an explicit root-logger installation that can be undone, use
`install_stdlib_bridge(...)` and `uninstall_stdlib_bridge()`.

### Recommended setups

- **Regular services**: `setup_logging(LoggerConfig.for_service("api"))`, then
  `get_logger("api")`. This uses native file sinks, daily rotation, and an instance lock.
- **High throughput**: keep `log.info` and pass `log_batch=True`. Use a simple template
  such as `"%(message)s"` for pure throughput and keep detailed templates for debugging
  and audit logs.
- **Async services**: `await asetup_logging(...)`, call `await log.ainfo(...)` in request
  paths, and `await ashutdown()` on exit.
- **Startup warm-up**: call `preload(("api", "worker"))` at startup so the first requests
  do not pay runtime and writer initialization costs.
- **Audit logs**: use `LoggerConfig.durable(...)`, or enable `sync_on_flush` /
  `sync_each_batch`, and monitor `health()["lost"]`, `write_failures`, and `pending`.

## 📚 Guide

### Configuration: `LoggerConfig`

`LoggerConfig` is a `frozen=True, slots=True` dataclass. It validates every field at
construction time and raises `ValueError` for invalid values. To change a few fields, use
`config.override(...)` and keep the original object unchanged.

Common fields:

| Field | Default | Purpose |
|---|---|---|
| `base_path` / `name` | `"logs"` / `"run"` | Log root and logger name |
| `name_as_folder` | `False` | Use the logger name as a subdirectory; `for_service()` enables it |
| `level` | `"INFO"` | Level name or number |
| `fmt` / `date_fmt` | `DEFAULT_FORMAT` / `"%Y-%m-%d %H:%M:%S"` | Line template and time format |
| `encoding` / `encoding_errors` | `"utf-8"` / `"backslashreplace"` | Text encoding and error policy |
| `console` / `files` | `False` / `True` | Write to stderr / create log files |
| `color` | `None` | ANSI color on console output; files never contain color |
| `queue_size` / `max_queued_bytes` | `65_536` / `None` | Record and estimated-byte budgets |
| `rate_limit` | `None` | Max accepted records per second; backpressure, not drops |
| `flush_each` / `file_buffer_size` | `True` / `64 KiB` | Flush per batch and file buffer size |
| `sync_on_flush` / `sync_each_batch` | `False` / `False` | fsync on explicit flush / on every batch |
| `when` / `interval` / `keep` | `"D"` / `1` / `3` | Time rotation and archive retention |
| `max_bytes` | `None` | Per-file size limit |
| `compression` | `None` | `"gzip"` / `"zstd"` / `"lz4"` |
| `producer_batch_size` / `producer_flush_interval_ms` | `512` / `1.0` | Internal batch thresholds |
| `isolate_python_sinks` | `False` | Separate file and Python sink writers |
| `proc_split` / `instance_lock` | `0` / `False` | Per-process files / single-instance lock |
| `json` / `sinks` | `False` / `()` | JSON Lines / extra sinks |
| `traceback` / `auto_exc_info` | `True` / `True` | Traceback on `exception()` / auto traceback on `error` |
| `follow_symlinks` | `False` | Allow log paths to follow symbolic links |

Path helpers only compute paths; they do not touch the filesystem:

```python
config = LoggerConfig(base_path="/var/log/app", name="billing")
config.log_dir()          # /var/log/app
config.file_path()        # /var/log/app/billing.log
config.error_file_path()  # /var/log/app/billing_error.log
config.lock_path()        # /var/log/app/billing.log.lock
```

With `name_as_folder=True`, the layout becomes `<base>/<name>/<name>.log`; error files,
lock files, and rotated archives stay in that directory. With `proc_split=1/2`, file names
include the process name or pid, for example `billing_2048.log` and
`billing_2048_error.log`.

Project layouts can use `for_project` or `production`:

```python
config = LoggerConfig.for_project("api", project_root="/srv/app")
config.file_path()  # /srv/app/output/logs/api/api.log

production = LoggerConfig.production("api", project_root="/srv/app")
# JSON Lines + service directory + high-volume file sink
```

### Lifecycle and warm-up

```python
from tracing_logger import LoggerConfig, get_logger, get_service_logger
from tracing_logger import setup_logging, flush, shutdown

setup_logging(LoggerConfig.for_service("api", base_path="/var/log/app"))
log = get_logger("api")
log.info("service ready")

billing = get_service_logger("billing")
flush()                    # queue barrier; does not stop writers
ok = shutdown()            # reject new records -> drain -> flush/close -> join threads
```

- `setup_logging` is idempotent. Use `setup_logging(config, force=True)` to replace the
  configuration. Concurrent `get_logger()` calls wait for a rebuild to finish and then
  return a normal logger, not a stderr fallback.
- `get_logger(name)` returns the same native facade for the same name. Passing a different
  configuration after assembly does not rebuild it.
- `preload(("api", "worker"))` assembles several loggers at startup in one call.
- `flush()` is a queue barrier. `shutdown()` is idempotent, and `atexit` calls it
  automatically. Both return `bool`.
- After `shutdown()`, `get_logger()` returns a stderr fallback facade. Call
  `setup_logging(...)` explicitly to restore logging.
- `health()["lost"]` is the per-logger loss counter; `accepted`, `delivered`, and
  `pending` reconcile it. A healthy logger reports `lost == 0`.
- After fork, atfork hooks discard inherited writer threads; call `get_logger()` again in
  the child and it rebuilds from the parent configuration. Do not reuse the parent
  runtime. Windows has no fork.

### Formatting and tracebacks

```python
log.info("order %s amount=%d", order_id, amount)
log.error("failed")                  # includes traceback inside except
log.error("failed", exc_info=False)  # disable auto traceback for this call
log.exception("failed")              # explicitly attach the current traceback

log.level = "DEBUG"                  # equivalent to set_level("DEBUG")
if log.isEnabledFor(10):             # check before building expensive messages
    log.debug("payload=%r", payload)
```

- `msg` can be any object: it is converted with `str(msg)`, then Python `%` formatting runs
  if `args` are present.
- `args` are formatted at emit time on the caller thread, so strings are not built early.
- `exc_info` accepts `True`, an exception object, a tuple, `False`, or `None`.
- `exception()` attaches a traceback by default; pass `exc_info=False` to disable it for
  one call, or set `LoggerConfig(traceback=False)` for the logger default. Auto traceback
  for `error` / `critical` inside `except` is controlled by `auto_exc_info`.
- Rendering failures do not propagate: they increment
  `health()["format_failures"]`, write one stderr diagnostic per failure, and the record
  is not delivered. Invalid `extra` keys raise to the caller and also increment
  `format_failures`: reserved keys raise `KeyError`, and non-string keys raise
  `TypeError`.

Default line format:

```text
[2026-10-30 12:00:00-123] [pid:thread] [pkg::module::123::INFO] > message
```

### Internal batching

The public API has no batch methods. Batching is internal and enabled per call with
`log_batch=True` (default `False`):

```python
setup_logging(
    LoggerConfig(
        base_path="logs",
        name="ingest",
        when=None,
        queue_size=1_000_000,
        producer_batch_size=512,
        producer_flush_interval_ms=1.0,
        flush_each=False,
        file_buffer_size=1 << 20,
    )
)
log = get_logger("ingest")

for index in range(1_000_000):
    log.info("record %d", index, log_batch=True)
log.flush()
```

- Records enter a thread-local buffer first. A batch is enqueued when
  `producer_batch_size` is reached or `producer_flush_interval_ms` elapses.
- The writer merges up to 4096 records or 4 MiB before writing to a sink, reducing channel,
  lock, and syscall overhead.
- Enqueue releases the GIL. If a thread mixes direct calls with batching, the buffer is
  drained before the direct call so ordering is preserved.
- Batching is lossless: when the queue or byte budget is full, the flushing producer
  waits (releasing the GIL) for the writer. Use `queue_size` / `max_queued_bytes` to
  bound memory.

For counting only, use `NullSink`:

```python
from tracing_logger import LoggerConfig, NullSink, get_logger, setup_logging

setup_logging(
    LoggerConfig(
        base_path="logs",
        name="metrics-only",
        files=False,
        when=None,
        sinks=(NullSink(),),
    )
)
log = get_logger("metrics-only")
log.info("counted only")
```

### Async

```python
import asyncio
import tracing_logger as sl

async def main():
    await sl.asetup_logging(sl.LoggerConfig.for_service("web"))
    log = await sl.aget_logger("web")
    await log.ainfo("request %s", "id-1")
    await log.aerror("upstream failed")
    await log.aflush()
    await sl.ashutdown()

asyncio.run(main())
```

- Async methods return awaitables. Without `await`, no line is written and the pending
  record is discarded (counted in `health()["async_cancelled"]`).
- The caller location and `exc_info` are captured at call time; rendering happens at
  await time.
- Async emissions and control methods (`aflush`, `ashutdown`, `asetup_logging`,
  `aget_logger`, `aget_service_logger`, `aadd_handler`, `aremove_handler`, `aadd_sink`,
  and `aremove_sink`) use the same bounded executors. A saturated asyncio default
  executor therefore cannot starve flush or shutdown. Global loggers share one
  process-wide executor; explicit `Runtime` instances use a private bounded executor.
- FastAPI and aiohttp can call `await log.ainfo(...)` directly; `run_in_executor` is
  unnecessary.
- Do not call `aflush` / `flush` / `shutdown` inside a custom `Sink`; those control calls
  wait for the writer.

### Rotation and compression

```python
LoggerConfig(
    base_path="/var/log/app",
    name="billing",
    when="D",             # S/M/H/D/MIDNIGHT/W0..W6
    interval=1,
    keep=7,
    max_bytes=64 << 20,   # with time rotation, whichever comes first wins
    compression="zstd",   # "gzip" / "zstd" / "lz4"
)
```

| Mode | Archive name | Ordering |
|---|---|---|
| Size | `billing.log.1`, `billing.log.2`, … | `.1` is newest |
| `S` / `M` / `H` | `billing.log.2026-10-31_12-00-05`, … | interval start time |
| `D` / `MIDNIGHT` / `W*` | `billing.log.2026-10-31` | date |

- `when` accepts `S`, `M`, `H`, `D`, `MIDNIGHT`, and `W0`…`W6`, case-insensitively.
  `MIDNIGHT` / `W*` only support `interval=1`.
- Existing files use their mtime to resume the next boundary; a restart does not reset the
  schedule to “from now”.
- Compression runs on a background thread after rotation with bounded memory. On failure,
  the plain archive is kept and a warning is recorded.
- Time-only rotation does not wait for background compression. Size rotation, `flush()`,
  and `close()` do.
- `keep` counts archive generations; compressed suffixes do not consume extra slots.

### JSON and custom sinks

```python
LoggerConfig(
    base_path="logs",
    name="api",
    json=True,   # JSON Lines; keep the default fmt
)
```

JSON fields include `schema/time/level/logger/pid/thread/message`, with optional
`file/line/module_chain/exception`. `json=True` requires the default `fmt` and cannot be
combined with color options; either raises `ValueError` at construction. Text templates
support `asctime`, `msecs`, `process`, `thread`, `module_chain`, `lineno`, `levelname`,
`message`, and other fields. Unknown fields or conversions raise `ValueError` during
assembly.

A custom sink needs `matches` / `write` / `flush` / `close`. Implementing the optional
block protocol lets the writer merge records of the same level into one multi-line string:

```python
from tracing_logger import Handler, LoggerConfig, get_logger, setup_logging

class MemorySink:
    matches_all_levels = True  # skip per-record Python matches calls

    def __init__(self):
        self.lines = []

    def matches(self, level_no):
        return True

    def write(self, text):
        self.lines.append(text)

    def write_many(self, texts):
        self.lines.extend(texts)

    def write_block(self, level_no, block):
        self.lines.extend(block.split("\n"))

    def flush(self):
        pass

    def close(self):
        pass

    def discard_after_fork(self):
        self.lines.clear()

memory = MemorySink()
setup_logging(
    LoggerConfig(
        base_path="logs",
        name="memory",
        files=False,
        sinks=(Handler("memory", memory),),
    )
)
get_logger("memory").info("hello")
```

- `write_many` is optional. Without it, records are written one by one.
- `write_block` is optional. When implemented, each batch costs one Python call instead of
  one per record. Split on `"\n"` rather than `splitlines()` so empty records are preserved.
- `matches_all_levels = True` suits sinks that accept every level. Do not set it when the
  sink filters records.
- `write` / `flush` / `close` run only on the writer thread; the sink does not need its own
  lock.
- Slow Python sinks can set `isolate_python_sinks=True` to run file sinks and Python sinks
  on separate writer threads. Ordering is preserved within a group, not across groups.

### Exception handling

```python
from tracing_logger import acatch, catch

@catch(log=log, default=None)
def load_config(path):
    ...

@catch(log=log, handler=lambda exc, lg: "fallback")
def guarded():
    ...

@acatch(log=log, reraise=True)
async def fetch(url):
    ...
```

Only `Exception` is caught. `default` is the return value when no custom handler is given;
`reraise=True` logs the exception and re-raises it. A synchronous `catch` handler must not
return an awaitable; use `acatch` in async code.

### Health and introspection

```python
health = log.health()
print(health["pending"], health["lost"], health["format_failures"])

from tracing_logger import get_handlers, loggers

for logger in loggers():          # registry snapshot; does not create loggers
    stats = logger.health()
    print(logger.name, stats["accepted"], stats["delivered"], stats["lost"])

handlers = get_handlers("api")    # handler snapshot; does not create the logger
```

Common fields:

| Key | Meaning |
|---|---|
| `alive` / `restarts` | Writers alive / writer restarts after a panic |
| `pending` / `buffered` | Queued records / records in producer-local batch buffers |
| `queued_records` / `queued_bytes` | Current queue + in-flight budget; `peak_*` fields track high-water marks |
| `queue_capacity` / `queue_byte_capacity` | Effective record and byte limits; `max_queued_bytes=None` derives `queue_size × 256` bytes (16 MiB by default) |
| `accepted` / `delivered` / `filtered` / `lost` | Delivery accounting; `lost` stays `0` for a healthy logger |
| `emitted` / `by_level` | Enqueued records / counts by level |
| `write_failures` / `flush_failures` / `close_failures` | Sink failure counts |
| `format_failures` / `async_cancelled` | Rendering/`extra` failures / async records never awaited |
| `fallback_writes` / `sink_partial_failures` | stderr fallbacks / batches with partial sink failures |
| `rollovers` | Total rotations across handlers |
| `handler_stats` | Per handler: `name`, `kind`, `native`, `writes`, `errors`, `flush_errors`, `close_errors`, `io_backend` |
| `workers` | Per writer: `name`, `active`, `pending`, `buffered`, `alive` |

`handler_stats[*].io_backend` is one of `unopened`, `buffered`, `io_uring`, `iocp`,
`python`, or `null`. Under `isolate_python_sinks`, `accepted` / `delivered` / `lost`
are counted per writer group, so the same record can appear in both groups.

### Multiprocess and instance lock

```python
LoggerConfig(
    base_path="/var/log/app",
    name="worker",
    proc_split=2,          # include pid in file names; lock name follows
    instance_lock=False,   # or True; with proc_split each process gets its own lock
    when="D",
    keep=7,
)
```

- `proc_split=0` disables isolation; `1` uses the process name; `2` uses the pid.
- With `instance_lock=True`, creating a logger takes `<log file>.lock`. A second process
  gets `InstanceLockedError`.
- For multiple processes writing to one directory, use `proc_split=1/2` or give each
  process its own directory.
- Two logger names resolving to the same log file are rejected at assembly time, including
  Windows case folding.
- After fork, atfork hooks discard inherited writer threads; `get_logger()` in the child
  rebuilds from the parent configuration. Do not reuse the parent runtime.

## Performance

The repository currently provides a reproducible **Rust producer** benchmark, not an
end-to-end Python throughput benchmark. Earlier Python records/s figures were removed
because no checked-in harness, raw samples, or baseline reproduced them. Do not quote
Python throughput until a versioned benchmark records the Python version, wheel,
platform, CPU, logger configuration, sink, sample count, and raw results.

Run the supported Rust benchmark from the repository root:

```bash
cd crates/tracing-logger
cargo bench --bench emit
```

See [Benchmarks](docs/benchmarks.md) for coverage and baseline commands. Its results
exclude Python argument parsing and sink callbacks, so they must not be presented as
Python facade throughput.

Linux builds include the `io-uring` feature by default. File sinks try io_uring when first
opened; Windows tries Overlapped + IOCP; if the kernel or syscall is unavailable, the sink
falls back to `BufWriter`. The public configuration does not expose an I/O backend.

## 📦 Project Layout

| Path | Contents |
|---|---|
| `python/tracing_logger/__init__.py` | Public API |
| `python/tracing_logger/config.py` | `LoggerConfig`, path/level parsing, presets |
| `python/tracing_logger/registry.py` | Registry, lifecycle, atexit/fork |
| `python/tracing_logger/logger.py` | `Logger` facade |
| `python/tracing_logger/protocol.py` | `Sink` / `Handler` protocols |
| `python/tracing_logger/sink.py` | `FileSink` / `ConsoleSink` |
| `python/tracing_logger/rotation.py` | Time and size rotation |
| `python/tracing_logger/catch.py` | `catch` / `acatch` decorators |
| `python/tracing_logger/lock.py` | Instance and cross-process file locks |
| `python/tracing_logger/runtime.py` | Explicit `Runtime` API |
| `python/tracing_logger/adapter.py` | `logging.LoggerAdapter`-style adapter |
| `python/tests/` | Fast-path and regression tests |
| `crates/tracing-logger/src/lib.rs` | Rust runtime, logger facade, PyO3 module |
| `crates/tracing-logger/src/sink.rs` | File sinks, rotation, compression scheduling, cross-process locks |
| `crates/tracing-logger/src/uring.rs` / `iocp.rs` | Linux io_uring and Windows IOCP write backends |
| `crates/tracing-logger/src/py_runtime/` / `py_sink.rs` | Python bindings and GIL boundaries |
| `crates/tracing-logger/tests/` | Rust integration tests and stress harness |

The native core lives in `crates/tracing-logger` in this repository and is built into
`tracing_logger._core` by maturin. `FileSink` falls back to a pure Python implementation
for custom rotations, ANSI color, encodings the native sink does not support, or encoding
error handlers that can produce non-UTF-8 bytes (for example `surrogateescape`).

## 🛠️ Development

Build the extension in editable mode, then run the Python suite:

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
python -m pip install maturin pytest zstandard lz4
maturin develop
python -m pytest python/tests -q
```

Rust checks:

```bash
cd crates/tracing-logger
cargo fmt --check
cargo clippy --all-targets --features "python,compression,tracing" -- -D warnings
cargo test --features "python,compression,tracing"
```

CI runs the Python suite on Linux with io_uring and fork coverage, and on Windows with
IOCP coverage. Python 3.13/3.14 compatibility, MSRV 1.85, Miri pure-logic tests,
dependency policy, and semver checks have separate jobs. `maturin build --release --out dist`
produces the wheels.

## 🤝 Contributing

Issues and pull requests are welcome. For larger changes, open an issue first. Before
submitting, run the Python tests plus `cargo fmt`, `cargo clippy`, and `cargo test` in
`crates/tracing-logger`, check interface compatibility, and update the documentation.
Performance changes should include a baseline, measurement environment, before/after
numbers, and regression results.

## 🙏 Acknowledgements

The interface and semantics draw on common logging frameworks and the Rust
[`tracing`](https://github.com/tokio-rs/tracing) ecosystem. The bounded queue uses
[`crossbeam-channel`](https://github.com/crossbeam-rs/crossbeam); the Python bindings use
[`PyO3`](https://github.com/PyO3/pyo3) and [`maturin`](https://github.com/PyO3/maturin).
Archive compression uses `flate2`, `zstd`, `lz4_flex`, and `rayon`.

## 📈 Star History

<p align="center">
  <a href="https://star-history.com/#0xferdv/tracing-logger&Date">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/svg?repos=0xferdv/tracing-logger&type=Date&theme=dark" />
      <source media="(prefers-color-scheme: light)" srcset="https://api.star-history.com/svg?repos=0xferdv/tracing-logger&type=Date" />
      <img alt="Star History Chart" src="https://api.star-history.com/svg?repos=0xferdv/tracing-logger&type=Date" />
    </picture>
  </a>
</p>

## 📄 License

MIT. See [LICENSE](LICENSE).
