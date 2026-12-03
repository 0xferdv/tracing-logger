<h1 align="center">tracing-logger</h1>

<p align="center">高性能 Python 日志框架 · 有界队列 · 轮转 · 压缩 · 异步 · 指标</p>

<p align="center">
  <a href="https://www.python.org/">
    <img src="https://img.shields.io/badge/Python-%3E%3D3.12-blue.svg" alt="Python >= 3.12">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT">
  </a>
  <img src="https://img.shields.io/badge/platform-Windows%20%7C%20Linux-lightgrey.svg" alt="Platform">
  <img src="https://img.shields.io/badge/version-0.1.1-blue.svg" alt="Version 0.1.1">
  <img src="https://img.shields.io/badge/abi3-py312-blue.svg" alt="abi3-py312">
</p>

<p align="center">
  <strong>简体中文</strong> · <a href="README.md">English</a>
</p>

Python 日志通常在业务线程中完成格式化并同步写 handler，慢 handler 会直接拖慢调用线程。
tracing-logger 把记录交给有界队列和独立 writer，文件 I/O、轮转、压缩和指标都在后台
完成。

核心路径由 abi3 原生扩展实现，并保留常用调用方式：`LoggerConfig`、`getLogger`、
`info`/`exception`、异步 `a*`、`catch`/`acatch` 和 Prometheus 指标。单线程实测中，
逐条路径约 100–120 万条/秒，`fmt="%(message)s"` 的内部批量路径约 210–230 万条/秒；
业务线程只做格式化和入队，不打开文件，也不拿全局锁。

## ✨ 核心特性

- **统一入口**：`basicConfig`、`getLogger`、`setup_logging`，以及
  `debug` / `info` / `warning` / `error` / `critical` / `exception`。级别名和数值都可用。
- **生产者不碰磁盘**：`log.info()` 只做级别过滤、caller 捕获、`%` 格式化和入队。
  每个 logger 默认有一条有界队列和一个 writer 线程。
- **有界队列**：`queue_size` 限制条数，`max_queued_bytes` 限制估算字节。
  `overflow="drop"` 丢新并计数，`overflow="block"` 背压；`rate_limit` 限制每秒入队数。
- **内部批量**：公共 API 始终是 `log.info` / `log.warning` / `log.error`。
  `log_batch=True` 只是 `log.info` 的关键字参数，默认关闭，不暴露单独的批量方法。
- **轮转与压缩**：支持按时间（`S/M/H/D/MIDNIGHT/W*`）或按大小轮转。
  gzip、zstd、lz4 在后台线程流式压缩归档。
- **异步**：`ainfo`、`aflush`、`asetup_logging`、`ashutdown`。
  `overflow="block"` 时，可能阻塞的入队交给 `asyncio.to_thread`，不堵事件循环。
- **JSON 与 traceback**：`json=True` 输出 JSON Lines；`exception()` 自动带上当前
  traceback，控制台和文件都保留物理换行。
- **可观测性与安全**：`health()`、Prometheus 文本、JSON 快照；单实例锁、多进程文件名
  隔离、Unix `0600`、默认 `O_NOFOLLOW`。包内没有网络客户端或遥测。

## 🚀 快速开始

### 环境要求

- Python 3.12+。wheel 使用 `abi3-py312`，一个平台的轮子可覆盖 CPython 3.12 / 3.13 / 3.14。
- Windows x64、Linux x86_64 和 aarch64（manylinux_2_28）。
- 运行 wheel 不需要编译器和额外 Python 包；压缩 codec 已编进扩展。
- 只有非 UTF-8 编码或自定义 `Rotation` 的 Python 回退落点，在压缩时才需要
  `zstandard` / `lz4`。gzip 已内置。

### 安装

从 [GitHub Releases](https://github.com/0xferdv/tracing-logger/releases/tag/v0.1.1)
下载对应平台的 abi3 轮子：

```bash
# Windows x64
pip install tracing_logger-0.1.1-cp312-abi3-win_amd64.whl

# Linux x86_64
pip install tracing_logger-0.1.1-cp312-abi3-manylinux_2_28_x86_64.whl

# Linux aarch64
pip install tracing_logger-0.1.1-cp312-abi3-manylinux_2_28_aarch64.whl
```

### 最小示例

`basicConfig` 和 `getLogger` 是主要入口；`getLogger` 是 `get_logger` 的别名，
`basicConfig` 与 `setup_logging` 共享同一套配置和注册表。

```python
from tracing_logger import LoggerConfig, basicConfig, getLogger, flush, shutdown

basicConfig(
    LoggerConfig(
        base_path="logs",
        name="billing",
        level="INFO",
        when="D",          # 按天轮转；None 表示不按时间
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
    log.exception("payment failed")  # 自动附带当前 traceback

flush()        # 排空队列并刷新所有落点
shutdown()     # 关停全部 logger；atexit 也会自动调用；幂等
```

默认落点：

```text
logs/billing.log        # < ERROR
logs/billing_error.log  # >= ERROR
```

默认 logger 名是 `runlog` 时，错误文件叫 `error.log`。文件懒打开：创建配置和 logger
不会碰磁盘，第一次写入时才创建目录和文件。

### 日常调用

业务代码通常直接用 `log.info` / `log.warning` / `log.error` / `log(...)`，不需要为了
性能改变调用方式：

```python
log.info("order %s created", order_id)
log.warning("queue depth=%d", depth)

try:
    charge(order)
except PaymentError:
    log.error("charge failed")      # except 内自动附带 traceback

log.log("INFO", "custom level")     # 级别名或数值
log.log(30, "warning by number")
```

### 推荐用法

- **普通服务**：`setup_logging(LoggerConfig.for_service("api"))`，之后用
  `get_logger("api")`。默认使用原生文件落点、按天轮转和单实例锁。
- **高吞吐**：保持 `log.info` 调用，传 `log_batch=True`。纯吞吐场景使用简单模板，
  例如 `"%(message)s"`；复杂模板留给排障和审计。
- **异步服务**：`await asetup_logging(...)`，请求内 `await log.ainfo(...)`，关闭时
  `await ashutdown()`。
- **启动预热**：已知服务名在 startup 阶段调用 `preload(("api", "worker"))`，避免
  第一批请求承担 runtime 和 writer 的初始化延迟。
- **审计日志**：使用 `LoggerConfig.durable(...)`，或打开 `sync_on_flush` /
  `sync_each_batch`，同时监控 `health()["drop_reasons"]`。

## 📚 使用指南

### 配置：`LoggerConfig`

`LoggerConfig` 是 `frozen=True, slots=True` 的 dataclass，构造时校验所有字段。非法值
立即抛出 `ValueError`。只改少量字段时，用 `config.override(...)` 派生新对象。

常用字段：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `base_path` / `name` | `"logs"` / `"runlog"` | 日志根目录与 logger 名 |
| `name_as_folder` | `False` | logger 名作为独立子目录；`for_service()` 默认开启 |
| `level` | `"INFO"` | 级别名或数值 |
| `fmt` / `date_fmt` | `DEFAULT_FORMAT` / `"%Y-%m-%d %H:%M:%S"` | 行模板与时间格式 |
| `encoding` / `encoding_errors` | `"utf-8"` / `"replace"` | 文件编码与不可编码字符策略 |
| `console` / `files` | `False` / `True` | 输出 stderr / 创建日志文件 |
| `queue_size` / `max_queued_bytes` | `65_536` / `None` | 条数与估算字节双预算 |
| `overflow` / `rate_limit` | `"drop"` / `None` | 丢新或背压；每秒入队上限 |

`overflow="drop"` 是默认值：队列满时丢弃记录，可通过 `dropped` / `drop_reasons`
观察。审计或对账日志请使用 `overflow="block"` 或 `durable()` 预设。
| `flush_each` / `file_buffer_size` | `True` / `64 KiB` | 每批 flush 与文件缓冲 |
| `sync_on_flush` / `sync_each_batch` | `False` / `False` | 显式 flush fsync / 每批 fsync |
| `encoding` / `encoding_errors` | `"utf-8"` / `"replace"` | 文件编码与不可编码字符策略 |
| `when` / `interval` / `keep` | `"D"` / `1` / `3` | 时间轮转与归档保留份数 |
| `max_bytes` | `None` | 单文件大小上限 |
| `compression` | `None` | `"gzip"` / `"zstd"` / `"lz4"` |
| `producer_batch_size` / `producer_flush_interval_ms` | `512` / `1.0` | 内部批量阈值 |
| `isolate_python_sinks` | `False` | 文件 sink 与 Python sink 分开写线程 |
| `proc_split` / `instance_lock` | `0` / `False` | 多进程文件隔离 / 单实例锁 |
| `json` / `sinks` | `False` / `()` | JSON Lines / 额外落点 |
| `traceback` / `auto_exc_info` | `True` / `True` | `exception()` 附栈 / `error` 自动补栈 |
| `follow_symlinks` | `False` | 是否允许日志路径跟随符号链接 |

路径方法只计算路径，不碰文件系统：

```python
config = LoggerConfig(base_path="/var/log/app", name="billing")
config.log_dir()          # /var/log/app
config.file_path()        # /var/log/app/billing.log
config.error_file_path()  # /var/log/app/billing_error.log
config.lock_path()        # /var/log/app/billing.log.lock
```

`name_as_folder=True` 时，布局变成 `<base>/<name>/<name>.log`；错误文件、锁文件和轮转
归档都在该目录内。`proc_split=1/2` 时，文件名带进程标识或 pid，例如
`billing_2048.log`、`billing_2048_error.log`。

`flush_each=False` 会把记录留在 Python/OS 缓冲区；进程崩溃或 `os._exit()` 时，当前
批次可能丢失。需要更强持久性时使用显式 `flush()`，或打开 `sync_on_flush` /
`sync_each_batch`。

项目级布局可以用 `for_project` 或 `production`：

```python
config = LoggerConfig.for_project("api", project_root="/srv/app")
config.file_path()  # /srv/app/output/logs/api/api.log

production = LoggerConfig.production("api", project_root="/srv/app")
# JSON Lines + 服务目录 + 大批量文件落点
```

### 生命周期与预热

```python
from tracing_logger import LoggerConfig, get_logger, get_service_logger
from tracing_logger import setup_logging, flush, shutdown, dropped

setup_logging(LoggerConfig.for_service("api", base_path="/var/log/app"))
log = get_logger("api")
log.info("service ready")

billing = get_service_logger("billing")
flush()                    # 队列屏障，不关停
ok = shutdown()            # 拒绝新记录 -> 排空 -> flush/close -> 收线程
```

- `setup_logging` 是幂等的。换配置用 `setup_logging(config, force=True)`。重建期间，
  `get_logger()` 返回只丢弃写入的门面。
- `get_logger(name)` 对同名 logger 返回同一个原生门面；已经装配后，再传不同配置不会重建。
- `preload(("api", "worker"))` 在启动阶段一次装配多个 logger。
- `flush()` 是队列屏障；`shutdown()` 幂等，`atexit` 会自动调用。两者都返回 `bool`。
- `shutdown()` 之后，`get_logger()` 返回丢弃型门面。恢复时必须显式
  `setup_logging(...)`。通过该门面写入不会抛异常，而是计入 `drop_reasons["shutdown"]`。
- `dropped()` 返回进程级累计丢弃数；`log.dropped` 和 `health()["dropped"]` 使用同一
  份计数。
- fork 子进程应重新 `setup_logging`，不要继承父进程的运行时。Windows 没有 fork。

### 同步格式与 traceback

```python
log.info("order %s amount=%d", order_id, amount)
log.error("failed")                  # except 内自动附带 traceback
log.error("failed", exc_info=False)  # 单条关闭自动栈
log.exception("failed")              # 显式附带当前异常栈

log.level = "DEBUG"                  # 等价于 set_level("DEBUG")
if log.isEnabledFor(10):             # 拼复杂消息前先判断
    log.debug("payload=%r", payload)
```

- `msg` 可以是任意对象：先 `str(msg)`，有 `args` 时执行 Python `%` 格式化。
- `args` 延迟到调用线程的 emit 阶段才格式化，避免提前拼接字符串。
- `exc_info` 支持 `True`、异常对象、三元组、`False` / `None`。
- `exception()` 默认附栈，`traceback=False` 只去掉栈帧、保留异常类型和消息。
  `error` / `critical` 在 `except` 内的自动补栈由 `auto_exc_info` 控制。
- `%` 参数不匹配等格式化错误会抛回调用方，不再静默丢弃记录。

默认行格式：

```text
[2026-10-30 12:00:00-123] [pid:thread] [pkg::module::123::INFO] > message
```

### 内部批量

公共 API 不暴露批量写方法，批量入队收在内部实现里。通过 `log_batch=True` 开启，
默认是 `False`：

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

- 记录先进入线程本地缓冲。攒够 `producer_batch_size` 或超过
  `producer_flush_interval_ms` 后，一次入队。
- writer 内部合并窗口为 4096 条 / 4 MiB，减少 channel、锁和系统调用次数。
- 入队阶段释放 GIL。同一线程混用直投时，直投前会先排空该线程缓冲，保持顺序。
- 只支持 `overflow="drop"`。需要严格背压时，不要开启生产者批量。
- 批量记录先放在线程本地缓冲；`os._exit`、`SIGKILL` 或崩溃可能丢失未刷新的缓冲。
  一条都不能丢时使用 `flush()` 或直投路径。

只需要计数、不需要输出时，用 `NullSink`：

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

### 异步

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

- 异步方法返回 awaitable；没有 await 时，不写出内容，也不构造记录。
- 调用时捕获调用方位置和 `exc_info`，await 时渲染。
- `overflow="drop"` 时入队非阻塞。`overflow="block"` 时，队列满会把入队交给
  `asyncio.to_thread`，不堵事件循环。
- FastAPI / aiohttp 里可以直接 `await log.ainfo(...)`，不需要 `run_in_executor`。
- 不要在自定义 `Sink` 内调用 `aflush` / `flush` / `shutdown`，这些控制调用会等待 writer。

### 轮转与压缩

```python
LoggerConfig(
    base_path="/var/log/app",
    name="billing",
    when="D",             # S/M/H/D/MIDNIGHT/W0..W6
    interval=1,
    keep=7,
    max_bytes=64 << 20,   # 与时间轮转同时配置时，先到先切
    compression="zstd",   # "gzip" / "zstd" / "lz4"
)
```

| 轮转方式 | 归档名 | 关系 |
|---|---|---|
| 大小 | `billing.log.1`、`billing.log.2` … | `.1` 最新 |
| `S` / `M` / `H` | `billing.log.2026-10-31_12-00-05` … | 按间隔起点时间 |
| `D` / `MIDNIGHT` / `W*` | `billing.log.2026-10-31` | 按日期 |

- `when` 支持 `S`、`M`、`H`、`D`、`MIDNIGHT`、`W0`…`W6`，大小写无关。
  `MIDNIGHT` / `W*` 只支持 `interval=1`。
- 文件已存在时，用 mtime 续算下一次边界，重启不会把计划重置成“从现在起”。
- 压缩在轮转后的后台线程里流式执行，峰值内存有界。压缩失败时保留明文归档并告警。
- 纯时间轮转不等待后台压缩；大小轮转、`flush()`、`close()` 会等待。
- `keep` 按归档份数计算，压缩后缀不额外占份数。

### JSON 与自定义 Sink

```python
LoggerConfig(
    base_path="logs",
    name="api",
    json=True,   # 单行 JSON Lines；自定义 fmt 会被拒绝
)
```

JSON 字段包括 `schema/time/level/logger/pid/thread/message`，可选
`file/line/module_chain/exception/exception_type/exception_message`。`json=True` 不能和颜色选项或自定义 `fmt` 同时使用。
`time` 与文本 `asctime` 使用同一个本地时区。文本模板支持
`asctime`、`msecs`、`process`、`thread`、`module_chain`、`lineno`、`levelname`、
`message` 等字段；未知字段或转换符会在装配时抛出 `ValueError`。

自定义 sink 只需要 `matches` / `write` / `flush` / `close`。实现可选的块协议后，
writer 会把同一级别的多条记录合并成一个多行字符串：

```python
from tracing_logger import Handler, LoggerConfig, get_logger, setup_logging

class MemorySink:
    matches_all_levels = True  # writer 跳过逐条 Python matches 调用

    def __init__(self):
        self.lines = []

    def matches(self, level_no):
        return True

    def write(self, text):
        self.lines.append(text)

    def write_many(self, texts):
        self.lines.extend(texts)

    def write_block(self, level_no, block):
        self.lines.extend(block.splitlines())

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

- `write_many` 可选；不实现时逐条调用 `write`。
- `write_block` 可选；实现后每批只创建一次 Python 调用，避免逐行对象开销。
- `matches_all_levels = True` 适合接收所有级别的 sink。需要过滤时不要声明。
- sink 的 `write` / `flush` / `close` 只在 writer 线程执行，内部不需要加锁。
- 慢 Python sink 可以开启 `isolate_python_sinks=True`，把文件 sink 和 Python sink 分到
  两个写线程。组内顺序保持，跨组顺序不保证。

### 异常捕获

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

只捕获 `Exception`。`default` 是无自定义 handler 时的返回值；`reraise=True` 记录后
继续抛出。同步 `catch` 的 handler 不能返回 awaitable，异步场景用 `acatch`。

### 健康检查与指标

```python
health = log.health()
print(health["pending"], health["dropped"], health["drop_reasons"])

from tracing_logger import prometheus, snapshot

text = prometheus()   # Prometheus 文本，可直接作为 /metrics 响应
data = snapshot()     # {"dropped_total": int, "loggers": [health, ...]}
```

常用键：

| 键 | 说明 |
|---|---|
| `alive` | 所有 writer 是否存活 |
| `pending` / `buffered` | 队列中未写出的条数 / 生产者本地缓冲条数 |
| `queued_records` / `queued_bytes` | 队列 + writer 在途批次预算 |
| `dropped` / `drop_reasons` | 总丢弃数 / 按原因拆分 |
| `emitted` / `by_level` | 已入队记录数 / 按级别统计 |
| `write_failures` / `flush_failures` / `close_failures` | 落点失败计数 |
| `restarts` / `rollovers` | writer 重启 / 文件轮转次数 |
| `handler_stats` | 每个 handler 的 `name/kind/native/writes/errors` |

`drop_reasons` 的键包括 `overload`、`write_error`、`shutdown`、`no_handler`、
`format`、`worker_dead`、`reentrant`、`rate_limited`、`oversize`。Prometheus 指标族包括
`tracing_logger_dropped_total`、`tracing_logger_emitted_total`、
`tracing_logger_pending`、`tracing_logger_queued_bytes` 和
`tracing_logger_handler_writes_total`。

### 多进程与单实例锁

```python
LoggerConfig(
    base_path="/var/log/app",
    name="worker",
    proc_split=2,          # 文件名带 pid；锁名也随之不同
    instance_lock=False,   # 或 True；proc_split 下每个进程各有一把锁
    when="D",
    keep=7,
)
```

- `proc_split=0` 不隔离；`1` 文件名带进程名；`2` 文件名带 pid。
- `instance_lock=True` 时，创建 logger 会拿 `<日志文件>.lock` 的单实例锁。第二个进程
  占用时抛出 `InstanceLockedError`。
- 多进程写同一目录：用 `proc_split=1/2` 让文件名和锁名不同，或给每个进程独立目录。
- 不同 logger 名解析到同一日志文件时，会在装配期拒绝（Windows 大小写折叠也算）。
- fork 子进程应重新 `setup_logging`，不要继承父进程的运行时。

## ⚡ 性能

以下数据来自 Windows 10、8 逻辑核、release wheel、`NullSink`、单线程（2026-11-30）：

| 路径 | 吞吐 |
|---|---:|
| `log.info` / `log.warning` / `log.warn`（默认模板） | 约 1.0–1.2M 条/秒 |
| `log.error`（`auto_exc_info=True`） | 约 1.1–1.2M 条/秒 |
| `log("INFO", ...)` | 约 0.8–0.9M 条/秒 |
| `log(20, ...)` | 约 1.1–1.2M 条/秒 |
| `log.info` + `fmt="%(message)s"` | 约 1.6–1.7M 条/秒 |
| `log.info` + `log_batch=True` + `fmt="%(message)s"` | 约 2.1–2.3M 条/秒 |
| `await log.ainfo(...)` + `fmt="%(message)s"` | 约 1.0–1.1M 条/秒 |

- **200 MB/s 是字节吞吐**。内部批量引擎 + `FileSink` 已能超过这个量级；逐条路径约
  1.1M 条/秒 × 180B ≈ 200MB/s。持久化带宽要按磁盘和 `sync_on_flush` 单独规划。
- **200 万/s 是逐条记录吞吐**。`fmt="%(message)s"` + `log_batch=True` 已达到。
- **2 亿条/秒不是单机 Python 逐条调用的现实目标**。这个量级必须按块或字节批处理。

Linux 构建默认包含 `io-uring` feature。文件 sink 首次打开时自动尝试 io_uring；
Windows 自动尝试 Overlapped + IOCP；内核或系统调用不可用时回退 `BufWriter`。
公共配置不暴露 I/O 后端。

## 📦 项目结构

| 路径 | 内容 |
|---|---|
| `python/tracing_logger/__init__.py` | 公共 API 汇总 |
| `python/tracing_logger/config.py` | `LoggerConfig`、路径和级别解析、配置预设 |
| `python/tracing_logger/registry.py` | 注册表、生命周期、atexit/fork |
| `python/tracing_logger/logger.py` | `Logger` 门面 |
| `python/tracing_logger/protocol.py` | `Sink` / `Handler` 协议 |
| `python/tracing_logger/sink.py` | `FileSink` / `ConsoleSink` |
| `python/tracing_logger/rotation.py` | 时间轮转和大小轮转策略 |
| `python/tracing_logger/catch.py` | `catch` / `acatch` 装饰器 |
| `python/tracing_logger/metrics.py` | Prometheus 文本和 JSON 快照 |
| `python/tests/` | 快速路径和行为回归测试 |

热路径和落点由原生扩展实现。原生源码在独立私有仓库维护，不在本 README 展开。

## 🛠️ 开发

```bash
python -m pytest python/tests -q
```

公共面是 `python/tracing_logger/`，快速路径回归测试在 `python/tests/`。

## 🤝 贡献

欢迎提交 Issue 和 PR，较大的改动建议先开 issue 讨论。提交前请确保 Python 行为测试、
接口兼容性和文档同步。性能改动请附 baseline、测量环境、前后数据和回归结果。

## 🙏 致谢

接口和语义参考了常见日志框架与 Rust 的
[`tracing`](https://github.com/tokio-rs/tracing) 生态。有界队列基于
[`crossbeam-channel`](https://github.com/crossbeam-rs/crossbeam)，Python 绑定基于
[`PyO3`](https://github.com/PyO3/pyo3) 和 [`maturin`](https://github.com/PyO3/maturin)，
归档压缩使用 `flate2`、`zstd`、`lz4_flex` 与 `rayon`。

## 📈 Star History

[![Star History Chart](https://api.star-history.com/svg?repos=0xferdv/tracing-logger&type=Date)](https://star-history.com/#0xferdv/tracing-logger&Date)

## 📄 许可证

MIT，见 [LICENSE](LICENSE)。
