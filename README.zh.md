<h1 align="center">tracing-logger</h1>

<p align="center">高性能 Python 日志框架 · 有界队列 · 轮转 · 压缩 · 异步 · 健康指标</p>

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
  <strong>简体中文</strong> · <a href="README.md">English</a>
</p>

Python 日志通常在业务线程中完成格式化并同步写 handler，慢 handler 会直接拖慢调用线程。
tracing-logger 把记录交给有界队列和独立 writer，文件 I/O、轮转、压缩和健康计数都在后台
完成。

核心路径由 abi3 原生扩展实现，并保留常用调用方式：`LoggerConfig`、`getLogger`、
`info`/`exception`、异步 `a*`、`catch`/`acatch` 和健康快照。业务线程只做格式化
和入队，不打开文件，也不拿全局锁。

## ✨ 核心特性

- **统一入口**：`basicConfig`、`getLogger`、`setup_logging`，以及
  `debug` / `info` / `warning` / `error` / `critical` / `exception`。级别名和数值都可用。
- **生产者不碰磁盘**：`log.info()` 只做级别过滤、caller 捕获、`%` 格式化和入队。
  每个 logger 默认有一条有界队列和一个 writer 线程。
- **有界队列、不静默丢弃**：`queue_size` 限制条数，`max_queued_bytes` 限制估算字节。
  预算用满时生产者会等待（释放 GIL），直到 writer 追上；`rate_limit` 也用背压限速。
  不会为了腾空间而丢弃记录。
- **内部批量**：公共 API 始终是 `log.info` / `log.warning` / `log.error`。
  `log_batch=True` 只是 `log.info` 的关键字参数，默认关闭，不暴露单独的批量方法。
- **轮转与压缩**：支持按时间（`S/M/H/D/MIDNIGHT/W*`）或按大小轮转。
  gzip、zstd、lz4 在后台线程流式压缩归档。
- **异步**：`ainfo`、`aflush`、`asetup_logging`、`ashutdown`。每次异步发送都交给
  有界 executor；队列满时背压等待，不堵事件循环，也不会占满 asyncio 默认线程池。
- **JSON 与 traceback**：`json=True` 输出 JSON Lines；`exception()` 自动带上当前
  traceback，控制台和文件都保留物理换行。
- **可观测性与安全**：`health()` 提供队列、writer、投递和失败计数；单实例锁、
  多进程文件名隔离、Unix `0600`、默认 `O_NOFOLLOW`。包内没有网络客户端或遥测。

## 🚀 快速开始

### 环境要求

- Python 3.12+。wheel 使用 `abi3-py312`，一个平台的轮子可覆盖 CPython 3.12 / 3.13 / 3.14。
- Windows x64 与 Linux x86_64 wheel 由 CI 覆盖；Linux aarch64 为 manylinux_2_17
  交叉构建，并在发布准备阶段做冒烟验证。
- 原生扩展运行时不依赖编译器和额外 Python 包；gzip、zstd、lz4 已编进扩展，
  Python 回退落点同样走原生压缩器。`zstandard` / `lz4` 只在测试里用于解压校验。

### 安装

已发布到 [PyPI](https://pypi.org/project/tracing-logger/)：

```bash
# 最新 0.1.x
pip install tracing-logger

# 固定版本
pip install tracing-logger==0.1.3
```

`pip` 会按平台选择 Windows x64、Linux x86_64 或 Linux aarch64（glibc >= 2.17）的轮子。
安装后可验证：

```python
import tracing_logger
print(tracing_logger.__version__)  # 0.1.3
```

离线或固定轮子安装，可从
[GitHub Releases](https://github.com/0xferdv/tracing-logger/releases/tag/v0.1.3)
下载对应平台的 abi3 轮子：

```bash
# Windows x64
pip install tracing_logger-0.1.3-cp312-abi3-win_amd64.whl

# Linux x86_64
pip install tracing_logger-0.1.3-cp312-abi3-manylinux2014_x86_64.manylinux_2_17_x86_64.whl

# Linux aarch64
pip install tracing_logger-0.1.3-cp312-abi3-manylinux2014_aarch64.manylinux_2_17_aarch64.whl
```

### 最小示例

`basicConfig` 和 `getLogger` 是主要入口；`getLogger` 是 `get_logger` 的别名，
`basicConfig` 与 `setup_logging` 共享同一套配置和注册表。`basicConfig()` 也接受
标准库风格关键字（`file_name`、`level`、`format`、`stream`、`handlers`）；
`file_mode` 只能是 `"a"`，`style` 只能是 `"%"`。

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

默认 logger 名是 `run` 时，错误文件叫 `error.log`。`console=True` 时记录也会写到
stderr。日志文件懒打开：创建配置和 logger 不会打开日志文件，第一次写入时才创建目录
和日志文件。`instance_lock=True` 是例外：装配 logger 时获取跨进程锁会创建
`<日志文件>.lock`，必要时也会创建其父目录。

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

### 标准库 `logging` 桥接

已有 `logging.getLogger(...)` 调用可以保留标准库的层级、过滤器、formatter 和
`propagate` 语义，只把写管线换成 tracing-logger：

```python
import logging
from tracing_logger import LoggerConfig, TracingHandler

handler = TracingHandler(LoggerConfig.for_service("app"))
handler.setFormatter(logging.Formatter("%(levelname)s:%(name)s:%(message)s"))
logging.basicConfig(handlers=[handler], level=logging.INFO)

logging.getLogger("app.worker").info("order %s created", order_id)
```

`TracingHandler` 只调用一次标准库 formatter，随后直接入队，不会再次套用核心 `fmt`。
它支持 `logging.config.dictConfig`、`logging.config.fileConfig`、`LoggerAdapter`、
`exc_info` 和 `stack_info`。设置 `structured=True` 可把动态 `LogRecord` 属性作为 JSON
extra 传递。需要显式安装并恢复 root logger 时，使用 `install_stdlib_bridge(...)` 和
`uninstall_stdlib_bridge()`。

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
  `sync_each_batch`，同时监控 `health()["lost"]`、`write_failures` 和 `pending`。

## 📚 使用指南

### 配置：`LoggerConfig`

`LoggerConfig` 是 `frozen=True, slots=True` 的 dataclass，构造时校验所有字段。非法值
立即抛出 `ValueError`。只改少量字段时，用 `config.override(...)` 派生新对象。

常用字段：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `base_path` / `name` | `"logs"` / `"run"` | 日志根目录与 logger 名 |
| `name_as_folder` | `False` | logger 名作为独立子目录；`for_service()` 默认开启 |
| `level` | `"INFO"` | 级别名或数值 |
| `fmt` / `date_fmt` | `DEFAULT_FORMAT` / `"%Y-%m-%d %H:%M:%S"` | 行模板与时间格式 |
| `encoding` / `encoding_errors` | `"utf-8"` / `"backslashreplace"` | 文本编码与错误策略 |
| `console` / `files` | `False` / `True` | 输出 stderr / 创建日志文件 |
| `color` | `None` | 控制台 ANSI 颜色；文件内不写颜色 |
| `queue_size` / `max_queued_bytes` | `65_536` / `None` | 条数与估算字节双预算 |
| `rate_limit` | `None` | 每秒接收上限；通过背压限速，不丢记录 |
| `flush_each` / `file_buffer_size` | `True` / `64 KiB` | 每批 flush 与文件缓冲 |
| `sync_on_flush` / `sync_each_batch` | `False` / `False` | 显式 flush fsync / 每批 fsync |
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
from tracing_logger import setup_logging, flush, shutdown

setup_logging(LoggerConfig.for_service("api", base_path="/var/log/app"))
log = get_logger("api")
log.info("service ready")

billing = get_service_logger("billing")
flush()                    # 队列屏障，不关停
ok = shutdown()            # 拒绝新记录 -> 排空 -> flush/close -> 收线程
```

- `setup_logging` 是幂等的。换配置用 `setup_logging(config, force=True)`。重建期间
  并发调用的 `get_logger()` 会等待重建完成，再拿到正常 logger。
- `get_logger(name)` 对同名 logger 返回同一个原生门面；已经装配后，再传不同配置不会重建。
- `preload(("api", "worker"))` 在启动阶段一次装配多个 logger。
- `flush()` 是队列屏障；`shutdown()` 幂等，`atexit` 会自动调用。两者都返回 `bool`。
- `shutdown()` 之后，`get_logger()` 返回写 stderr 的兜底门面。恢复时必须显式
  `setup_logging(...)`。
- `health()["lost"]` 是单个 logger 的丢失计数；`accepted`、`delivered`、`pending`
  用来对账。健康状态下 `lost == 0`。
- fork 后 atfork 钩子会丢弃继承的写线程；子进程再次 `get_logger()` 会按父进程配置
  重建。不要复用父进程的运行时。Windows 没有 fork。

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
- `exception()` 默认附栈；单条可用 `exc_info=False` 关闭，logger 级默认由
  `LoggerConfig(traceback=False)` 控制。`error` / `critical` 在 `except`
  内的自动补栈由 `auto_exc_info` 控制。
- 渲染失败不会向业务抛异常：计入 `health()["format_failures"]`，向 stderr 写一条
  诊断，该条记录不投递。`extra` 字段非法会抛回调用方，同时累计 `format_failures`：
  保留字段抛 `KeyError`，非字符串键抛 `TypeError`。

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
- 批量路径同样不丢记录：队列或字节预算满时，执行 flush 的生产者会等待（释放 GIL）
  直到 writer 追上。用 `queue_size` / `max_queued_bytes` 限制内存。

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

- 异步方法返回 awaitable；没有 await 时不写出内容，待处理记录会被丢弃并计入
  `health()["async_cancelled"]`。
- 调用时捕获调用方位置和 `exc_info`，await 时渲染。
- 异步发送与控制方法（`aflush`、`ashutdown`、`asetup_logging`、`aget_logger`、
  `aget_service_logger`、`aadd_handler`、`aremove_handler`、`aadd_sink`、
  `aremove_sink`）共用有界 executor。asyncio 默认线程池饱和时不会饿死 flush 或
  shutdown。全局 logger 共享一个进程级 executor，显式 `Runtime` 实例使用私有的
  有界 executor。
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
    json=True,   # 单行 JSON Lines；需保持默认 fmt
)
```

JSON 字段包括 `schema/time/level/logger/pid/thread/message`，可选
`file/line/module_chain/exception`。`json=True` 要求保持默认 `fmt`，也不能和颜色选项
同时配置，否则构造时抛出 `ValueError`。文本模板支持 `asctime`、`msecs`、`process`、
`thread`、`module_chain`、`lineno`、`levelname`、`message` 等字段；未知字段或转换符
会在装配时抛出 `ValueError`。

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

- `write_many` 可选；不实现时逐条调用 `write`。
- `write_block` 可选；实现后每批只创建一次 Python 调用，避免逐行对象开销。
  按 `"\n"` 拆分而不是 `splitlines()`，以保留空记录。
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

### 健康检查与运行时视图

```python
health = log.health()
print(health["pending"], health["lost"], health["format_failures"])

from tracing_logger import get_handlers, loggers

for logger in loggers():          # 注册表快照；不会创建新 logger
    stats = logger.health()
    print(logger.name, stats["accepted"], stats["delivered"], stats["lost"])

handlers = get_handlers("api")    # handler 快照；不会创建 logger
```

常用键：

| 键 | 说明 |
|---|---|
| `alive` / `restarts` | writer 是否存活 / panic 后的重启次数 |
| `pending` / `buffered` | 队列待处理条数 / 生产者批缓冲条数 |
| `queued_records` / `queued_bytes` | 当前队列 + 在途预算；`peak_*` 为高水位 |
| `queue_capacity` / `queue_byte_capacity` | 生效的条数与字节上限；`max_queued_bytes=None` 时按 `queue_size × 256` 推导（默认 16 MiB） |
| `accepted` / `delivered` / `filtered` / `lost` | 投递对账；健康时 `lost` 为 `0` |
| `emitted` / `by_level` | 已入队条数 / 按级别统计 |
| `write_failures` / `flush_failures` / `close_failures` | 落点失败计数 |
| `format_failures` / `async_cancelled` | 渲染/`extra` 失败 / 未 await 的异步记录 |
| `fallback_writes` / `sink_partial_failures` | stderr 兜底 / 部分落点失败的批次 |
| `rollovers` | 所有 handler 的轮转次数之和 |
| `handler_stats` | 每个 handler 的 `name`、`kind`、`native`、`writes`、`errors`、`flush_errors`、`close_errors`、`io_backend` |
| `workers` | 每个 writer 的 `name`、`active`、`pending`、`buffered`、`alive` |

`handler_stats[*].io_backend` 的取值为 `unopened`、`buffered`、`io_uring`、`iocp`、
`python` 或 `null`。开启 `isolate_python_sinks` 时，`accepted` / `delivered` / `lost`
按写线程组分别统计，同一条记录可能同时出现在两组里。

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
- fork 后 atfork 钩子会丢弃继承的写线程；子进程 `get_logger()` 会按父进程配置重建。
  不要复用父进程的运行时。

## 性能

仓库目前提供可复现的 **Rust 生产者**基准，没有端到端 Python 吞吐基准。此前 Python
条/秒数字已移除：仓库内没有可复现这些数字的脚本、原始样本或基线。在补充版本化基准
前，不应引用 Python 吞吐；基准必须记录 Python 版本、wheel、平台、CPU、logger 配置、
sink、样本数和原始结果。

在仓库根目录运行受支持的 Rust 基准：

```bash
cd crates/tracing-logger
cargo bench --bench emit
```

覆盖范围与基线命令见[基准说明](docs/benchmarks.md)。该结果不包含 Python 参数解析
和 sink 回调，不能当作 Python 门面吞吐。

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
| `python/tracing_logger/lock.py` | 单实例锁与跨进程文件锁 |
| `python/tracing_logger/runtime.py` | 显式 `Runtime` API |
| `python/tracing_logger/adapter.py` | `logging.LoggerAdapter` 风格适配器 |
| `python/tests/` | 快速路径和行为回归测试 |
| `crates/tracing-logger/src/lib.rs` | Rust 运行时、logger 门面、PyO3 模块 |
| `crates/tracing-logger/src/sink.rs` | 文件落点、轮转、压缩调度、跨进程锁 |
| `crates/tracing-logger/src/uring.rs` / `iocp.rs` | Linux io_uring / Windows IOCP 写后端 |
| `crates/tracing-logger/src/py_runtime/` / `py_sink.rs` | Python 绑定和 GIL 边界 |
| `crates/tracing-logger/tests/` | Rust 集成测试和压测入口 |

原生核心就在本仓库的 `crates/tracing-logger`，由 maturin 构建成
`tracing_logger._core`。`FileSink` 在自定义轮转、ANSI 颜色、原生 sink 不支持的编码，
或可能产生非 UTF-8 字节的编码错误处理器（例如 `surrogateescape`）下会退回纯 Python 实现。

## 🛠️ 开发

先以可编辑模式构建扩展，再跑 Python 测试：

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
python -m pip install maturin pytest zstandard lz4
maturin develop
python -m pytest python/tests -q
```

Rust 侧检查：

```bash
cd crates/tracing-logger
cargo fmt --check
cargo clippy --all-targets --features "python,compression,tracing" -- -D warnings
cargo test --features "python,compression,tracing"
```

CI 在 Linux 上覆盖 io_uring 与 fork，在 Windows 上覆盖 IOCP；Python 3.13/3.14
兼容性、MSRV 1.85、Miri 纯逻辑测试、依赖策略和 semver 检查由独立 job 执行。
`maturin build --release --out dist` 生成 wheel。

## 🤝 贡献

欢迎提交 Issue 和 PR，较大的改动建议先开 issue 讨论。提交前请跑 Python 测试，以及
`crates/tracing-logger` 下的 `cargo fmt`、`cargo clippy`、`cargo test`，并确保接口
兼容性和文档同步。性能改动请附 baseline、测量环境、前后数据和回归结果。

## 🙏 致谢

接口和语义参考了常见日志框架与 Rust 的
[`tracing`](https://github.com/tokio-rs/tracing) 生态。有界队列基于
[`crossbeam-channel`](https://github.com/crossbeam-rs/crossbeam)，Python 绑定基于
[`PyO3`](https://github.com/PyO3/pyo3) 和 [`maturin`](https://github.com/PyO3/maturin)，
归档压缩使用 `flate2`、`zstd`、`lz4_flex` 与 `rayon`。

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

## 📄 许可证

MIT，见 [LICENSE](LICENSE)。
