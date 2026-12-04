#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : protocol.py
# @Time   : 2026/11/26

"""Sink 与 Handler 协议.

Sink 定义输出目标的最小接口; Handler 为输出目标附加名称, 用于查询、挂载和摘除.
"""

from __future__ import annotations

import threading
import weakref
from dataclasses import dataclass
from typing import Any, Protocol

#: 已创建的运行时；Handler 修改过滤器时直接刷新这些运行时，不依赖注册表是否仍持有条目.
_RUNTIMES: "weakref.WeakSet[Any]" = weakref.WeakSet()

#: 串行化 Handler.addFilter/removeFilter 的“改元组 + 刷新 runtime”.
#: 配置热更新可能来自多个线程；过滤器变更很少，进程级锁足够，也不会让 Handler
#: 因为持有不可复制的锁对象而变得不可复制/序列化.
#: fork 子进程里由 `reset_after_fork()` 换成新锁.
_FILTER_MUTATION_LOCK: threading.RLock = threading.RLock()


def reset_after_fork() -> None:
    """fork 子进程里重建模块级锁与运行时弱集合.

    父进程 fork 的瞬间可能有其他线程正持有过滤器锁或正在遍历弱集合；
    子进程只有一个线程，继承的锁永远不会释放，必须换成新对象.
    """
    global _FILTER_MUTATION_LOCK, _RUNTIMES
    _FILTER_MUTATION_LOCK = threading.RLock()
    _RUNTIMES = weakref.WeakSet()


def _register_runtime(runtime: Any) -> None:
    """登记一个运行时，供 Handler.addFilter/removeFilter 直接刷新.

    Args:
        runtime (Any): `_core.Runtime` 实例；弱引用，不阻止其回收.
    """
    # 与快照共用过滤器锁：另一个线程正在 addFilter 时遍历 WeakSet，
    # 这里并发添加会抛 "Set changed size during iteration".
    with _FILTER_MUTATION_LOCK:
        _RUNTIMES.add(runtime)


def _runtimes_snapshot() -> set[Any]:
    """返回已登记运行时的快照.

    Returns:
        set[Any]: 当前弱集合的稳定副本.

    原因：快照在锁内复制，调用方随后刷新运行时不再持有锁，慢的 native 刷新
    不会阻塞新 logger 的注册.
    """
    with _FILTER_MUTATION_LOCK:
        return set(_RUNTIMES)



class Sink(Protocol):
    """输出目标接口.

    自定义输出目标实现 `matches`、`write`、`flush`、`close`. 如果持有文件或连接,
    建议实现 `discard_after_fork()`, 子进程只丢弃继承的句柄, 不 flush 父进程缓冲.

    可选实现 `write_block(level_no, block)`: writer 会把同一级别的多条记录合并成
    一个多行字符串, 每批只调用一次; 未实现时逐条调用 `write_many`.

    输出目标由写线程调用, 不要在内部调用 `get_logger`、`setup_logging`、`shutdown`
    或全局 `flush`. 也不要在输出目标里通过其他 logger 记日志：写线程发起任何日志
    调用都会直接写 stderr 兜底，避免跨 logger 反馈环把两个写线程一起阻塞.
    """

    def matches(self, level_no: int) -> bool:
        """这条记录该不该进这个输出目标.

        Args:
            level_no (int): 标准库的级别数值.

        Returns:
            bool: 接收为 True.
        """
        ...

    def write(self, text: str) -> None:
        """写一行(不含行分隔符).

        Args:
            text (str): 已格式化的文本.

        Returns:
            None: 无返回值.
        """
        ...

    def flush(self) -> None:
        """把缓冲刷到目标.

        Returns:
            None: 无返回值.
        """
        ...

    def close(self) -> None:
        """关掉输出目标(之后不再写入).

        Returns:
            None: 无返回值.
        """
        ...


@dataclass(frozen=True, slots=True, eq=False)
class Handler:
    """一个命名的输出目标(handler).

    名字用于运行期查询与排障, 例如 `file` / `error` / `console` / `custom-1`;
    实际写入仍委托给 `Sink`. 同一个 logger 内 handler 名必须唯一, 否则写线程拒绝挂载.

    `filters` 是标准库风格过滤器；它们在该 handler 写入前运行，且只影响这一个
    handler。启动时已带过滤器的 handler 会进入独立 filtered lane，慢过滤器不会
    阻塞普通 lane；动态 `addFilter`/`removeFilter` 不迁移已有 lane，但会立即刷新
    快照并继续生效。变更只影响之后发出的记录；已经进入队列的旧记录没有原始
    msg/args/extra 上下文，会原样写出，不做追溯过滤。解释器进入收尾、写线程
    无法执行 Python 过滤器时，记录按原样写出（不丢日志），此时过滤契约失效.

    可变性说明：`Handler` 以对象身份做相等/哈希判断；`addFilter`/`removeFilter`
    会原地替换 `filters` 元组（对 frozen dataclass 的受控改写）. 不要把当前的
    `filters` 内容当作 dict 键或缓存键的一部分；需要快照请先自行复制.
    """

    name: str
    sink: Sink
    #: 标准库风格过滤器；在记录进入该 handler 前依次调用.
    filters: tuple[Any, ...] = ()

    def __post_init__(self) -> None:
        """校验名字与 sink 协议.

        Raises:
            ValueError: 名字为空, 或 sink 缺少必需方法.
        """
        if not str(self.name).strip():
            raise ValueError("Handler.name must not be empty")
        if any(ord(char) < 32 or ord(char) == 127 for char in str(self.name)):
            raise ValueError(
                "Handler.name must not contain control characters; "
                "they break labels and line-oriented parsing"
            )
        # 存归一化后的名字: 校验用的是 strip 后的值, 存的却是原值的话, "file " 与 "file"
        # 会被当成两个不同的 handler, 唯一性检查就形同虚设.
        object.__setattr__(self, "name", str(self.name).strip())
        for method in ("matches", "write", "flush", "close"):
            if not callable(getattr(self.sink, method, None)):
                raise ValueError(f"Handler.sink is missing {method}()")

    @property
    def kind(self) -> str:
        """输出目标类型名, 便于日志与查询.

        Returns:
            str: 实际 sink 的类名.
        """
        return type(self.sink).__name__

    def addFilter(self, record_filter: Any) -> None:
        """注册过滤器；已挂载的 handler 会立即看到新过滤器.

        Args:
            record_filter (Any): 可调用对象，或带 `filter(record)` 方法的对象.
        """
        with _FILTER_MUTATION_LOCK:
            object.__setattr__(self, "filters", self.filters + (record_filter,))
            self._refresh_attached()

    def removeFilter(self, record_filter: Any) -> None:
        """按对象身份移除过滤器；已挂载的 handler 会立即停止使用它."""
        with _FILTER_MUTATION_LOCK:
            object.__setattr__(
                self,
                "filters",
                tuple(item for item in self.filters if item is not record_filter),
            )
            self._refresh_attached()

    def _refresh_attached(self) -> None:
        """把最新过滤器同步给所有已挂载该 handler 的运行时.

        原因：原生写线程缓存过滤器快照；只改 Python 元组不会自动生效，重新挂载
        handler 既昂贵又会短暂丢记录.
        """
        # 延迟导入避免 protocol -> registry -> protocol 的循环初始化.
        from tracing_logger.registry import _refresh_handler_filters

        _refresh_handler_filters(self)

    def hasFilters(self) -> bool:
        """是否存在过滤器."""
        return bool(self.filters)

    def filter(self, record: Any) -> bool:
        """对 `logging.LogRecord` 应用全部过滤器；任一返回假值即拒绝."""
        for record_filter in self.filters:
            method = getattr(record_filter, "filter", None)
            accepted = method(record) if callable(method) else record_filter(record)
            if not accepted:
                return False
        return True

    def matches(self, level_no: int) -> bool:
        """这条记录该不该进这个 handler.

        Args:
            level_no (int): 标准库级别数值.

        Returns:
            bool: 接收为 True.
        """
        return self.sink.matches(level_no)

    def write(self, text: str) -> None:
        """写一行.

        Args:
            text (str): 最终文本.

        Returns:
            None: 无返回值.
        """
        self.sink.write(text)

    def write_many(self, texts: list[str]) -> None:
        """批量写; 输出目标未实现批量时逐条写.

        Args:
            texts (list[str]): 最终文本列表.

        Returns:
            None: 无返回值.
        """
        write_many = getattr(self.sink, "write_many", None)
        if callable(write_many):
            write_many(texts)
            return
        for text in texts:
            self.sink.write(text)

    def flush(self) -> None:
        """刷新输出目标.

        Returns:
            None: 无返回值.
        """
        self.sink.flush()

    def close(self) -> None:
        """关闭输出目标.

        Returns:
            None: 无返回值.
        """
        self.sink.close()

    def discard_after_fork(self) -> None:
        """Fork 子进程里丢弃继承的输出目标句柄.

        Returns:
            None: 无返回值.
        """
        discard = getattr(self.sink, "discard_after_fork", None)
        if callable(discard):
            discard()
            return
        # 没有显式 fork 处理时不调用 close：close 可能 flush 父进程缓冲，
        # 或者在子进程里发送第二次协议消息. 让子进程直接丢弃引用更安全.

    def __repr__(self) -> str:
        """调试表示, 不展开 sink 内部."""
        return f"Handler(name={self.name!r}, kind={self.kind})"


__all__ = ("Handler", "Sink")
