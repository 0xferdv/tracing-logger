#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : protocol.py
# @Time   : 2026/11/26

"""Sink 与 Handler 协议.

Sink 定义输出目标的最小接口; Handler 为输出目标附加名称, 用于查询、挂载和摘除.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


class Sink(Protocol):
    """输出目标接口.

    自定义输出目标实现 `matches`、`write`、`flush`、`close`. 如果持有文件或连接,
    建议实现 `discard_after_fork()`, 子进程只丢弃继承的句柄, 不 flush 父进程缓冲.

    可选实现 `write_block(level_no, block)`: writer 会把同一级别的多条记录合并成
    一个多行字符串, 每批只调用一次; 未实现时逐条调用 `write_many`.

    输出目标由写线程调用, 不要在内部调用 `get_logger`、`setup_logging`、`shutdown`
    或全局 `flush`.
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
    """

    name: str
    sink: Sink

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
