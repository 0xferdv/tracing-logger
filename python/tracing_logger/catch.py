#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : catch.py
# @Time   : 2026/11/26

"""同步/异步异常捕获装饰器.

提供 `catch` 与 `acatch`: 捕获 Exception, 记录异常后返回默认值, 或交给自定义
handler 处理; `reraise=True` 时记录后继续抛出.
"""

from __future__ import annotations

import contextlib
import functools
import inspect
from collections.abc import Awaitable, Callable
from typing import Any, ParamSpec, TypeVar, cast

P = ParamSpec("P")
R = TypeVar("R")

ExceptionHandler = Callable[[Exception, Any], Any]


def catch(
    log: Any = None,
    *,
    default: Any = None,
    reraise: bool = False,
    handler: ExceptionHandler | None = None,
    message: str | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R | None]]:
    """同步异常捕获装饰器.

    Args:
        log (Any, optional): logger; 不传用默认 logger.
        default (Any, optional): 无自定义 handler 时的兜底返回值.
        reraise (bool, optional): 记录/处理后是否继续抛出, 默认 False.
        handler (ExceptionHandler | None, optional): 自定义处理函数
            `handler(exc, log)`; 其返回值作为被装饰函数的返回值.
        message (str | None, optional): 异常日志正文; 不传用函数限定名.

    Returns:
        Callable: 装饰器.

    Example:
        ```
        @catch(log=log, default=None)
        def load_config(path):
            ...
        ```
    """
    if handler is not None and not callable(handler):
        raise TypeError(f"handler must be callable, got {type(handler).__name__}")

    def decorator(func: Callable[P, R]) -> Callable[P, R | None]:
        """把同步异常捕获逻辑包到 `func` 外.

        Args:
            func (Callable[P, R]): 被装饰函数.

        Returns:
            Callable[P, R | None]: 包装后的函数.
        """

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R | None:
            """执行 `func`；异常时记录并按配置返回/抛出.

            Returns:
                R | None: 原返回值、handler 返回值或 default.
            """
            try:
                return func(*args, **kwargs)
            except Exception as err:
                resolved = _resolve_logger_safe(log)
                if handler is not None:
                    try:
                        result = handler(err, resolved)
                    except Exception as handler_error:
                        raise handler_error from err
                    if inspect.isawaitable(result):
                        _close_awaitable(result)
                        raise TypeError(
                            "handler used with synchronous catch must not return an awaitable; "
                            "use acatch instead"
                        ) from err
                    if reraise:
                        raise
                    return cast("R | None", result)
                _log_failure(resolved, func, err, message, stack_level=3)
                if reraise:
                    raise
                return cast("R | None", default)

        return wrapper

    return decorator


def acatch(
    log: Any = None,
    *,
    default: Any = None,
    reraise: bool = False,
    handler: ExceptionHandler | None = None,
    message: str | None = None,
) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R | None]]]:
    """异步异常捕获装饰器, 语义与 `catch` 相同.

    Args:
        log (Any, optional): logger; 不传用默认 logger.
        default (Any, optional): 无自定义 handler 时的兜底返回值.
        reraise (bool, optional): 记录/处理后是否继续抛出, 默认 False.
        handler (ExceptionHandler | None, optional): 自定义处理函数; 可以是协程,
            返回值作为被装饰函数的返回值.
        message (str | None, optional): 异常日志正文; 不传用函数限定名.

    Returns:
        Callable: 装饰器.

    Raises:
        TypeError: 被装饰对象不是协程函数.
    """
    if handler is not None and not callable(handler):
        raise TypeError(f"handler must be callable, got {type(handler).__name__}")

    def decorator(func: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R | None]]:
        """把异步异常捕获逻辑包到协程函数外.

        Args:
            func (Callable[P, Awaitable[R]]): 被装饰协程函数.

        Returns:
            Callable[P, Awaitable[R | None]]: 包装后的协程函数.
        """
        if not inspect.iscoroutinefunction(func):
            raise TypeError(f"acatch can only decorate coroutine functions: {func!r}")

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R | None:
            """等待 `func`；异常时记录并按配置返回/抛出.

            Returns:
                R | None: 原返回值、handler 返回值或 default.
            """
            try:
                return await func(*args, **kwargs)
            except Exception as err:
                resolved = _resolve_logger_safe(log)
                if handler is not None:
                    try:
                        result = handler(err, resolved)
                        if inspect.isawaitable(result):
                            result = await result
                    except Exception as handler_error:
                        raise handler_error from err
                    if reraise:
                        raise
                    return cast("R | None", result)
                # 与同步 catch 一致：跳过 _log_failure/wrapper 两层，把调用点归因到
                # await 方协程.顶层 Task 的 await 链已经被事件循环断开，无法还原更早的
                # 调用点，那时会指向 asyncio 内部帧，而不是本库内部.
                _log_failure(resolved, func, err, message, stack_level=3)
                if reraise:
                    raise
                return cast("R | None", default)

        return wrapper

    return decorator


def _resolve_logger(log: Any) -> Any:
    """未显式传 logger 时取默认 logger(延迟导入避免循环依赖)."""
    if log is not None:
        return log
    from tracing_logger.registry import get_logger

    return get_logger()


def _resolve_logger_safe(log: Any) -> Any:
    """解析失败不能覆盖被装饰函数抛出的原始异常."""
    try:
        return _resolve_logger(log)
    except Exception:
        return None


def _log_failure(
    log: Any,
    func: Callable[..., Any],
    err: BaseException,
    message: str | None,
    *,
    stack_level: int = 1,
) -> None:
    """用 logger 记录异常栈; 兼容只有 `error()` 的 LoggerLike."""
    if log is None:
        return
    name = getattr(func, "__qualname__", None) or repr(func)
    text = message or f"failed while executing {name}"
    with contextlib.suppress(Exception):  # 日志失败不能把原始异常盖掉
        exception = getattr(log, "exception", None)
        if callable(exception):
            try:
                exception(
                    text,
                    exc_info=(type(err), err, err.__traceback__),
                    stack_level=stack_level,
                )
            except TypeError:
                # 兼容只接受 message 的自定义 LoggerLike.
                exception(text)
        else:
            try:
                log.error(
                    text,
                    exc_info=(type(err), err, err.__traceback__),
                    stack_level=stack_level,
                )
            except TypeError:
                log.error(text)


def _close_awaitable(value: Any) -> None:
    """同步 handler 误返回协程时关掉它, 避免 "never awaited" 警告."""
    close = getattr(value, "close", None)
    if callable(close):
        close()


__all__ = ("ExceptionHandler", "acatch", "catch")
