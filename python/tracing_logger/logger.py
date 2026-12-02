#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : logger.py
# @Time   : 2026/11/26

"""Logger 类型.

Logger 的方法由原生扩展实现, 本模块只负责导出.
"""

from tracing_logger._core import Logger

# 标准库命名风格的方法别名；handler 类型仍是 tracing_logger 的原生 Handler/Sink.
Logger.addHandler = Logger.add_handler  # type: ignore[attr-defined]
Logger.removeHandler = Logger.remove_handler  # type: ignore[attr-defined]

__all__ = ("Logger",)
