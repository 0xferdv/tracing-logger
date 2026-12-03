#!/usr/bin/python3
# -*- coding: utf-8 -*-

# @Author : 0xfe
# @File   : metrics.py
# @Time   : 2026/11/26

"""Prometheus 与 JSON 指标快照.

`snapshot()` 返回可 JSON 序列化的字典; `prometheus()` 渲染为 Prometheus 文本.
指标只读取当前注册表, 不创建或修改 logger.
"""

from __future__ import annotations

from typing import Any

from tracing_logger.registry import dropped, loggers


def _escape(value: Any) -> str:
    """转义 Prometheus 标签值中的反斜杠、双引号和换行."""
    # Prometheus 标签值转义反斜杠、双引号和换行（换行写成两个字符 `\n`）；
    # 原始换行会切断指标行并破坏 exposition 文本.
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


def snapshot() -> dict[str, Any]:
    """返回全局计数和每个 logger 的可 JSON 序列化快照.

    Returns:
        dict[str, Any]: 可直接 JSON 序列化的指标.
    """
    return {
        "dropped_total": dropped(),
        "loggers": [logger.health() for logger in loggers()],
    }


def prometheus() -> str:
    """把当前注册表渲染为 Prometheus 文本格式.

    Returns:
        str: Prometheus exposition 文本.
    """
    out: list[str] = [
        "# HELP tracing_logger_dropped_total Delivery failures across all loggers.",
        "# TYPE tracing_logger_dropped_total counter",
        f"tracing_logger_dropped_total {dropped()}",
        "# HELP tracing_logger_logger_dropped_total Delivery failures by logger and reason.",
        "# TYPE tracing_logger_logger_dropped_total counter",
        "# HELP tracing_logger_emitted_total Records accepted by the pipeline.",
        "# TYPE tracing_logger_emitted_total counter",
        "# HELP tracing_logger_pending Records waiting in writer queues.",
        "# TYPE tracing_logger_pending gauge",
        "# HELP tracing_logger_queued_bytes Queued record bytes (queue + in-flight batch).",
        "# TYPE tracing_logger_queued_bytes gauge",
        "# HELP tracing_logger_peak_queued_bytes Observed peak queued bytes.",
        "# TYPE tracing_logger_peak_queued_bytes gauge",
        "# HELP tracing_logger_peak_queued_records Observed peak queued records.",
        "# TYPE tracing_logger_peak_queued_records gauge",
        "# HELP tracing_logger_buffered Records in producer-local batch buffers.",
        "# TYPE tracing_logger_buffered gauge",
        "# HELP tracing_logger_alive Writer threads currently alive.",
        "# TYPE tracing_logger_alive gauge",
        "# HELP tracing_logger_restarts_total Worker restarts after panics.",
        "# TYPE tracing_logger_restarts_total counter",
        "# HELP tracing_logger_write_failures_total Sink write failures.",
        "# TYPE tracing_logger_write_failures_total counter",
        "# HELP tracing_logger_flush_failures_total Sink flush failures.",
        "# TYPE tracing_logger_flush_failures_total counter",
        "# HELP tracing_logger_close_failures_total Sink close failures.",
        "# TYPE tracing_logger_close_failures_total counter",
        "# HELP tracing_logger_rollovers_total File rotations.",
        "# TYPE tracing_logger_rollovers_total counter",
        "# HELP tracing_logger_handler_writes_total Records written per handler.",
        "# TYPE tracing_logger_handler_writes_total counter",
        "# HELP tracing_logger_handler_errors_total Failed handler writes.",
        "# TYPE tracing_logger_handler_errors_total counter",
    ]
    for logger in loggers():
        health = logger.health()
        name = _escape(health["name"])
        for level, count in health["by_level"].items():
            out.append(f'tracing_logger_emitted_total{{logger="{name}",level="{_escape(level)}"}} {count}')
        for reason, count in health["drop_reasons"].items():
            out.append(f'tracing_logger_logger_dropped_total{{logger="{name}",reason="{_escape(reason)}"}} {count}')
        out.append(f'tracing_logger_pending{{logger="{name}"}} {health["pending"]}')
        out.append(f'tracing_logger_queued_bytes{{logger="{name}"}} {health["queued_bytes"]}')
        out.append(
            f'tracing_logger_peak_queued_records{{logger="{name}"}} '
            f'{health["peak_queued_records"]}'
        )
        out.append(f'tracing_logger_peak_queued_bytes{{logger="{name}"}} {health["peak_queued_bytes"]}')
        out.append(f'tracing_logger_buffered{{logger="{name}"}} {health["buffered"]}')
        out.append(f'tracing_logger_alive{{logger="{name}"}} {int(bool(health["alive"]))}')
        out.append(f'tracing_logger_restarts_total{{logger="{name}"}} {health["restarts"]}')
        out.append(f'tracing_logger_write_failures_total{{logger="{name}"}} {health["write_failures"]}')
        out.append(f'tracing_logger_flush_failures_total{{logger="{name}"}} {health["flush_failures"]}')
        out.append(f'tracing_logger_close_failures_total{{logger="{name}"}} {health["close_failures"]}')
        out.append(f'tracing_logger_rollovers_total{{logger="{name}"}} {health["rollovers"]}')
        for handler in health["handler_stats"]:
            handler_name = _escape(handler["name"])
            kind = _escape(handler["kind"])
            out.append(
                f"tracing_logger_handler_writes_total"
                f'{{logger="{name}",handler="{handler_name}",kind="{kind}"}} {handler["writes"]}'
            )
            out.append(
                f"tracing_logger_handler_errors_total"
                f'{{logger="{name}",handler="{handler_name}",kind="{kind}"}} {handler["errors"]}'
            )
    return "\n".join(out) + "\n"


__all__ = ("prometheus", "snapshot")
