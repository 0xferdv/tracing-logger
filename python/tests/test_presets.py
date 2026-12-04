"""配置预设的字段契约.

预设只负责给出一套合理的默认值；测试锁定这些默认值的关键字段，
避免后续改动悄悄改变生产/开发行为.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

import tracing_logger as tl


def test_low_latency_preset_flushes_without_fsync():
    config = tl.LoggerConfig.low_latency("api", base_path="logs")
    assert config.flush_each is True
    assert config.sync_on_flush is False
    assert config.sync_each_batch is False
    assert config.file_buffer_size == 8 * 1024
    assert config.when is None


def test_durable_preset_syncs_every_batch():
    config = tl.LoggerConfig.durable("audit")
    assert config.flush_each is True
    assert config.sync_on_flush is True
    assert config.sync_each_batch is True


def test_development_preset_is_console_only_debug():
    config = tl.LoggerConfig.development("cli")
    assert config.resolved_level() == tl.DEBUG
    assert config.console is True
    assert config.color is True
    assert config.files is False
    assert config.when is None


def test_testing_preset_has_no_output_side_effects():
    config = tl.LoggerConfig.testing("unit")
    assert config.files is False
    assert config.console is False
    assert config.when is None
    assert len(config.sinks) == 1
    assert isinstance(config.sinks[0], tl.NullSink)


def test_service_and_project_presets_keep_layout_and_lock():
    service = tl.LoggerConfig.for_service("filing", base_path="outs")
    assert service.name_as_folder is True
    assert service.instance_lock is True
    assert service.console is False
    assert service.when == "D"

    project = tl.LoggerConfig.for_project(
        "filing", project_root=Path("proj-root")
    )
    assert project.instance_lock is True
    assert project.file_path("filing") == (
        Path("proj-root") / "output" / "logs" / "filing" / "filing.log"
    )


def test_production_preset_is_json_lines():
    config = tl.LoggerConfig.production("filing", project_root=Path("proj-root"))
    assert config.json is True
    assert config.console is False
    assert config.flush_each is True
    assert config.max_queued_bytes == 64 << 20


def test_presets_accept_overrides_and_reject_unknown_fields():
    config = tl.LoggerConfig.testing("unit", level="WARNING")
    assert config.resolved_level() == tl.WARNING
    assert config.name == "unit"

    with pytest.raises(TypeError):
        tl.LoggerConfig.testing("unit", unknown_option=True)


def test_testing_preset_works_with_explicit_runtime(tmp_path):
    """预设配置能直接被显式 Runtime 使用，且不创建文件."""
    config = tl.LoggerConfig.testing("scope")
    with tl.Runtime(config) as runtime:
        log = runtime.logger()
        log.debug("discarded by NullSink")
        assert runtime.flush(timeout=10)
    assert list(tmp_path.iterdir()) == []
