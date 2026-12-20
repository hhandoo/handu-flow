"""Stage 1.1: generate a run_id and set up storage."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors
from handuflow.platform.storage.providers.local import LocalStorageProvider


def test_run_id_is_a_canonical_uuid4_string(fake_spark: Any) -> None:
    """
    run_id should be a UUID4 in its canonical string form.
    """
    run_id = SystemConfigurator("/any/handuflow_dir", fake_spark).run_id

    assert isinstance(run_id, str)
    assert uuid.UUID(run_id).version == 4
    assert str(uuid.UUID(run_id)) == run_id


def test_run_id_is_stable_for_one_configurator(fake_spark: Any) -> None:
    """
    Reading run_id twice should return the same value.
    """
    configurator = SystemConfigurator("/any/handuflow_dir", fake_spark)

    assert configurator.run_id == configurator.run_id


def test_run_id_is_unique_per_configurator(fake_spark: Any) -> None:
    """
    Every configurator should get its own run_id.
    """
    run_ids = {SystemConfigurator("/any/handuflow_dir", fake_spark).run_id for _ in range(200)}

    assert len(run_ids) == 200


def test_run_id_is_available_before_configure(fake_spark: Any, tmp_path: Path) -> None:
    """
    run_id should be generated at construction, before any file is read.
    """
    configurator = SystemConfigurator(str(tmp_path / "missing"), fake_spark)

    assert uuid.UUID(configurator.run_id)


def test_run_id_is_shared_by_context_and_log_file(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
) -> None:
    """
    The context and the standard log file name should carry the same run_id.
    """
    hf_dir = make_hf_dir()
    configurator, context = configure(hf_dir)

    context.logging.logger.info("hello")

    assert context.run_id == configurator.run_id
    assert standard_log_file(hf_dir, configurator.run_id).is_file()


@pytest.mark.parametrize("blank_path", ["", None])
def test_blank_directory_path_is_rejected(blank_path: Any, fake_spark: Any) -> None:
    """
    A blank directory path should fail fast with HF-CONFIGURATION-001.
    """
    with pytest.raises(ConfigurationError) as exc_info:
        SystemConfigurator(blank_path, fake_spark)

    assert exc_info.value.code == ConfigurationErrors.MISSING_HANDUFLOW_DIRECTORY.code
    assert exc_info.value.context == {"parameter": "handu_flow_directory_path"}


def test_local_storage_is_the_default_provider(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Without an override, the context should use the local filesystem provider.
    """
    _, context = configure(make_hf_dir())

    provider = context.storage_manager.provider

    assert isinstance(provider, LocalStorageProvider)
    assert provider.name == "local"


@pytest.mark.parametrize(
    ("log_type", "log_uri"),
    [
        ("standard", "mem://hf/logs/2026/12/20/hf_log_{run_id}.log"),
        ("rotating", "mem://hf/logs/hf_log.log"),
    ],
)
def test_custom_provider_serves_config_feeds_and_logs(
    log_type: str,
    log_uri: str,
    memory_provider: Any,
    config_text: Callable[..., str],
    configure: Callable[..., Any],
) -> None:
    """
    An overriding provider should be used to read config.ini, find feeds and write logs.
    """
    memory_provider.add_file(
        "mem://hf/config.ini",
        config_text(overrides={"LOGGING": {"type": log_type}}),
    )
    memory_provider.add_file("mem://hf/feed_configuration/sales/orders.yml", "feed_meta: {}\n")

    configurator, context = configure("mem://hf", provider=memory_provider)
    context.logging.logger.info("hello through the provider")

    assert context.storage_manager.provider is memory_provider
    assert [path.uri for path in context.list_of_feed_ymls] == [
        "mem://hf/feed_configuration/sales/orders.yml"
    ]
    assert "hello through the provider" in memory_provider.text(
        log_uri.format(run_id=configurator.run_id)
    )


@pytest.mark.parametrize("log_type", ["standard", "rotating"])
def test_log_handlers_keep_the_uri_scheme_intact(
    log_type: str,
    memory_provider: Any,
    config_text: Callable[..., str],
    configure: Callable[..., Any],
) -> None:
    """
    Log handlers should pass well-formed URIs (scheme://...) to the storage provider.
    """
    memory_provider.add_file(
        "mem://hf/config.ini",
        config_text(overrides={"LOGGING": {"type": log_type}}),
    )

    _, context = configure("mem://hf", provider=memory_provider)
    context.logging.logger.info("hello")

    mangled = sorted({uri for uri in memory_provider.touched if not uri.startswith("mem://")})
    assert not mangled, f"paths sent to the storage provider lost their 'mem://' scheme: {mangled}"
