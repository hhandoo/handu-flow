"""Stage 1.6: freeze everything into the ConfigurationContext later stages receive."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.dataclasses.staging_layer import StagingLayerConfiguration
from handuflow.platform.configurator import ConfigurationContext, SystemConfigurator
from handuflow.platform.configurator.dataclasses import DefaultConfiguration
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors
from handuflow.platform.storage import StoragePath

CONTEXT_FIELDS = [field.name for field in dataclasses.fields(ConfigurationContext)]


def test_configure_returns_the_cached_context(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    get_configuration_context() should return the object configure() returned.
    """
    configurator, context = configure(make_hf_dir())

    assert isinstance(context, ConfigurationContext)
    assert configurator.get_configuration_context() is context


def test_context_is_unavailable_before_configure(
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    Asking for the context before configure() should raise HF-CONFIGURATION-004.
    """
    configurator = SystemConfigurator(str(make_hf_dir()), fake_spark)

    with pytest.raises(ConfigurationError) as exc_info:
        configurator.get_configuration_context()

    assert exc_info.value.code == ConfigurationErrors.UNKNOWN_CONFIGURATION_ERROR.code
    assert "configure()" in exc_info.value.context["reason"]


def test_context_is_unavailable_after_a_failed_configure(
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A configure() that raised should leave no half-built context behind.
    """
    configurator = SystemConfigurator(str(make_hf_dir(with_config=False)), fake_spark)
    with pytest.raises(ConfigurationError):
        configurator.configure()

    with pytest.raises(ConfigurationError) as exc_info:
        configurator.get_configuration_context()

    assert exc_info.value.code == ConfigurationErrors.UNKNOWN_CONFIGURATION_ERROR.code


def test_context_carries_every_setting(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    system_name: str,
    fake_spark: Any,
) -> None:
    """
    The context should hold the run_id, each settings group, storage, Spark and the feeds.
    """
    hf_dir = make_hf_dir()

    configurator, context = configure(hf_dir)

    assert context.run_id == configurator.run_id
    assert context.default == DefaultConfiguration(system_name=system_name, environment="local")
    assert context.staging_layer == StagingLayerConfiguration(
        catalog="spark_catalog",
        namespace=("staging",),
        table_prefix="t_stg__",
        table_suffix="__DO_NOT_DELETE",
        format="delta",
    )
    assert context.logging.logger.name == system_name
    assert context.storage_path == StoragePath(str(hf_dir))
    assert context.storage_manager.provider.name == "local"
    assert context.spark_config.spark is fake_spark
    assert list(context.list_of_feed_ymls) == [
        StoragePath(str(hf_dir / "feed_configuration" / "sample_feed" / "sample_feed.yml"))
    ]


@pytest.mark.parametrize("field_name", CONTEXT_FIELDS)
def test_context_fields_cannot_be_reassigned(
    field_name: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Every top-level field of the context should be read-only.
    """
    _, context = configure(make_hf_dir())

    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(context, field_name, None)


@pytest.mark.parametrize(
    ("group", "field_name"),
    [
        ("default", "system_name"),
        ("logging", "type"),
        ("logging", "max_bytes"),
        ("staging_layer", "catalog"),
        ("spark_config", "spark"),
    ],
)
def test_nested_settings_cannot_be_reassigned(
    group: str,
    field_name: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    The settings groups inside the context should be read-only too.
    """
    _, context = configure(make_hf_dir())

    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(getattr(context, group), field_name, None)


def test_feed_list_cannot_be_changed_through_the_context(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A later stage should not be able to add or remove feeds from the shared context.
    """
    _, context = configure(make_hf_dir())
    feeds = context.list_of_feed_ymls

    try:
        feeds.append(StoragePath("injected.yml"))
    except (AttributeError, TypeError):
        return

    pytest.fail(
        f"list_of_feed_ymls is a mutable {type(feeds).__name__}: after one append, every "
        f"stage would see {[Path(feed.uri).name for feed in context.list_of_feed_ymls]}"
    )


def test_reconfiguring_builds_a_new_context_for_the_same_run(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A second configure() should return a fresh context that keeps the run_id.
    """
    configurator, first = configure(make_hf_dir())

    second = configurator.configure()

    assert second is not first
    assert second is configurator.get_configuration_context()
    assert second.run_id == first.run_id == configurator.run_id
