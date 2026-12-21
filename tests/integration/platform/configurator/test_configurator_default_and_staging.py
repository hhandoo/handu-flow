"""Stage 1.3: read the [DEFAULT] and [STAGING_LAYER] settings."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.dataclasses.staging_layer import StagingLayerConfiguration
from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.configurator.dataclasses import DefaultConfiguration
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors

REQUIRED_SETTINGS = [
    ("DEFAULT", "system_name"),
    ("DEFAULT", "environment"),
    ("STAGING_LAYER", None),
    ("STAGING_LAYER", "catalog"),
    ("STAGING_LAYER", "namespace_comma_separated"),
    ("STAGING_LAYER", "table_prefix"),
    ("STAGING_LAYER", "table_suffix"),
    ("STAGING_LAYER", "format"),
]


def _label(section: str, key: str | None) -> str:
    return f"[{section}]" if key is None else f"[{section}] {key}"


def test_default_section_values(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    system_name: str,
) -> None:
    """
    system_name and environment should be read from [DEFAULT].
    """
    _, context = configure(make_hf_dir(overrides={"DEFAULT": {"environment": "prod"}}))

    assert context.default == DefaultConfiguration(system_name=system_name, environment="prod")


def test_staging_layer_values(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Every [STAGING_LAYER] setting should be read into StagingLayerConfiguration.
    """
    _, context = configure(make_hf_dir())

    assert context.staging_layer == StagingLayerConfiguration(
        catalog="spark_catalog",
        namespace=("staging",),
        table_prefix="t_stg__",
        table_suffix="__DO_NOT_DELETE",
        format="delta",
    )


def test_comma_separated_staging_namespaces_are_split(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    namespace_comma_separated should become one namespace part per item.
    """
    hf_dir = make_hf_dir(overrides={"STAGING_LAYER": {"namespace_comma_separated": "raw,staging"}})

    _, context = configure(hf_dir)

    assert context.staging_layer.namespace == ("raw", "staging")
    assert context.staging_layer.staging_layer_namespace == "`spark_catalog`.`raw`.`staging`"


def test_staging_namespaces_are_trimmed(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Spaces around commas should not end up inside namespace names.
    """
    hf_dir = make_hf_dir(overrides={"STAGING_LAYER": {"namespace_comma_separated": "raw, staging"}})

    _, context = configure(hf_dir)

    assert context.staging_layer.namespace == ("raw", "staging")
    assert context.staging_layer.staging_layer_namespace == "`spark_catalog`.`raw`.`staging`"


def test_blank_staging_catalog_means_no_catalog(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A blank catalog should mean "use the current catalog", not an empty identifier.
    """
    _, context = configure(make_hf_dir(overrides={"STAGING_LAYER": {"catalog": ""}}))
    namespace = context.staging_layer.staging_layer_namespace

    assert context.staging_layer.catalog is None, (
        f"a blank catalog was kept as {context.staging_layer.catalog!r}, "
        f"so the staging namespace is {namespace}"
    )
    assert namespace == "`staging`"


def test_staging_table_identifier(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Staging tables should be named <catalog>.<namespace>.<prefix><schema>__<table><suffix>.
    """
    _, context = configure(make_hf_dir())

    identifier = context.staging_layer.get_table_identifier("targettest", "orders")

    assert identifier == "`spark_catalog`.`staging`.`t_stg__targettest__orders__DO_NOT_DELETE`"


def test_staging_identifiers_without_a_catalog() -> None:
    """
    With no catalog, identifiers should start at the namespace.
    """
    staging = StagingLayerConfiguration(
        catalog=None,
        namespace=("staging",),
        table_prefix="t_stg__",
        table_suffix="__DO_NOT_DELETE",
        format="delta",
    )

    assert staging.staging_layer_namespace == "`staging`"
    assert (
        staging.get_table_identifier("sales", "orders")
        == "`staging`.`t_stg__sales__orders__DO_NOT_DELETE`"
    )


@pytest.mark.parametrize(
    ("section", "key"),
    REQUIRED_SETTINGS,
    ids=[_label(section, key) for section, key in REQUIRED_SETTINGS],
)
def test_missing_required_setting_raises_configuration_error(
    section: str,
    key: str | None,
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A missing required setting should raise ConfigurationError naming the missing key.
    """
    configurator = SystemConfigurator(str(make_hf_dir(drop=[(section, key)])), fake_spark)

    with pytest.raises(ConfigurationError) as exc_info:
        configurator.configure()

    assert isinstance(exc_info.value.cause, KeyError)
    assert exc_info.value.cause.args[0] == (key or section)


@pytest.mark.parametrize(
    ("section", "key"),
    [
        ("DEFAULT", "system_name"),
        ("STAGING_LAYER", None),
        ("STAGING_LAYER", "namespace_comma_separated"),
    ],
    ids=["[DEFAULT] system_name", "[STAGING_LAYER]", "[STAGING_LAYER] namespace"],
)
def test_missing_non_logging_setting_is_not_reported_as_a_logger_failure(
    section: str,
    key: str | None,
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A missing [DEFAULT] or [STAGING_LAYER] setting should not be blamed on the logger.
    """
    configurator = SystemConfigurator(str(make_hf_dir(drop=[(section, key)])), fake_spark)

    with pytest.raises(ConfigurationError) as exc_info:
        configurator.configure()

    error = exc_info.value
    assert error.code != ConfigurationErrors.LOGGER_ERROR.code, (
        f"missing {_label(section, key)} was reported as {error.code} '{error.message}'"
    )
