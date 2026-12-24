"""Stage 4: LoadManager turns every feed YAML into a LoadManifest for the planner."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_manifest_helpers import DELETE, RecordingDispatcher, feed

from handuflow.data_flow_manager.dataclass.custom_selection import CustomSelection
from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.optimize_command import OptimizeCommand
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.dataclasses.address import Address
from handuflow.platform.exceptions import DataFlowError, HanduflowError, ManifestErrors

# ------------------------------------------------------------------ the whole manifest


def test_feed_becomes_a_complete_manifest(build_one: Callable[..., Any]) -> None:
    """
    Every section of the feed should land in the matching manifest field.
    """
    manifest = build_one(feed())

    assert manifest == LoadManifest(
        feed_meta=FeedMeta(
            unique_identifier="orders",
            vacuum_hours=336,
            depends_on=["customers"],
            pipeline="nightly_ingest",
        ),
        source_address=Address(
            catalog="spark_catalog", namespace=("raw", "sales"), name="orders", format="delta"
        ),
        target_address=Address(
            catalog=None, namespace=("curated",), name="orders_clean", format="delta"
        ),
        load_type="FULL_LOAD",
        feed_specs=FeedSpecs(primary_key="id"),
    )


def test_addresses_give_quoted_table_identifiers(build_one: Callable[..., Any]) -> None:
    """
    The loader reads and writes tables through these identifiers.
    """
    manifest = build_one(feed())

    assert manifest.source_address.table_identifier == "`spark_catalog`.`raw`.`sales`.`orders`"
    assert manifest.target_address.table_identifier == "`curated`.`orders_clean`"


def test_one_manifest_per_feed_file(build_manifests: Callable[..., list[Any]]) -> None:
    """
    Every feed under feed_configuration/ should produce exactly one manifest.
    """
    manifests = build_manifests(
        {
            f"group_{name}/{name}.yml": feed(
                **{"feed_meta.unique_identifier": name, "feed_meta.depends_on": []}
            )
            for name in ("a", "b", "c")
        }
    )

    assert sorted(m.feed_meta.unique_identifier for m in manifests) == ["a", "b", "c"]


def test_no_feeds_gives_no_manifests(build_manifests: Callable[..., list[Any]]) -> None:
    """
    A directory without feeds should hand the planner an empty list.
    """
    assert build_manifests({}) == []


# --------------------------------------------------------------------- feed_meta


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(DELETE, [], id="missing"),
        pytest.param(None, [], id="null"),
        pytest.param([], [], id="empty"),
        pytest.param(["c", "d"], ["c", "d"], id="list"),
    ],
)
def test_depends_on_forms(
    value: Any,
    expected: list[str],
    build_one: Callable[..., Any],
) -> None:
    """
    Missing, null and empty depends_on all mean "no dependencies".
    """
    manifest = build_one(feed(**{"feed_meta.depends_on": value}))

    assert manifest.feed_meta.depends_on == expected


def test_pipeline_is_optional(build_one: Callable[..., Any]) -> None:
    """
    A feed without pipeline gets pipeline=None.
    """
    assert build_one(feed(**{"feed_meta.pipeline": DELETE})).feed_meta.pipeline is None


# ---------------------------------------------------------------- source / target


@pytest.mark.parametrize("value", [None, DELETE], ids=["null", "missing"])
def test_catalog_is_optional(value: Any, build_one: Callable[..., Any]) -> None:
    """
    A source without catalog (null or left out) is addressed without one.
    """
    manifest = build_one(feed(**{"source.catalog": value}))

    assert manifest.source_address.catalog is None
    assert manifest.source_address.table_identifier == "`raw`.`sales`.`orders`"


def test_blank_catalog_means_no_catalog(build_one: Callable[..., Any]) -> None:
    """
    catalog: "" should not produce an empty `` part in the table identifier.
    """
    manifest = build_one(feed(**{"source.catalog": ""}))

    assert manifest.source_address.table_identifier == "`raw`.`sales`.`orders`", (
        f"blank catalog gave {manifest.source_address.table_identifier}"
    )


def test_namespace_string_is_never_split_into_characters(
    build_manifests: Callable[..., list[Any]],
) -> None:
    """
    namespace: "raw" must either become ("raw",) or be refused; tuple("raw") would
    read from `r`.`a`.`w`.`orders`.
    """
    try:
        manifests = build_manifests({"orders/orders.yml": feed(**{"source.namespace": "raw"})})
    except HanduflowError:
        return

    namespace = manifests[0].source_address.namespace
    assert namespace == ("raw",), f"namespace 'raw' became {namespace}"


# -------------------------------------------------------------------- feed_specs


def test_every_feed_spec_is_parsed(build_one: Callable[..., Any]) -> None:
    """
    All optional feed_specs sections should be carried into FeedSpecs.
    """
    specs = {
        "primary_key": "id",
        "composite_key": ["id", "event_ts"],
        "partition_columns": ["event_date"],
        "optimize_command": {
            "enabled": True,
            "where": {"event_ts": "2026-07-01 00:00:00.000+05:30", "region": 5},
            "zorder_by": ["name", "age"],
        },
        "custom_selection": {"enabled": True, "sql_file": "orders.sql"},
        "enforce_schema": {
            "type": "struct",
            "fields": [
                {"name": "id", "type": "long", "nullable": False, "metadata": {"pk": True}},
                {"name": "price", "type": "decimal(10,2)", "nullable": True, "metadata": {}},
            ],
        },
    }

    manifest = build_one(feed(feed_specs=specs))

    assert manifest.feed_specs == FeedSpecs(
        primary_key="id",
        composite_key=["id", "event_ts"],
        partition_columns=["event_date"],
        optimize_command=OptimizeCommand(
            enabled=True,
            where=[{"event_ts": "2026-07-01 00:00:00.000+05:30", "region": "5"}],
            zorder_by=["name", "age"],
        ),
        custom_selection=CustomSelection(enabled=True, sql_file="orders.sql"),
        enforce_schema=EnforceSchema(
            type="struct",
            fields=[
                SchemaField(name="id", type="long", nullable=False, metadata={"pk": True}),
                SchemaField(name="price", type="decimal(10,2)", nullable=True, metadata={}),
            ],
        ),
    )


def test_minimal_feed_specs_get_empty_defaults(build_one: Callable[..., Any]) -> None:
    """
    Optional sections that are left out become empty lists or None.
    """
    specs = build_one(feed()).feed_specs

    assert (
        specs.composite_key,
        specs.partition_columns,
        specs.optimize_command,
        specs.custom_selection,
        specs.enforce_schema,
    ) == ([], [], None, None, None)


def test_disabled_optimize_keeps_no_where_or_zorder(build_one: Callable[..., Any]) -> None:
    """
    optimize_command with only enabled: false parses to an empty command.
    """
    specs = build_one(feed(**{"feed_specs.optimize_command": {"enabled": False}})).feed_specs

    assert specs.optimize_command == OptimizeCommand(enabled=False, where=[], zorder_by=[])


# ------------------------------------------------------------- reading and errors


def test_feeds_are_read_through_the_configured_storage_provider(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    recording_provider: Any,
) -> None:
    """
    Feed files should be read with the context's storage provider, so a cloud
    provider works the same way as local disk.
    """
    hf_dir = make_hf_dir({"orders/orders.yml": feed()})
    context = configure(hf_dir, recording_provider)
    feed_uri = context.list_of_feed_ymls[0].uri
    recording_provider.reads.clear()

    LoadManager(context).dispatch_load()

    assert feed_uri in recording_provider.reads, (
        "the feed was not read through the storage provider (it was opened from local disk)"
    )


def test_building_manifests_prints_nothing(
    build_one: Callable[..., Any],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """
    Progress belongs in the run log; nothing should be printed to stdout directly.
    """
    capsys.readouterr()

    build_one(feed())

    printed = [line for line in capsys.readouterr().out.splitlines() if "|" not in line]
    assert printed == [], f"printed to stdout outside the logger: {printed}"


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("", id="empty_file"),
        pytest.param(feed(source=DELETE), id="no_source"),
        pytest.param(feed(**{"target.name": DELETE}), id="no_target_name"),
        pytest.param(feed(**{"feed_meta.vacuum_hours": "weekly"}), id="bad_vacuum_hours"),
    ],
)
def test_broken_feed_raises_a_handuflow_error(
    content: Any,
    build_manifests: Callable[..., list[Any]],
) -> None:
    """
    The orchestrator loads even after validation failed, so a broken feed must give a
    handu-flow error naming the problem, not a bare KeyError or ValueError.
    """
    try:
        build_manifests({"orders/orders.yml": content})
    except HanduflowError:
        return
    except Exception as exc:  # noqa: BLE001 - the type is the finding
        pytest.fail(f"broken feed raised a bare {type(exc).__name__}: {exc!r}")

    pytest.fail("a broken feed produced a manifest")


@pytest.mark.parametrize("value", ["30", True, -1, 86401, float("nan")])
def test_lease_wait_seconds_accepts_what_validation_accepts(
    value: Any, build_manifests: Callable[..., list[Any]]
) -> None:
    """Values HF-VALIDATION-115 rejects (a numeric string too) build no manifest either."""
    with pytest.raises(DataFlowError) as caught:
        build_manifests({"orders/orders.yml": feed(**{"feed_meta.lease_wait_seconds": value})})

    assert caught.value.code == ManifestErrors.INVALID_FEED_FIELD.code


def test_plan_is_handed_to_the_dispatcher(build_one: Callable[..., Any]) -> None:
    """
    dispatch_load() should pass the planner's plan to the dispatcher, once.
    """
    build_one(feed())

    assert RecordingDispatcher.plans == ["plan"]
