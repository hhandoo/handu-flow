"""Shared helpers for the stage 5 (plan load waves) contract tests."""

from __future__ import annotations

from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_plan import LoadPlan
from handuflow.dataclasses.address import Address


def manifest(feed_id: str, *depends_on: str) -> LoadManifest:
    """Return a minimal manifest for one feed and its dependencies."""

    return LoadManifest(
        feed_meta=FeedMeta(unique_identifier=feed_id, depends_on=list(depends_on)),
        source_address=Address(catalog=None, namespace=("raw",), name=feed_id, format="delta"),
        target_address=Address(catalog=None, namespace=("cur",), name=feed_id, format="delta"),
        load_type="FULL_LOAD",
        feed_specs=FeedSpecs(primary_key="id"),
    )


def graph(edges: dict[str, list[str]]) -> list[LoadManifest]:
    """Build manifests from {feed: [dependencies]}."""

    return [manifest(feed_id, *deps) for feed_id, deps in edges.items()]


def waves(plan: LoadPlan) -> list[list[str]]:
    """The plan as lists of feed ids, wave by wave."""

    return [wave.unique_identifiers for wave in plan]
