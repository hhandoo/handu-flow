"""The target leases (C30) and the run snapshot (C18) of one orchestrator run.

``open_run_guard`` is called after validation and before PRE_LOAD. It builds the
run's load manifests, takes the lease on every target in sorted order (unless
``[LOAD_LEASE] enabled=false``), starts the heartbeat and pins every source once.
The returned ``RunGuard`` carries the context the stages use (``run_leases`` and
``run_snapshot`` set) and must be closed in a ``finally`` after POST_LOAD: closing
stops the heartbeat and releases every lease. A failure after the leases were
taken releases them before it propagates.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any, cast

from ..data_flow_manager.dataclass.load_manifest import LoadManifest
from ..data_flow_manager.lease import RunLeases
from ..data_flow_manager.load_manager import LoadManager
from ..data_flow_manager.run_snapshot import (
    address_identity,
    resolve_run_snapshot,
    session_catalogs,
)
from ..dataclasses.address import TableIdentity
from ..dataclasses.run_snapshot import RunSnapshot
from ..platform.configurator.dataclasses.context import ConfigurationContext


def build_manifests(context: ConfigurationContext) -> list[LoadManifest]:
    """Return the load manifests of the run, built as the load manager builds them."""

    manager = LoadManager(config_context=context)
    # The manager keeps manifest building private; the run needs the same manifests.
    build = cast(Any, manager)._LoadManager__generate_manifest_collection
    return cast(list[LoadManifest], build())


def lease_wait_seconds(context: ConfigurationContext, manifests: Iterable[LoadManifest]) -> float:
    """The run's lease wait budget: the largest per-feed wait, each falling back to config."""

    default = context.load_lease.wait_seconds
    waits = [
        default if wait is None else float(wait)
        for wait in (
            getattr(manifest.feed_meta, "lease_wait_seconds", None) for manifest in manifests
        )
    ]
    return max(waits, default=default)


@dataclass(slots=True)
class RunGuard:
    """The leases and snapshot of a run, and the context that carries them."""

    context: ConfigurationContext
    manifests: Sequence[LoadManifest]
    leases: RunLeases | None = None

    @property
    def snapshot(self) -> RunSnapshot | None:
        return self.context.run_snapshot

    def adopt_snapshot(self, snapshot: RunSnapshot | None) -> None:
        """Use this snapshot from now on (PRE_LOAD pinned moved sources again)."""

        if snapshot is not None and snapshot is not self.context.run_snapshot:
            self.context = replace(self.context, run_snapshot=snapshot)

    def record_targets(self, plan_result: object) -> None:
        """Record the target version each load committed, for POST_LOAD."""

        snapshot = self.context.run_snapshot
        if snapshot is None:
            return
        catalogs = session_catalogs(self.context.spark_config.spark)
        targets = {
            manifest.feed_meta.unique_identifier: address_identity(
                manifest.target_address, catalogs
            )
            for manifest in self.manifests
        }
        versions: dict[TableIdentity, int | None] = {}
        for feed_result in getattr(plan_result, "results", None) or ():
            identity = targets.get(feed_result.unique_identifier)
            if identity is not None:
                versions[identity] = getattr(feed_result.result, "target_version", None)
        self.context = replace(self.context, run_snapshot=snapshot.with_targets(versions))

    def close(self, error: BaseException | None = None) -> None:
        """Stop the heartbeat and release every lease (in reverse acquire order)."""

        if self.leases is not None:
            self.leases.release_all(error)


def open_run_guard(context: ConfigurationContext, pre_load_feeds: Collection[str]) -> RunGuard:
    """Take the run's leases, start the heartbeat and resolve the run snapshot.

    Raises HF-LOAD-023 TARGET_LEASE_HELD when another run holds a target past the
    wait budget; then no lease is held and nothing was written. Any error after the
    leases were taken releases them first.
    """

    manifests = build_manifests(context)
    guard = RunGuard(context=context, manifests=manifests)
    if context.load_lease.enabled:
        feeds_by_target: dict[str, list[str]] = {}
        for manifest in manifests:
            feeds_by_target.setdefault(manifest.target_address.table_identifier, []).append(
                manifest.feed_meta.unique_identifier
            )
        guard.leases = RunLeases(
            spark=context.spark_config.spark,
            targets=list(feeds_by_target),
            settings=context.load_lease,
            run_id=context.run_id,
            system_name=context.default.system_name,
            feeds_by_target=feeds_by_target,
            logger=context.logging.logger,
            wait_seconds=lease_wait_seconds(context, manifests),
        ).acquire_all()
    try:
        epochs: dict[TableIdentity, int] = {}
        if guard.leases is not None:
            guard.leases.start_heartbeat()
            epochs = {
                key: lease.epoch
                for key, lease in guard.leases.leases.items()
                if lease.epoch is not None
            }
        snapshot = resolve_run_snapshot(
            context, manifests, pre_load_feeds=pre_load_feeds, lease_epochs=epochs
        )
        guard.context = replace(context, run_snapshot=snapshot, run_leases=guard.leases)
    except BaseException as error:
        guard.close(error)
        raise
    return guard
