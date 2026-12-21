"""Incremental CDC strategy: the target holds the current state of the source."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame

from .base import ROW_HASH_COLUMN, quote
from .incremental import (
    CHANGE_COLUMN,
    DELETE_CHANGE,
    UPSERT,
    IncrementalLoadStrategy,
    LoadContext,
    TargetCounts,
)


class IncrementalCDCStrategy(IncrementalLoadStrategy):
    """Apply inserts, updates and deletes to the target with one MERGE on the key."""

    LOAD_TYPE = "INCREMENTAL_CDC"
    KEYED = True

    def _initial_target_frame(self, staged: DataFrame, context: LoadContext) -> DataFrame:
        return staged.drop(CHANGE_COLUMN)

    def _load_target(self, staged: DataFrame, context: LoadContext) -> TargetCounts:
        """One MERGE from staging into the target.

        - upsert, key not in the target: insert;
        - upsert, key present with a different __x_row_hash: update;
        - upsert, same hash: nothing;
        - delete: remove the row (a delete of a missing key does nothing).
        """

        target = self.load_manifest.target_address
        matches = " AND ".join(f"t.{quote(name)} = s.{quote(name)}" for name in context.key)
        assignments: dict[str, str | Column] = dict(self._business_assignments(context))
        (
            DeltaTable.forName(self.spark_session, target.table_identifier)
            .alias("t")
            .merge(staged.alias("s"), matches)
            .whenMatchedDelete(condition=f"s.{CHANGE_COLUMN} = '{DELETE_CHANGE}'")
            .whenMatchedUpdate(
                condition=(
                    f"s.{CHANGE_COLUMN} = '{UPSERT}' "
                    f"AND NOT (t.{ROW_HASH_COLUMN} <=> s.{ROW_HASH_COLUMN})"
                ),
                set=assignments,
            )
            .whenNotMatchedInsert(condition=f"s.{CHANGE_COLUMN} = '{UPSERT}'", values=assignments)
            .withSchemaEvolution()
            .execute()
        )
        _, metrics = self._last_commit(target)
        return TargetCounts(
            inserted=int(metrics.get("numTargetRowsInserted", 0)),
            updated=int(metrics.get("numTargetRowsUpdated", 0)),
            deleted=int(metrics.get("numTargetRowsDeleted", 0)),
        )
