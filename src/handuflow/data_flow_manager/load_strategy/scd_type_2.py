"""SCD type 2 strategy: the target holds the current state plus the history of every key."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .base import ROW_HASH_COLUMN, col, quote
from .incremental import (
    CHANGE_COLUMN,
    DELETE_CHANGE,
    UPSERT,
    IncrementalLoadStrategy,
    LoadContext,
    TargetCounts,
)

VALID_FROM_COLUMN = "__x_valid_from"
VALID_TO_COLUMN = "__x_valid_to"
IS_CURRENT_COLUMN = "__x_is_current"
IS_DELETED_COLUMN = "__x_is_deleted"
SCD_COLUMNS = (VALID_FROM_COLUMN, VALID_TO_COLUMN, IS_CURRENT_COLUMN, IS_DELETED_COLUMN)

# Working columns of the MERGE source; never written to the target.
_MERGE_KEY = "__hf_merge_key_"
_INSERT_ROW = "__hf_insert_row"


class SCDType2Strategy(IncrementalLoadStrategy):
    """Close changed or deleted versions and insert new current versions in one MERGE."""

    LOAD_TYPE = "SCD_TYPE_2"
    KEYED = True

    def _initial_target_frame(self, staged: DataFrame, context: LoadContext) -> DataFrame:
        return staged.drop(CHANGE_COLUMN).select(
            "*",
            *[value.alias(name) for name, value in self._new_version_columns(context).items()],
        )

    @staticmethod
    def _new_version_columns(context: LoadContext) -> dict[str, Column]:
        load_time = F.lit(context.load_time).cast("timestamp")
        return {
            VALID_FROM_COLUMN: load_time,
            VALID_TO_COLUMN: F.lit(None).cast("timestamp"),
            IS_CURRENT_COLUMN: F.lit(True),
            IS_DELETED_COLUMN: F.lit(False),
        }

    def _load_target(self, staged: DataFrame, context: LoadContext) -> TargetCounts:
        """One MERGE from staging into the target.

        The MERGE source holds every staged change once with its key (to close the
        current version) and, for upserts that need a new version, once more with
        a NULL key (never matches, so it is inserted):

        - upsert, key has no current row: insert a new current version;
        - upsert, hash differs from the current row: close it, insert a new version;
        - upsert, same hash as the current row: nothing;
        - delete, key has a current row: close it and mark it deleted;
        - delete, key has no current row: nothing.
        """

        target = self.load_manifest.target_address
        key = context.key
        load_time = F.lit(context.load_time).cast("timestamp")
        current = (
            self.spark_session.table(target.table_identifier)
            .where(F.col(IS_CURRENT_COLUMN))
            .select(*[col(name) for name in key], col(ROW_HASH_COLUMN))
        )
        new_versions = staged.where(F.col(CHANGE_COLUMN) == UPSERT).join(
            current, on=[*key, ROW_HASH_COLUMN], how="left_anti"
        )
        merge_keys = [f"{_MERGE_KEY}{index}" for index in range(len(key))]
        source = staged.select(
            "*",
            *[col(name).alias(alias) for name, alias in zip(key, merge_keys, strict=True)],
            F.lit(False).alias(_INSERT_ROW),
        ).unionByName(
            new_versions.select(
                "*",
                *[
                    F.lit(None).cast(staged.schema[name].dataType).alias(alias)
                    for name, alias in zip(key, merge_keys, strict=True)
                ],
                F.lit(True).alias(_INSERT_ROW),
            )
        )

        matches = " AND ".join(
            [f"t.{quote(name)} = s.{alias}" for name, alias in zip(key, merge_keys, strict=True)]
            + [f"t.{IS_CURRENT_COLUMN} = true"]
        )
        close: dict[str, str | Column] = {
            VALID_TO_COLUMN: load_time,
            IS_CURRENT_COLUMN: F.lit(False),
        }
        insert: dict[str, str | Column] = {
            **self._business_assignments(context),
            **self._new_version_columns(context),
        }
        (
            DeltaTable.forName(self.spark_session, target.table_identifier)
            .alias("t")
            .merge(source.alias("s"), matches)
            .whenMatchedUpdate(
                condition=f"s.{CHANGE_COLUMN} = '{DELETE_CHANGE}'",
                set={**close, IS_DELETED_COLUMN: F.lit(True)},
            )
            .whenMatchedUpdate(
                condition=(
                    f"s.{CHANGE_COLUMN} = '{UPSERT}' "
                    f"AND NOT (t.{ROW_HASH_COLUMN} <=> s.{ROW_HASH_COLUMN})"
                ),
                set=close,
            )
            .whenNotMatchedInsert(condition=f"s.{_INSERT_ROW}", values=insert)
            .withSchemaEvolution()
            .execute()
        )
        _, metrics = self._last_commit(target)
        deleted = (
            self.spark_session.table(target.table_identifier)
            .where(F.col(IS_DELETED_COLUMN) & (F.col(VALID_TO_COLUMN) == load_time))
            .count()
        )
        closed = int(metrics.get("numTargetRowsUpdated", 0))
        return TargetCounts(
            inserted=int(metrics.get("numTargetRowsInserted", 0)),
            updated=closed - deleted,
            deleted=deleted,
        )
