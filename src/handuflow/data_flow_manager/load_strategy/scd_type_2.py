"""SCD type 2 strategy: the target holds the current state plus the history of every key."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from ...platform.exceptions import DataFlowError, LoadErrors
from .base import ROW_HASH_COLUMN, col, quote
from .incremental import (
    CHANGE_COLUMN,
    DELETE_CHANGE,
    UPSERT,
    IncrementalLoadStrategy,
    LoadContext,
    TargetCounts,
    merge_counts,
)

VALID_FROM_COLUMN = "__x_valid_from"
VALID_TO_COLUMN = "__x_valid_to"
IS_CURRENT_COLUMN = "__x_is_current"
IS_DELETED_COLUMN = "__x_is_deleted"
SCD_COLUMNS = (VALID_FROM_COLUMN, VALID_TO_COLUMN, IS_CURRENT_COLUMN, IS_DELETED_COLUMN)

# Working columns of the MERGE source; never written to the target. Names starting with
# __x_ are reserved (RESERVED_COLUMN), so they never collide with a business column.
_MERGE_KEY = "__x_hf_merge_key_"
_INSERT_ROW = "__x_hf_insert_row"


class SCDType2Strategy(IncrementalLoadStrategy):
    """Close changed or deleted versions and insert new current versions in one MERGE."""

    LOAD_TYPE = "SCD_TYPE_2"
    KEYED = True

    def _current_target_rows(self) -> DataFrame:
        """The current version of each key; closed and deleted versions are history."""

        return super()._current_target_rows().where(F.col(IS_CURRENT_COLUMN))

    def _initial_target_frame(self, staged: DataFrame, context: LoadContext) -> DataFrame:
        return staged.drop(CHANGE_COLUMN).select(
            "*",
            *[value.alias(name) for name, value in self._new_version_columns(context).items()],
        )

    def _check_before_target_write(self, context: LoadContext) -> None:
        self._check_load_time_after_target(context)

    def _check_load_time_after_target(self, context: LoadContext) -> None:
        """LOAD_TIME_NOT_AFTER_TARGET unless the load time is later than every validity time.

        The load time becomes the new versions' valid_from and the closed versions'
        valid_to. A driver clock behind the one that wrote the target (another host,
        an NTP step) would close versions before they started; the load is refused
        before the target is written instead.

        Only the rows that break the rule are looked for, normally none: Delta then skips
        every file whose statistics show older times only, so the check does not read the
        whole history of the target.
        """

        target = self.load_manifest.target_address.table_identifier
        load_time = F.lit(context.load_time).cast("timestamp")  # as the MERGE writes it
        not_before = self.spark_session.table(target).where(
            (col(VALID_FROM_COLUMN) >= load_time) | (col(VALID_TO_COLUMN) >= load_time)
        )
        if not not_before.limit(1).select(VALID_FROM_COLUMN).collect():
            return
        row = (
            not_before.agg(
                F.greatest(
                    F.max(F.unix_micros(col(VALID_FROM_COLUMN))),
                    F.max(F.unix_micros(col(VALID_TO_COLUMN))),
                ).alias("newest"),
            )
            .select("newest", F.unix_micros(load_time).alias("load_time"))
            .first()
        )
        if row is None or row["newest"] is None:
            return
        raise DataFlowError(
            LoadErrors.LOAD_TIME_NOT_AFTER_TARGET,
            feed=self.feed_id,
            target=target,
            load_time=context.load_time.isoformat(),
            load_time_micros=int(row["load_time"]),
            newest_validity_micros=int(row["newest"]),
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
            staged.sparkSession.table(target.table_identifier)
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
        with self._fence.merging("merge", staged.sparkSession) as session:
            result = (
                DeltaTable.forName(session, target.table_identifier)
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
        # The MERGE's own metrics: a later commit (auto compaction, another writer) or,
        # when this MERGE changed nothing, an earlier one is never counted.
        inserted, closed, _ = merge_counts(result)
        deleted = 0
        if closed:
            # Versions this MERGE closed as deleted carry this load's time (captured once
            # per attempt), so they are a subset of the versions it closed.
            deleted = (
                self.spark_session.table(target.table_identifier)
                .where(F.col(IS_DELETED_COLUMN) & (F.col(VALID_TO_COLUMN) == load_time))
                .count()
            )
        return TargetCounts(inserted=inserted, updated=closed - deleted, deleted=deleted)
