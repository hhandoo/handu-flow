from typing import Any, cast

import yaml

from ..data_flow_manager.run_snapshot import (
    TableKind,
    address_identity,
    observe_table,
    pin_table,
    refresh_query_files,
    session_catalogs,
)
from ..dataclasses.address import Address, TableIdentity, normalize_catalog, normalize_namespace
from ..dataclasses.run_snapshot import PinnedTable, RunSnapshot, display_identity
from ..platform.configurator.dataclasses.context import ConfigurationContext
from ..platform.exceptions.definition import ErrorDefinition
from ..platform.exceptions.domains.data_quality import DataQualityError
from ..platform.exceptions.errors.data_quality import DataQualityErrors
from .base import BaseDataQualityCheck, RowCheck
from .checks import CustomCheck, DuplicateCheck, NotBlankCheck, NullCheck, RangeCheck
from .dataclass import CheckDC, CheckObj, CheckResult
from .shared_counts import SharedCounts

RUN_TYPES = ("PRE_LOAD", "POST_LOAD")
# PRE_LOAD attempts when a custom_check finds its pinned table moved (C18).
PRE_LOAD_ATTEMPTS = 3

CHECK_REGISTRY: dict[str, type[BaseDataQualityCheck]] = {
    "custom_check": CustomCheck,
    "null_check": NullCheck,
    "not_blank_check": NotBlankCheck,
    "duplicate_check": DuplicateCheck,
    "range_check": RangeCheck,
}


class DataQualityManager:
    def __init__(self, config_context: ConfigurationContext):
        self.config_context = config_context
        self.list_of_feed_ymls = config_context.list_of_feed_ymls
        # The run snapshot the checks read (C18). PRE_LOAD replaces it when a pinned
        # source moved and was pinned again; the caller's loads must then use it.
        self.run_snapshot: RunSnapshot | None = config_context.run_snapshot
        # One scan for the row checks of a table, for the current run().
        self.__shared_counts: SharedCounts | None = None
        # For the load report: the result of every check that finished (also when a later
        # one raised), and the (feed, group, check) that raised, if one did.
        self.finished: dict[tuple[int, int], CheckResult] = {}
        self.stopped_at: tuple[str, str, str | None] | None = None
        # All of them: a PRE_LOAD check whose source moved does not stop the other groups.
        self.could_not_run: list[tuple[str, str, str | None]] = []

    def __load_checks(self) -> list[CheckObj]:
        logger = self.config_context.logging.logger

        logger.info("Parsing data quality configuration...")

        parsed_data_quality_checks: list[CheckObj] = []

        for current_feed in self.list_of_feed_ymls:
            logger.info(
                "Parsing feed configuration [%s]...",
                current_feed.uri,
            )

            try:
                # The bytes validation checked (read once per run through the configured
                # storage provider), not a fresh read.
                content = self.config_context.read_feed_file(current_feed).decode("utf-8")
                config = cast(
                    dict[str, Any] | None,
                    yaml.safe_load(content),
                )

            except FileNotFoundError as ex:
                raise DataQualityError(
                    DataQualityErrors.YML_FILE_NOT_FOUND,
                    file_path=current_feed.uri,
                ) from ex

            except (yaml.YAMLError, UnicodeDecodeError) as ex:
                raise DataQualityError(
                    DataQualityErrors.INVALID_YAML,
                    file_path=current_feed.uri,
                ) from ex

            if not isinstance(config, dict):
                raise DataQualityError(
                    DataQualityErrors.INVALID_CONFIGURATION,
                    file_path=current_feed.uri,
                )

            source_paths = self.__table_paths(
                config.get("source"),
                "source",
                DataQualityErrors.INVALID_FEED_SOURCE_CONFIGURATION,
                current_feed.uri,
            )

            feed_meta_raw = config.get("feed_meta")

            if not isinstance(feed_meta_raw, dict):
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_METADATA,
                    file_path=current_feed.uri,
                )

            data_quality_checks_raw = config.get("data_quality_checks")

            if not isinstance(data_quality_checks_raw, list):
                raise DataQualityError(
                    DataQualityErrors.CHECK_CONFIGURATION_PARSE_ERROR,
                    file_path=current_feed.uri,
                )

            feed_meta = cast(dict[str, Any], feed_meta_raw)

            data_quality_checks = cast(
                list[dict[str, Any]],
                data_quality_checks_raw,
            )

            # PRE_LOAD checks run on the feed's source, POST_LOAD checks on its target.
            table_paths = {
                "PRE_LOAD": source_paths,
                "POST_LOAD": self.__table_paths(
                    config.get("target"),
                    "target",
                    DataQualityErrors.INVALID_FEED_TARGET_CONFIGURATION,
                    current_feed.uri,
                ),
            }

            feed_identifier = feed_meta.get("unique_identifier")

            if not isinstance(feed_identifier, str) or not feed_identifier:
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_METADATA,
                    file_path=current_feed.uri,
                    field="feed_meta.unique_identifier",
                )

            logger.info(
                "Source address [%s], target address [%s].",
                table_paths["PRE_LOAD"][0],
                table_paths["POST_LOAD"][0],
            )

            logger.info(
                "Found [%d] check group(s) for feed [%s].",
                len(data_quality_checks),
                feed_identifier,
            )

            for dq_check in data_quality_checks:
                check_group_identifier = dq_check.get("check_group_identifier")

                if not isinstance(check_group_identifier, str) or not check_group_identifier:
                    raise DataQualityError(
                        DataQualityErrors.INVALID_CHECK_CONFIGURATION,
                        file_path=current_feed.uri,
                        field="check_group_identifier",
                    )

                raw_checks = dq_check.get("checks", [])
                checklist: list[CheckDC] = []

                for raw_check in raw_checks:
                    if not isinstance(raw_check, dict):
                        raise DataQualityError(
                            DataQualityErrors.INVALID_CHECK_CONFIGURATION,
                            file_path=current_feed.uri,
                            check_group=check_group_identifier,
                        )

                    raw_check = cast(dict[str, Any], raw_check)

                    # Validation requires spark_timestamp_format inside range
                    # (checks[].range.spark_timestamp_format), so read it there
                    # and keep only the bounds in check_range.
                    check_range_raw = raw_check.get("range") or {}
                    check_range = (
                        dict(cast(dict[str, Any], check_range_raw))
                        if isinstance(check_range_raw, dict)
                        else {}
                    )
                    spark_timestamp_format = check_range.pop(
                        "spark_timestamp_format",
                        None,
                    )

                    # Validation strips the name before matching it, so do the same.
                    check_name = raw_check.get("name", "")
                    if isinstance(check_name, str):
                        check_name = check_name.strip()

                    checklist.append(
                        CheckDC(
                            name=check_name,
                            check_range=check_range,
                            spark_timestamp_format=spark_timestamp_format,
                            sql_query_full_dataset=raw_check.get(
                                "sql_query_full_dataset",
                                None,
                            ),
                            sql_query_fail_dataset=raw_check.get(
                                "sql_query_fail_dataset",
                                None,
                            ),
                            threshold=raw_check.get(
                                "threshold",
                                None,
                            ),
                        )
                    )

                dependency_datasets = dq_check.get("dependency_datasets")

                # null and blank both mean "no dependencies", as in validation.
                if dependency_datasets is None or (
                    isinstance(dependency_datasets, str) and not dependency_datasets.strip()
                ):
                    dependency_datasets = []

                if not isinstance(dependency_datasets, list):
                    raise DataQualityError(
                        DataQualityErrors.INVALID_DEPENDENCY_DATASET,
                        file_path=current_feed.uri,
                        check_group=check_group_identifier,
                    )

                run_type = dq_check.get("run_type", "")
                full_table_path, table_path, full_namespace_path, address = table_paths.get(
                    run_type.strip().upper() if isinstance(run_type, str) else "",
                    table_paths["PRE_LOAD"],
                )

                parsed_data_quality_checks.append(
                    CheckObj(
                        full_file_path=current_feed.uri,
                        feed_identifier=feed_identifier,
                        full_table_path=full_table_path,
                        table_path=table_path,
                        check_group_identifier=dq_check.get(
                            "check_group_identifier",
                            "",
                        ),
                        description=dq_check.get(
                            "description",
                            "",
                        ),
                        run_type=dq_check.get(
                            "run_type",
                            "",
                        ),
                        dependency_datasets=cast(list[str], dependency_datasets),
                        column=dq_check.get("column", ""),
                        checks=checklist,
                        full_namespace_path=full_namespace_path,
                        table_address=address,
                    )
                )

            logger.info(
                "Successfully parsed feed [%s].",
                feed_identifier,
            )

        logger.info(
            "Loaded [%d] data quality check group(s).",
            len(parsed_data_quality_checks),
        )

        return parsed_data_quality_checks

    @staticmethod
    def __table_paths(
        section_raw: object,
        section_name: str,
        error: ErrorDefinition,
        file_uri: str,
    ) -> tuple[str, str, str, Address]:
        """Return (full table path, namespace.table path, full namespace path, address) of a
        feed's source or target.

        Reads the address the same way validation and the load manager do:
        optional catalog, namespace as a list of names.
        """
        if not isinstance(section_raw, dict):
            raise DataQualityError(error, file_path=file_uri)

        section = cast(dict[str, Any], section_raw)

        try:
            catalog = normalize_catalog(section.get("catalog"))
        except ValueError:
            raise DataQualityError(
                error, file_path=file_uri, field=f"{section_name}.catalog"
            ) from None

        try:
            namespace = normalize_namespace(section.get("namespace"))
        except ValueError:
            raise DataQualityError(
                error, file_path=file_uri, field=f"{section_name}.namespace"
            ) from None

        name = section.get("name")
        if not isinstance(name, str) or not name:
            raise DataQualityError(error, file_path=file_uri, field=f"{section_name}.name")

        table_format = section.get("format")
        if not isinstance(table_format, str) or not table_format:
            raise DataQualityError(error, file_path=file_uri, field=f"{section_name}.format")

        address = Address(catalog=catalog, namespace=namespace, name=name, format=table_format)

        # Keep the unqualified namespace + table path for compatibility
        # with existing CheckObj consumers.
        table_path = ".".join(f"`{part}`" for part in (*address.namespace, address.name))
        return address.table_identifier, table_path, address.namespace_identifier, address

    @staticmethod
    def __normalize_run_type(run_type: object) -> str:
        """Return PRE_LOAD or POST_LOAD for ``run_type`` (case and padding ignored).

        Feed files are read the same way. Any other value raises INVALID_RUN_TYPE,
        so an unknown run type is never reported as "no checks, nothing failed".
        """
        normalized = run_type.strip().upper() if isinstance(run_type, str) else ""
        if normalized not in RUN_TYPES:
            raise DataQualityError(
                DataQualityErrors.INVALID_RUN_TYPE,
                run_type=repr(run_type),
                supported=", ".join(RUN_TYPES),
            )
        return normalized

    def __groups_of(self, manifest: list[CheckObj], run_type: str) -> list[CheckObj]:
        """Return the check groups of ``run_type``, each with the pin it reads (C18)."""
        logger = self.config_context.logging.logger
        groups: list[CheckObj] = []
        for feed in manifest:
            feed_run_type = feed.run_type.strip().upper() if isinstance(feed.run_type, str) else ""
            if feed_run_type != run_type:
                logger.debug(
                    "Skipping check group [%s]. Run type [%s] does not match [%s].",
                    feed.check_group_identifier,
                    feed.run_type,
                    run_type,
                )
                continue
            feed.pin = self.__pin_of(feed, run_type)
            groups.append(feed)
        return groups

    def __pin_of(self, feed: CheckObj, run_type: str) -> PinnedTable | None:
        """Return the version of the checked table the group reads, or None for latest.

        PRE_LOAD reads the source as the run snapshot pinned it (for a chained source,
        as it was before the run). POST_LOAD reads the target at the version its load
        committed. Without a run snapshot every check reads the latest version.
        """
        snapshot = self.run_snapshot
        if snapshot is None:
            return None
        if run_type == "PRE_LOAD":
            return snapshot.check_pin(feed.feed_identifier)
        if feed.table_address is None:
            return None
        spark = self.config_context.spark_config.spark
        identity = address_identity(feed.table_address, session_catalogs(spark))
        version = snapshot.target_version(identity)
        if version is None:
            self.config_context.logging.logger.info(
                "Check group [%s]: no committed version of target [%s] is known for this "
                "run; its POST_LOAD checks read the latest version.",
                feed.check_group_identifier,
                feed.full_table_path,
            )
            return None
        observed = observe_table(spark, feed.full_table_path)
        if observed.kind is not TableKind.DELTA:
            return None
        return PinnedTable(identity, feed.full_table_path, version, table_id=observed.table_id)

    def feeds_with_checks(self, run_type: str) -> set[str]:
        """Return the identifiers of the feeds that have check groups of ``run_type``."""
        run_type = self.__normalize_run_type(run_type)
        return {
            feed.feed_identifier
            for feed in self.__load_checks()
            if isinstance(feed.run_type, str) and feed.run_type.strip().upper() == run_type
        }

    def __run_pre_load(self, groups: list[CheckObj]) -> list[CheckResult]:
        """Run the PRE_LOAD groups on the pinned sources, re-pinning tables that moved.

        A custom_check whose pinned table moved (HF-DATA-QUALITY-017) does not stop
        the other groups. The moved tables are pinned again at their latest
        version and only the groups that read them run again, up to
        PRE_LOAD_ATTEMPTS attempts in all; then the first such error is raised.
        Groups that read a table already found moved in an attempt wait for the
        next one. ``run_snapshot`` then holds the new pins, which the loads must use.
        """
        logger = self.config_context.logging.logger
        by_index: dict[int, list[CheckResult]] = {}
        pending = list(enumerate(groups))
        for attempt in range(1, PRE_LOAD_ATTEMPTS + 1):
            moved: set[TableIdentity] = set()
            self.could_not_run.clear()
            first_error: DataQualityError | None = None
            for index, feed in pending:
                identity = feed.pin.identity if feed.pin is not None else None
                if identity is not None and identity in moved:
                    logger.info(
                        "Check group [%s] waits: [%s] moved and is pinned again first.",
                        feed.check_group_identifier,
                        feed.full_table_path,
                    )
                    continue
                try:
                    by_index[index] = self.__run_group(feed)
                except DataQualityError as error:
                    if self.stopped_at is not None:
                        self.could_not_run.append(self.stopped_at)
                    moved_now = error.context.get("moved_identities")
                    if error.code != DataQualityErrors.SOURCE_CHANGED_DURING_CHECK.code or (
                        not moved_now
                    ):
                        raise
                    moved.update(cast(tuple[TableIdentity, ...], moved_now))
                    first_error = first_error or error
                    by_index.pop(index, None)
            if first_error is None:
                break
            if attempt == PRE_LOAD_ATTEMPTS:
                logger.error(
                    "PRE_LOAD: %s kept moving during the checks after %d attempts.",
                    sorted(display_identity(identity) for identity in moved),
                    attempt,
                )
                raise first_error
            pending = [
                (index, feed)
                for index, feed in enumerate(groups)
                if feed.pin is not None and feed.pin.identity in moved
            ]
            self.__repin(moved, [feed for _, feed in pending])
            for _, feed in pending:
                feed.pin = self.__pin_of(feed, "PRE_LOAD")
        return [result for index in sorted(by_index) for result in by_index[index]]

    def __repin(self, moved: set[TableIdentity], groups: list[CheckObj]) -> None:
        snapshot = self.run_snapshot
        if snapshot is None:
            return
        spark = self.config_context.spark_config.spark
        addresses = {
            feed.pin.identity: feed.table_address
            for feed in groups
            if feed.pin is not None and feed.table_address is not None
        }
        pins: list[PinnedTable] = []
        for identity in sorted(moved):
            old = snapshot.table(identity)
            address = addresses.get(identity)
            if old is None or address is None:
                continue
            feeds = sorted(
                {
                    feed.feed_identifier
                    for feed in groups
                    if feed.pin is not None and feed.pin.identity == identity
                }
            )
            pin = pin_table(spark, address, identity, feed_ids=feeds)
            self.config_context.logging.logger.warning(
                "Run %s pinned source %s again at version %s (was %s): it moved during the "
                "PRE_LOAD checks; the check groups that read it run again.",
                snapshot.run_id,
                pin.display_name,
                pin.version,
                old.version,
            )
            pins.append(pin)
        self.run_snapshot = snapshot.repinned(pins)

    def __make_check(self, feed: CheckObj, position: int) -> BaseDataQualityCheck | None:
        check = feed.checks[position]
        check_cls = CHECK_REGISTRY.get(check.name)
        if check_cls is None:
            return None
        return check_cls(
            feed,
            check.name,
            check.check_range,
            check.spark_timestamp_format,
            check.sql_query_full_dataset,
            check.sql_query_fail_dataset,
            check.threshold,
            self.config_context,
        )

    def __run_group(self, feed: CheckObj) -> list[CheckResult]:
        logger = self.config_context.logging.logger
        results: list[CheckResult] = []
        self.stopped_at = (feed.feed_identifier, feed.check_group_identifier, None)
        for position in range(len(feed.checks)):  # a group that runs again starts over
            self.finished.pop((id(feed), position), None)
        logger.info(
            "Processing check group [%s].",
            feed.check_group_identifier,
        )

        logger.debug(
            "Configuration:\n%s",
            feed,
        )

        logger.info(
            "Dependency datasets: %s",
            feed.dependency_datasets,
        )

        missing_datasets = [
            dataset
            for dataset in feed.dependency_datasets
            if not self.config_context.spark_config.spark.catalog.tableExists(dataset)
        ]

        if missing_datasets:
            # The checks of this group cannot run: report it to the caller
            # instead of silently returning no result for the group.
            logger.error(
                "Dependency dataset(s) %s of check group [%s] do not exist.",
                missing_datasets,
                feed.check_group_identifier,
            )

            raise DataQualityError(
                DataQualityErrors.DEPENDENCY_DATASET_NOT_FOUND,
                file_path=feed.full_file_path,
                check_group=feed.check_group_identifier,
                dependency_datasets=", ".join(missing_datasets),
            )

        for position, check in enumerate(feed.checks):
            self.stopped_at = (feed.feed_identifier, feed.check_group_identifier, check.name)
            logger.debug(
                "Check Details:%s",
                check,
            )

            check_cls = CHECK_REGISTRY.get(check.name)

            if check_cls is None:
                # Never skip an unknown check silently: the load would go
                # ahead as if it had passed.
                logger.error(
                    "No validator registered for check [%s] in group [%s].",
                    check.name,
                    feed.check_group_identifier,
                )
                raise DataQualityError(
                    DataQualityErrors.UNKNOWN_CHECK_TYPE,
                    file_path=feed.full_file_path,
                    check_group=feed.check_group_identifier,
                    check_name=check.name,
                )

            try:
                validator = self.__make_check(feed, position)
                if validator is None:
                    raise RuntimeError(f"no validator for check {check.name!r}")
                if self.__shared_counts is not None and isinstance(validator, RowCheck):
                    validator.counted = self.__shared_counts.counts(feed, position)

                result = validator.validate()
                result.feed_identifier = feed.feed_identifier
                results.append(result)
                self.finished[(id(feed), position)] = result

                if result.is_passed:
                    logger.info(
                        "Check [%s] in group [%s] on table [%s] passed.",
                        check.name,
                        feed.check_group_identifier,
                        feed.full_table_path,
                    )
                else:
                    logger.warning(
                        "Check [%s] in group [%s] on table [%s] failed: "
                        "[%d] of [%d] row(s) failed (%.2f%% failed, "
                        "threshold %.2f%%).",
                        check.name,
                        feed.check_group_identifier,
                        feed.full_table_path,
                        result.failed_rows,
                        result.total_rows,
                        result.fail_pct,
                        result.threshold_pct,
                    )

            except Exception:
                logger.exception(
                    "Check [%s] in group [%s] failed.",
                    check.name,
                    feed.check_group_identifier,
                )
                raise

        self.stopped_at = None
        return results

    def __refresh_files(self, groups: list[CheckObj]) -> None:
        """List the files of the tables that are not Delta and that custom checks read again.

        Once per run and for the POST_LOAD checks too: listing them again after the loads would
        show those checks files the loads did not see.
        """

        queries: list[tuple[str, str]] = []
        tables: list[tuple[str, str]] = []
        for group in groups:
            reader = f"Check group {group.check_group_identifier}"
            tables += [(reader, name) for name in group.dependency_datasets]
            for check in group.checks:
                for text in (check.sql_query_full_dataset, check.sql_query_fail_dataset):
                    if isinstance(text, str) and text.strip():
                        queries.append((reader, text))
        if queries or tables:
            refresh_query_files(
                self.config_context.spark_config.spark,
                queries,
                self.config_context.logging.logger,
                tables,
            )

    def run(self, run_type: str = "PRE_LOAD") -> list[CheckResult]:
        """Run every check group of ``run_type`` (PRE_LOAD or POST_LOAD).

        ``run_type`` is matched case-insensitively, ignoring surrounding
        whitespace; any other value raises DataQualityError INVALID_RUN_TYPE.
        """
        logger = self.config_context.logging.logger
        run_type = self.__normalize_run_type(run_type)

        logger.info(
            "Starting data quality execution. Run type: [%s]",
            run_type,
        )

        try:
            logger.info("Reading data quality checks from all YML files...")

            data_quality_manifest = self.__load_checks()

        except Exception:
            logger.exception("Something went wrong while reading data quality checks YML files.")

            raise

        logger.info(
            "Loaded [%d] data quality check groups.",
            len(data_quality_manifest),
        )

        results: list[CheckResult] = []

        if run_type == "PRE_LOAD":
            self.__refresh_files(data_quality_manifest)
        groups = self.__groups_of(data_quality_manifest, run_type)
        self.__shared_counts = SharedCounts(groups, self.__make_check, logger)
        if run_type == "PRE_LOAD" and self.run_snapshot is not None:
            results = self.__run_pre_load(groups)
        else:
            for feed in groups:
                results.extend(self.__run_group(feed))

        logger.info(
            "[%s] Data quality execution completed. Generated [%d] results.",
            run_type,
            len(results),
        )

        return results
