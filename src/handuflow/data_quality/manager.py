import yaml

from typing import Type, cast, Any

from .checks import *
from .dataclass import CheckDC, CheckObj, CheckResult
from ..platform.configurator.dataclasses.context import ConfigurationContext
from .base import BaseDataQualityCheck
from ..platform.exceptions.domains.data_quality import DataQualityError
from ..platform.exceptions.errors.data_quality import DataQualityErrors
from ..dataclasses.address import Address, normalize_catalog, normalize_namespace

CHECK_REGISTRY: dict[str, Type[BaseDataQualityCheck]] = {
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
                with open(current_feed.uri, encoding="utf-8") as feed_file:
                    config = cast(
                        dict[str, Any] | None,
                        yaml.safe_load(feed_file),
                    )

            except FileNotFoundError as ex:
                raise DataQualityError(
                    DataQualityErrors.YML_FILE_NOT_FOUND,
                    file_path=current_feed.uri,
                ) from ex

            except yaml.YAMLError as ex:
                raise DataQualityError(
                    DataQualityErrors.INVALID_YAML,
                    file_path=current_feed.uri,
                ) from ex

            if not isinstance(config, dict):
                raise DataQualityError(
                    DataQualityErrors.INVALID_CONFIGURATION,
                    file_path=current_feed.uri,
                )

            source_raw = config.get("source")

            if not isinstance(source_raw, dict):
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_SOURCE_CONFIGURATION,
                    file_path=current_feed.uri,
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

            source = cast(dict[str, Any], source_raw)
            feed_meta = cast(dict[str, Any], feed_meta_raw)

            data_quality_checks = cast(
                list[dict[str, Any]],
                data_quality_checks_raw,
            )

            # ------------------------------------------------------------------
            # Build Address
            # ------------------------------------------------------------------

            # Read the source address the same way validation and the load
            # manager do: optional catalog, namespace as a list of names.
            source_table = source.get("name")
            source_format = source.get("format")

            feed_identifier = feed_meta.get("unique_identifier")

            try:
                source_catalog = normalize_catalog(source.get("catalog"))
            except ValueError:
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_SOURCE_CONFIGURATION,
                    file_path=current_feed.uri,
                    field="source.catalog",
                ) from None

            try:
                source_namespace = normalize_namespace(source.get("namespace"))
            except ValueError:
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_SOURCE_CONFIGURATION,
                    file_path=current_feed.uri,
                    field="source.namespace",
                ) from None

            if not isinstance(source_table, str) or not source_table:
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_SOURCE_CONFIGURATION,
                    file_path=current_feed.uri,
                    field="source.name",
                )

            if not isinstance(source_format, str) or not source_format:
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_SOURCE_CONFIGURATION,
                    file_path=current_feed.uri,
                    field="source.format",
                )

            if not isinstance(feed_identifier, str) or not feed_identifier:
                raise DataQualityError(
                    DataQualityErrors.INVALID_FEED_METADATA,
                    file_path=current_feed.uri,
                    field="feed_meta.unique_identifier",
                )

            source_address = Address(
                catalog=source_catalog,
                namespace=source_namespace,
                name=source_table,
                format=source_format,
            )

            # Address is now responsible for constructing the identifier.
            full_table_path = source_address.table_identifier

            # Keep the unqualified namespace + table path for compatibility
            # with existing CheckObj consumers.
            table_path = ".".join(
                f"`{part}`"
                for part in (
                    *source_address.namespace,
                    source_address.name,
                )
            )

            logger.info(
                "Source address [%s].",
                full_table_path,
            )

            logger.info(
                "Found [%d] check group(s) for feed [%s].",
                len(data_quality_checks),
                feed_identifier,
            )

            for dq_check in data_quality_checks:
                check_group_identifier = dq_check.get("check_group_identifier")

                if (
                    not isinstance(check_group_identifier, str)
                    or not check_group_identifier
                ):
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
                    isinstance(dependency_datasets, str)
                    and not dependency_datasets.strip()
                ):
                    dependency_datasets = []

                if not isinstance(dependency_datasets, list):
                    raise DataQualityError(
                        DataQualityErrors.INVALID_DEPENDENCY_DATASET,
                        file_path=current_feed.uri,
                        check_group=check_group_identifier,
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

    def run(self, run_type: str = "PRE_LOAD") -> list[CheckResult]:
        logger = self.config_context.logging.logger

        logger.info(
            "Starting data quality execution. Run type: [%s]",
            run_type,
        )

        try:
            logger.info("Reading data quality checks from all YML files...")

            data_quality_manifest = self.__load_checks()

        except Exception:
            logger.exception(
                "Something went wrong while reading data quality checks " "YML files."
            )

            raise

        logger.info(
            "Loaded [%d] data quality check groups.",
            len(data_quality_manifest),
        )

        results: list[CheckResult] = []

        for feed in data_quality_manifest:
            if feed.run_type != run_type:
                logger.debug(
                    "Skipping check group [%s]. Run type [%s] " "does not match [%s].",
                    feed.check_group_identifier,
                    feed.run_type,
                    run_type,
                )
                continue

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
                if not self.config_context.spark_config.spark.catalog.tableExists(
                    dataset
                )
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

            for check in feed.checks:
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
                    validator = check_cls(
                        feed,
                        check.name,
                        check.check_range,
                        check.spark_timestamp_format,
                        check.sql_query_full_dataset,
                        check.sql_query_fail_dataset,
                        check.threshold,
                        self.config_context,
                    )

                    result = validator.validate()
                    results.append(result)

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

        logger.info(
            "[%s] Data quality execution completed. " "Generated [%d] results.",
            run_type,
            len(results),
        )

        return results
