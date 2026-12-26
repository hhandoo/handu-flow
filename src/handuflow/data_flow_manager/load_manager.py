"""Centralized load manager."""

from __future__ import annotations

import datetime
from collections.abc import Callable
from typing import Any, cast

import yaml

from ..dataclasses.address import Address, normalize_catalog, normalize_namespace
from ..platform.configurator import ConfigurationContext
from ..platform.exceptions import DataFlowError, HanduflowError, ManifestErrors
from ..platform.storage import StoragePath
from .dataclass.custom_selection import CustomSelection
from .dataclass.enforce_schema import EnforceSchema
from .dataclass.feed_meta import FeedMeta
from .dataclass.feed_specs import FeedSpecs
from .dataclass.load_manifest import LoadManifest
from .dataclass.optimize_command import OptimizeCommand
from .dataclass.plan_result import PlanResult
from .dataclass.schema_field import SchemaField
from .load_dispatcher import LoadDispatcher
from .load_planner import LoadPlanner


class LoadManager:
    """Central entry point for load execution."""

    def __init__(self, config_context: ConfigurationContext) -> None:
        """Initialize the load manager."""
        self.config_context = config_context
        #: The dispatcher of the running (or last) load, for the load report.
        self.dispatcher: LoadDispatcher | None = None

    def dispatch_load(self) -> PlanResult:
        """Plan and run every configured feed; return each feed's LoadResult."""
        dispatcher = self.dispatcher = LoadDispatcher(self.config_context)

        planner = LoadPlanner()
        plan = planner.build_plan(self.build_manifests())
        self.__log_execution_tree(plan)
        return dispatcher.dispatch_plan(plan)

    def __log_execution_tree(self, plan: object) -> None:
        """Write the plan's execution tree to the run log, one record per line."""
        logger = self.config_context.logging.logger
        for line in str(plan).splitlines():
            logger.info(line)

    def build_manifests(self) -> list[LoadManifest]:
        """Read every configured feed file and return one LoadManifest per feed."""
        list_of_feed_ymls = self.config_context.list_of_feed_ymls

        load_manifest_list: list[LoadManifest] = []

        for feed_yml in list_of_feed_ymls:
            current_feed_yml_dict = self.__read_yaml(feed_yml)
            load_manifest_list.append(
                self.__build_manifest(current_feed_yml_dict, _FeedFields(feed_yml.uri))
            )

        return load_manifest_list

    def __build_manifest(
        self, current_feed_yml_dict: dict[str, Any], fields: _FeedFields
    ) -> LoadManifest:
        feed_meta_raw = fields.mapping(current_feed_yml_dict, "feed_meta", "feed_meta")
        source_raw = fields.mapping(current_feed_yml_dict, "source", "source")
        target_raw = fields.mapping(current_feed_yml_dict, "target", "target")
        load_details_raw = fields.mapping(current_feed_yml_dict, "load_details", "load_details")
        feed_specs_raw = fields.mapping(current_feed_yml_dict, "feed_specs", "feed_specs")

        depends_on_raw: Any = feed_meta_raw.get("depends_on")
        depends_on: list[str] = (
            [str(dependency) for dependency in cast(list[object], depends_on_raw)]
            if isinstance(depends_on_raw, list)
            else []
        )

        feed_meta = FeedMeta(
            unique_identifier=fields.required(
                feed_meta_raw, "unique_identifier", "feed_meta.unique_identifier"
            ),
            vacuum_hours=fields.integer(feed_meta_raw, "vacuum_hours", "feed_meta.vacuum_hours"),
            depends_on=depends_on,
            pipeline=feed_meta_raw.get("pipeline"),
            lease_wait_seconds=fields.convert(
                _lease_wait_seconds,
                feed_meta_raw.get("lease_wait_seconds"),
                "feed_meta.lease_wait_seconds",
            ),
        )

        return LoadManifest(
            feed_meta=feed_meta,
            source_address=self.__parse_address(source_raw, "source", fields),
            target_address=self.__parse_address(target_raw, "target", fields),
            load_type=fields.required(load_details_raw, "type", "load_details.type"),
            feed_specs=self.__parse_feed_specs(feed_specs_raw, fields),
        )

    @staticmethod
    def __parse_address(address_raw: dict[str, Any], section: str, fields: _FeedFields) -> Address:
        """Build an Address the way validation reads it.

        catalog is optional; namespace is a list of names, and a single
        string is a one-part namespace (never split into characters).
        """
        catalog_raw = address_raw.get("catalog")
        namespace_raw = fields.required(address_raw, "namespace", f"{section}.namespace")
        return Address(
            catalog=fields.convert(normalize_catalog, catalog_raw, f"{section}.catalog"),
            namespace=fields.convert(normalize_namespace, namespace_raw, f"{section}.namespace"),
            name=fields.required(address_raw, "name", f"{section}.name"),
            format=fields.required(address_raw, "format", f"{section}.format"),
        )

    def __parse_feed_specs(self, feed_specs_raw: dict[str, Any], fields: _FeedFields) -> FeedSpecs:
        optimize_command = None
        optimize_command_raw = fields.optional_mapping(
            feed_specs_raw, "optimize_command", "feed_specs.optimize_command"
        )
        if optimize_command_raw is not None:
            optimize_command = self.__parse_optimize_command(optimize_command_raw, fields)

        custom_selection = None
        custom_selection_raw = fields.optional_mapping(
            feed_specs_raw, "custom_selection", "feed_specs.custom_selection"
        )
        if custom_selection_raw is not None:
            custom_selection = self.__parse_custom_selection(custom_selection_raw)

        enforce_schema = None
        enforce_schema_raw = fields.optional_mapping(
            feed_specs_raw, "enforce_schema", "feed_specs.enforce_schema"
        )
        if enforce_schema_raw is not None:
            enforce_schema = self.__parse_enforce_schema(enforce_schema_raw, fields)

        return FeedSpecs(
            primary_key=feed_specs_raw.get("primary_key"),
            composite_key=feed_specs_raw.get("composite_key") or [],
            partition_columns=feed_specs_raw.get("partition_columns") or [],
            optimize_command=optimize_command,
            custom_selection=custom_selection,
            enforce_schema=enforce_schema,
        )

    @staticmethod
    def __parse_optimize_command(
        optimize_command_raw: dict[str, Any], fields: _FeedFields
    ) -> OptimizeCommand:
        where: list[dict[str, str]] = []
        where_raw = optimize_command_raw.get("where")
        if isinstance(where_raw, dict):
            where_raw_dict = cast(dict[str, Any], where_raw)
            for key, value in where_raw_dict.items():
                # One scalar per column (validation checks the same): str() of a
                # list or mapping, such as a YAML alias chain, is not a value.
                if not isinstance(value, _WHERE_VALUE_TYPES):
                    raise fields.invalid(
                        f"feed_specs.optimize_command.where.{key}",
                        "must be a single value (text, number, boolean or date)",
                    )
            where = [{str(key): str(value) for key, value in where_raw_dict.items()}]

        return OptimizeCommand(
            enabled=optimize_command_raw.get("enabled", False),
            where=where,
            zorder_by=optimize_command_raw.get("zorder_by") or [],
        )

    @staticmethod
    def __parse_custom_selection(
        custom_selection_raw: dict[str, Any],
    ) -> CustomSelection:
        return CustomSelection(
            enabled=custom_selection_raw.get("enabled", False),
            sql_file=custom_selection_raw.get("sql_file"),
        )

    @staticmethod
    def __parse_enforce_schema(
        enforce_schema_raw: dict[str, Any], fields: _FeedFields
    ) -> EnforceSchema:
        fields_raw: Any = enforce_schema_raw.get("fields") or []
        if not isinstance(fields_raw, list):
            raise fields.invalid("feed_specs.enforce_schema.fields", "must be a list of fields")

        schema_fields: list[SchemaField] = []
        for index, field_raw in enumerate(cast(list[Any], fields_raw)):
            if not isinstance(field_raw, dict):
                continue
            field_dict = cast(dict[str, Any], field_raw)
            path = f"feed_specs.enforce_schema.fields[{index}]"
            schema_fields.append(
                SchemaField(
                    name=fields.required(field_dict, "name", f"{path}.name"),
                    type=fields.required(field_dict, "type", f"{path}.type"),
                    nullable=field_dict.get("nullable", True),
                    metadata=field_dict.get("metadata") or {},
                )
            )

        return EnforceSchema(
            type=fields.required(enforce_schema_raw, "type", "feed_specs.enforce_schema.type"),
            fields=schema_fields,
        )

    def __read_yaml(self, file_path: StoragePath) -> dict[str, Any]:
        """Read a feed YAML file through the configured storage provider."""
        try:
            # The bytes validation checked (read once per run), not a fresh read.
            raw = self.config_context.read_feed_file(file_path)
            data: Any = yaml.safe_load(raw.decode("utf-8"))
        except HanduflowError:
            raise
        except Exception as exc:  # noqa: BLE001 - any read or parse failure
            raise DataFlowError(
                ManifestErrors.FEED_READ_ERROR,
                cause=exc,
                file=file_path.uri,
                reason=str(exc),
            ) from exc

        if not isinstance(data, dict):
            raise DataFlowError(ManifestErrors.INVALID_FEED_DOCUMENT, file=file_path.uri)

        return cast(dict[str, Any], data)


# The YAML scalars an optimize_command.where value may be (bool is an int).
_WHERE_VALUE_TYPES: tuple[type, ...] = (str, int, float, datetime.date)


class _FeedFields:
    """Read the values of one feed file, naming the field and file when one is wrong."""

    def __init__(self, file: str) -> None:
        self.file = file

    def required(self, parent: dict[str, Any], key: str, path: str) -> Any:
        """Return a value that must be present and not null."""
        value = parent.get(key)
        if value is None:
            raise DataFlowError(ManifestErrors.MISSING_FEED_FIELD, file=self.file, field=path)
        return value

    def mapping(self, parent: dict[str, Any], key: str, path: str) -> dict[str, Any]:
        """Return a section that must be present and be a mapping."""
        value = self.required(parent, key, path)
        if not isinstance(value, dict):
            raise DataFlowError(ManifestErrors.INVALID_FEED_SECTION, file=self.file, field=path)
        return cast(dict[str, Any], value)

    def optional_mapping(
        self, parent: dict[str, Any], key: str, path: str
    ) -> dict[str, Any] | None:
        """Return an optional section, or None when it is missing or null."""
        if parent.get(key) is None:
            return None
        return self.mapping(parent, key, path)

    def integer(self, parent: dict[str, Any], key: str, path: str) -> int:
        """Return a value that must be present and be a whole number."""
        value = self.required(parent, key, path)
        try:
            return int(value)
        except (TypeError, ValueError) as exc:
            raise self.invalid(path, f"{value!r} is not a whole number", cause=exc) from exc

    def convert[T](self, converter: Callable[[Any], T], value: Any, path: str) -> T:
        """Apply a normalizer that raises ValueError, naming the field when it does."""
        try:
            return converter(value)
        except ValueError as exc:
            raise self.invalid(path, str(exc), cause=exc) from exc

    def invalid(self, path: str, reason: str, *, cause: Exception | None = None) -> DataFlowError:
        """Build the error for a field whose value is not usable."""
        return DataFlowError(
            ManifestErrors.INVALID_FEED_FIELD,
            cause=cause,
            file=self.file,
            field=path,
            reason=reason,
        )


def _lease_wait_seconds(value: Any) -> float | None:
    """feed_meta.lease_wait_seconds: None (unset) or seconds in 0..86400."""

    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"{value!r} is not a number of seconds")
    seconds = float(value)
    if not 0 <= seconds <= 86400:
        raise ValueError(f"{value!r} is not between 0 and 86400 seconds")
    return seconds
