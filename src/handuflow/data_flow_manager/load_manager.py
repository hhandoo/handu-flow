"""Centralized load manager."""

from __future__ import annotations


import yaml
from typing import Any, cast
from .dataclass.load_manifest import LoadManifest
from ..platform.configurator import ConfigurationContext
from ..platform.exceptions import DataFlowError, HanduflowError, ManifestErrors
from ..platform.storage import StoragePath
from .dataclass.feed_meta import FeedMeta
from ..dataclasses.address import Address, normalize_catalog, normalize_namespace
from .dataclass.feed_specs import FeedSpecs
from .dataclass.optimize_command import OptimizeCommand
from .dataclass.custom_selection import CustomSelection
from .dataclass.enforce_schema import EnforceSchema
from .dataclass.schema_field import SchemaField
from .load_dispatcher import LoadDispatcher
from .load_planner import LoadPlanner


class LoadManager:
    """Central entry point for load execution."""

    def __init__(self, config_context: ConfigurationContext) -> None:
        """Initialize the load manager."""
        self.config_context = config_context

    def dispatch_load(self):
        dispatcher = LoadDispatcher(self.config_context)

        planner = LoadPlanner()
        plan = planner.build_plan(self.__generate_manifest_collection())
        self.__log_execution_tree(plan)
        dispatcher.dispatch_plan(plan)

    def __log_execution_tree(self, plan: object) -> None:
        """Write the plan's execution tree to the run log, one record per line."""
        logger = self.config_context.logging.logger
        for line in str(plan).splitlines():
            logger.info(line)

    def __generate_manifest_collection(self) -> list[LoadManifest]:
        list_of_feed_ymls = self.config_context.list_of_feed_ymls

        load_manifest_list: list[LoadManifest] = []

        for feed_yml in list_of_feed_ymls:
            current_feed_yml_dict = self.__read_yaml(feed_yml)
            try:
                load_manifest_list.append(self.__build_manifest(current_feed_yml_dict))
            except HanduflowError:
                raise
            except KeyError as exc:
                raise DataFlowError(
                    ManifestErrors.MISSING_FEED_FIELD,
                    cause=exc,
                    file=feed_yml.uri,
                    field=str(exc.args[0]) if exc.args else "",
                ) from exc
            except (TypeError, ValueError, AttributeError) as exc:
                raise DataFlowError(
                    ManifestErrors.INVALID_FEED_FIELD,
                    cause=exc,
                    file=feed_yml.uri,
                    reason=str(exc),
                ) from exc

        return load_manifest_list

    def __build_manifest(self, current_feed_yml_dict: dict[str, Any]) -> LoadManifest:
        feed_meta_raw = current_feed_yml_dict["feed_meta"]
        source_raw = current_feed_yml_dict["source"]
        target_raw = current_feed_yml_dict["target"]
        load_details_raw = current_feed_yml_dict["load_details"]
        feed_specs_raw = current_feed_yml_dict["feed_specs"]

        depends_on_raw: Any = feed_meta_raw.get("depends_on")
        depends_on: list[str] = (
            [str(dependency) for dependency in cast(list[object], depends_on_raw)]
            if isinstance(depends_on_raw, list)
            else []
        )

        feed_meta = FeedMeta(
            unique_identifier=feed_meta_raw["unique_identifier"],
            vacuum_hours=int(feed_meta_raw["vacuum_hours"]),
            depends_on=depends_on,
            pipeline=feed_meta_raw.get("pipeline"),
        )

        return LoadManifest(
            feed_meta=feed_meta,
            source_address=self.__parse_address(source_raw),
            target_address=self.__parse_address(target_raw),
            load_type=load_details_raw["type"],
            feed_specs=self.__parse_feed_specs(feed_specs_raw),
        )

    @staticmethod
    def __parse_address(address_raw: dict[str, Any]) -> Address:
        """Build an Address the way validation reads it.

        catalog is optional; namespace is a list of names, and a single
        string is a one-part namespace (never split into characters).
        """
        return Address(
            catalog=normalize_catalog(address_raw.get("catalog")),
            namespace=normalize_namespace(address_raw["namespace"]),
            name=address_raw["name"],
            format=address_raw["format"],
        )

    def __parse_feed_specs(self, feed_specs_raw: dict[str, Any]) -> FeedSpecs:
        optimize_command = None
        if "optimize_command" in feed_specs_raw:
            optimize_command = self.__parse_optimize_command(
                feed_specs_raw["optimize_command"]
            )

        custom_selection = None
        if "custom_selection" in feed_specs_raw:
            custom_selection = self.__parse_custom_selection(
                feed_specs_raw["custom_selection"]
            )

        enforce_schema = None
        if "enforce_schema" in feed_specs_raw:
            enforce_schema = self.__parse_enforce_schema(
                feed_specs_raw["enforce_schema"]
            )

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
        optimize_command_raw: dict[str, Any],
    ) -> OptimizeCommand:
        where: list[dict[str, str]] = []
        where_raw = optimize_command_raw.get("where")
        if isinstance(where_raw, dict):
            where_raw_dict = cast(dict[str, Any], where_raw)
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
    def __parse_enforce_schema(enforce_schema_raw: dict[str, Any]) -> EnforceSchema:
        fields_raw: list[Any] = enforce_schema_raw.get("fields") or []

        fields = [
            SchemaField(
                name=cast(dict[str, Any], field_raw)["name"],
                type=cast(dict[str, Any], field_raw)["type"],
                nullable=cast(dict[str, Any], field_raw).get("nullable", True),
                metadata=cast(dict[str, Any], field_raw).get("metadata") or {},
            )
            for field_raw in fields_raw
            if isinstance(field_raw, dict)
        ]

        return EnforceSchema(
            type=enforce_schema_raw["type"],
            fields=fields,
        )

    def __read_yaml(self, file_path: StoragePath) -> dict[str, Any]:
        """Read a feed YAML file through the configured storage provider."""
        try:
            raw = self.config_context.storage_manager.provider.read(file_path)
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
