"""Feed metadata validation for handu-flow."""

from __future__ import annotations

import logging
from typing import Any

from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.definition import ErrorDefinition
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..dataclasses import ValidationResult
from ._common import (
    FEED_KEYS,
    FEED_META_KEYS,
    FeedConfigurationValidation,
    reject_unknown_keys,
    require_mapping,
)

MIN_VACUUM_HOURS = 168
MAX_VACUUM_HOURS = 26280
# Same bounds as LoadManager reads feed_meta.lease_wait_seconds with.
MAX_LEASE_WAIT_SECONDS = 86400


class EnforceFeedMeta(FeedConfigurationValidation):
    """Validate feed_meta in handu-flow feed configuration files."""

    @property
    def name(self) -> str:
        return "Enforce Feed Meta"

    @property
    def key(self) -> int:
        return 4

    def validate(
        self,
        configuration_context: ConfigurationContext,
    ) -> ValidationResult:
        """Validate feed_meta in all feed configuration YAML files."""

        # unique_identifier -> feed file, and (dependency, feed file) pairs,
        # collected across files for the cross-feed checks; graph maps each
        # unique_identifier to its depends_on entries, in file order.
        identifiers: dict[str, StoragePath] = {}
        dependencies: list[tuple[str, StoragePath]] = []
        graph: dict[str, list[str]] = {}

        return self._run_feed_configuration_validation(
            configuration_context,
            scope_label="feed_meta",
            success_message="Feed metadata is valid.",
            unexpected_error_message="Unexpected error during feed_meta validation.",
            validate_file=lambda provider, yml_file, logger: self.__validate_file(
                provider,
                yml_file,
                logger,
                identifiers,
                dependencies,
                graph,
            ),
            finalize=lambda logger: self.__validate_dependency_graph(
                identifiers,
                dependencies,
                graph,
                logger,
            ),
        )

    def __validate_file(
        self,
        provider: StorageProvider,
        yml_file: StoragePath,
        logger: logging.Logger,
        identifiers: dict[str, StoragePath],
        dependencies: list[tuple[str, StoragePath]],
        graph: dict[str, list[str]],
    ) -> None:
        """Validate feed_meta in one YAML file."""

        logger.info(
            "Validating feed metadata: %s",
            yml_file.uri,
        )

        data = require_mapping(
            self._load_yaml_document(
                provider,
                yml_file,
                logger,
            ),
            ValidationErrors.FEED_CONFIGURATION_INVALID_YML,
        )

        feed_meta_value = data.get("feed_meta")

        if feed_meta_value is None:
            logger.warning(
                "feed_meta section is missing: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_MISSING,
            )

        feed_meta = require_mapping(
            feed_meta_value,
            ValidationErrors.FEED_META_INVALID,
        )

        self.__validate_unique_identifier(
            feed_meta,
            yml_file,
            logger,
            identifiers,
        )

        self.__validate_vacuum_hours(
            feed_meta,
            yml_file,
            logger,
        )

        self.__validate_lease_wait_seconds(
            feed_meta,
            yml_file,
            logger,
        )

        feed_dependencies = graph.setdefault(feed_meta["unique_identifier"], [])
        self.__validate_depends_on(
            feed_meta,
            yml_file,
            logger,
            dependencies,
            feed_dependencies,
        )

        self.__validate_optional_string_field(
            feed_meta,
            "pipeline",
            ValidationErrors.FEED_META_PIPELINE_INVALID,
            yml_file,
            logger,
        )

        reject_unknown_keys(feed_meta, FEED_META_KEYS, "feed_meta", yml_file, logger)
        reject_unknown_keys(data, FEED_KEYS, "", yml_file, logger)

        logger.info(
            "Feed metadata is valid: %s",
            yml_file.uri,
        )

    def __validate_unique_identifier(
        self,
        feed_meta: dict[str, Any],
        yml_file: StoragePath,
        logger: logging.Logger,
        identifiers: dict[str, StoragePath],
    ) -> None:
        """Validate feed_meta.unique_identifier and record it for cross-feed checks."""

        unique_identifier = feed_meta.get("unique_identifier")

        if not isinstance(unique_identifier, str) or not unique_identifier.strip():
            logger.warning(
                "feed_meta.unique_identifier is missing or invalid: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_UNIQUE_IDENTIFIER_MISSING,
            )

        existing = identifiers.get(unique_identifier)

        if existing is not None:
            logger.warning(
                "feed_meta.unique_identifier '%s' is used by both %s and %s",
                unique_identifier,
                existing.uri,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_UNIQUE_IDENTIFIER_DUPLICATE,
            )

        identifiers[unique_identifier] = yml_file

    def __validate_vacuum_hours(
        self,
        feed_meta: dict[str, Any],
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate feed_meta.vacuum_hours."""

        vacuum_hours = feed_meta.get("vacuum_hours")

        if vacuum_hours is None:
            logger.warning(
                "feed_meta.vacuum_hours is missing: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_VACUUM_HOURS_MISSING,
            )

        # bool is technically an int in Python, but should not
        # be accepted as a vacuum hour value.
        if isinstance(vacuum_hours, bool) or not isinstance(vacuum_hours, int):
            logger.warning(
                "feed_meta.vacuum_hours must be an integer: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_VACUUM_HOURS_INVALID,
            )

        if not MIN_VACUUM_HOURS <= vacuum_hours <= MAX_VACUUM_HOURS:
            logger.warning(
                "feed_meta.vacuum_hours is outside the allowed range [%d, %d]: %s",
                MIN_VACUUM_HOURS,
                MAX_VACUUM_HOURS,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_VACUUM_HOURS_OUT_OF_RANGE,
            )

    def __validate_lease_wait_seconds(
        self,
        feed_meta: dict[str, Any],
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate the optional feed_meta.lease_wait_seconds (0..86400 seconds)."""

        value = feed_meta.get("lease_wait_seconds")

        if value is None:
            return

        if (
            isinstance(value, bool)
            or not isinstance(value, int | float)
            or not 0 <= value <= MAX_LEASE_WAIT_SECONDS
        ):
            logger.warning(
                "feed_meta.lease_wait_seconds must be a number of seconds in [0, %d]: %s",
                MAX_LEASE_WAIT_SECONDS,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_LEASE_WAIT_SECONDS_INVALID,
            )

    def __validate_depends_on(
        self,
        feed_meta: dict[str, Any],
        yml_file: StoragePath,
        logger: logging.Logger,
        dependencies: list[tuple[str, StoragePath]],
        feed_dependencies: list[str],
    ) -> None:
        """Validate optional feed_meta.depends_on and record its entries."""

        if "depends_on" not in feed_meta:
            return

        depends_on = feed_meta.get("depends_on")

        if depends_on is None:
            return

        if not isinstance(depends_on, list):
            logger.warning(
                "feed_meta.depends_on is invalid: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_DEPENDS_ON_INVALID,
            )

        for dependency in depends_on:
            if not isinstance(dependency, str) or not dependency.strip():
                logger.warning(
                    "feed_meta.depends_on contains an invalid dependency: %s",
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.FEED_META_DEPENDS_ON_INVALID,
                )

            dependencies.append((dependency, yml_file))
            feed_dependencies.append(dependency)

    def __validate_dependency_graph(
        self,
        identifiers: dict[str, StoragePath],
        dependencies: list[tuple[str, StoragePath]],
        graph: dict[str, list[str]],
        logger: logging.Logger,
    ) -> None:
        """Validate that depends_on names existing feeds and forms no cycle."""

        self.__validate_dependencies_exist(identifiers, dependencies, logger)

        cycle = _find_cycle(graph)

        if cycle is None:
            return

        path = " -> ".join(cycle)
        logger.warning(
            "feed_meta.depends_on forms a cycle: %s (%s)",
            path,
            identifiers[cycle[0]].uri,
        )

        self._raise_validation_error(
            ValidationErrors.FEED_META_DEPENDS_ON_CYCLE,
            detail=f"Cycle: {path}.",
            cycle=list(cycle),
        )

    def __validate_dependencies_exist(
        self,
        identifiers: dict[str, StoragePath],
        dependencies: list[tuple[str, StoragePath]],
        logger: logging.Logger,
    ) -> None:
        """Validate that every depends_on entry names an existing feed."""

        for dependency, yml_file in dependencies:
            if dependency in identifiers:
                continue

            logger.warning(
                "feed_meta.depends_on names unknown feed '%s': %s",
                dependency,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_DEPENDS_ON_UNKNOWN,
            )

    def __validate_optional_string_field(
        self,
        feed_meta: dict[str, Any],
        field_name: str,
        error: ErrorDefinition,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate an optional feed_meta string field."""

        if field_name not in feed_meta:
            return

        value = feed_meta.get(field_name)

        if value is None:
            return

        if not isinstance(value, str) or not value.strip():
            logger.warning(
                "feed_meta.%s is invalid: %s",
                field_name,
                yml_file.uri,
            )

            self._raise_validation_error(error)


def _find_cycle(graph: dict[str, list[str]]) -> list[str] | None:
    """Return the first depends_on cycle as a path (``[a, b, a]``), or None.

    Feeds and their dependencies are visited in file order, so the same project
    always reports the same cycle. Every dependency names a feed of ``graph``
    (checked before). Iterative, so a long chain cannot exhaust the stack.
    """

    done: set[str] = set()

    for start in graph:
        if start in done:
            continue

        path: list[str] = [start]
        on_path: dict[str, int] = {start: 0}
        pending: list[list[str]] = [list(reversed(graph.get(start, [])))]

        while pending:
            if not pending[-1]:
                pending.pop()
                finished = path.pop()
                del on_path[finished]
                done.add(finished)
                continue

            dependency = pending[-1].pop()

            if dependency in on_path:
                return [*path[on_path[dependency] :], dependency]

            if dependency in done:
                continue

            on_path[dependency] = len(path)
            path.append(dependency)
            pending.append(list(reversed(graph.get(dependency, []))))

    return None
