"""Source and target validation for handu-flow."""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, cast

from ....dataclasses.address import normalize_catalog, normalize_namespace
from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.definition import ErrorDefinition
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..dataclasses import ValidationResult
from ._common import (
    ADDRESS_KEYS,
    FeedConfigurationValidation,
    reject_unknown_keys,
    require_mapping,
)

# Read the same way the load manager and the data quality manager read them:
# catalog is optional, namespace is a list of names (or one name).
_FIELDS = ("catalog", "namespace", "name", "format")

_SECTION_ERRORS: dict[str, tuple[ErrorDefinition, ErrorDefinition]] = {
    "source": (
        ValidationErrors.SOURCE_MISSING,
        ValidationErrors.SOURCE_INVALID,
    ),
    "target": (
        ValidationErrors.TARGET_MISSING,
        ValidationErrors.TARGET_INVALID,
    ),
}

_FIELD_ERRORS: dict[str, ErrorDefinition] = {
    "source": ValidationErrors.SOURCE_FIELD_MISSING,
    "target": ValidationErrors.TARGET_FIELD_MISSING,
}

_IDENTIFIER_ERRORS: dict[str, ErrorDefinition] = {
    "source": ValidationErrors.SOURCE_IDENTIFIER_INVALID,
    "target": ValidationErrors.TARGET_IDENTIFIER_INVALID,
}

# Spark's built-in session catalog; also the default of spark.sql.defaultCatalog.
SESSION_CATALOG = "spark_catalog"
_CATALOG_CONF_PREFIX = "spark.sql.catalog."

# The names Spark's session catalog accepts for a schema or table (SessionCatalog
# validateName: ASCII letters, digits and underscores; INVALID_SCHEMA_OR_RELATION_NAME).
SESSION_CATALOG_NAME_PATTERN = re.compile(r"[A-Za-z0-9_]+")

# A table as Spark resolves it: (catalog, namespace, name), all lower case.
TableIdentity = tuple[str, tuple[str, ...], str]


@dataclass(frozen=True, slots=True)
class _Catalogs:
    """The catalogs a feed address can resolve to in this Spark session."""

    current: str
    known: frozenset[str]


class EnforceSourceAndTarget(FeedConfigurationValidation):
    """Validate source and target in handu-flow feed configuration files."""

    @property
    def name(self) -> str:
        return "enforce_source_and_target"

    @property
    def key(self) -> int:
        return 6

    def validate(
        self,
        configuration_context: ConfigurationContext,
    ) -> ValidationResult:
        """Validate source and target in all feed configuration YAML files."""

        # Target table -> the feed file that writes it, for the cross-feed check.
        targets: dict[TableIdentity, StoragePath] = {}
        catalogs = _session_catalogs(configuration_context)
        staging_catalog = (
            normalize_catalog(configuration_context.staging_layer.catalog) or catalogs.current
        ).lower()

        return self._run_feed_configuration_validation(
            configuration_context,
            scope_label="source and target",
            success_message="Source and target are valid.",
            unexpected_error_message=("Unexpected error during source and target validation."),
            validate_file=lambda provider, yml_file, logger: self.__validate_file(
                provider,
                yml_file,
                logger,
                targets,
                catalogs,
                staging_catalog,
            ),
        )

    def __validate_file(
        self,
        provider: StorageProvider,
        yml_file: StoragePath,
        logger: logging.Logger,
        targets: dict[TableIdentity, StoragePath],
        catalogs: _Catalogs,
        staging_catalog: str,
    ) -> None:
        """Validate source and target in one YAML file."""

        logger.info(
            "Validating source and target: %s",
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

        for section_name in ("source", "target"):
            self.__validate_section(
                data.get(section_name),
                section_name,
                yml_file,
                logger,
            )

        identities = {
            section_name: self.__table_identity(
                data[section_name],
                section_name,
                catalogs,
                yml_file,
                logger,
            )
            for section_name in ("source", "target")
        }

        self.__validate_target_names(
            identities["target"],
            staging_catalog,
            yml_file,
            logger,
        )

        if identities["source"] == identities["target"]:
            logger.warning(
                "Target table %s is the feed's own source: %s",
                _display(identities["target"]),
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.TARGET_IS_SOURCE,
            )

        self.__validate_target_has_one_feed(
            identities["target"],
            yml_file,
            logger,
            targets,
        )

        logger.info(
            "Source and target are valid: %s",
            yml_file.uri,
        )

    def __table_identity(
        self,
        section: dict[str, Any],
        section_name: str,
        catalogs: _Catalogs,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> TableIdentity:
        """Return the table a source or target section names, as Spark resolves it.

        Blanks around names are ignored and one pair of backticks around a
        name is removed (CONFIGURATION.md); any other backtick is rejected, as
        it would end the quoted identifier early. Names are compared
        case-insensitively. A missing or blank catalog is the session's current
        catalog, and a namespace whose first part is a catalog of the session
        (``[spark_catalog, sales]`` with no catalog) names that catalog.
        """

        try:
            catalog = normalize_catalog(section.get("catalog"))
            parts = [
                _unquote(part)
                for part in (
                    *((catalog,) if catalog is not None else ()),
                    *normalize_namespace(section.get("namespace")),
                    str(section.get("name")),
                )
            ]
        except ValueError:
            logger.warning(
                "%s catalog, namespace or name contains a backtick: %s",
                section_name,
                yml_file.uri,
            )

            self._raise_validation_error(_IDENTIFIER_ERRORS[section_name])

        name = parts.pop()
        if catalog is not None:
            return parts[0], tuple(parts[1:]), name
        if len(parts) > 1 and parts[0] in catalogs.known:
            return parts[0], tuple(parts[1:]), name
        return catalogs.current, tuple(parts), name

    def __validate_target_names(
        self,
        identity: TableIdentity,
        staging_catalog: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Reject target names the session catalog cannot create.

        A target in the session catalog needs a namespace and a name Spark's session
        catalog accepts. The target name is also part of the staging table's name
        (CONFIGURATION.md, [STAGING_LAYER]), so it needs the same characters when
        the staging tables are in the session catalog. Other catalogs have their own
        rules and are not checked here.
        """

        catalog, namespace, name = identity
        names: tuple[str, ...] = ()

        if catalog == SESSION_CATALOG:
            names = (*namespace, name)
        elif staging_catalog == SESSION_CATALOG:
            names = (name,)

        for part in names:
            if SESSION_CATALOG_NAME_PATTERN.fullmatch(part):
                continue

            logger.warning(
                "Target %s: '%s' is not a name the session catalog accepts "
                "(letters, digits and underscores only): %s",
                _display(identity),
                part,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.TARGET_NAME_INVALID,
                detail=f"'{part}' in target {_display(identity)}.",
            )

    def __validate_target_has_one_feed(
        self,
        identity: TableIdentity,
        yml_file: StoragePath,
        logger: logging.Logger,
        targets: dict[TableIdentity, StoragePath],
    ) -> None:
        """Reject a target table that another feed file already writes.

        Tables are compared as Spark resolves them; see ``__table_identity``.
        """

        existing = targets.get(identity)

        if existing is not None:
            logger.warning(
                "Target table %s is written by both %s and %s",
                _display(identity),
                existing.uri,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.TARGET_WRITTEN_BY_SEVERAL_FEEDS,
            )

        targets[identity] = yml_file

    def __validate_section(
        self,
        section_value: object,
        section_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate a source or target section."""

        missing_error, invalid_error = _SECTION_ERRORS[section_name]

        if section_value is None:
            logger.warning(
                "%s section is missing: %s",
                section_name,
                yml_file.uri,
            )

            self._raise_validation_error(missing_error)

        section = require_mapping(
            section_value,
            invalid_error,
        )

        for field_name in _FIELDS:
            self.__validate_field(
                section,
                section_name,
                field_name,
                yml_file,
                logger,
            )

        reject_unknown_keys(section, ADDRESS_KEYS, section_name, yml_file, logger)

    def __validate_field(
        self,
        section: dict[str, Any],
        section_name: str,
        field_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate one source or target field."""

        value = section.get(field_name)
        field_error = _FIELD_ERRORS[section_name]

        if field_name == "catalog":
            valid = _is_valid(normalize_catalog, value)
        elif field_name == "namespace":
            valid = _is_valid(normalize_namespace, value)
        else:
            valid = isinstance(value, str) and bool(value.strip())

        if not valid:
            logger.warning(
                "%s.%s is missing or invalid: %s",
                section_name,
                field_name,
                yml_file.uri,
            )

            self._raise_validation_error(field_error)


def _is_valid(normalize: Callable[[object], object], value: object) -> bool:
    try:
        normalize(value)
    except ValueError:
        return False
    return True


def _unquote(part: str) -> str:
    """Return a name part without surrounding blanks and backticks, in lower case.

    Raises ValueError when a backtick remains, or nothing does.
    """

    text = part.strip()
    if len(text) >= 2 and text[0] == "`" and text[-1] == "`":
        text = text[1:-1]
    if "`" in text or not text.strip():
        raise ValueError("a name part must not contain a backtick")
    return text.lower()


def _display(identity: TableIdentity) -> str:
    catalog, namespace, name = identity
    return ".".join((catalog, *namespace, name))


def _session_catalogs(configuration_context: ConfigurationContext) -> _Catalogs:
    """Return the current catalog and the catalog names of the run's Spark session.

    The names are the session catalog, the current catalog, the catalogs Spark
    has loaded and those configured with ``spark.sql.catalog.<name>``. Without a
    Spark session (a context built for tests), Spark's default ``spark_catalog``
    is used.
    """

    spark = cast(Any, configuration_context.spark_config.spark)
    spark_catalog = getattr(spark, "catalog", None)

    if spark_catalog is None:
        configuration_context.logging.logger.info(
            "No Spark session in the context; feed addresses without a catalog are compared as %s.",
            SESSION_CATALOG,
        )
        return _Catalogs(current=SESSION_CATALOG, known=frozenset({SESSION_CATALOG}))

    current = str(spark_catalog.currentCatalog())
    names = {SESSION_CATALOG, current}
    names.update(str(entry.name) for entry in spark_catalog.listCatalogs())
    names.update(
        key[len(_CATALOG_CONF_PREFIX) :]
        for key in cast(dict[str, str], spark.conf.getAll)
        if key.startswith(_CATALOG_CONF_PREFIX) and "." not in key[len(_CATALOG_CONF_PREFIX) :]
    )

    return _Catalogs(
        current=current.lower(),
        known=frozenset(name.lower() for name in names if name),
    )
