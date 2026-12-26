"""Shared utilities for built-in handu-flow validation rules."""

from __future__ import annotations

import difflib
import logging
from collections.abc import Callable, Collection
from contextvars import ContextVar
from typing import Any, cast

import yaml

from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.definition import ErrorDefinition
from ...exceptions.domains.validation import ValidationError
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..base import Validation
from ..dataclasses import ValidationResult

FEED_CONFIGURATION_DIR = "feed_configuration"
YML_SUFFIX = ".yml"
CONFIGURATION_FILE = "config.ini"

# The context whose feed files are being validated. Set for the duration of
# FeedConfigurationValidation._run_feed_configuration_validation so that
# _load_yaml_document reads each file through the run's FeedFileContents (the
# rule objects are shared singletons, so this cannot live on ``self``).
_ACTIVE_CONTEXT: ContextVar[ConfigurationContext | None] = ContextVar(
    "handuflow_validation_context",
    default=None,
)


class _UniqueKeySafeLoader(yaml.SafeLoader):
    """``yaml.SafeLoader`` that rejects a mapping with the same key twice.

    YAML requires the keys of a mapping to be unique (YAML 1.2.2, 3.2.1.1);
    PyYAML would keep the last value silently. Keys brought in by a merge key
    (``<<: *anchor``) may still be overridden by the mapping's own keys, as
    YAML's merge key type allows.
    """

    def construct_mapping(
        self,
        node: yaml.MappingNode,
        deep: bool = False,
    ) -> dict[object, object]:
        seen: set[object] = set()
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                continue
            key = self.construct_object(key_node, deep=True)
            try:
                duplicate = key in seen
            except TypeError:
                # An unhashable key: SafeConstructor reports it below.
                break
            if duplicate:
                raise yaml.constructor.ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    f"found duplicate key {key!r}",
                    key_node.start_mark,
                )
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def load_feed_yaml(content: str) -> object:
    """Parse one feed YAML document safely, rejecting duplicate mapping keys."""

    # Bandit B506 is suppressed: _UniqueKeySafeLoader is a yaml.SafeLoader subclass.
    return yaml.load(content, Loader=_UniqueKeySafeLoader)  # noqa: S506  # nosec B506


def ignored_paths(
    configuration_context: ConfigurationContext,
) -> tuple[set[str], set[str]]:
    """Return the directories and file names the directory-structure scans skip.

    The only directories skipped are the run's log directory itself,
    ``<project>/<log_directory_name>`` (``log_directory_name`` may be a relative
    path such as ``var/logs``), and the folder of the load reports,
    ``<project>/<[OUTBOUND] directory_name>``. A folder elsewhere that merely has the same name,
    for example ``feed_configuration/sales/logs``, is not skipped; see
    ``Validation._is_ignored_directory``. Feed files are never filtered: every
    rule checks every file of ``ConfigurationContext.list_of_feed_ymls``.
    """

    root = configuration_context.storage_path.uri.rstrip("/")
    log_directory = configuration_context.logging.log_directory_name.strip().strip("/")

    outbound_directory = configuration_context.outbound.directory_name

    return (
        {f"{root}/{name}" for name in (log_directory, outbound_directory) if name},
        {configuration_context.logging.log_file_name},
    )


def feed_configuration_path(
    root: StoragePath,
) -> StoragePath:
    """Return the feed_configuration directory under the project root."""

    return StoragePath(f"{root.uri}/{FEED_CONFIGURATION_DIR}")


def require_mapping(
    value: object,
    error: ErrorDefinition,
    *,
    require_string_keys: bool = False,
) -> dict[str, Any]:
    """Validate and return a YAML mapping with optional string-key enforcement."""

    if not isinstance(value, dict):
        raise ValidationError(error)

    if not require_string_keys:
        return cast(dict[str, Any], value)

    mapping = cast(dict[object, object], value)
    result: dict[str, Any] = {}

    for key, item in mapping.items():
        if not isinstance(key, str):
            raise ValidationError(error)

        result[key] = item

    return result


# The keys of each feed YAML section (CONFIGURATION.md, "Feed YAML"). A key that is
# not listed is rejected with HF-VALIDATION-111: a misspelled optional key would
# otherwise be dropped without a word (``depend_on``, ``parition_columns``, ...).
# Mappings whose keys are data (optimize_command.where, an enforce_schema field's
# metadata) and the parameters of a check (HF-VALIDATION-084) are not listed here.
FEED_KEYS = frozenset(
    {
        "feed_meta",
        "load_details",
        "source",
        "target",
        "feed_specs",
        "data_quality_checks",
    }
)
FEED_META_KEYS = frozenset(
    {"unique_identifier", "vacuum_hours", "pipeline", "depends_on", "lease_wait_seconds"}
)
LOAD_DETAILS_KEYS = frozenset({"type"})
ADDRESS_KEYS = frozenset({"catalog", "namespace", "name", "format"})
FEED_SPECS_KEYS = frozenset(
    {
        "primary_key",
        "composite_key",
        "partition_columns",
        "optimize_command",
        "custom_selection",
        "enforce_schema",
    }
)
OPTIMIZE_COMMAND_KEYS = frozenset({"enabled", "where", "zorder_by"})
CUSTOM_SELECTION_KEYS = frozenset({"enabled", "sql_file"})
ENFORCE_SCHEMA_KEYS = frozenset({"type", "fields"})
SCHEMA_FIELD_KEYS = frozenset({"name", "type", "nullable", "metadata"})
CHECK_GROUP_KEYS = frozenset(
    {
        "check_group_identifier",
        "description",
        "run_type",
        "column",
        "dependency_datasets",
        "checks",
    }
)


def reject_unknown_keys(
    mapping: dict[Any, Any],
    allowed: Collection[str],
    section: str,
    yml_file: StoragePath,
    logger: logging.Logger,
) -> None:
    """Raise HF-VALIDATION-111 for the first key of ``mapping`` not in ``allowed``.

    ``section`` names the mapping in the message (``feed_specs``, ``target``, or
    ``""`` for the top level of the file); a close known key is suggested.
    """

    for key in mapping:
        if isinstance(key, str) and key in allowed:
            continue

        where = f"{section}.{key}" if section else str(key)
        suggestion = (
            difflib.get_close_matches(key, sorted(allowed), n=1) if isinstance(key, str) else []
        )
        hint = f" Did you mean '{suggestion[0]}'?" if suggestion else ""
        known = ", ".join(sorted(allowed))
        detail = f"Unknown key '{where}' in {yml_file.uri}.{hint} Known keys: {known}."

        logger.warning(
            "Unknown key '%s' (known keys: %s): %s",
            where,
            known,
            yml_file.uri,
        )

        raise ValidationError(
            ValidationErrors.FEED_CONFIGURATION_UNKNOWN_KEY,
            detail=detail,
            key=where,
            file=yml_file.uri,
        )


class FeedConfigurationValidation(Validation):
    """Base class for validators that scan feed-configuration YAML files."""

    @staticmethod
    def _discover_yml_files(
        configuration_context: ConfigurationContext,
    ) -> list[StoragePath]:
        """Return the run's feed files: the list the loaders use too.

        Validation does not search feed_configuration/ again: the list was made
        once, by ``SystemConfigurator.configure()``, so the feeds validated are
        exactly the feeds that are loaded.
        """

        return list(configuration_context.list_of_feed_ymls)

    def _load_yaml_document(
        self,
        provider: StorageProvider,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> object:
        """Read and parse a YAML file, raising validation errors on failure."""

        try:
            configuration_context = _ACTIVE_CONTEXT.get()
            if configuration_context is not None:
                # The bytes the data quality and load managers will use too.
                content = configuration_context.read_feed_file(yml_file).decode("utf-8")
            else:
                content = self._read_text(
                    provider,
                    yml_file,
                )

            return load_feed_yaml(content)

        except UnicodeDecodeError:
            logger.warning(
                "YAML file is not valid UTF-8: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_INVALID_ENCODING,
            )

        except OSError as error:
            logger.warning(
                "The YAML file cannot be read: %s (%s)",
                yml_file.uri,
                error,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_FILE_READ_FAILED,
            )

        # ValueError: an impossible date such as 2024-02-30. RecursionError: nested too deep.
        except (yaml.YAMLError, ValueError, RecursionError):
            logger.warning(
                "Invalid YAML file: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_INVALID_YML,
            )

    def _run_feed_configuration_validation(
        self,
        configuration_context: ConfigurationContext,
        *,
        scope_label: str,
        success_message: str,
        unexpected_error_message: str,
        validate_file: Callable[
            [StorageProvider, StoragePath, logging.Logger],
            None,
        ],
        finalize: Callable[[logging.Logger], None] | None = None,
    ) -> ValidationResult:
        """Run a validation rule across all feed-configuration YAML files.

        ``finalize`` runs once after every file was validated, for checks that
        span several feed files.
        """

        logger = configuration_context.logging.logger
        provider = configuration_context.storage_manager.provider
        root = configuration_context.storage_path
        path = feed_configuration_path(root)

        logger.info(
            "Starting %s validation under %s",
            scope_label,
            path.uri,
        )

        token = _ACTIVE_CONTEXT.set(configuration_context)
        try:
            yml_files = self._discover_yml_files(configuration_context)

            logger.info(
                "Found %d YAML files for %s validation",
                len(yml_files),
                scope_label,
            )

            for yml_file in yml_files:
                try:
                    validate_file(
                        provider,
                        yml_file,
                        logger,
                    )
                except ValidationError as exc:
                    # With hundreds of feeds, the message has to say which file it is.
                    exc.context.setdefault("detail", f"File: {yml_file.uri}.")
                    raise

            if finalize is not None:
                finalize(logger)

        except ValidationError as exc:
            logger.warning(
                "%s validation failed: %s",
                scope_label.capitalize(),
                exc,
            )
            raise

        except Exception as exc:
            logger.exception(unexpected_error_message)

            raise ValidationError(
                ValidationErrors.VALIDATION_UNKNOWN,
                cause=exc,
            ) from exc

        finally:
            _ACTIVE_CONTEXT.reset(token)

        logger.info(success_message)

        return ValidationResult(
            self.key,
            self.name,
            True,
            success_message,
        )
