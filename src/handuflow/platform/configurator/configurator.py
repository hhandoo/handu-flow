"""System configurator for handu-flow.

Reads framework configuration, configures storage and logging, and exposes
the initialized runtime services for a handu-flow application directory.
"""

from __future__ import annotations

import configparser
import logging
import sys
import uuid
from datetime import datetime

from pyspark.sql import SparkSession

from ...dataclasses.address import normalize_catalog, normalize_namespace
from ...dataclasses.staging_layer import StagingLayerConfiguration
from ..exceptions import ConfigurationError, ConfigurationErrors, HanduflowError
from ..logging import StorageFileHandler, StorageRotatingFileHandler
from ..logging._paths import log_directory_name_problem, log_file_name_problem
from ..storage import StorageManager, StoragePath, StorageProvider
from .dataclasses import (
    ConfigurationContext,
    DefaultConfiguration,
    LoadLeaseConfiguration,
    LoggingConfiguration,
    OrchestrationConfiguration,
    OutboundConfiguration,
    SparkConfiguration,
)
from .dataclasses.load_lease import LOAD_LEASE_SECTION, parse_load_lease_section
from .dataclasses.orchestration import ORCHESTRATION_SECTION, parse_orchestration_section
from .dataclasses.outbound import OUTBOUND_SECTION, parse_outbound_section
from .dataclasses.restore import RESTORE_SECTION, RestoreConfiguration, parse_restore_section
from .feed_files import FEED_CONFIGURATION_DIR, discover_feed_files

CONFIG_FILE_NAME = "config.ini"
DEFAULT_SECTION = "DEFAULT"
LOGGING_SECTION = "LOGGING"
STAGING_LAYER_SECTION = "STAGING_LAYER"
ROTATING_LOG_TYPE = "rotating"
DEFAULT_LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"


class SystemConfigurator:
    """Initialize storage, logging, and configuration for a handu-flow directory."""

    def __init__(self, handu_flow_directory_path: str, spark: SparkSession) -> None:
        if not handu_flow_directory_path:
            raise ConfigurationError(
                ConfigurationErrors.MISSING_HANDUFLOW_DIRECTORY,
                parameter="handu_flow_directory_path",
            )

        self._storage_manager = StorageManager()
        self._base_directory = StoragePath(handu_flow_directory_path)
        self._config = configparser.ConfigParser(interpolation=None)
        self._run_id = str(uuid.uuid4())
        self._context: ConfigurationContext | None = None
        self._spark: SparkSession = spark
        self._list_of_feed_ymls: tuple[StoragePath, ...] = ()

    @property
    def run_id(self) -> str:
        """Return the unique identifier generated for this configuration run."""
        return self._run_id

    def set_storage_provider(self, storage_provider: StorageProvider) -> None:
        """Override the storage provider used to read configuration and write logs."""
        self._storage_manager.set_provider(storage_provider)

    def configure(self) -> ConfigurationContext | None:
        """Read configuration, initialize services, and return the runtime context.

        The context is cached and can be retrieved again via
        `get_configuration_context`.
        """
        try:
            self._read_configuration()
        except HanduflowError:
            raise
        except (OSError, UnicodeError, configparser.Error) as exc:
            raise ConfigurationError(
                ConfigurationErrors.READ_CONFIGURATION_ERROR,
                path=self._config_path.uri,
                cause=exc,
            ) from exc

        try:
            self._context = self._build_context()
        except HanduflowError:
            raise
        except (KeyError, TypeError, ValueError, OSError, configparser.Error) as exc:
            raise ConfigurationError(
                ConfigurationErrors.READ_CONFIGURATION_ERROR,
                path=self._config_path.uri,
                cause=exc,
            ) from exc

        return self._context

    def get_configuration_context(self) -> ConfigurationContext:
        """Return the runtime context produced by `configure`."""
        if self._context is None:
            raise ConfigurationError(
                ConfigurationErrors.UNKNOWN_CONFIGURATION_ERROR,
                reason="configure() must be called before the configuration context is available",
            )
        return self._context

    @property
    def _config_path(self) -> StoragePath:
        return StoragePath(f"{self._base_directory.uri}/{CONFIG_FILE_NAME}")

    def _read_list_of_feed_ymls(self) -> tuple[StoragePath, ...]:
        # The one feed discovery of the run: validation, data quality and
        # loading all use this list.
        self._list_of_feed_ymls = discover_feed_files(
            self._storage_manager.provider,
            self._base_directory,
        )
        return self._list_of_feed_ymls

    def _read_configuration(self) -> None:
        raw_config = self._storage_manager.provider.read(self._config_path)
        self._config.read_string(raw_config.decode("utf-8-sig"))

    def _build_context(self) -> ConfigurationContext:
        default = DefaultConfiguration(
            system_name=self._config[DEFAULT_SECTION]["system_name"],
            environment=self._config[DEFAULT_SECTION]["environment"],
        )

        staging_section = self._config[STAGING_LAYER_SECTION]
        staging_layer_config = StagingLayerConfiguration(
            catalog=normalize_catalog(staging_section["catalog"]),
            namespace=normalize_namespace(staging_section["namespace_comma_separated"].split(",")),
            table_prefix=staging_section["table_prefix"],
            table_suffix=staging_section["table_suffix"],
            format=staging_section["format"],
        )
        try:
            logging_config = self._build_logging_configuration(default.system_name)
        except HanduflowError:
            raise
        except (KeyError, TypeError, ValueError, OSError, configparser.Error) as exc:
            raise ConfigurationError(
                ConfigurationErrors.LOGGER_ERROR,
                cause=exc,
            ) from exc

        return ConfigurationContext(
            run_id=self._run_id,
            default=default,
            staging_layer=staging_layer_config,
            logging=logging_config,
            storage_path=self._base_directory,
            storage_manager=self._storage_manager,
            spark_config=self._build_spark_configuration(),
            list_of_feed_ymls=self._read_list_of_feed_ymls(),
            load_lease=self._build_load_lease_configuration(),
            outbound=self._build_outbound_configuration(logging_config.log_directory_name),
            orchestration=self._build_orchestration_configuration(),
            restore=self._build_restore_configuration(),
        )

    def _build_load_lease_configuration(self) -> LoadLeaseConfiguration:
        """The optional [LOAD_LEASE] section; defaults when config.ini has none."""

        if not self._config.has_section(LOAD_LEASE_SECTION):
            return parse_load_lease_section(None)
        return parse_load_lease_section(
            self._config[LOAD_LEASE_SECTION],
            ignored_keys=self._config.defaults().keys(),
        )

    def _build_outbound_configuration(self, log_directory_name: str) -> OutboundConfiguration:
        """The optional [OUTBOUND] section; defaults when config.ini has none."""

        has_section = self._config.has_section(OUTBOUND_SECTION)
        return parse_outbound_section(
            self._config[OUTBOUND_SECTION] if has_section else None,
            ignored_keys=self._config.defaults().keys(),
            reserved_directories=(FEED_CONFIGURATION_DIR, log_directory_name),
        )

    def _build_orchestration_configuration(self) -> OrchestrationConfiguration:
        """The optional [ORCHESTRATION] section; defaults when config.ini has none."""

        if not self._config.has_section(ORCHESTRATION_SECTION):
            return parse_orchestration_section(None)
        return parse_orchestration_section(
            self._config[ORCHESTRATION_SECTION],
            ignored_keys=self._config.defaults().keys(),
        )

    def _build_restore_configuration(self) -> RestoreConfiguration:
        """The optional [RESTORE] section; defaults when config.ini has none."""

        if not self._config.has_section(RESTORE_SECTION):
            return parse_restore_section(None)
        return parse_restore_section(
            self._config[RESTORE_SECTION], ignored_keys=self._config.defaults().keys()
        )

    def _build_spark_configuration(self):
        return SparkConfiguration(spark=self._spark)

    def _build_logging_configuration(self, system_name: str) -> LoggingConfiguration:
        section = self._config[LOGGING_SECTION]
        log_type = section["type"]
        log_format = section.get("log_format") or DEFAULT_LOG_FORMAT
        log_directory_name = section["log_directory_name"]
        log_file_name = section["log_file_name"]
        max_bytes = section.getint("max_bytes", fallback=1048576)
        backup_count = section.getint("backup_count", fallback=5)
        default_log_level = int(section["default_log_level"])
        log_retention_days = section.getint("log_retention_days", fallback=10)

        # Checked before anything touches storage: a log directory outside the project
        # must neither receive the run log nor be walked by the retention purge.
        self._check_log_location("log_directory_name", log_directory_name)
        self._check_log_location("log_file_name", log_file_name)

        log_directory = StoragePath(f"{self._base_directory.uri}/{log_directory_name}")
        file_handler = self._create_file_handler(
            log_type=log_type,
            log_directory=log_directory,
            log_file_name=log_file_name,
            max_bytes=max_bytes,
            backup_count=backup_count,
            log_retention_days=log_retention_days,
        )
        logger = self._create_logger(
            name=system_name,
            level=default_log_level,
            log_format=log_format,
            file_handler=file_handler,
        )

        return LoggingConfiguration(
            type=log_type,
            log_format=log_format,
            log_directory_name=log_directory_name,
            log_file_name=log_file_name,
            backup_count=backup_count,
            max_bytes=max_bytes,
            default_log_level=default_log_level,
            log_retention_days=log_retention_days,
            logger=logger,
        )

    @staticmethod
    def _check_log_location(parameter: str, value: str) -> None:
        if parameter == "log_directory_name":
            problem = log_directory_name_problem(value)
        else:
            problem = log_file_name_problem(value)
        if problem is not None:
            raise ConfigurationError(
                ConfigurationErrors.INVALID_LOG_LOCATION,
                parameter=parameter,
                value=value,
                reason=problem,
            )

    def _create_file_handler(
        self,
        *,
        log_type: str,
        log_directory: StoragePath,
        log_file_name: str,
        max_bytes: int,
        backup_count: int,
        log_retention_days: int,
    ) -> logging.Handler:
        storage = self._storage_manager.provider

        if log_type.strip().lower() == ROTATING_LOG_TYPE:
            log_path = StoragePath(f"{log_directory.uri}/{log_file_name}.log")
            return StorageRotatingFileHandler(log_path, storage, max_bytes, backup_count)

        return StorageFileHandler(
            log_directory,
            log_file_name,
            self._run_id,
            storage,
            log_retention_days=log_retention_days,
            run_date=datetime.now(),
        )

    @staticmethod
    def _create_logger(
        *,
        name: str,
        level: int,
        log_format: str,
        file_handler: logging.Handler,
    ) -> logging.Logger:
        """Return this run's own logger, named ``name`` (the system_name).

        The logger is a new ``logging.Logger`` that is not registered in the process-wide
        logging registry, so two runs with the same system_name in one process (threads
        of a notebook or a scheduler) each keep their own handlers and their own run log,
        and ``system_name = root`` never reconfigures the host application's root logger.

        For code that looks the logger up by name, the same handlers are also installed
        on ``logging.getLogger(name)`` (the last configured run wins there, as before),
        except when that name is the root logger, which is never touched.
        """
        formatter = logging.Formatter(log_format)
        file_handler.setFormatter(formatter)

        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(formatter)

        logger = logging.Logger(name, level)
        logger.propagate = False
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)

        named = logging.getLogger(name)
        if named is not logging.getLogger():
            named.setLevel(level)
            named.handlers.clear()
            named.propagate = False
            named.addHandler(file_handler)
            named.addHandler(console_handler)
        return logger
