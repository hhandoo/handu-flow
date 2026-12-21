from dataclasses import dataclass

from ....dataclasses.staging_layer import StagingLayerConfiguration
from ...storage import StorageManager, StoragePath
from .default import DefaultConfiguration
from .logging import LoggingConfiguration
from .spark import SparkConfiguration


@dataclass(frozen=True, slots=True)
class ConfigurationContext:
    """Runtime context shared across the framework."""

    run_id: str
    default: DefaultConfiguration
    logging: LoggingConfiguration
    staging_layer: StagingLayerConfiguration
    storage_path: StoragePath
    storage_manager: StorageManager
    spark_config: SparkConfiguration
    list_of_feed_ymls: tuple[StoragePath, ...]
