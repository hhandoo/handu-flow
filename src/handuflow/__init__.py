"""handu-flow: configuration-driven Spark and Delta Lake load workflows.

The distribution is published as ``handu-flow``; the import package is ``handuflow``.
"""

from __future__ import annotations

try:
    import pyspark  # noqa: F401
except ModuleNotFoundError as error:  # pragma: no cover - depends on the environment
    raise ModuleNotFoundError(
        "handu-flow needs PySpark and Delta Lake. On a managed Spark platform they are "
        "provided by the runtime; elsewhere install them with: "
        'pip install "handu-flow[spark]"'
    ) from error

try:  # written by setuptools-scm at build/install time
    from handuflow._version import __version__
except ModuleNotFoundError:  # pragma: no cover - source checkout that was never installed
    from importlib.metadata import PackageNotFoundError, version

    try:
        __version__ = version("handu-flow")
    except PackageNotFoundError:
        __version__ = "0.0.0+unknown"

from .data_quality import DataQualityManager
from .orchestrator import Orchestrator, RunResult, RunStage
from .platform.configurator import ConfigurationContext, SystemConfigurator
from .platform.exceptions import (
    ConfigurationError,
    ConfigurationErrors,
    DataFlowError,
    DataQualityError,
    DataQualityErrors,
    DispatchErrors,
    HanduflowError,
    LoadErrors,
    ManifestErrors,
    PlanningErrors,
    StorageError,
    StorageErrors,
)
from .platform.logging import StorageFileHandler, StorageRotatingFileHandler
from .platform.storage import StorageManager, StoragePath, StorageProvider
from .platform.validation import Validation, ValidationResult, ValidationRunner

__all__ = [
    "__version__",
    "SystemConfigurator",
    "StorageManager",
    "StoragePath",
    "StorageProvider",
    "HanduflowError",
    "ConfigurationError",
    "StorageError",
    "StorageErrors",
    "ConfigurationErrors",
    "StorageFileHandler",
    "StorageRotatingFileHandler",
    "Validation",
    "ValidationResult",
    "ValidationRunner",
    "ConfigurationContext",
    "Orchestrator",
    "RunResult",
    "RunStage",
    "DataQualityManager",
    "DataQualityError",
    "DataQualityErrors",
    "DataFlowError",
    "DispatchErrors",
    "LoadErrors",
    "ManifestErrors",
    "PlanningErrors",
]
