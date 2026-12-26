"""handu-flow: configuration-driven Spark and Delta Lake load workflows.

FLOW stands for Framework for Lakehouse Orchestration and Workflows.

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

try:
    import delta  # noqa: F401
except ModuleNotFoundError as error:  # pragma: no cover - depends on the environment
    raise ModuleNotFoundError(
        "handu-flow needs Delta Lake (the delta-spark package) as well as PySpark, and "
        f"delta-spark is not installed ({error}). On a managed Spark platform use a "
        "runtime that provides Delta Lake; elsewhere install it with: "
        'pip install "handu-flow[spark]"',
        name=error.name,
    ) from error

try:  # written by setuptools-scm at build/install time
    from handuflow._version import __version__
except ModuleNotFoundError:  # pragma: no cover - source checkout that was never installed
    from importlib.metadata import PackageNotFoundError, version

    try:
        __version__ = version("handu-flow")
    except PackageNotFoundError:
        __version__ = "0.0.0+unknown"

from .data_flow_manager.lease import break_target_lease, lease_status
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
    RestoreError,
    RestoreErrors,
    StorageError,
    StorageErrors,
)
from .platform.exceptions.domains.validation import ValidationError
from .platform.exceptions.errors.validation import ValidationErrors
from .platform.logging import StorageFileHandler, StorageRotatingFileHandler
from .platform.storage import StorageManager, StoragePath, StorageProvider
from .platform.validation import Validation, ValidationResult, ValidationRunner
from .restore import (
    RestoreCheck,
    RestoredTable,
    RestoreEvent,
    RestorePoint,
    RestorePointFeed,
    RestoreResult,
)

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
    "ValidationError",
    "ValidationErrors",
    "break_target_lease",
    "lease_status",
    "RestoreError",
    "RestoreErrors",
    "RestoreCheck",
    "RestoreEvent",
    "RestorePoint",
    "RestorePointFeed",
    "RestoreResult",
    "RestoredTable",
]
