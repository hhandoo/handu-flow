"""Exception framework for handu-flow platform services."""

from __future__ import annotations

from .base import HanduflowError
from .domains.configuration import ConfigurationError
from .domains.data_flow import DataFlowError
from .domains.data_quality import DataQualityError
from .domains.restore import RestoreError
from .domains.storage import StorageError
from .errors.configuration import ConfigurationErrors
from .errors.data_quality import DataQualityErrors
from .errors.dispatch import DispatchErrors
from .errors.load import LoadErrors
from .errors.manifest import ManifestErrors
from .errors.planning import PlanningErrors
from .errors.restore import RestoreErrors
from .errors.storage import StorageErrors

__all__ = [
    "HanduflowError",
    "ConfigurationError",
    "ConfigurationErrors",
    "DataFlowError",
    "DataQualityError",
    "DataQualityErrors",
    "DispatchErrors",
    "LoadErrors",
    "ManifestErrors",
    "PlanningErrors",
    "RestoreError",
    "RestoreErrors",
    "StorageError",
    "StorageErrors",
]
