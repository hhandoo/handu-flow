"""Built-in handu-flow validation rules."""

from __future__ import annotations

from ..base import Validation
from .enforce_data_quality_checks import EnforceDataQualityChecks
from .enforce_feed_meta import EnforceFeedMeta
from .enforce_feed_specs import EnforceFeedSpecs
from .enforce_HFdir_structure import EnforceHFDirStructure
from .enforce_load_details import EnforceLoadDetails
from .enforce_master_config import EnforceMasterConfig
from .enforce_source_and_target import EnforceSourceAndTarget

VALIDATIONS: list[Validation] = [
    EnforceHFDirStructure(),
    EnforceMasterConfig(),
    EnforceFeedMeta(),
    EnforceLoadDetails(),
    EnforceSourceAndTarget(),
    EnforceFeedSpecs(),
    EnforceDataQualityChecks(),
]

__all__ = [
    "VALIDATIONS",
]
