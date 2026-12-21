"""Built-in handu-flow load strategies, by load_details.type."""

from __future__ import annotations

from .append_load import AppendLoadStrategy
from .base import LoadStrategy
from .full_load import FullLoadStrategy
from .incremental import IncrementalLoadStrategy
from .incremental_cdc import IncrementalCDCStrategy
from .scd_type_2 import SCDType2Strategy

STRATEGIES: dict[str, type[LoadStrategy]] = {
    "APPEND_LOAD": AppendLoadStrategy,
    "FULL_LOAD": FullLoadStrategy,
    "INCREMENTAL_CDC": IncrementalCDCStrategy,
    "SCD_TYPE_2": SCDType2Strategy,
}

__all__ = [
    "STRATEGIES",
    "AppendLoadStrategy",
    "FullLoadStrategy",
    "IncrementalCDCStrategy",
    "IncrementalLoadStrategy",
    "LoadStrategy",
    "SCDType2Strategy",
]
