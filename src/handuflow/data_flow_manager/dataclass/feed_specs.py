"""Load manifest definitions for handu-flow."""

from __future__ import annotations

from dataclasses import dataclass, field

from .custom_selection import CustomSelection
from .enforce_schema import EnforceSchema
from .optimize_command import OptimizeCommand


@dataclass(slots=True)
class FeedSpecs:
    """Feed-specific loading specifications."""

    primary_key: str | None = None
    composite_key: list[str] = field(default_factory=lambda: list[str]())
    partition_columns: list[str] = field(default_factory=list[str])
    optimize_command: OptimizeCommand | None = None
    custom_selection: CustomSelection | None = None
    enforce_schema: EnforceSchema | None = None
