"""Load manifest definitions for handu-flow."""

from __future__ import annotations

from dataclasses import dataclass, field

from .custom_selection import CustomSelection
from .enforce_schema import EnforceSchema
from .optimize_command import OptimizeCommand


def _plain_column(name: str) -> str:
    """A configured column name without surrounding blanks and its one pair of backticks.

    Releases up to 1.0.1 passed partition columns to Spark as SQL, where a name such as
    ``sales-region`` worked only in backticks; feeds written that way keep working.
    """

    name = name.strip()
    inner = name[1:-1].replace("``", "")
    if len(name) > 2 and name[0] == name[-1] == "`" and "`" not in inner:
        return name[1:-1].replace("``", "`")
    return name


@dataclass(slots=True)
class FeedSpecs:
    """Feed-specific loading specifications."""

    primary_key: str | None = None
    composite_key: list[str] = field(default_factory=lambda: list[str]())
    partition_columns: list[str] = field(default_factory=list[str])
    optimize_command: OptimizeCommand | None = None
    custom_selection: CustomSelection | None = None
    enforce_schema: EnforceSchema | None = None

    def __post_init__(self) -> None:
        self.partition_columns = [_plain_column(name) for name in self.partition_columns]
