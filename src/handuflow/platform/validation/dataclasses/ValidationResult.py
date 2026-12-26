from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Outcome of a single validation rule."""

    validation_key: int
    validation_name: str
    passed: bool
    message: str = ""
    #: Of a failed rule. Not compared, so results made without it stay equal.
    error_code: str | None = field(default=None, compare=False)
