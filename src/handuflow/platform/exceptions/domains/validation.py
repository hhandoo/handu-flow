"""Validation-related exception types for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.base import HanduflowError


class ValidationError(HanduflowError):
    """Base exception for all validation operations.

    A rule may pass ``detail=...`` (for example the feeds of a ``depends_on``
    cycle, or the unknown key and the file it is in); it is appended to the
    stable message of the error definition, so it reaches the validation result,
    ``str()`` and ``to_dict()``. The code and ``error`` stay those of the
    definition.
    """

    @property
    def message(self) -> str:
        detail = self.context.get("detail")
        if detail:
            return f"{self.error.message} {detail}"
        return self.error.message
