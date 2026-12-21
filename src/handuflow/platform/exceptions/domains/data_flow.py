"""Data flow (manifest, planning, dispatch, load) exception types for handu-flow."""

from __future__ import annotations

from typing import Any

from handuflow.platform.exceptions.base import HanduflowError
from handuflow.platform.exceptions.definition import ErrorDefinition


class _KeepMissing(dict[str, Any]):
    """Format mapping that leaves unknown {placeholders} as they are."""

    def __missing__(self, key: str) -> str:
        return "{" + key + "}"


class DataFlowError(HanduflowError):
    """
    Base exception for building, planning, dispatching and running loads.

    Its text names the error code and, when given, the context (for example
    the feed ids involved), so a log line or traceback says which feed failed.
    A message may name context values as {key} placeholders; they are filled
    in from the context, so message, to_dict() and args all carry the
    rendered text.
    """

    def __init__(
        self,
        error: ErrorDefinition,
        *,
        cause: Exception | None = None,
        **context: Any,
    ) -> None:
        super().__init__(error, cause=cause, **context)
        self.args = (self.message,)

    @property
    def message(self) -> str:
        template = self.error.message
        if not self.context or "{" not in template:
            return template
        try:
            return template.format_map(_KeepMissing(self.context))
        except (ValueError, IndexError, AttributeError, KeyError):
            return template

    def __str__(self) -> str:
        text = f"[{self.code}] {self.message}"
        if self.context:
            details = ", ".join(f"{key}={value!r}" for key, value in self.context.items())
            text = f"{text} ({details})"
        return text
