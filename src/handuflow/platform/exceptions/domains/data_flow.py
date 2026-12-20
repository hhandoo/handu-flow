"""Data flow (manifest, planning, dispatch, load) exception types for HanduFLOW."""

from __future__ import annotations

from typing import Any

from handuflow.platform.exceptions.base import HanduflowError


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
    in from the context when the error is shown.
    """

    def __str__(self) -> str:
        text = f"[{self.code}] {self._rendered_message()}"
        if self.context:
            details = ", ".join(f"{key}={value!r}" for key, value in self.context.items())
            text = f"{text} ({details})"
        return text

    def _rendered_message(self) -> str:
        if not self.context or "{" not in self.message:
            return self.message
        try:
            return self.message.format_map(_KeepMissing(self.context))
        except (ValueError, IndexError, AttributeError, KeyError):
            return self.message
