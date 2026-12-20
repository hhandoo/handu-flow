"""Data flow (manifest, planning, dispatch, load) exception types for HanduFLOW."""

from __future__ import annotations

from handuflow.platform.exceptions.base import HanduflowError


class DataFlowError(HanduflowError):
    """
    Base exception for building, planning, dispatching and running loads.

    Its text names the error code and, when given, the context (for example
    the feed ids involved), so a log line or traceback says which feed failed.
    """

    def __str__(self) -> str:
        text = f"[{self.code}] {self.message}"
        if self.context:
            details = ", ".join(f"{key}={value!r}" for key, value in self.context.items())
            text = f"{text} ({details})"
        return text
