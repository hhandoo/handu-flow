"""Restore exception type for handu-flow."""

from __future__ import annotations

from .data_flow import DataFlowError


class RestoreError(DataFlowError):
    """Raised for restore points and restores (``RestoreErrors``)."""
