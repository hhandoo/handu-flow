"""The load report every run writes to its outbound folder (docs/RUN_REPORT.md)."""

from __future__ import annotations

from .recorder import RunRecorder
from .writer import write_report

__all__ = ["RunRecorder", "write_report"]
