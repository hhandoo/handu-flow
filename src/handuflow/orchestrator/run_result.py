from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class RunStage(StrEnum):
    """The stage of a handu-flow run, as reported in its RunResult."""

    VALIDATION = "VALIDATION"
    PRE_LOAD_CHECKS = "PRE_LOAD_CHECKS"
    POST_LOAD_CHECKS = "POST_LOAD_CHECKS"
    COMPLETED = "COMPLETED"


@dataclass(frozen=True, slots=True)
class RunResult:
    """What Orchestrator.run() tells its caller about the run.

    success is True only when validation, the pre-load checks, the loads and
    the post-load checks all passed; stage is then COMPLETED. Otherwise stage is
    where the run stopped and reason says why.
    """

    run_id: str | None
    success: bool
    stage: RunStage
    reason: str | None = None
