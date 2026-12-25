from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class RunStage(StrEnum):
    """The stage of a handu-flow run, as reported in its RunResult."""

    VALIDATION = "VALIDATION"
    LOAD_LEASE = "LOAD_LEASE"
    PRE_LOAD_CHECKS = "PRE_LOAD_CHECKS"
    POST_LOAD_CHECKS = "POST_LOAD_CHECKS"
    COMPLETED = "COMPLETED"


@dataclass(frozen=True, slots=True)
class RunResult:
    """What Orchestrator.run() tells its caller about the run.

    success is True only when validation, the pre-load checks, the loads and
    the post-load checks all passed; stage is then COMPLETED. Otherwise stage is
    where the run stopped and reason says why; error_code is the handu-flow error
    code of the stop: HF-LOAD-023 when another run holds a target's lease (then nothing was
    loaded), the code of the first rule that failed in validation, None for failed checks.
    report_path is where the run's load report (HTML) was written, or None when it is off
    or could not be written.
    """

    run_id: str | None
    success: bool
    stage: RunStage
    reason: str | None = None
    error_code: str | None = None
    report_path: str | None = None
