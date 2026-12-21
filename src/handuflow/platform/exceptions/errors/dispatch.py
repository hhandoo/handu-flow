"""Load dispatch error definitions for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class DispatchErrors:
    """Error catalog for dispatching load plans to load strategies. Codes: HF-DISPATCH-NNN."""

    UNSUPPORTED_LOAD_TYPE = ErrorDefinition(
        code="HF-DISPATCH-001",
        message="No load strategy is registered for the feed's load type.",
    )

    WAVE_FAILED = ErrorDefinition(
        code="HF-DISPATCH-002",
        message="One or more feeds of a load wave failed; later waves were not started.",
    )
