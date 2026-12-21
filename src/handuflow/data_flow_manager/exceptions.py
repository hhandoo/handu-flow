"""Load execution exceptions."""

from __future__ import annotations

from typing import Any

from ..platform.exceptions import DataFlowError, DispatchErrors
from ..platform.exceptions.definition import ErrorDefinition
from .dataclass.feed_load_result import FeedLoadResult


class LoadExecutionError(DataFlowError):
    """Raised when a load wave fails and later waves must not start."""

    def __init__(
        self,
        error: ErrorDefinition = DispatchErrors.WAVE_FAILED,
        *,
        failed_results: list[FeedLoadResult],
        cause: Exception | None = None,
        **context: Any,
    ) -> None:
        super().__init__(error, cause=cause, **context)
        self.failed_results = failed_results
