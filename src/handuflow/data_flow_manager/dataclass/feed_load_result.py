from dataclasses import dataclass

from .load_result import LoadResult


@dataclass(slots=True)
class FeedLoadResult:
    unique_identifier: str
    wave_index: int
    result: LoadResult
    error: Exception | None = None

    @property
    def success(self) -> bool:
        return self.result.success
