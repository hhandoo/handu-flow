from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(slots=True)
class FeedMeta:
    unique_identifier: str
    vacuum_hours: int = 168
    depends_on: list[str] = field(default_factory=lambda: list[str]())
    pipeline: str | None = None
    # Seconds this feed's run may wait for another run's lease on its target
    # (C30); None uses [LOAD_LEASE] wait_seconds. A run waits the maximum over
    # its feeds.
    lease_wait_seconds: float | None = None
