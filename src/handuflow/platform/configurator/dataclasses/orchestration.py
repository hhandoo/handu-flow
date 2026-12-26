"""The [ORCHESTRATION] section of config.ini: how a run executes its feeds."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import NoReturn

from ...exceptions.domains.configuration import ConfigurationError
from ...exceptions.errors.configuration import ConfigurationErrors

ORCHESTRATION_SECTION = "ORCHESTRATION"
ORCHESTRATION_KEYS = ("max_parallel_feeds",)

DEFAULT_MAX_PARALLEL_FEEDS = 32
MAX_PARALLEL_FEEDS_LIMIT = 256


@dataclass(frozen=True, slots=True)
class OrchestrationConfiguration:
    """Settings of the load stage; the defaults apply without a section."""

    #: How many feeds of one wave load at the same time, each in a driver thread.
    max_parallel_feeds: int = DEFAULT_MAX_PARALLEL_FEEDS


def parse_orchestration_section(
    section: Mapping[str, str] | None,
    *,
    ignored_keys: Iterable[str] = (),
) -> OrchestrationConfiguration:
    """Return the settings of an [ORCHESTRATION] section (None: no section, defaults).

    ``ignored_keys`` are the [DEFAULT] keys configparser copies into every section. Raises
    ``ConfigurationError`` ``HF-CONFIGURATION-008`` for an unknown key or a value that is not
    a whole number in its range.
    """

    ignored = {key.lower() for key in ignored_keys}
    values = {
        key.lower(): value for key, value in (section or {}).items() if key.lower() not in ignored
    }
    unknown = sorted(set(values) - set(ORCHESTRATION_KEYS))
    if unknown:
        _invalid(
            unknown[0],
            values[unknown[0]],
            f"unknown key; the keys of [{ORCHESTRATION_SECTION}] are "
            f"{', '.join(ORCHESTRATION_KEYS)}",
        )
    if "max_parallel_feeds" not in values:
        return OrchestrationConfiguration()

    text = values["max_parallel_feeds"].strip()
    if not text.isascii() or not text.isdigit():
        _invalid("max_parallel_feeds", values["max_parallel_feeds"], "must be a whole number")
    # A number of thousands of digits is refused without int(), which would raise.
    if len(text) > 9 or not 1 <= int(text) <= MAX_PARALLEL_FEEDS_LIMIT:
        _invalid(
            "max_parallel_feeds",
            values["max_parallel_feeds"],
            f"must be between 1 and {MAX_PARALLEL_FEEDS_LIMIT}",
        )
    return OrchestrationConfiguration(max_parallel_feeds=int(text))


def _invalid(key: str, value: str, reason: str) -> NoReturn:
    raise ConfigurationError(
        ConfigurationErrors.INVALID_ORCHESTRATION,
        section=ORCHESTRATION_SECTION,
        key=key,
        value=value,
        reason=reason,
    )
