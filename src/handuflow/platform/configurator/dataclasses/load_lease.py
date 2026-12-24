"""The [LOAD_LEASE] section of config.ini: settings of the target lease."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import NoReturn

from ...exceptions.domains.configuration import ConfigurationError
from ...exceptions.errors.configuration import ConfigurationErrors

LOAD_LEASE_SECTION = "LOAD_LEASE"

DEFAULT_DURATION_SECONDS = 900
DEFAULT_WAIT_SECONDS = 0
DEFAULT_POLL_SECONDS = 15
DEFAULT_SKEW_ALLOWANCE_SECONDS = 300
DEFAULT_HISTORY_WINDOW = 50
DEFAULT_ACQUIRE_MARGIN_SECONDS = 60

MIN_DURATION_SECONDS = 60
MAX_SECONDS = 86400
MAX_HISTORY_WINDOW = 10000

LOAD_LEASE_KEYS = (
    "enabled",
    "duration_seconds",
    "wait_seconds",
    "poll_seconds",
    "skew_allowance_seconds",
    "history_window",
    "commit_margin_seconds",
    "acquire_margin_seconds",
)

_BOOLEANS = {
    "1": True,
    "yes": True,
    "true": True,
    "on": True,
    "0": False,
    "no": False,
    "false": False,
    "off": False,
}


@dataclass(frozen=True, slots=True)
class LoadLeaseConfiguration:
    """Settings of the lease a run takes on each target table (docs/CONFIGURATION.md).

    The defaults are those of a config.ini without a [LOAD_LEASE] section. Only
    ``parse_load_lease_section`` validates values; this class stores what it is
    given, so tests can use leases shorter than config.ini allows.
    """

    enabled: bool = True
    duration_seconds: float = DEFAULT_DURATION_SECONDS
    wait_seconds: float = DEFAULT_WAIT_SECONDS
    poll_seconds: float = DEFAULT_POLL_SECONDS
    skew_allowance_seconds: float = DEFAULT_SKEW_ALLOWANCE_SECONDS
    history_window: int = DEFAULT_HISTORY_WINDOW
    commit_margin_seconds: float = DEFAULT_DURATION_SECONDS // 3
    acquire_margin_seconds: float = DEFAULT_ACQUIRE_MARGIN_SECONDS

    @property
    def heartbeat_interval_seconds(self) -> float:
        """How often a holder renews its lease: a third of the lease duration."""

        return self.duration_seconds / 3


def parse_load_lease_section(
    section: Mapping[str, str] | None,
    *,
    ignored_keys: Iterable[str] = (),
) -> LoadLeaseConfiguration:
    """Return the lease settings of a [LOAD_LEASE] section (None: no section, defaults).

    ``ignored_keys`` are keys every section inherits (configparser's [DEFAULT]
    keys); they are neither read nor rejected. Raises ``ConfigurationError``
    ``HF-CONFIGURATION-006`` for an unknown key, a value that is not a boolean
    (``enabled``) or a whole number, a number out of its range, or margins that
    do not fit the lease duration.
    """

    if section is None:
        return LoadLeaseConfiguration()

    ignored = {key.lower() for key in ignored_keys}
    values = {key.lower(): value for key, value in section.items() if key.lower() not in ignored}

    unknown = sorted(set(values) - set(LOAD_LEASE_KEYS))
    if unknown:
        _invalid(
            unknown[0],
            values[unknown[0]],
            f"unknown key; the keys of [{LOAD_LEASE_SECTION}] are {', '.join(LOAD_LEASE_KEYS)}",
        )

    enabled = _boolean(values, "enabled", True)
    duration = _whole(values, "duration_seconds", DEFAULT_DURATION_SECONDS, MIN_DURATION_SECONDS)
    wait = _whole(values, "wait_seconds", DEFAULT_WAIT_SECONDS, 0)
    poll = _whole(values, "poll_seconds", DEFAULT_POLL_SECONDS, 1)
    skew = _whole(values, "skew_allowance_seconds", DEFAULT_SKEW_ALLOWANCE_SECONDS, 0)
    window = _whole(values, "history_window", DEFAULT_HISTORY_WINDOW, 1, MAX_HISTORY_WINDOW)
    commit_margin = _whole(values, "commit_margin_seconds", duration // 3, 1)
    acquire_margin = _whole(
        values, "acquire_margin_seconds", min(DEFAULT_ACQUIRE_MARGIN_SECONDS, duration // 3), 0
    )

    if poll >= duration:
        _invalid("poll_seconds", values["poll_seconds"], "must be below duration_seconds")
    heartbeat = duration / 3
    if commit_margin > duration - heartbeat:
        _invalid(
            "commit_margin_seconds",
            values.get("commit_margin_seconds", str(commit_margin)),
            "must leave room for one heartbeat interval: at most two thirds of "
            f"duration_seconds ({int(duration - heartbeat)})",
        )
    if acquire_margin >= duration:
        _invalid(
            "acquire_margin_seconds",
            values.get("acquire_margin_seconds", str(acquire_margin)),
            "must be below duration_seconds",
        )

    return LoadLeaseConfiguration(
        enabled=enabled,
        duration_seconds=duration,
        wait_seconds=wait,
        poll_seconds=poll,
        skew_allowance_seconds=skew,
        history_window=window,
        commit_margin_seconds=commit_margin,
        acquire_margin_seconds=acquire_margin,
    )


def _boolean(values: Mapping[str, str], key: str, default: bool) -> bool:
    if key not in values:
        return default
    text = values[key].strip().lower()
    if text not in _BOOLEANS:
        _invalid(key, values[key], "must be true or false")
    return _BOOLEANS[text]


def _whole(
    values: Mapping[str, str],
    key: str,
    default: int,
    minimum: int,
    maximum: int = MAX_SECONDS,
) -> int:
    if key not in values:
        return default
    text = values[key].strip()
    if not text.isascii() or not text.isdigit():
        _invalid(key, values[key], "must be a whole number")
    number = int(text)
    if not minimum <= number <= maximum:
        _invalid(key, values[key], f"must be between {minimum} and {maximum}")
    return number


def _invalid(key: str, value: str, reason: str) -> NoReturn:
    raise ConfigurationError(
        ConfigurationErrors.INVALID_LOAD_LEASE,
        section=LOAD_LEASE_SECTION,
        key=key,
        value=value,
        reason=reason,
    )
