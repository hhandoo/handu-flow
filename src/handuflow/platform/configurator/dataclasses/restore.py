"""The [RESTORE] section of config.ini: whether runs create restore points."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import NoReturn

from ...exceptions.domains.configuration import ConfigurationError
from ...exceptions.errors.configuration import ConfigurationErrors

RESTORE_SECTION = "RESTORE"
RESTORE_KEYS = ("enabled",)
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
class RestoreConfiguration:
    """Settings of restore points (docs/restore.md); the defaults apply without a section."""

    #: Whether a successful run records a restore point. Restores work either way.
    enabled: bool = True


def parse_restore_section(
    section: Mapping[str, str] | None, *, ignored_keys: Iterable[str] = ()
) -> RestoreConfiguration:
    """Return the settings of a [RESTORE] section (None: no section, defaults).

    ``ignored_keys`` are the [DEFAULT] keys configparser copies into every section. Raises
    ``ConfigurationError`` ``HF-CONFIGURATION-009`` for an unknown key or a value that is not
    a boolean.
    """

    ignored = {key.lower() for key in ignored_keys}
    values = {
        key.lower(): value for key, value in (section or {}).items() if key.lower() not in ignored
    }
    unknown = sorted(set(values) - set(RESTORE_KEYS))
    if unknown:
        _invalid(
            unknown[0],
            values[unknown[0]],
            f"unknown key; the keys of [{RESTORE_SECTION}] are {', '.join(RESTORE_KEYS)}",
        )
    text = values.get("enabled", "true").strip().lower()
    if text not in _BOOLEANS:
        _invalid("enabled", values["enabled"], "must be true or false")
    return RestoreConfiguration(enabled=_BOOLEANS[text])


def _invalid(key: str, value: str, reason: str) -> NoReturn:
    raise ConfigurationError(
        ConfigurationErrors.INVALID_RESTORE,
        section=RESTORE_SECTION,
        key=key,
        value=value,
        reason=reason,
    )
