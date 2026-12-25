"""The [OUTBOUND] section of config.ini: where each run writes its load report."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import NoReturn

from ...exceptions.domains.configuration import ConfigurationError
from ...exceptions.errors.configuration import ConfigurationErrors
from ...logging._paths import log_directory_name_problem

OUTBOUND_SECTION = "OUTBOUND"
OUTBOUND_KEYS = ("enabled", "directory_name")
DEFAULT_OUTBOUND_DIRECTORY = "outbound"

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
class OutboundConfiguration:
    """Settings of the load report (docs/RUN_REPORT.md); the defaults apply without a section."""

    enabled: bool = True
    directory_name: str = DEFAULT_OUTBOUND_DIRECTORY


def parse_outbound_section(
    section: Mapping[str, str] | None,
    *,
    ignored_keys: Iterable[str] = (),
    reserved_directories: Iterable[str] = (),
) -> OutboundConfiguration:
    """Return the report settings of an [OUTBOUND] section (None: no section, defaults).

    ``ignored_keys`` are the [DEFAULT] keys configparser copies into every section.
    ``reserved_directories`` are project folders with another purpose (feed files, logs):
    the report folder may not be, contain or lie in one of them, since validation skips the
    report folder and the log retention deletes old day folders. Raises
    ``ConfigurationError`` ``HF-CONFIGURATION-007`` for anything else that is not usable.
    """

    ignored = {key.lower() for key in ignored_keys}
    values = {
        key.lower(): value for key, value in (section or {}).items() if key.lower() not in ignored
    }
    unknown = sorted(set(values) - set(OUTBOUND_KEYS))
    if unknown:
        _invalid(
            unknown[0],
            values[unknown[0]],
            f"unknown key; the keys of [{OUTBOUND_SECTION}] are {', '.join(OUTBOUND_KEYS)}",
        )

    enabled_text = values.get("enabled", "true").strip().lower()
    if enabled_text not in _BOOLEANS:
        _invalid("enabled", values["enabled"], "must be true or false")

    reserved = tuple(reserved_directories)
    if "directory_name" not in values:
        # A project may already keep its logs in the default folder.
        taken = _overlap(_parts(DEFAULT_OUTBOUND_DIRECTORY), reserved) is not None
        directory = "outbound_reports" if taken else DEFAULT_OUTBOUND_DIRECTORY
    else:
        directory = values["directory_name"].strip()
    parts = _parts(directory)
    problem = log_directory_name_problem(directory)
    if problem is None and not parts:
        problem = "it is blank or the project directory itself"
    if problem is None and (other := _overlap(parts, reserved)) is not None:
        problem = f"it overlaps the folder {other!r}, which has another purpose"
    if problem is not None:
        _invalid("directory_name", directory, problem)
    return OutboundConfiguration(enabled=_BOOLEANS[enabled_text], directory_name="/".join(parts))


def _parts(directory: str) -> list[str]:
    return [
        part for part in directory.strip().replace("\\", "/").split("/") if part not in ("", ".")
    ]


def _overlap(parts: list[str], reserved: Iterable[str]) -> str | None:
    """The reserved folder that is, contains or lies in ``parts`` (any letter case)."""

    mine = [part.casefold() for part in parts]
    for name in reserved:
        other = [part.casefold() for part in _parts(name)]
        shared = min(len(mine), len(other))
        if shared and mine[:shared] == other[:shared]:
            return name
    return None


def _invalid(key: str, value: str, reason: str) -> NoReturn:
    raise ConfigurationError(
        ConfigurationErrors.INVALID_OUTBOUND,
        section=OUTBOUND_SECTION,
        key=key,
        value=value,
        reason=reason,
    )
