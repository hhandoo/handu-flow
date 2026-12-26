"""Change values in an INI text and leave every other line alone.

Same idea as ``yaml_edit``: only the lines of changed keys are written, and the result is
read back with ``configparser``, configured as handu-flow configures it, before it is
returned.
"""

from __future__ import annotations

import configparser
import re

from .yaml_edit import EditError

_SECTION = re.compile(r"\[(?P<header>.+)\]")
_OPTION = re.compile(r"(?P<option>.*?)\s*[=:]\s*(?P<value>.*)$")

Sections = dict[str, dict[str, str]]


def read(text: str) -> Sections:
    """Section -> key -> value. ``DEFAULT`` first; its keys are not repeated in the others."""

    parser = configparser.ConfigParser(interpolation=None)
    parser.read_string(text.removeprefix("\ufeff"))
    defaults = dict(parser.defaults())
    own = parser._sections  # type: ignore[attr-defined]  # the only view without DEFAULT mixed in
    return {"DEFAULT": defaults, **{name: dict(own[name]) for name in parser.sections()}}


def edit(text: str, new: Sections) -> str:
    """Return ``text`` changed so that ``read`` returns ``new``."""

    old = read(text)
    if old == new:
        return text
    eol = "\r\n" if "\r\n" in text else "\n"
    unfinished = bool(text) and not text.endswith("\n")
    lines = (text + eol if unfinished else text).splitlines(keepends=True)
    place, ends = _locate(lines)

    changes: list[tuple[int, int, list[str]]] = []
    for section, values in new.items():
        before = old.get(section, {})
        added = []
        for key, value in values.items():
            if before.get(key) == value:
                continue
            if "\n" in value or "\r" in value:
                raise EditError(f"{key} must be one line.")
            if key in before:
                start, end = place[section, key]
                match = _OPTION.match(lines[start].rstrip("\r\n"))
                assert match is not None
                prefix = lines[start][: match.start("value")]
                changes.append((start, end, [f"{prefix}{value}{eol}"]))
            else:
                added.append(f"{key} = {value}{eol}")
        for key in before.keys() - values.keys():
            changes.append((*place[section, key], []))
        if section in ends:
            changes.append((ends[section], ends[section], added))
        elif added or section not in old:
            gap = [eol] if lines and lines[-1].strip() else []
            changes.append((len(lines), len(lines), [*gap, f"[{section}]{eol}", *added]))

    for start, end, written in sorted(changes, key=lambda change: change[:2], reverse=True):
        lines[start:end] = written
    result = "".join(lines)
    if unfinished:
        result = result.removesuffix(eol)
    try:
        written_values = read(result)
    except configparser.Error as exc:
        raise EditError("This change cannot be written to config.ini.") from exc
    if written_values != new:
        raise EditError(
            "This change cannot be written to config.ini: a value must not start or end "
            "with a blank."
        )
    return result


def _locate(lines: list[str]) -> tuple[dict[tuple[str, str], tuple[int, int]], dict[str, int]]:
    """The line range of each key, and the line after the last key of each section."""

    place: dict[tuple[str, str], tuple[int, int]] = {}
    ends: dict[str, int] = {}
    section = key = None
    key_indent = 0
    for number, raw in enumerate(lines):
        line = raw.removeprefix("\ufeff").rstrip("\r\n") if number == 0 else raw.rstrip("\r\n")
        text = line.strip()
        if not text or text[0] in "#;":
            continue
        indent = len(line) - len(line.lstrip())
        if section is not None and key is not None and indent > key_indent:
            place[section, key] = (place[section, key][0], number + 1)
            ends[section] = number + 1
            continue
        key_indent = indent
        header = _SECTION.match(text)
        if header:
            section, key = header["header"], None
        elif section is not None and (option := _OPTION.match(line)):
            key = option["option"].strip().lower()
            place[section, key] = (number, number + 1)
        if section is not None:
            ends[section] = number + 1
    return place, ends
