"""Change values in a YAML text and leave every other character alone.

The text is parsed with PyYAML, as handu-flow does, and only the characters of the values
that change are replaced, at the positions the parser reports. Comments, quotes, order,
blank lines, line endings and unknown keys stay as they are because they are never
written again.

``edit`` ends by parsing its result with handu-flow's own loader and comparing it with the
values that were asked for. When they differ it raises ``EditError``; a wrong text is
never returned.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from difflib import SequenceMatcher
from typing import Any

import yaml

_PLAIN = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")
_STEP = 2
_REWRITE = "The form cannot make this change without rewriting the file. Use the text view."
_COMMENT = "The form cannot make this change without losing a comment. Use the text view."


class EditError(Exception):
    """The change cannot be written safely; edit the text instead."""


def form_blocker(text: str) -> str | None:
    """Why the form cannot edit ``text`` (it can still be edited as text), or None."""

    try:
        for token in yaml.scan(text, Loader=yaml.SafeLoader):
            if isinstance(token, yaml.AnchorToken | yaml.AliasToken):
                return "it uses YAML anchors or aliases"
            if isinstance(token, yaml.TagToken):
                return "it uses YAML tags"
    except yaml.YAMLError:
        return "it is not valid YAML"
    return None


def same(a: Any, b: Any) -> bool:
    """Equality that also compares types (``1``, ``1.0`` and ``true`` differ)."""

    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(same(a[key], b[key]) for key in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(map(same, a, b))
    return a == b or (a != a and b != b)


def edit(text: str, new: Any, load: Callable[[str], object]) -> str:
    """Return ``text`` changed so that ``load`` reads ``new`` from it."""

    old = load(text)
    if same(old, new):
        return text
    blocker = form_blocker(text)
    if blocker:
        raise EditError(f"The form cannot change this file because {blocker}.")
    if not isinstance(old, dict) or not isinstance(new, dict) or not new:
        raise EditError("The file is not a YAML mapping.")

    eol = "\r\n" if "\r\n" in text else "\n"
    unfinished = not text.endswith("\n")
    source = text + eol if unfinished else text
    root = yaml.compose(source, Loader=yaml.SafeLoader)
    try:
        editor = _Editor(source, eol)
        editor.mapping(root, old, new)
        result = editor.apply()
        if unfinished:
            result = result.removesuffix(eol)
        written = load(result)
    except (yaml.YAMLError, IndexError, RecursionError) as exc:
        raise EditError(_REWRITE) from exc
    if not same(written, new):
        raise EditError(_REWRITE)
    return result


def scalar(value: Any, style: str | None = '"') -> str:
    """One value on one line. Text is quoted unless ``style`` is None and it is safe bare."""

    if isinstance(value, str):
        if style is None and _PLAIN.fullmatch(value) and yaml.safe_load(value) == value:
            return value
        if style == "'" and value.isprintable() and value:
            return "'" + value.replace("'", "''") + "'"
        return yaml.dump(value, default_style='"', allow_unicode=True, width=float("inf")).rstrip(
            "\n"
        )
    if value is None:
        return "null"
    dumped = yaml.safe_dump(value, width=float("inf"))
    return dumped.removesuffix("\n").removesuffix("\n...")


def _key(key: Any) -> str:
    return scalar(key, None)


def _inline(value: Any) -> str:
    if isinstance(value, dict):
        return "{" + ", ".join(f"{_key(k)}: {_inline(v)}" for k, v in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(map(_inline, value)) + "]"
    return scalar(value)


def _literal(value: Any) -> list[str] | None:
    """The lines of a ``|`` block for a multi-line text, or None when it needs quotes."""

    if not isinstance(value, str) or "\n" not in value.rstrip("\n"):
        return None
    body = value.removesuffix("\n")
    lines = body.split("\n")
    if lines[0][:1] in ("", " ") or not lines[-1].strip():
        return None
    if any(not line.replace("\t", " ").isprintable() for line in lines):
        return None
    return ["|" if value.endswith("\n") else "|-", *lines]


def _after(value: Any, column: int, anchor: str) -> list[str]:
    """The lines that write ``value`` after ``anchor`` (``key:`` or ``-``) at ``column``."""

    pad = " " * column
    literal = _literal(value)
    if literal:
        inner = " " * (column + _STEP)
        return [
            f"{pad}{anchor} {literal[0]}",
            *(f"{inner}{line}" if line else "" for line in literal[1:]),
        ]
    if isinstance(value, dict) and value:
        lines = _entries(value, column + _STEP)
        if anchor == "-":
            return [f"{pad}- {lines[0].lstrip(' ')}", *lines[1:]]
        return [f"{pad}{anchor}", *lines]
    if isinstance(value, list) and value and anchor != "-":
        items = [line for item in value for line in _after(item, column + _STEP, "-")]
        return [f"{pad}{anchor}", *items]
    return [f"{pad}{anchor} {_inline(value)}"]


def _entries(mapping: dict[Any, Any], column: int) -> list[str]:
    return [
        line for key, value in mapping.items() for line in _after(value, column, f"{_key(key)}:")
    ]


def dump(mapping: dict[Any, Any]) -> str:
    """A whole new document in the style of the examples."""

    return "\n".join(_entries(mapping, 0)) + "\n"


class _Editor:
    def __init__(self, text: str, eol: str) -> None:
        self.text = text
        self.eol = eol
        self.changes: list[tuple[int, int, str]] = []
        self.comments = _comments(text)

    def apply(self) -> str:
        out: list[str] = []
        position = 0
        # Stable sort: insertions at one place keep the order they were made in.
        for start, end, new in sorted(self.changes, key=lambda change: change[:2]):
            if start < position:
                raise EditError(_REWRITE)
            out += [self.text[position:start], new]
            position = end
        out.append(self.text[position:])
        return "".join(out)

    # Positions

    def line_start(self, index: int) -> int:
        return self.text.rfind("\n", 0, index) + 1

    def line_end(self, index: int) -> int:
        """The start of the line after ``index``."""

        found = self.text.find("\n", index)
        return len(self.text) if found < 0 else found + 1

    def content_end(self, node: Any) -> int:
        """The end of a node's last character (a block's own mark is after its comments)."""

        if isinstance(node, yaml.CollectionNode) and not node.flow_style and node.value:
            last = node.value[-1]
            return self.content_end(last[1] if isinstance(last, tuple) else last)
        start, end = node.start_mark.index, node.end_mark.index
        return start + len(self.text[start:end].rstrip())

    def lines(self, lines: list[str]) -> str:
        return "".join(line + self.eol for line in lines)

    def commented(self, start: int, end: int) -> bool:
        return any(start <= position < end for position in self.comments)

    # Changes

    def value(self, node: Any, old: Any, new: Any, anchor: int, column: int) -> None:
        """Change the value after ``anchor`` (just past ``:`` or ``-``) of an entry."""

        if same(old, new):
            return
        block = isinstance(node, yaml.CollectionNode) and not node.flow_style
        if block and isinstance(old, dict) and isinstance(new, dict) and old.keys() & new.keys():
            self.mapping(node, old, new)
        elif block and isinstance(old, list) and isinstance(new, list) and new:
            self.sequence(node, old, new)
        else:
            self.replace(node, new, anchor, column, block)

    def replace(self, node: Any, new: Any, anchor: int, column: int, block: bool) -> None:
        text = self.text
        start, end = node.start_mark.index, self.content_end(node)
        stop = self.line_end(end)
        gap = text[anchor:start]
        # The rest of a line that stays behind the new value: blanks and a comment.
        if block and "\n" in gap:
            keep, keep_end = anchor, self.line_end(anchor)
            gap = ""
        elif isinstance(node, yaml.ScalarNode) and node.style in ("|", ">"):
            keep, keep_end = start, self.line_end(start)
            mark = next((at for at in self.comments if keep <= at < keep_end), keep_end)
            keep += len(text[keep:mark].rstrip())
        else:
            keep, keep_end = end, stop
        tail = text[keep:keep_end].rstrip("\r\n")
        # Emptying a list or mapping removes its entries, and their comments with them.
        emptied = isinstance(node, yaml.CollectionNode) and new in ([], {})
        lost = self.commented(anchor, keep) or self.commented(keep_end, stop)
        if "#" in gap or (lost and not emptied):
            raise EditError(_COMMENT)
        gap = gap if gap and "\n" not in gap else " "

        nested = isinstance(new, dict) or (
            isinstance(new, list) and any(isinstance(item, dict | list) for item in new)
        )
        if new and (nested or _literal(new)):
            first, *rest = _after(new, column, "x:")
            written = first.lstrip(" ")[2:] + tail + self.eol + self.lines(rest)
        else:
            # Keep the quoting that was there; an empty value had none to keep.
            style = node.style if isinstance(node, yaml.ScalarNode) and end > start else '"'
            bare = scalar(new, style) if isinstance(new, str) else _inline(new)
            written = gap + bare + tail + self.eol
        self.changes.append((anchor, stop, written))

    def mapping(self, node: Any, old: dict[Any, Any], new: dict[Any, Any]) -> None:
        entries = list(zip(node.value, old.items(), strict=True))
        kept = [entry for entry in entries if entry[1][0] in new]
        if node.flow_style or not kept:
            raise EditError(_REWRITE)
        column = entries[0][0][0].start_mark.column

        for index, ((key_node, value_node), (key, value)) in enumerate(entries):
            if key in new:
                colon = self.text.index(":", key_node.end_mark.index) + 1
                self.value(value_node, value, new[key], colon, column)
                continue
            start = self.line_start(key_node.start_mark.index)
            end = self.line_end(max(self.content_end(value_node), key_node.end_mark.index))
            if self.text[start : key_node.start_mark.index].strip():
                # ``- key: value``: the dash stays and the next entry moves up to it.
                start = key_node.start_mark.index
                below = self.line_end(max(self.content_end(value_node), start))
                end = entries[index + 1][0][0].start_mark.index
                if self.commented(below, end):
                    raise EditError(_COMMENT)
                if entries[index + 1][1][0] not in new:
                    raise EditError(_REWRITE)
            self.changes.append((start, end, ""))

        added = {key: value for key, value in new.items() if key not in old}
        if added:
            (key_node, value_node), _ = kept[-1]
            last = max(self.content_end(value_node), key_node.end_mark.index)
            place = self.line_end(last)
            self.changes.append((place, place, self.lines(_entries(added, column))))

    def sequence(self, node: Any, old: list[Any], new: list[Any]) -> None:
        dashes = [self.dash(item) for item in node.value]
        column = dashes[0] - self.line_start(dashes[0])
        if self.text[self.line_start(dashes[0]) : dashes[0]].strip():
            raise EditError(_REWRITE)
        ends = [
            self.line_end(max(self.content_end(item), dash))
            for item, dash in zip(node.value, dashes, strict=True)
        ]

        def remove(index: int) -> None:
            self.changes.append((self.line_start(dashes[index]), ends[index], ""))

        def insert(before: int, items: list[Any]) -> None:
            place = ends[before - 1] if before else self.line_start(dashes[0])
            lines = [line for item in items for line in _after(item, column, "-")]
            self.changes.append((place, place, self.lines(lines)))

        matcher = SequenceMatcher(None, [*map(_identity, old)], [*map(_identity, new)], False)
        for kind, i1, i2, j1, j2 in matcher.get_opcodes():
            if kind == "equal":
                continue
            shared = min(i2 - i1, j2 - j1)
            for offset in range(shared):
                index = i1 + offset
                item = node.value[index]
                self.value(item, old[index], new[j1 + offset], dashes[index] + 1, column)
            for index in range(i1 + shared, i2):
                remove(index)
            if j1 + shared < j2:
                insert(i1 + shared, new[j1 + shared : j2])

    def dash(self, item: Any) -> int:
        index = item.start_mark.index - 1
        while self.text[index] in " \t\r\n":
            index -= 1
        if self.text[index] != "-":
            raise EditError(_REWRITE)
        return index


def _comments(text: str) -> list[int]:
    """Where the comments start: each ``#`` after a blank that is in no value."""

    spans = []
    for token in yaml.scan(text, Loader=yaml.SafeLoader):
        if isinstance(token, yaml.ScalarToken):
            start, end = token.start_mark.index, token.end_mark.index
            if token.style in ("|", ">"):  # its first line can have a comment
                start = min(end, (text.find("\n", start) + 1) or end)
            spans.append((start, end))
    found = []
    position = 0
    for start, end in [*spans, (len(text), len(text))]:
        for line in re.finditer(r"[^\r\n]+", text[position:start]):
            mark = re.search(r"(?:^|(?<=[ \t]))#", line[0])
            if mark:
                found.append(position + line.start() + mark.start())
        position = max(position, end)
    return found


def _identity(value: Any) -> str:
    if isinstance(value, dict):
        return "{" + ",".join(sorted(f"{k!r}:{_identity(v)}" for k, v in value.items())) + "}"
    if isinstance(value, list):
        return "[" + ",".join(map(_identity, value)) + "]"
    return repr(value)
