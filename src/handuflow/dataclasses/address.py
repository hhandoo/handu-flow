"""Load manifest definitions for handu-flow."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass

# A table as Spark resolves it: (catalog, namespace, name), all lower case.
TableIdentity = tuple[str, tuple[str, ...], str]

# Formats Spark accepts as the "namespace" of a path-based identifier.
_PATH_FORMATS = frozenset({"delta", "parquet"})


def normalize_catalog(value: object) -> str | None:
    """Return the catalog of a feed address, or None when it has none.

    A missing, null or blank catalog means "no catalog". Anything else must
    be a string. Raises ValueError for any other value.
    """

    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"catalog must be a string, got {type(value).__name__}")
    return value.strip() or None


def normalize_namespace(value: object) -> tuple[str, ...]:
    """Return the namespace of a feed address as a tuple of names.

    A namespace is a non-empty list of non-blank names, for example
    ``[raw, sales]``. A single string is a one-part namespace: ``raw`` means
    ``("raw",)``, never the letters ``("r", "a", "w")``. Raises ValueError for
    anything else.
    """

    if isinstance(value, str):
        parts: list[object] = [value]
    elif isinstance(value, list):
        parts = list(value)  # pyright: ignore[reportUnknownArgumentType]
    else:
        raise ValueError("namespace must be a name or a list of names")

    if not parts:
        raise ValueError("namespace must not be empty")

    names: list[str] = []
    for part in parts:
        if not isinstance(part, str) or not part.strip():
            raise ValueError("every namespace part must be a non-blank string")
        names.append(part.strip())

    return tuple(names)


def unquote_name(part: str) -> str:
    """Return one name part without surrounding blanks and backticks, in lower case.

    One pair of backticks around the part is removed. Raises ValueError when a
    backtick remains (it would end a quoted identifier early) or nothing does.
    """

    text = part.strip()
    if len(text) >= 2 and text[0] == "`" and text[-1] == "`":
        text = text[1:-1]
    if "`" in text or not text.strip():
        raise ValueError("a name part must not contain a backtick")
    return text.lower()


def table_identity(
    catalog: object,
    namespace: object,
    name: str,
    *,
    current_catalog: str,
    known_catalogs: Iterable[str] = (),
) -> TableIdentity:
    """Return the table a feed address names, as Spark resolves it.

    Blanks around names are ignored and one pair of backticks around a name is
    removed; any other backtick is rejected. Names compare case-insensitively,
    so every part of the result is lower case. A missing or blank catalog is
    ``current_catalog``, and a namespace whose first part is one of
    ``known_catalogs`` (``[spark_catalog, sales]`` with no catalog) names that
    catalog. Raises ValueError for an invalid catalog, namespace or name.

    Path-based identifiers (``delta.`/path```) and names are not merged: the
    same table addressed both ways has two identities.
    """

    normalized_catalog = normalize_catalog(catalog)
    parts = [
        unquote_name(part)
        for part in (
            *((normalized_catalog,) if normalized_catalog is not None else ()),
            *normalize_namespace(namespace),
            name,
        )
    ]
    table = parts.pop()
    known = {entry.lower() for entry in known_catalogs}
    if normalized_catalog is not None:
        return parts[0], tuple(parts[1:]), table
    if len(parts) > 1 and parts[0] in known:
        return parts[0], tuple(parts[1:]), table
    return current_catalog.lower(), tuple(parts), table


def split_table_identifier(identifier: str) -> tuple[str, ...]:
    """Split a dotted table identifier into its name parts.

    Dots inside backticks do not split, and a doubled backtick inside a quoted
    part is one backtick, as in Spark SQL: ``"`a.b`.c"`` is ``("a.b", "c")``.
    The parts keep their case. Raises ValueError for an empty part or an
    unclosed backtick.
    """

    parts: list[str] = []
    current: list[str] = []
    quoted = False
    was_quoted = False
    index = 0
    while index < len(identifier):
        character = identifier[index]
        if quoted:
            if character == "`":
                if identifier[index + 1 : index + 2] == "`":
                    current.append("`")
                    index += 2
                    continue
                quoted = False
            else:
                current.append(character)
        elif character == "`":
            if "".join(current).strip():
                raise ValueError(f"a backtick inside a name: {identifier!r}")
            current = []
            quoted = was_quoted = True
        elif character == ".":
            parts.append(_finish_part(current, was_quoted, identifier))
            current, was_quoted = [], False
        else:
            if was_quoted and not character.isspace():
                raise ValueError(f"text after a quoted name: {identifier!r}")
            current.append(character)
        index += 1
    if quoted:
        raise ValueError(f"unclosed backtick: {identifier!r}")
    parts.append(_finish_part(current, was_quoted, identifier))
    return tuple(parts)


def _finish_part(current: list[str], was_quoted: bool, identifier: str) -> str:
    text = "".join(current)
    if not was_quoted:
        text = text.strip()
    if not text:
        raise ValueError(f"empty name part: {identifier!r}")
    return text


def identifier_identity(
    identifier: str,
    *,
    current_catalog: str,
    known_catalogs: Iterable[str] = (),
) -> TableIdentity:
    """Return the identity of a dotted table identifier, as ``table_identity`` does.

    ``Address.table_identifier`` and a hand-written ``sales.orders`` therefore
    map to the same identity when they name the same table. A one-part name has
    no namespace part and keeps an empty namespace. A path-based identifier
    (``delta.`/data/orders```) keeps the case of its path.
    """

    parts = split_table_identifier(identifier)
    if len(parts) == 2 and parts[0].lower() in _PATH_FORMATS and "/" in parts[1]:
        # A path-based table (delta.`/data/orders`): paths are case-sensitive.
        return current_catalog.lower(), (parts[0].lower(),), parts[1]
    if len(parts) == 1:
        return current_catalog.lower(), (), parts[0].lower()
    first, *rest = (part.lower() for part in parts)
    known = {entry.lower() for entry in known_catalogs}
    if len(parts) > 2 and first in known:
        return first, tuple(rest[:-1]), rest[-1]
    return current_catalog.lower(), (first, *rest[:-1]), rest[-1]


def strip_name_quotes(value: str) -> str:
    """Return a name part without surrounding blanks and one pair of backticks.

    CONFIGURATION.md: identifiers are normalised, backticks removed. ``"`tgt`"``
    and ``"tgt"`` therefore name the same table. Validation (HF-VALIDATION-106
    and -107) rejects any other backtick; one that is left anyway is escaped by
    ``quote_identifier`` and can never end the quoted identifier early.

    Unlike ``unquote_name`` (target identity), this keeps the case and never
    raises: it is used where an address is built, and ``table_identifier``
    stays parsable by ``split_table_identifier`` whatever is left.
    """

    text = value.strip()
    if len(text) >= 2 and text[0] == "`" and text[-1] == "`":
        text = text[1:-1]
    return text


def quote_identifier(part: str) -> str:
    """Return one identifier part back-quoted, inner backticks doubled (Spark SQL rule)."""

    return "`" + part.replace("`", "``") + "`"


def _readable(part: str) -> str:
    return "".join(
        character if character.isascii() and character.isalnum() else "_"
        for character in part.lower()
    )


@dataclass(slots=True)
class Address:
    catalog: str | None
    namespace: tuple[str, ...]
    name: str
    format: str

    def __post_init__(self) -> None:
        # Normalise as documented (backticks removed) wherever an address is built,
        # so the load, the checks and the staging name all use the same names.
        if isinstance(self.catalog, str):
            self.catalog = strip_name_quotes(self.catalog)
        self.namespace = tuple(
            strip_name_quotes(part) if isinstance(part, str) else part for part in self.namespace
        )
        if isinstance(self.name, str):
            self.name = strip_name_quotes(self.name)

    @property
    def identifier_names(self) -> tuple[str, ...]:
        """Return the individual names of the fully qualified identifier."""

        names: tuple[str, ...] = ()

        if self.catalog is not None:
            names += (self.catalog,)

        names += self.namespace
        names += (self.name,)

        return names

    @property
    def namespace_str(self) -> str:
        """Return the identifier-safe token that names this target's staging table.

        The staging table is ``<table_prefix><token>__<name><table_suffix>``
        (see ``StagingLayerConfiguration.get_table_identifier``). The token is
        ``<readable>_<hash>``:

        - ``readable``: the namespace parts, lower-cased, every character that is
          not an ASCII letter or digit replaced by ``_``, joined by ``_``; runs of
          ``_`` are collapsed and leading or trailing ``_`` removed, so it never
          contains ``__`` (only a hint for people, it is not unique);
        - ``hash``: 16 hex digits of the SHA-256 of the exact catalog, namespace
          parts and table name.

        The first ``__`` of ``<token>__<name>`` always ends the hash, so equal
        staging names (compared case-insensitively, as the metastore does) mean
        equal hashes, and so the same target: two different targets never share a
        staging table (QA defect C56). The token only contains ``[a-z0-9_]``.
        """

        readable = re.sub(r"_+", "_", "_".join(_readable(part) for part in self.namespace))
        readable = readable.strip("_")
        key = json.dumps([self.catalog, list(self.namespace), self.name])
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
        return f"{readable}_{digest}"

    @property
    def namespace_identifier(self) -> str:
        """Return the fully qualified namespace identifier, catalog included."""

        names: tuple[str, ...] = self.identifier_names[:-1]
        return ".".join(quote_identifier(part) for part in names)

    @property
    def table_identifier(self) -> str:
        """Return the fully qualified table identifier."""

        return ".".join(quote_identifier(part) for part in self.identifier_names)
