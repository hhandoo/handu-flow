"""Load manifest definitions for handu-flow."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass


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


def unquote_name(value: str) -> str:
    """Return a name part without surrounding blanks and one pair of backticks.

    CONFIGURATION.md: identifiers are normalised, backticks removed. ``"`tgt`"``
    and ``"tgt"`` therefore name the same table. Validation (HF-VALIDATION-106
    and -107) rejects any other backtick; one that is left anyway is escaped by
    ``quote_identifier`` and can never end the quoted identifier early.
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
            self.catalog = unquote_name(self.catalog)
        self.namespace = tuple(
            unquote_name(part) if isinstance(part, str) else part for part in self.namespace
        )
        if isinstance(self.name, str):
            self.name = unquote_name(self.name)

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
