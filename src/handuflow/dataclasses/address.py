"""Load manifest definitions for HanduFLOW."""

from __future__ import annotations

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


@dataclass(slots=True)
class Address:
    catalog: str | None
    namespace: tuple[str, ...]
    name: str
    format: str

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
        """Return the namespace as a dot-separated string."""

        return "".join(
            character
            for part in self.namespace
            for character in part
            if character.isalnum()
        )

    @property
    def namespace_identifier(self) -> str:
        """Return the fully qualified table identifier."""
        return ".".join(f"`{part}`" for part in self.namespace)

    @property
    def table_identifier(self) -> str:
        """Return the fully qualified table identifier."""

        return ".".join(f"`{part}`" for part in self.identifier_names)
