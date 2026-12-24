from __future__ import annotations

from dataclasses import dataclass

from .address import quote_identifier, strip_name_quotes


@dataclass(frozen=True, slots=True)
class StagingLayerConfiguration:
    catalog: str | None
    namespace: tuple[str, ...]
    table_prefix: str
    table_suffix: str
    format: str

    def __post_init__(self) -> None:
        # Identifiers are normalised as documented (backticks removed), like Address.
        if isinstance(self.catalog, str):
            object.__setattr__(self, "catalog", strip_name_quotes(self.catalog))
        object.__setattr__(
            self,
            "namespace",
            tuple(
                strip_name_quotes(part) if isinstance(part, str) else part
                for part in self.namespace
            ),
        )

    @property
    def staging_layer_namespace(self) -> str:
        """Return the fully qualified staging namespace identifier."""

        parts: tuple[str, ...] = ()

        if self.catalog is not None:
            parts += (self.catalog,)

        parts += self.namespace
        return ".".join(quote_identifier(part) for part in parts)

    def get_table_identifier(
        self,
        current_table_schema_str: str,
        current_table_name: str,
    ) -> str:
        """Return the fully qualified staging table identifier.

        The table name is ``<table_prefix><current_table_schema_str>__
        <current_table_name><table_suffix>``, quoted as one identifier: a backtick
        in any of them is escaped, so it can never end the identifier early and
        change the statement. Load strategies pass ``Address.namespace_str`` of the
        target, which makes the name unique per target.
        """

        table_name = "".join(
            (
                self.table_prefix,
                current_table_schema_str,
                "__",
                current_table_name,
                self.table_suffix,
            )
        )
        return f"{self.staging_layer_namespace}.{quote_identifier(table_name)}"
