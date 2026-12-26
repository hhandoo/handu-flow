"""A project whose runs are restored, and what its tables hold."""

from __future__ import annotations

import configparser
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from hf_qa_helpers import Project, World, feed_yaml

from handuflow import Orchestrator

BUSINESS = {
    "type": "struct",
    "fields": [
        {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
        {"name": "x", "type": "string", "nullable": True, "metadata": {}},
    ],
}


@dataclass
class RestoreProject(Project):
    world: World = None  # type: ignore[assignment]
    environment: str = "qa"
    settings: dict[str, dict[str, str]] = field(default_factory=dict)

    def write(self) -> Path:
        root = super().write()
        config = configparser.ConfigParser(interpolation=None)
        config.read(root / "config.ini", encoding="utf-8")
        config["DEFAULT"]["environment"] = self.environment
        for section, values in self.settings.items():
            config[section] = values
        with open(root / "config.ini", "w", encoding="utf-8") as handle:
            config.write(handle)
        return root

    def feed(self, name: str, load_type: str, source: str | None = None, **options: Any) -> None:
        """A feed ``name`` into the target ``name``: from the source table ``src``, or from the
        target of the feed ``source``."""

        namespace = self.world.source_db if source is None else self.world.target_db
        if source is not None:
            options |= {"depends_on": [source], "enforce_schema": BUSINESS}
        self.add_feed(
            f"{name}.yml",
            feed_yaml(
                name, load_type, (namespace, source or "src"), (self.world.target_db, name),
                **options,
            ),
        )  # fmt: skip

    @property
    def names(self) -> list[str]:
        return [feed["target"]["name"] for feed in self.feeds.values()]

    @property
    def flow(self) -> Orchestrator:
        self.write()
        return Orchestrator(self.world.spark, str(self.root))

    def loaded(self) -> str:
        """Run the project; the id of its restore point."""

        result = self.flow.run()
        assert result.success, result
        assert result.restore_point_id is not None, self.log_text()[-3000:]
        return result.restore_point_id

    def tables(self) -> dict[str, tuple[Any, ...]]:
        """Everything a restore must bring back: rows, schema, progress, partitioning, id."""

        return {name: table_content(self.world, name) for name in self.names}

    def rows(self, name: str) -> list[tuple[Any, ...]]:
        """The business rows of a target; of SCD_TYPE_2 the current ones."""

        frame = self.world.spark.table(self.world.tgt(name))
        if "__x_is_current" in frame.columns:
            frame = frame.where("__x_is_current")
        return sorted(tuple(row) for row in frame.select("id", "x").collect())


def table_content(world: World, name: str) -> tuple[Any, ...]:
    target = world.tgt(name)
    detail = world.spark.sql(f"DESCRIBE DETAIL {target}").first()
    assert detail is not None
    own = {k: v for k, v in (detail["properties"] or {}).items() if k.startswith("handuflow.")}
    frame = world.spark.table(target)
    rows = sorted(str(row.asDict()) for row in frame.collect())
    return rows, frame.schema.json(), own, list(detail["partitionColumns"]), detail["id"]


def change_source(world: World) -> None:
    """An update, a delete and an insert."""

    source = world.src()
    world.sql(f"UPDATE {source} SET x = 'changed' WHERE id = 1")
    world.sql(f"DELETE FROM {source} WHERE id = 2")
    world.sql(f"INSERT INTO {source} VALUES (9, 'new')")
