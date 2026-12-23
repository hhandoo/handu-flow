"""Helpers for the security QA area (tests/qa/security).

Everything here works in uniquely named databases of the test's World and in pytest's
tmp_path. Nothing builds expected results with handu-flow internals: these helpers only
set up projects, run handu-flow, and read what it produced.
"""

from __future__ import annotations

import configparser
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from hf_qa_helpers import Project, World, close_logger
from pyspark.sql import SparkSession

from handuflow.dataclasses.staging_layer import StagingLayerConfiguration

EVIDENCE_DIR = Path(__file__).resolve().parents[3] / "artifacts" / "enterprise-qa" / "evidence"
EVIDENCE_DIR = EVIDENCE_DIR / "security"

FAKE_SECRET = "HFQA_FAKE_SECRET_7f3a9c51d2"


def record_evidence(name: str, payload: dict[str, Any]) -> None:
    """Write a small JSON evidence file (measurements, observed values)."""
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / f"{name}.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True, default=str), encoding="utf-8"
    )


@dataclass
class RunOutcome:
    result: Any = None
    error: BaseException | None = None


def write_project(project: Project, overrides: dict[str, dict[str, str]] | None = None) -> Path:
    """Write the project, then apply config.ini overrides (section -> key -> value)."""
    root = project.write()
    if overrides:
        config = configparser.ConfigParser(interpolation=None)
        config.read(root / "config.ini", encoding="utf-8")
        for section, values in overrides.items():
            if section != "DEFAULT" and not config.has_section(section):
                config.add_section(section)
            for key, value in values.items():
                config[section][key] = value
        with open(root / "config.ini", "w", encoding="utf-8") as handle:
            config.write(handle)
    return root


def run_project(
    project: Project,
    spark: SparkSession,
    overrides: dict[str, dict[str, str]] | None = None,
) -> RunOutcome:
    """Write and run a project with Orchestrator.run(); capture the result or the error."""
    from handuflow import Orchestrator

    root = write_project(project, overrides)
    outcome = RunOutcome()
    try:
        outcome.result = Orchestrator(spark, str(root)).run()
    except Exception as error:  # noqa: BLE001 - the caller asserts on it
        outcome.error = error
    finally:
        close_logger(project.system_name)
    return outcome


def configure_only(root: Path, spark: SparkSession, system_name: str) -> RunOutcome:
    """Run SystemConfigurator.configure() only (log purge and handler creation)."""
    from handuflow.platform.configurator import SystemConfigurator

    outcome = RunOutcome()
    try:
        configurator = SystemConfigurator(str(root), spark)
        outcome.result = configurator.configure()
    except Exception as error:  # noqa: BLE001 - the caller asserts on it
        outcome.error = error
    finally:
        close_logger(system_name)
    return outcome


def write_minimal_config(
    root: Path,
    *,
    system_name: str,
    staging_db: str,
    logging_overrides: dict[str, str] | None = None,
    default_overrides: dict[str, str] | None = None,
) -> Path:
    """A config.ini and an empty feed_configuration folder (enough for configure())."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "feed_configuration").mkdir(exist_ok=True)
    config = configparser.ConfigParser(interpolation=None)
    config["DEFAULT"] = {"system_name": system_name, "environment": "qa"}
    config["DEFAULT"].update(default_overrides or {})
    config["STAGING_LAYER"] = {
        "catalog": "spark_catalog",
        "namespace_comma_separated": staging_db,
        "table_prefix": "t_stg__",
        "table_suffix": "__qa",
        "format": "delta",
    }
    config["LOGGING"] = {
        "type": "standard",
        "log_directory_name": "logs",
        "log_file_name": "hf_qa",
        "default_log_level": "10",
        "log_retention_days": "7",
    }
    config["LOGGING"].update(logging_overrides or {})
    with open(root / "config.ini", "w", encoding="utf-8") as handle:
        config.write(handle)
    return root


def context_with_staging(
    world: World,
    *,
    table_prefix: str = "t_",
    table_suffix: str = "_s",
    namespace: tuple[str, ...] | None = None,
    storage_path: str | None = None,
) -> Any:
    """A stand-in ConfigurationContext like World.context, with a custom staging layer."""
    return SimpleNamespace(
        run_id="qa-sec-run",
        staging_layer=StagingLayerConfiguration(
            catalog=None,
            namespace=namespace or (world.staging_db,),
            table_prefix=table_prefix,
            table_suffix=table_suffix,
            format="delta",
        ),
        spark_config=SimpleNamespace(spark=world.spark),
        logging=SimpleNamespace(logger=world.logger),
        storage_path=storage_path,
        storage_manager=None,
    )


def all_text_under(root: Path) -> str:
    """Concatenated text of every regular file under root (logs, temp files)."""
    parts: list[str] = []
    for path in sorted(root.rglob("*")):
        if path.is_file() and not path.is_symlink():
            parts.append(path.read_text(encoding="utf-8", errors="replace"))
    return "\n".join(parts)


def mode_of(path: Path) -> int:
    return stat.S_IMODE(os.stat(path).st_mode)


def exception_chain_text(error: BaseException | None) -> str:
    """str() and repr() of an exception and all its causes/contexts (and .cause)."""
    seen: set[int] = set()
    parts: list[str] = []
    stack: list[BaseException | None] = [error]
    while stack:
        current = stack.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        parts.append(str(current))
        parts.append(repr(current))
        stack.extend([current.__cause__, current.__context__, getattr(current, "cause", None)])
    return "\n".join(parts)
