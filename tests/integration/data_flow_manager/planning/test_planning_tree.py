"""Stage 5: the execution tree that shows the plan to the user."""

from __future__ import annotations

import logging
import uuid
from pathlib import Path

import pytest
from hf_planning_helpers import graph

import handuflow.data_flow_manager.load_manager as load_manager_module
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_flow_manager.load_planner import LoadPlanner
from handuflow.platform.configurator import SystemConfigurator

PLANNER = LoadPlanner()

SANDBOX_TREE = """handu-flow load plan
3 feeds → 2 waves

[wave 0]  (1 feed, sequential)  roots
    └── c
    │
    ▼
[wave 1]  (2 feeds, parallel)  after: c
    ├── a  ← c
    └── b  ← c"""


def test_tree_for_the_sandbox_scenario() -> None:
    """
    c first, then a and b in parallel, each pointing at c.
    """
    plan = PLANNER.build_plan(graph({"a": ["c"], "b": ["c"], "c": []}))

    assert PLANNER.format_execution_tree(plan) == SANDBOX_TREE


def test_tree_for_one_feed_uses_singular_words() -> None:
    """
    One feed and one wave are written in the singular.
    """
    plan = PLANNER.build_plan(graph({"a": []}))

    assert PLANNER.format_execution_tree(plan).splitlines()[:2] == [
        "handu-flow load plan",
        "1 feed → 1 wave",
    ]


def test_tree_for_no_feeds() -> None:
    """
    An empty plan says so.
    """
    plan = PLANNER.build_plan([])

    assert PLANNER.format_execution_tree(plan) == "handu-flow load plan\n(no feeds)"


def test_execution_tree_is_written_to_the_run_log(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    dispatch_load() shows the plan; it should be in the run's log file, not only on stdout.
    """
    feed = (
        "feed_meta: {unique_identifier: orders, vacuum_hours: 168}\n"
        "load_details: {type: FULL_LOAD}\n"
        "source: {catalog: null, namespace: [raw], name: orders, format: delta}\n"
        "target: {catalog: null, namespace: [cur], name: orders, format: delta}\n"
        "feed_specs: {primary_key: id}\n"
    )
    system_name = f"HFPlan{uuid.uuid4().hex[:10]}"
    (tmp_path / "config.ini").write_text(
        f"[DEFAULT]\nsystem_name={system_name}\nenvironment=local\n"
        "[STAGING_LAYER]\ncatalog=spark_catalog\nnamespace_comma_separated=staging\n"
        "table_prefix=t_\ntable_suffix=_s\nformat=delta\n"
        "[LOGGING]\ntype=standard\nlog_format=%(message)s\nlog_directory_name=logs\n"
        "log_file_name=hf_log\ndefault_log_level=10\n",
        encoding="utf-8",
    )
    (tmp_path / "feed_configuration" / "orders").mkdir(parents=True)
    (tmp_path / "feed_configuration" / "orders" / "orders.yml").write_text(feed, encoding="utf-8")

    class NoDispatch:
        def __init__(self, context: object) -> None:
            pass

        def dispatch_plan(self, plan: object) -> None:
            pass

    monkeypatch.setattr(load_manager_module, "LoadDispatcher", NoDispatch)
    configurator = SystemConfigurator(str(tmp_path), object())
    context = configurator.configure()
    assert context is not None

    try:
        LoadManager(context).dispatch_load()
        # Log one line so the file exists even when nothing else is logged.
        logging.getLogger(system_name).info("end of run")
        log = next((tmp_path / "logs").rglob("*.log")).read_text(encoding="utf-8")
    finally:
        logger = logging.getLogger(system_name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()

    assert "handu-flow load plan" in log, "the execution tree was printed to stdout only"
