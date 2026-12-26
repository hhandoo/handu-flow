"""Data quality inside Orchestrator.run(): gates, RunResult and what tables change.

Contract:
- README.md "Data quality checks": "A failed PRE_LOAD check stops the run before any
  load. A failed POST_LOAD check fails the run after the loads."
- docs/ARCHITECTURE.md "Run lifecycle": "3. Pre-load DQ DataQualityManager.run("PRE_LOAD")
  on the sources. Any failed check -> RunResult(success=False, stage=PRE_LOAD_CHECKS)";
  "8. Post-load DQ ... on the targets. Any failed check -> RunResult(success=False,
  stage=POST_LOAD_CHECKS); otherwise RunResult(success=True, stage=COMPLETED)".
- docs/API_REFERENCE.md: "Validation and data quality failures are returned as
  RunResult(success=False, ...)"; RunResult.run_id is the run's UUID4.
- docs/CONFIGURATION.md "data_quality_checks": groups run on the feed's source (PRE_LOAD,
  before any feed loads) or its target (POST_LOAD, after all feeds loaded). "A PRE_LOAD
  group whose source is another feed's target needs that table to exist before the run,
  so use POST_LOAD for such feeds."
- RunResult.reason texts (orchestrator.py): "[n] pre-load data quality check(s) failed,
  nothing was loaded." / "[n] post-load data quality check(s) failed, the loads are not
  undone."
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import pytest
from hf_qa_dq_support import (
    DQProject,
    DQSpy,
    assert_result,
    by_group,
    capture,
    check,
    expected_pass,
    failing_blank,
    failing_null,
    group,
    table_exists,
    tables_in,
)
from hf_qa_helpers import (
    World,
    assert_same_rows,
    business_columns,
    feed_yaml,
    history_operations,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)

from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_quality import DataQualityError
from handuflow.orchestrator.run_result import RunStage

SCHEMA = "id INT, name STRING, amount INT"


def _feed(
    world: World,
    feed_id: str,
    load_type: str,
    source: str,
    target: str,
    groups: list[dict],
    **specs: Any,
) -> dict:
    return feed_yaml(
        feed_id,
        load_type,
        (world.source_db, source),
        (world.target_db, target),
        checks=groups,
        **specs,
    )


LEASE_METADATA_PREFIX = "handuflow:lease:"


def _data_history(spark: Any, table: str) -> list[tuple[int, str]]:
    """The table's commits without the lease's acquire/release commits.

    Every run writes an acquire and a release commit to each target, also a run that
    stops at PRE_LOAD or loads nothing (design C30/C18 section 6: they change no row).
    Every other commit counts.
    """
    return sorted(
        (int(r["version"]), r["operation"])
        for r in spark.sql(f"DESCRIBE HISTORY {table}").collect()
        if not str(r["userMetadata"] or "").startswith(LEASE_METADATA_PREFIX)
    )


def _data_version(spark: Any, table: str) -> int:
    """The version of the table's last commit that is not a lease commit."""
    return _data_history(spark, table)[-1][0]


def _state(world: World, tables: list[str]) -> dict[str, Any]:
    """Everything a run could change on these tables: rows, version, history, properties."""
    spark = world.spark
    state: dict[str, Any] = {}
    for table in tables:
        if not table_exists(spark, table):
            state[table] = None
            continue
        rows = table_rows(spark, table)
        state[table] = {
            "version": _data_version(spark, table),
            "history": _data_history(spark, table),
            "rows": sorted(map(repr, rows)),
            "properties": sorted(
                (r["key"], r["value"]) for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
            ),
        }
    return state


def _staging_tables(world: World) -> list[str]:
    return [f"{world.staging_db}.{t}" for t in tables_in(world.spark, world.staging_db)]


# ------------------------------------------------------------------------------ PRE_LOAD gate


def test_failed_pre_load_check_on_a_first_run_creates_no_table(
    world: World, project: DQProject, dq_spy: DQSpy
) -> None:
    """README: "A failed PRE_LOAD check stops the run before any load"; ARCHITECTURE.md
    step 3 -> RunResult(success=False, stage=PRE_LOAD_CHECKS); API_REFERENCE: run_id is
    the run's UUID4. Two feeds, one clean and one with a NULL key: neither target, nor
    any staging table, nor the target namespace is created; sources are unchanged."""
    world.create_source(SCHEMA, [(1, "a", 1), (2, "b", 2)], name="s1")
    world.create_source(SCHEMA, [(1, "a", 1), (None, "b", 2)], name="s2")
    project.add_feed(
        "a/f1.yml",
        _feed(world, "f1", "FULL_LOAD", "s1", "t1", [group("f1_ids", "id", [check("null_check")])]),
    )
    project.add_feed(
        "b/f2.yml",
        _feed(
            world, "f2", "APPEND_LOAD", "s2", "t2", [group("f2_ids", "id", [check("null_check")])]
        ),
    )
    sources = [world.src("s1"), world.src("s2")]
    before = _state(world, sources)

    result = project.run(world.spark)

    pre = by_group(dq_spy.results("PRE_LOAD"))
    expected_failed = [
        name
        for name, src in (("f1_ids", "s1"), ("f2_ids", "s2"))
        if failing_null(r["id"] for r in snapshot(world.spark, world.src(src)))
    ]
    assert expected_failed == ["f2_ids"]
    assert sorted(n for n, r in pre.items() if not r.is_passed) == expected_failed
    assert result.success is False and result.stage == RunStage.PRE_LOAD_CHECKS, result
    assert result.reason == "[1] pre-load data quality check(s) failed, nothing was loaded."
    assert uuid.UUID(result.run_id).version == 4
    assert [c[0] for c in dq_spy.calls] == ["PRE_LOAD"], "POST_LOAD must not run"
    assert not world.spark.catalog.databaseExists(world.target_db)
    assert tables_in(world.spark, world.staging_db) == []
    assert _state(world, sources) == before


def test_failed_pre_load_checks_on_a_rerun_leave_every_table_untouched(
    world: World, project: DQProject, dq_spy: DQSpy
) -> None:
    """README: "A failed PRE_LOAD check stops the run before any load". After a good first
    run of three feeds (FULL_LOAD, APPEND_LOAD, INCREMENTAL_CDC), every source changes and
    two of them break a PRE_LOAD check. The second run returns PRE_LOAD_CHECKS with the
    number of failed checks ([2], computed independently), and no target, staging or
    source table changes: same rows, Delta version, history and properties."""
    for name in ("s1", "s2", "s3"):
        world.create_source(SCHEMA, [(1, "a", 10), (2, "b", 20)], name=name)
    in_range = check("range_check", range={"from_inc": 0, "to_exc": 100})
    project.add_feed(
        "f1.yml",
        _feed(world, "f1", "FULL_LOAD", "s1", "t1", [group("f1_ids", "id", [check("null_check")])]),
    )
    project.add_feed(
        "f2.yml",
        _feed(
            world,
            "f2",
            "APPEND_LOAD",
            "s2",
            "t2",
            [group("f2_names", "name", [check("not_blank_check")])],
        ),
    )
    project.add_feed(
        "f3.yml",
        _feed(
            world, "f3", "INCREMENTAL_CDC", "s3", "t3", [group("f3_amount", "amount", [in_range])]
        ),
    )
    first = project.run(world.spark)
    assert first.success, first
    targets = [world.tgt("t1"), world.tgt("t2"), world.tgt("t3")]
    sources = [world.src("s1"), world.src("s2"), world.src("s3")]

    world.insert(SCHEMA, [(None, "c", 30)], name="s1")  # breaks f1_ids
    world.insert(SCHEMA, [(3, "c", 30)], name="s2")  # still fine
    world.insert(SCHEMA, [(3, "c", 500)], name="s3")  # breaks f3_amount
    tables = targets + sources + _staging_tables(world)
    before = _state(world, tables)
    dq_spy.calls.clear()

    second = project.run(world.spark)

    s1 = snapshot(world.spark, world.src("s1"))
    s2 = snapshot(world.spark, world.src("s2"))
    s3 = snapshot(world.spark, world.src("s3"))
    expected_failures = sum(
        [
            failing_null(r["id"] for r in s1) > 0,
            failing_blank(r["name"] for r in s2) > 0,
            sum(1 for r in s3 if not 0 <= r["amount"] < 100) > 0,
        ]
    )
    assert expected_failures == 2
    assert (second.success, second.stage) == (False, RunStage.PRE_LOAD_CHECKS), second
    assert second.reason == (
        f"[{expected_failures}] pre-load data quality check(s) failed, nothing was loaded."
    )
    assert second.run_id != first.run_id
    assert _state(world, tables) == before
    assert _staging_tables(world) == [t for t in tables if t.startswith(world.staging_db)]


# ------------------------------------------------------------------------------ POST_LOAD


def test_failed_post_load_check_keeps_the_committed_load_and_is_reported(
    world: World, project: DQProject, dq_spy: DQSpy
) -> None:
    """README: "A failed POST_LOAD check fails the run after the loads"; ARCHITECTURE.md
    step 8 -> RunResult(success=False, stage=POST_LOAD_CHECKS); reason "... the loads are
    not undone." The target keeps the load: rows equal the source snapshot at V, carry
    this run's __x_run_id and handuflow.sourceVersion = V. A re-run with an unchanged
    source does not commit to the target and reports the same failure; once the source
    is fixed the next run completes."""
    world.create_source(SCHEMA, [(1, "a", 1), (2, "", 2), (3, "c", 3)])
    project.add_feed(
        "f.yml",
        _feed(
            world,
            "fp",
            "FULL_LOAD",
            "src",
            "tgt",
            [group("names_post", "name", [check("not_blank_check")], run_type="POST_LOAD")],
        ),
    )
    v = latest_version(world.spark, world.src())

    first = project.run(world.spark)

    assert (first.success, first.stage) == (False, RunStage.POST_LOAD_CHECKS), first
    assert first.reason == "[1] post-load data quality check(s) failed, the loads are not undone."
    target = table_rows(world.spark, world.tgt())
    assert_same_rows(snapshot(world.spark, world.src(), v), target, business_columns(target[0]))
    assert {r["__x_run_id"] for r in target} == {first.run_id}
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    (post,) = dq_spy.results("POST_LOAD")
    assert_result(
        post,
        total=3,
        failed=failing_blank(r["name"] for r in target),
        run_type="POST_LOAD",
        table_contains=world.target_db,
    )
    target_version = _data_version(world.spark, world.tgt())

    second = project.run(world.spark)

    assert (second.success, second.stage) == (False, RunStage.POST_LOAD_CHECKS), second
    # The re-run writes only its lease acquire/release commits to the target.
    assert _data_version(world.spark, world.tgt()) == target_version

    world.sql(f"UPDATE {world.src()} SET name = 'b' WHERE id = 2")
    third = project.run(world.spark)

    assert (third.success, third.stage) == (True, RunStage.COMPLETED), third
    fixed = table_rows(world.spark, world.tgt())
    assert_same_rows(snapshot(world.spark, world.src()), fixed, business_columns(fixed[0]))


def test_pre_load_reads_the_source_and_post_load_reads_the_target(
    world: World, project: DQProject, dq_spy: DQSpy
) -> None:
    """CONFIGURATION.md: groups run on the feed's source (PRE_LOAD) or its target
    (POST_LOAD) (the 1.0.1 fix). A FULL_LOAD with custom_selection keeps only rows with
    a name and drops column `note`: PRE_LOAD groups on `name` and `note` (a source-only
    column) see the 4 source rows; POST_LOAD groups on `name` and `__x_run_id` (a
    target-only column) see the 3 target rows."""
    world.create_source(
        "id INT, name STRING, note STRING",
        [(1, "a", "x"), (2, None, "y"), (3, "c", None), (4, "d", "z")],
    )
    project.files["sql/selection.sql"] = (
        f"SELECT id, name FROM {world.src()} WHERE name IS NOT NULL"
    )
    groups = [
        group("pre_name", "name", [check("null_check", threshold=0.25)]),
        group("pre_note", "note", [check("null_check", threshold=0.25)]),
        group("post_name", "name", [check("null_check")], run_type="POST_LOAD"),
        group("post_run_id", "__x_run_id", [check("null_check")], run_type="POST_LOAD"),
    ]
    project.add_feed(
        "f.yml",
        _feed(
            world,
            "fsel",
            "FULL_LOAD",
            "src",
            "tgt",
            groups,
            custom_selection={"enabled": True, "sql_file": "sql/selection.sql"},
        ),
    )

    result = project.run(world.spark)

    assert (result.success, result.stage) == (True, RunStage.COMPLETED), result
    source = snapshot(world.spark, world.src())
    target = table_rows(world.spark, world.tgt())
    pre = by_group(dq_spy.results("PRE_LOAD"))
    post = by_group(dq_spy.results("POST_LOAD"))
    assert sorted(pre) == ["pre_name", "pre_note"] and sorted(post) == ["post_name", "post_run_id"]
    assert_result(
        pre["pre_name"],
        total=len(source),
        failed=failing_null(r["name"] for r in source),
        threshold=0.25,
        table_contains=world.source_db,
    )
    assert_result(
        pre["pre_note"],
        total=len(source),
        failed=failing_null(r["note"] for r in source),
        threshold=0.25,
        table_contains=world.source_db,
    )
    assert_result(post["post_name"], total=len(target), failed=0, table_contains=world.target_db)
    assert_result(
        post["post_run_id"], total=len(target), failed=failing_null(r["__x_run_id"] for r in target)
    )
    assert (len(source), len(target)) == (4, 3)


# ------------------------------------------------------------------------------ dependencies


def _chain(world: World, project: DQProject, b_groups: list[dict]) -> None:
    """Feed a: s_a -> t_a. Feed b: depends_on a, source declared as a's target t_a, rows
    selected with custom_selection (only business columns), PRE/POST groups b_groups."""
    project.add_feed(
        "a.yml",
        _feed(world, "a", "FULL_LOAD", "s_a", "t_a", [group("a_ids", "id", [check("null_check")])]),
    )
    project.files["sql/b.sql"] = f"SELECT id, name, amount FROM {world.tgt('t_a')}"
    b = feed_yaml(
        "b",
        "FULL_LOAD",
        (world.target_db, "t_a"),
        (world.target_db, "t_b"),
        checks=b_groups,
        depends_on=["a"],
        custom_selection={"enabled": True, "sql_file": "sql/b.sql"},
    )
    project.add_feed("b.yml", b)


def test_pre_load_check_on_another_feeds_missing_target_changes_nothing(
    world: World, project: DQProject
) -> None:
    """CONFIGURATION.md: "A PRE_LOAD group whose source is another feed's target needs that
    table to exist before the run". On the first run t_a does not exist: the run stops at
    PRE_LOAD (DataQualityError TABLE_NOT_FOUND, HF-DATA-QUALITY-010, or a PRE_LOAD_CHECKS
    RunResult) and neither a's nor b's target is created."""
    world.create_source(SCHEMA, [(1, "a", 1)], name="s_a")
    _chain(world, project, [group("b_names", "name", [check("null_check")])])

    outcome = capture(lambda: project.run(world.spark))

    stopped = (
        isinstance(outcome.error, DataQualityError) and outcome.error.code == "HF-DATA-QUALITY-010"
    ) or (
        outcome.error is None
        and (outcome.value.success, outcome.value.stage) == (False, RunStage.PRE_LOAD_CHECKS)
    )
    assert stopped, outcome.describe()[:300]
    assert not table_exists(world.spark, world.tgt("t_a"))
    assert not table_exists(world.spark, world.tgt("t_b"))


def test_pre_load_check_on_another_feeds_target_sees_it_before_the_run(
    world: World, project: DQProject, tmp_path: Path, dq_spy: DQSpy
) -> None:
    """CONFIGURATION.md: PRE_LOAD runs "before any feed loads", so a PRE_LOAD group on
    another feed's target checks that table as it was before the run ("use POST_LOAD for
    such feeds"). a's new source row has a NULL name: b's PRE_LOAD check passes on t_a's
    pre-run version (total = its rows), the loads run, and b's POST_LOAD check on t_b
    catches the NULL: RunResult POST_LOAD_CHECKS, t_b holds the NULL row (not undone)."""
    world.create_source(SCHEMA, [(1, "a", 1), (2, "b", 2)], name="s_a")
    only_a = DQProject(tmp_path / "only_a", staging_db=world.staging_db)
    only_a.add_feed(
        "a.yml",
        _feed(world, "a", "FULL_LOAD", "s_a", "t_a", [group("a_ids", "id", [check("null_check")])]),
    )
    assert only_a.run(world.spark).success
    t_a_before = snapshot(world.spark, world.tgt("t_a"))
    world.insert(SCHEMA, [(3, None, 3)], name="s_a")
    _chain(
        world,
        project,
        [
            group("b_names_pre", "name", [check("null_check")]),
            group("b_names_post", "name", [check("null_check")], run_type="POST_LOAD"),
        ],
    )
    dq_spy.calls.clear()

    result = project.run(world.spark)

    pre = by_group(dq_spy.results("PRE_LOAD"))
    assert_result(
        pre["b_names_pre"],
        total=len(t_a_before),
        failed=failing_null(r["name"] for r in t_a_before),
    )
    t_b = table_rows(world.spark, world.tgt("t_b"))
    assert_same_rows(snapshot(world.spark, world.src("s_a")), t_b, ["id", "name", "amount"])
    assert (result.success, result.stage) == (False, RunStage.POST_LOAD_CHECKS), result


# ------------------------------------------------------------------------------ C18


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "APPEND_LOAD"])
def test_rows_committed_after_the_pre_load_checks_are_not_loaded_unchecked(
    load_type: str,
    world: World,
    project: DQProject,
    dq_spy: DQSpy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """QA-DEFECT C18. README: "A failed PRE_LOAD check stops the run before any load";
    ARCHITECTURE.md: PRE_LOAD checks run "on the sources" before the loads. Invariant, not
    stated in docs: a run that reports success loaded data that passed its PRE_LOAD
    checks (the checked version is the loaded version, or the run fails).

    A writer commits a row with a NULL id to the source exactly between the PRE_LOAD stage
    and the load stage (LoadManager.dispatch_load is wrapped). The PRE_LOAD null_check
    passed on version V0; the load pins V1 and loads the NULL id.
    """
    world.create_source(SCHEMA, [(1, "a", 1), (2, "b", 2), (3, "c", 3)])
    project.add_feed(
        "f.yml",
        _feed(world, "race", load_type, "src", "tgt", [group("ids", "id", [check("null_check")])]),
    )
    checked_version = latest_version(world.spark, world.src())
    original = LoadManager.dispatch_load
    injected: list[int] = []

    def dispatch_after_a_concurrent_commit(self: LoadManager) -> Any:
        world.insert(SCHEMA, [(None, "late", 4)])
        injected.append(latest_version(world.spark, world.src()))
        return original(self)

    monkeypatch.setattr(LoadManager, "dispatch_load", dispatch_after_a_concurrent_commit)

    result = project.run(world.spark)

    (pre,) = dq_spy.results("PRE_LOAD")
    assert_result(pre, total=3, failed=0)  # the check passed on V0
    assert injected == [checked_version + 1]
    loaded = table_rows(world.spark, world.tgt()) if table_exists(world.spark, world.tgt()) else []
    null_ids = [r for r in loaded if r["id"] is None]
    assert not (result.success and null_ids), (
        f"run reported {result.stage} after loading {len(null_ids)} row(s) with a NULL id "
        f"that the PRE_LOAD null_check never saw (checked V{checked_version}, loaded "
        f"V{table_property(world.spark, world.tgt(), 'handuflow.sourceVersion')})"
    )


# ------------------------------------------------------------------------------ C21


def test_emptied_source_passes_pre_load_and_full_load_empties_the_target(
    world: World, project: DQProject, dq_spy: DQSpy
) -> None:
    """QA-REFUTES C21 (as a code defect; doc gap). README: "without [a threshold], any
    failing row fails the check" - an empty source has none, so PRE_LOAD passes;
    docs/load-types.md FULL_LOAD: the target is replaced by the source snapshot, so the
    target becomes empty in one overwrite commit and the run completes. That DQ cannot
    catch a truncated source (no row-count check) is not stated in the docs."""
    world.create_source(SCHEMA, [(1, "a", 1), (2, "b", 2), (3, "c", 3)])
    project.add_feed(
        "f.yml",
        _feed(world, "fe", "FULL_LOAD", "src", "tgt", [group("ids", "id", [check("null_check")])]),
    )
    assert project.run(world.spark).success
    commits_before = history_operations(world.spark, world.tgt())
    world.sql(f"DELETE FROM {world.src()}")
    dq_spy.calls.clear()

    result = project.run(world.spark)

    assert (result.success, result.stage) == (True, RunStage.COMPLETED), result
    (pre,) = dq_spy.results("PRE_LOAD")
    assert (pre.total_rows, pre.failed_rows, pre.is_passed) == (0, 0, True)
    assert snapshot(world.spark, world.src()) == []
    assert table_rows(world.spark, world.tgt()) == []
    new_commits = history_operations(world.spark, world.tgt())[len(commits_before) :]
    assert any(
        op in {"CREATE OR REPLACE TABLE AS SELECT", "WRITE", "REPLACE TABLE AS SELECT"}
        for _, op in new_commits
    ), new_commits


def test_run_result_counts_every_failed_pre_load_check_of_every_type(
    world: World, project: DQProject, dq_spy: DQSpy
) -> None:
    """ARCHITECTURE.md step 3: any failed check -> RunResult(success=False,
    stage=PRE_LOAD_CHECKS); reason "[n] pre-load data quality check(s) failed, nothing was
    loaded." with n = the number of failed checks. One group per check type, some passing
    and some failing; the oracle decides each from the source snapshot."""
    rows = [(1, "a", 5), (2, " ", 50), (2, "c", 7), (None, "d", 8), (5, "e", 9)]
    world.create_source(SCHEMA, rows)
    src = world.src()
    plan = {
        "t_null": ("id", check("null_check")),  # 1/5 -> fails
        "t_null_tol": ("id", check("null_check", threshold=0.2)),  # 1/5 = 0.2 -> passes
        "t_blank": ("name", check("not_blank_check")),  # 1 -> fails
        "t_dup": ("id", check("duplicate_check", threshold=0.39)),  # 2/5 -> fails
        "t_range": (
            "amount",
            check("range_check", range={"from_inc": 0, "to_exc": 10}),
        ),  # 50 fails
        "t_range_tol": (
            "amount",
            check("range_check", range={"from_inc": 0, "to_exc": 10}, threshold=0.2),
        ),  # passes
        "t_custom": (
            "amount",
            check(
                "custom_check",
                sql_query_full_dataset=f"SELECT * FROM {src}",
                sql_query_fail_dataset=f"SELECT * FROM {src} WHERE amount > 100",
            ),
        ),  # 0 -> passes
    }
    project.add_feed(
        "f.yml",
        _feed(
            world,
            "fall",
            "FULL_LOAD",
            "src",
            "tgt",
            [group(name, column, [c]) for name, (column, c) in plan.items()],
        ),
    )

    result = project.run(world.spark)

    source = snapshot(world.spark, src)
    ids = [r["id"] for r in source]
    amounts = [r["amount"] for r in source]
    total = len(source)
    oracle = {
        "t_null": (failing_null(ids), None),
        "t_null_tol": (failing_null(ids), 0.2),
        "t_blank": (failing_blank(r["name"] for r in source), None),
        "t_dup": (sum(1 for i in ids if i is not None and ids.count(i) > 1), 0.39),
        "t_range": (sum(1 for a in amounts if not 0 <= a < 10), None),
        "t_range_tol": (sum(1 for a in amounts if not 0 <= a < 10), 0.2),
        "t_custom": (sum(1 for a in amounts if a > 100), None),
    }
    pre = by_group(dq_spy.results("PRE_LOAD"))
    for name, (failed, threshold) in oracle.items():
        assert_result(pre[name], total=total, failed=failed, threshold=threshold, label=name)
    n_failed = sum(not expected_pass(f, total, t) for f, t in oracle.values())
    assert n_failed == 4  # oracle sanity
    assert (result.success, result.stage) == (False, RunStage.PRE_LOAD_CHECKS), result
    assert (
        result.reason == f"[{n_failed}] pre-load data quality check(s) failed, nothing was loaded."
    )
    assert not table_exists(world.spark, world.tgt())
