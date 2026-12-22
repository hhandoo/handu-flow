"""Stage 3: DataQualityManager reads every feed's checks and runs one run type.

Feeds use the shape the validator and the loader use (source.name, namespace
list, optional catalog), so a feed that passes stage 2 should run here.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_dq_helpers import check_group, feed

from handuflow.data_quality.manager import DataQualityManager
from handuflow.platform.exceptions import DataQualityError, DataQualityErrors
from handuflow.platform.validation.validations.enforce_data_quality_checks import (
    EnforceDataQualityChecks,
)


@pytest.fixture
def run_manager(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> Callable[..., list[Any]]:
    """Write the feeds, configure, check them with the DQ validation rule, run the manager."""

    def _run_manager(
        feeds: dict[str, Any], run_type: str = "PRE_LOAD", *, environment: str = "local"
    ) -> list[Any]:
        context = configure(make_hf_dir(feeds, environment=environment))
        EnforceDataQualityChecks().validate(context)
        return DataQualityManager(context).run(run_type)

    return _run_manager


def _summary(results: list[Any]) -> list[tuple[str, str, int, bool]]:
    return sorted(
        (result.check_group_identifier, result.check_name, result.failed_rows, result.is_passed)
        for result in results
    )


def _error(run: Callable[[], Any]) -> DataQualityError:
    with pytest.raises(DataQualityError) as exc_info:
        run()
    return exc_info.value


def test_validated_feed_runs_its_checks(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    A feed that passes stage 2 should give one result per check.
    """
    table = make_table([(1, "a"), (None, "b"), (3, "")], "id INT, name STRING")
    groups = [
        check_group("ids", column="id", checks=[{"name": "null_check"}]),
        check_group("names", column="name", checks=[{"name": "not_blank_check"}]),
    ]

    try:
        results = run_manager({"orders/orders.yml": feed(database, table, groups=groups)})
    except DataQualityError as exc:
        pytest.fail(f"a validated feed cannot be read: {exc.code} '{exc.message}' {exc.context}")

    assert _summary(results) == [
        ("ids", "null_check", 1, False),
        ("names", "not_blank_check", 1, False),
    ]


def test_post_load_checks_run_on_the_target_and_pre_load_on_the_source(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    PRE_LOAD checks read the feed's source, POST_LOAD checks its target.
    The source has a NULL id and the target has none, so only PRE_LOAD fails.
    """
    source = make_table([(1,), (None,)], "id INT")
    target = make_table([(1,), (2,), (3,)], "id INT")
    groups = [
        check_group("on_source", column="id", checks=[{"name": "null_check"}]),
        check_group(
            "on_target", column="id", checks=[{"name": "null_check"}], run_type="POST_LOAD"
        ),
    ]
    feeds = {
        "orders/orders.yml": feed(
            database, source, groups=groups, target_database=database, target_table=target
        )
    }

    pre = run_manager(feeds, "PRE_LOAD")
    post = run_manager(feeds, "POST_LOAD")

    assert [(r.check_group_identifier, r.total_rows, r.is_passed) for r in pre] == [
        ("on_source", 2, False)
    ]
    assert [(r.check_group_identifier, r.total_rows, r.is_passed) for r in post] == [
        ("on_target", 3, True)
    ]
    assert source in pre[0].table_name
    assert target in post[0].table_name


def test_only_groups_of_the_requested_run_type_run(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    run("PRE_LOAD") runs PRE_LOAD groups only, and run("POST_LOAD") the others.
    """
    table = make_table([(1,), (2,)], "id INT")
    groups = [check_group("before"), check_group("after", run_type="POST_LOAD")]
    feeds = {"orders/orders.yml": feed(database, table, groups=groups, target_database=database)}

    pre = run_manager(feeds, "PRE_LOAD")
    post = run_manager(feeds, "POST_LOAD")

    assert [result.check_group_identifier for result in pre] == ["before"]
    assert [result.check_group_identifier for result in post] == ["after"]


def test_checks_from_every_feed_run(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    Groups from all feed files should run.
    """
    first = make_table([(1,)], "id INT")
    second = make_table([(None,)], "id INT")

    results = run_manager(
        {
            "a/a.yml": feed(database, first, groups=[check_group("first_dq")]),
            "b/b.yml": feed(database, second, groups=[check_group("second_dq")]),
        }
    )

    assert _summary(results) == [
        ("first_dq", "null_check", 0, True),
        ("second_dq", "null_check", 1, False),
    ]


@pytest.mark.parametrize("environment", ["local", "prod"])
@pytest.mark.parametrize("catalog", ["spark_catalog", None], ids=["catalog", "no_catalog"])
def test_source_table_is_found(
    environment: str,
    catalog: str | None,
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    The source table should be found with or without a catalog, in any environment.
    """
    table = make_table([(1,), (2,)], "id INT")

    results = run_manager(
        {"orders/orders.yml": feed(database, table, catalog=catalog)}, environment=environment
    )

    assert [result.total_rows for result in results] == [2]


def test_threshold_from_the_feed_is_applied(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    The check's threshold in YAML should reach the check.
    """
    table = make_table([(None,), (1,), (2,), (3,)], "id INT")
    groups = [check_group(checks=[{"name": "null_check", "threshold": 0.25}])]

    results = run_manager({"orders/orders.yml": feed(database, table, groups=groups)})

    assert [(result.threshold_pct, result.is_passed) for result in results] == [(25.0, True)]


def test_date_range_uses_the_format_given_inside_range(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    Validation requires spark_timestamp_format inside range, so the check must read it there.
    """
    table = make_table([("15/07/2026",), ("20/07/2026",), ("05/08/2026",)], "day STRING")
    range_check = {
        "name": "range_check",
        "range": {
            "from_inc": "01/07/2026",
            "to_exc": "01/08/2026",
            "spark_timestamp_format": "dd/MM/yyyy",
        },
    }
    groups = [check_group(column="day", checks=[range_check])]

    results = run_manager({"orders/orders.yml": feed(database, table, groups=groups)})

    assert [result.failed_rows for result in results] == [1]


@pytest.mark.parametrize("value", [None, [], ""], ids=["null", "empty_list", "blank"])
def test_no_dependency_datasets_means_the_group_runs(
    value: Any,
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    Every "no dependencies" form that validation accepts should run the group.
    """
    table = make_table([(1,)], "id INT")
    groups = [check_group(dependency_datasets=value)]

    results = run_manager({"orders/orders.yml": feed(database, table, groups=groups)})

    assert len(results) == 1


def test_existing_dependency_lets_the_group_run(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    A group runs when every dependency dataset exists.
    """
    table = make_table([(1,)], "id INT")
    lookup = make_table([(1,)], "id INT")
    groups = [check_group(dependency_datasets=[f"{database}.{lookup}"])]

    results = run_manager({"orders/orders.yml": feed(database, table, groups=groups)})

    assert len(results) == 1


def test_missing_dependency_is_reported_not_silently_skipped(
    make_table: Callable[..., str],
    database: str,
    run_manager: Callable[..., list[Any]],
) -> None:
    """
    If a dependency dataset is missing, the caller should learn that the checks did
    not run: an error (DEPENDENCY_DATASET_NOT_FOUND) or a failed result.
    """
    table = make_table([(None,)], "id INT")
    groups = [check_group(dependency_datasets=[f"{database}.no_such_table"])]
    feeds = {"orders/orders.yml": feed(database, table, groups=groups)}

    try:
        results = run_manager(feeds)
    except DataQualityError as exc:
        assert exc.error is DataQualityErrors.DEPENDENCY_DATASET_NOT_FOUND
        return

    assert any(not result.is_passed for result in results), (
        f"the group was skipped and run() returned {results}: a null_check that would "
        "fail was reported as nothing"
    )


def test_feed_that_is_not_yaml_is_reported(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A feed that does not parse should raise INVALID_YAML.
    """
    context = configure(make_hf_dir({"orders/orders.yml": "feed_meta: [unclosed\n"}))

    error = _error(lambda: DataQualityManager(context).run())

    assert error.error is DataQualityErrors.INVALID_YAML


def test_feed_removed_after_configure_is_reported(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    database: str,
) -> None:
    """
    A feed listed in the context but gone from storage should raise YML_FILE_NOT_FOUND.
    """
    hf_dir = make_hf_dir({"orders/orders.yml": feed(database, "orders")})
    context = configure(hf_dir)
    (hf_dir / "feed_configuration" / "orders" / "orders.yml").unlink()

    error = _error(lambda: DataQualityManager(context).run())

    assert error.error is DataQualityErrors.YML_FILE_NOT_FOUND
