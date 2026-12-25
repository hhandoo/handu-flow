"""Global pytest configuration."""

from __future__ import annotations

import os
import shutil
from collections import defaultdict
from collections.abc import Generator, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest
from _pytest.reports import TestReport
from _pytest.runner import CallInfo
from _pytest.tmpdir import TempPathFactory
from delta import configure_spark_with_delta_pip
from openpyxl import Workbook
from openpyxl.cell.cell import Cell
from openpyxl.styles import Font
from openpyxl.worksheet.worksheet import Worksheet
from pyspark.sql import SparkSession

from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.configurator.dataclasses.context import ConfigurationContext

# ======================================================================================
# Shared Paths
# ======================================================================================

TEST_ROOT: Path = Path(__file__).resolve().parent
REPORT_DIRECTORY: Path = TEST_ROOT / "reports"
# HF_PYTEST_REPORT_FILE lets concurrent pytest processes write separate reports.
REPORT_FILE: Path = Path(
    os.environ.get("HF_PYTEST_REPORT_FILE") or REPORT_DIRECTORY / "pytest_report.xlsx"
)


@pytest.fixture(scope="session")
def test_root() -> Path:
    """
    Root directory of the test suite.
    """
    return TEST_ROOT


# ======================================================================================
# Test Result Model
# ======================================================================================


@dataclass(slots=True, frozen=True)
class TestResult:
    """Represents a single executed pytest test."""

    domain: str
    module: str
    test_file: str
    test_name: str
    status: str
    duration_seconds: float


_TEST_RESULTS: list[TestResult] = []


# ======================================================================================
# Helpers
# ======================================================================================


def _extract_domain_and_module(test_file: str) -> tuple[str, str]:
    """
    Extract the domain and module from a test path.

    Example
    -------
    tests/integration/platform/storage/test_copy.py

    Returns
    -------
    ("platform", "storage")
    """

    parts = Path(test_file).parts

    try:
        contract_index = parts.index("integration")
    except ValueError:
        return ("general", "-")

    domain = parts[contract_index + 1] if len(parts) > contract_index + 1 else "general"

    module = parts[contract_index + 2] if len(parts) > contract_index + 2 else "-"

    return (domain, module)


def _autosize_columns(worksheet: Worksheet) -> None:
    """
    Automatically size worksheet columns.
    """

    for column in worksheet.columns:
        cells = list(column)

        if not cells:
            continue

        max_length = max(len(str(cell.value)) if cell.value is not None else 0 for cell in cells)

        first_cell = cast(Cell, cells[0])
        column_letter: str = first_cell.column_letter

        worksheet.column_dimensions[column_letter].width = max_length + 4


# ======================================================================================
# Hooks
# ======================================================================================


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item,
    call: CallInfo[object],
) -> Generator[None]:
    """
    Capture every executed test.
    """

    outcome: Any = yield

    report = cast(TestReport, outcome.get_result())

    if report.when != "call":
        return

    domain, module = _extract_domain_and_module(item.location[0])

    _TEST_RESULTS.append(
        TestResult(
            domain=domain,
            module=module,
            test_file=Path(item.location[0]).name,
            test_name=item.name,
            status=report.outcome.upper(),
            duration_seconds=round(report.duration, 3),
        )
    )


def pytest_sessionfinish(
    session: pytest.Session,
    exitstatus: int,
) -> None:
    """
    Generate the Excel report after pytest finishes.
    """

    REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)

    workbook = Workbook()

    active_sheet = workbook.active
    if active_sheet is not None:
        workbook.remove(active_sheet)

    grouped_results: defaultdict[str, list[TestResult]] = defaultdict(list)

    for result in _TEST_RESULTS:
        grouped_results[result.domain].append(result)

    # Handle collection/import failures where no tests executed.
    if not grouped_results:
        worksheet = workbook.create_sheet("Summary")
        worksheet.append(["Status", "Message"])
        worksheet["A1"].font = Font(bold=True)
        worksheet["B1"].font = Font(bold=True)
        worksheet.append(
            [
                "NO TESTS",
                "Pytest finished before executing any tests. Check the console for collection/import errors.",
            ]
        )
        _autosize_columns(worksheet)

        workbook.save(REPORT_FILE)

        print(f"\nPytest report generated: {REPORT_FILE}")
        return

    for domain in sorted(grouped_results):
        worksheet = workbook.create_sheet(title=domain)

        headers = (
            "Module",
            "Test File",
            "Test Name",
            "Status",
            "Duration (Seconds)",
        )

        worksheet.append(headers)

        for cell in worksheet[1]:
            cell.font = Font(bold=True)

        for result in grouped_results[domain]:
            worksheet.append(
                (
                    result.module,
                    result.test_file,
                    result.test_name,
                    result.status,
                    result.duration_seconds,
                )
            )

        _autosize_columns(worksheet)

    workbook.save(REPORT_FILE)

    print(f"\nPytest report generated: {REPORT_FILE}")


@pytest.fixture(scope="session")
def spark(
    tmp_path_factory: TempPathFactory,
) -> Iterator[SparkSession]:
    root: Path = tmp_path_factory.mktemp("spark")
    warehouse: Path = root / "spark-warehouse"
    metastore: Path = root / "metastore_db"
    # Delta is configured the same way as examples/run_example.py, so load strategies
    # can be tested against real Delta tables.
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("handu-flow Data Quality Tests")
        .enableHiveSupport()
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.sql.warehouse.dir",
            warehouse.as_uri(),
        )
        .config(
            "javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={metastore};create=true",
        )
        .config(
            "derby.system.home",
            str(root),
        )
        # The default of 1 GB is tight for hundreds of tests in one session; see also
        # clean_shared_session.
        .config("spark.driver.memory", "2g")
        # Spark exits the JVM when none of 17 UI ports is free, so more than 17 sessions
        # at once (pytest -n 16 and another run) killed test workers.
        .config("spark.ui.enabled", "false")
        # Only the number of tasks that list files (default 10000): each VACUUM of a tiny
        # table took about 8 seconds.
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "2")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    yield spark
    spark.stop()


@pytest.fixture(autouse=True)
def clean_shared_session(request: pytest.FixtureRequest) -> Iterator[None]:
    """
    Keep one test's leftovers in the shared session away from the next tests.

    A temporary view left behind fails the test that left it, whether the test or handu-flow
    created it: SHOW TABLES lists such a view in every database, so later tests on the same
    worker saw a table that is not there. The view is dropped first, so only that test fails.

    Delta's cache of table snapshots is emptied.

    Delta keeps an entry for every table a session has touched until it was unused for 60
    minutes, dropped tables included. A test worker creates hundreds of tables in less time
    than that, and the entries filled the heap. Loading the same tables again does not add
    entries, so a real session does not grow this way.
    """
    # Requested first, so this runs after the test's own fixtures have dropped their tables.
    session = request.getfixturevalue("spark") if "spark" in request.fixturenames else None
    yield
    if session is None:
        return
    left = [r["viewName"] for r in session.sql("SHOW VIEWS").collect() if r["isTemporary"]]
    for view in left:
        session.catalog.dropTempView(view)
    session._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()
    assert left == [], f"temporary views left in the shared session: {left}"


@pytest.fixture(scope="session")
def configuration_context(
    spark: SparkSession,
    tmp_path_factory: TempPathFactory,
) -> ConfigurationContext:
    # A copy: test workers must not write logs to, or purge them from, one shared folder.
    project = tmp_path_factory.mktemp("handuflow") / "handuflow_dir"
    shutil.copytree(
        TEST_ROOT / "fixtures" / "handuflow_dir", project, ignore=shutil.ignore_patterns("logs")
    )

    configuration = SystemConfigurator(str(project), spark)
    configuration.configure()
    return configuration.get_configuration_context()
