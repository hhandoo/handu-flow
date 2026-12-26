"""Logging under concurrency: shared loggers, handler/descriptor leaks, I/O growth, line
integrity.

docs/CONFIGURATION.md [DEFAULT]: "system_name ... Also the logger name." [LOGGING]:
"type: standard (one file per run) or rotating (size-based rotation)"; "Log files are
written to <project>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log".
README "Errors and logging": "Each run logs to <directory>/<log_directory_name>/YYYY/MM/DD/
<log_file_name>_<run_id>.log through Python logging, with the logger named after
system_name." docs/API_REFERENCE.md Storage: "StorageFileHandler and
StorageRotatingFileHandler are logging.Handlers that write through it."
"""

from __future__ import annotations

import gc
import logging
import multiprocessing
import os
import random
import re
import threading
import time
from collections import Counter
from pathlib import Path

import pytest
from hf_qa_concurrency_harness import (
    COLUMNS,
    Source,
    check_copy_target,
    log_files,
    record_evidence,
    run_in_threads,
    run_project,
    wait,
    wrap_method,
)
from hf_qa_concurrency_logcost import CountingProvider, read_text, record, rotating_writer
from hf_qa_helpers import Project, World, close_logger, feed_yaml, unique_tag

from handuflow import SystemConfigurator
from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
from handuflow.platform.logging import StorageFileHandler, StorageRotatingFileHandler
from handuflow.platform.storage.path import StoragePath


def _project(world: World, root: Path, feed: str, source: str, system_name: str) -> Project:
    project = Project(root, staging_db=world.staging_db, system_name=system_name)
    project.add_feed(
        f"{feed}.yml",
        feed_yaml(feed, "FULL_LOAD", (world.source_db, source), (world.target_db, f"t_{feed}")),
    )
    return project


def _run_log(project: Project, run_id: str) -> str:
    files = [p for p in log_files(project) if run_id in p.name]
    assert len(files) == 1, (run_id, log_files(project))
    return files[0].read_text(encoding="utf-8")


def test_two_concurrent_runs_with_one_system_name_keep_their_own_run_logs(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C11 (fixed).

    Documented: "standard (one file per run)"; "Each run logs to ...<log_file_name>_
    <run_id>.log". Two projects that happen to share a system_name (copies of one
    template, the example project's HanduFLOW) run at the same time in one driver, for
    example from a notebook thread pool over projects.

    Interleaving: run A is inside its feed's load when run B configures (B's
    SystemConfigurator replaces the handlers of the process-wide logger named after the
    shared system_name). Correct behaviour: A's remaining lines (its feed result, its
    post-load checks, its closing line) are in A's run log, and B's run log has no line
    of A's feed. Both loads themselves stay correct (checked against the oracle).
    """

    spark = world.spark
    rng = random.Random(11)
    a_source = Source(world, "sa", rng).create()
    b_source = Source(world, "sb", rng).create()
    shared = f"HFQAshared{unique_tag()}"
    project_a = _project(world, tmp_path / "a", "fa", "sa", shared)
    project_b = _project(world, tmp_path / "b", "fb", "sb", shared)
    project_a.write()
    project_b.write()

    a_loading = threading.Event()
    b_configured = threading.Event()

    def hold_a(feed: str, _strategy: object, _args: tuple) -> None:
        if feed == "fa":
            a_loading.set()
            wait(b_configured, "run B's configure")

    def configured(_self: object, *args: object, **kwargs: object) -> object:
        result = original_configure(_self, *args, **kwargs)
        if threading.current_thread().name == "RB":
            b_configured.set()
        return result

    original_configure = SystemConfigurator.configure
    wrap_method(monkeypatch, FullLoadStrategy, "execute", before=hold_a)
    monkeypatch.setattr(SystemConfigurator, "configure", configured)

    def run_b():
        wait(a_loading, "run A's load")
        return run_project(spark, project_b, close=False, write=False)

    outcomes = run_in_threads(
        [("RA", lambda: run_project(spark, project_a, close=False, write=False)), ("RB", run_b)]
    )
    close_logger(shared)
    assert outcomes["RA"].success and outcomes["RB"].success, outcomes
    check_copy_target(
        spark, world.tgt("t_fa"), a_source.table, a_source.version(), COLUMNS, "FULL_LOAD"
    )
    check_copy_target(
        spark, world.tgt("t_fb"), b_source.table, b_source.version(), COLUMNS, "FULL_LOAD"
    )

    log_a = _run_log(project_a, outcomes["RA"].result.run_id)
    log_b = _run_log(project_b, outcomes["RB"].result.run_id)
    a_lines_in_b = [line for line in log_b.splitlines() if "fa" in re.split(r"[\s:\[\]]+", line)]
    a_lines_in_b += [line for line in log_b.splitlines() if "fa_post_rows" in line]
    record_evidence(
        "logging_shared_system_name",
        {
            "run_a_log_lines": len(log_a.splitlines()),
            "run_a_log_last_line": log_a.splitlines()[-1] if log_a else None,
            "run_a_lines_found_in_run_b_log": a_lines_in_b,
        },
    )
    assert "Feed succeeded: fa" in log_a, "run A's feed result is missing from run A's log"
    assert "Thank you for using handu-flow" in log_a, "run A's closing line is missing"
    assert not a_lines_in_b, f"run B's log holds run A's lines: {a_lines_in_b}"


def test_system_name_root_does_not_take_over_the_host_applications_root_logger(
    tmp_path: Path,
) -> None:
    """Regression for QA defect C11 (fixed).

    docs/CONFIGURATION.md: system_name is "Letters and digits only (^[A-Za-z0-9]+$). Also
    the logger name." "root" matches the rule, and logging.getLogger("root") is the root
    logger. Invariant, not stated in docs: configuring handu-flow only configures its own
    logger. The host application's root handlers stay in place, and records of other
    libraries (which propagate to the root logger) do not go into the handu-flow run log.
    """

    project = Project(tmp_path / "rootproj", staging_db="qa_unused", system_name="root")
    project.write()
    seen: list[str] = []

    class Sentinel(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record.getMessage())

    sentinel = Sentinel()
    root = logging.getLogger()
    root.addHandler(sentinel)
    configurator = SystemConfigurator(str(project.root), None)  # type: ignore[arg-type]
    configurator.configure()
    logging.getLogger("hfqa.host.library").warning("host application line")
    handlers_after = [type(h).__name__ for h in root.handlers]
    run_log = "\n".join(read_text(p) for p in log_files(project))
    record_evidence(
        "logging_root_system_name",
        {
            "root_handlers_after_configure": handlers_after,
            "sentinel_saw_host_line": "host application line" in seen,
            "host_line_in_run_log": "host application line" in run_log,
        },
    )
    assert sentinel in root.handlers, f"the host's root handler was removed: {handlers_after}"
    assert "host application line" not in run_log


def test_ten_repeated_runs_leak_no_handlers_descriptors_or_threads(
    world: World, tmp_path: Path
) -> None:
    """QA-REFUTES C11 (the handler and descriptor leak part: handlers.clear() without
    close() leaks nothing measurable).

    Invariant, not stated in docs: repeated runs in one long-lived driver (a scheduler
    calling Orchestrator(...).run() every hour) do not accumulate logging handlers, file
    descriptors, live handler objects or threads. The logger keeps exactly one file
    handler and one console handler (docs/CONFIGURATION.md: "Also the logger name";
    "standard (one file per run)").

    10 runs of one project with two FULL_LOAD feeds in one parallel wave (so every run
    starts wave threads); the harness does NOT close the handlers between runs, as a
    real caller would not. Measured after every run; run 1 is the warm-up.
    """

    spark = world.spark
    rng = random.Random(58)
    Source(world, "s1", rng).create()
    Source(world, "s2", rng).create()
    project = Project(tmp_path / "leak", staging_db=world.staging_db)
    for feed, src in (("p1", "s1"), ("p2", "s2")):
        project.add_feed(
            f"{feed}.yml",
            feed_yaml(feed, "FULL_LOAD", (world.source_db, src), (world.target_db, f"t_{feed}")),
        )

    def live_storage_handlers() -> int:
        gc.collect()
        return sum(
            isinstance(o, (StorageFileHandler, StorageRotatingFileHandler))
            for o in gc.get_objects()
        )

    samples = []
    try:
        for run in range(10):
            outcome = run_project(spark, project, close=False, write=run == 0)
            assert outcome.success, (run, outcome.result, repr(outcome.error))
            logger = logging.getLogger(project.system_name)
            samples.append(
                {
                    "run": run + 1,
                    "handlers": [type(h).__name__ for h in logger.handlers],
                    "fds": len(os.listdir("/proc/self/fd")),
                    "threads": threading.active_count(),
                    "live_storage_handlers": live_storage_handlers(),
                    "seconds": round(outcome.seconds, 1),
                }
            )
    finally:
        close_logger(project.system_name)
    record_evidence("logging_repeated_runs", {"samples": samples})
    assert len(log_files(project)) == 10
    for sample in samples:
        assert sorted(sample["handlers"]) == ["StorageFileHandler", "StreamHandler"], sample
    warm = samples[0]
    last = samples[-1]
    assert last["fds"] - warm["fds"] <= 3, samples
    assert last["threads"] - warm["threads"] <= 2, samples
    assert last["live_storage_handlers"] - warm["live_storage_handlers"] <= 1, samples


@pytest.mark.parametrize("handler_type", ["standard", "rotating"])
def test_log_handler_io_grows_linearly_with_the_number_of_records(
    tmp_path: Path, handler_type: str
) -> None:
    """Regression for QA defect C58 (fixed).

    Invariant, not stated in docs: the I/O a log handler causes is proportional to what
    it logs. Writing n records of ~100 bytes must cost O(n) bytes, i.e. total bytes
    written / final file size stays a small constant. Measured exactly with a counting
    storage provider (no timing assertion); the wall time per record is recorded as
    evidence. Today every record re-reads and rewrites the whole file, so the ratio is
    about n/2: a run's last records cost as much I/O as the whole log so far, while
    every feed thread waits on the handler's lock.
    """

    provider = CountingProvider()
    results = {}
    for n in (200, 800):
        directory = StoragePath(str(tmp_path / f"logs_{n}"))
        if handler_type == "standard":
            handler: logging.Handler = StorageFileHandler(directory, "cost", f"run{n}", provider)
        else:
            handler = StorageRotatingFileHandler(
                StoragePath(f"{directory.uri}/cost.log"), provider, 1048576, 5
            )
        handler.setFormatter(logging.Formatter("%(message)s"))
        provider.reset()
        started = time.perf_counter()
        for i in range(n):
            handler.emit(record(f"{i:06d} " + "x" * 93))
        seconds = time.perf_counter() - started
        size = sum(p.stat().st_size for p in Path(directory.uri).rglob("*") if p.is_file())
        assert size == n * 101
        results[n] = {
            "bytes_written": provider.written,
            "bytes_read": provider.read_bytes,
            "final_size": size,
            "written_per_final_byte": round(provider.written / size, 1),
            "microseconds_per_record": round(seconds / n * 1e6, 1),
        }
        handler.close()
    record_evidence("logging_io_growth", {"handler": handler_type, "results": results})
    for n, result in results.items():
        assert result["written_per_final_byte"] <= 3, (
            f"{handler_type}: logging {n} records wrote {result['bytes_written']} bytes for a "
            f"{result['final_size']}-byte file ({result['written_per_final_byte']}x): {results}"
        )


@pytest.mark.parametrize("handler_type", ["standard", "rotating"])
def test_many_threads_logging_through_one_handler_lose_and_mangle_no_line(
    tmp_path: Path, handler_type: str
) -> None:
    """QA-REFUTES C58 (line integrity inside one process).

    Invariant, not stated in docs: 8 threads (as many feed threads of one wave) logging
    100 records each through one handler, started together by a Barrier, leave every
    record in the log exactly once and intact. The rotating handler rotates many times
    on the way (max_bytes 8000, enough backups to keep every line).
    """

    provider = CountingProvider()
    directory = Path(tmp_path / "threads")
    if handler_type == "standard":
        handler: logging.Handler = StorageFileHandler(
            StoragePath(str(directory)), "threads", "run", provider
        )
    else:
        handler = StorageRotatingFileHandler(
            StoragePath(str(directory / "threads.log")), provider, 8000, 200
        )
    handler.setFormatter(logging.Formatter("%(message)s"))
    barrier = threading.Barrier(8)

    def writer(index: int) -> None:
        barrier.wait(60)
        for i in range(100):
            handler.emit(record(f"thread={index} line={i:03d} " + "y" * 40))

    threads = [threading.Thread(target=writer, args=(t,)) for t in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)
    handler.close()
    lines = [
        line
        for p in sorted(directory.rglob("*"))
        if p.is_file()
        for line in p.read_text(encoding="utf-8").splitlines()
    ]
    pattern = re.compile(r"^thread=(\d) line=(\d{3}) y{40}$")
    assert all(pattern.match(line) for line in lines), [x for x in lines if not pattern.match(x)][
        :5
    ]
    counts = Counter(lines)
    expected = {f"thread={t} line={i:03d} " + "y" * 40 for t in range(8) for i in range(100)}
    assert set(counts) == expected and set(counts.values()) == {1}
    if handler_type == "rotating":
        assert len([p for p in directory.iterdir()]) > 5  # it really rotated


def test_two_processes_sharing_a_rotating_log_do_not_lose_a_line(tmp_path: Path) -> None:
    """Regression for QA defect C58 (fixed) (cross-process).

    docs/CONFIGURATION.md: type "rotating (size-based rotation)" writes one fixed file,
    <log_directory_name>/<log_file_name>.log, for every run of the project (the run id
    is only in standard log names). Two runs of the same project in two driver
    processes (an overlapping scheduled run, C30) therefore write the same file.
    Invariant, not stated in docs: no log record is lost.

    Exact interleaving with multiprocessing Events: process "slow" has read the file
    inside its emit when process "fast" appends its line; "slow" then writes what it
    read plus its own line. The handler's lock is per process, and each emit is a
    read-modify-write of the whole file, so "fast"'s line is overwritten.
    """

    path = tmp_path / "logs" / "shared.log"
    path.parent.mkdir()
    path.write_text("line written before both runs\n", encoding="utf-8")
    context = multiprocessing.get_context("spawn")
    read_done, other_written = context.Event(), context.Event()
    processes = [
        context.Process(target=rotating_writer, args=(str(path), role, read_done, other_written))
        for role in ("slow", "fast")
    ]
    for process in processes:
        process.start()
    try:
        for process in processes:
            process.join(120)
        codes = [process.exitcode for process in processes]
    finally:
        for process in processes:
            if process.is_alive():
                process.kill()
                process.join()
    lines = read_text(path).splitlines()
    record_evidence("logging_rotating_two_processes", {"exit_codes": codes, "lines": lines})
    assert codes == [0, 0], codes
    assert sorted(lines) == sorted(
        ["line written before both runs", "line from process slow", "line from process fast"]
    ), lines
