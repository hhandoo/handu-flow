"""__x_row_hash stability across Spark sessions and JVMs.

docs/load-types.md "Re-runs": "SCD_TYPE_2: upserts with the same hash as the current row do
nothing"; "INCREMENTAL_CDC: upserts with the same hash do nothing"; "Metadata columns": the
hash is the SHA-256 of the business columns (a function of the values only). Identical rows
loaded by another process (another JVM default time zone, session time zone, shuffle
partitioning, local[1]) must therefore hash exactly as this process stored them.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from hf_qa_adversarial_data import ADV_COLUMNS, ADV_SCHEMA, initial_rows
from hf_qa_adversarial_oracle import (
    IS_CURRENT,
    ROW_HASH,
    RUN_ID,
    assert_documented_hashes,
    assert_exact_rows,
    location,
    progress,
    read_rows,
    schema_of,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version

HERE = Path(__file__).resolve().parent
FEEDS = {"SCD_TYPE_2": "t_scd2", "INCREMENTAL_CDC": "t_cdc", "FULL_LOAD": "t_full"}


def test_identical_rows_loaded_by_another_jvm_and_session_keep_their_hashes(
    world: World, tmp_path: Path
) -> None:
    """Invariant quoted in the module docstring (identical rows hash the same across runs
    and sessions).

    This process loads the 14 adversarial rows (NULLs, Unicode, ZWJ emoji, decimal and
    integer limits, NaN, +/-Infinity, -0.0, TIMESTAMP/TIMESTAMP_NTZ/DATE limits, binary,
    arrays, maps, nested structs) into SCD_TYPE_2, INCREMENTAL_CDC and FULL_LOAD targets in
    UTC. A child process (JVM default time zone Asia/Tokyo, session time zone
    America/Los_Angeles, local[1], 3 shuffle partitions, its own metastore) rewrites the
    source identically and runs the three loads. Expected: SCD2 gains no version and CDC
    rewrites no row (all rows keep run-1), and FULL_LOAD stores, for every row, the same
    hash as before (the documented hash).
    """

    spark = world.spark
    world.create_source(ADV_SCHEMA, initial_rows(long_strings=False))
    v1 = latest_version(spark, world.src())
    for load_type, target in FEEDS.items():
        assert world.load(load_type, run_id="run-1", target=target, feed_id=f"f_{target}").success
    before = {t: read_rows(spark, world.tgt(t)) for t in FEEDS.values()}

    child_root = tmp_path / "child"
    child_root.mkdir()
    report_file = tmp_path / "child_report.json"
    tables = {world.src(): location(spark, world.src())}
    tables |= {world.tgt(t): location(spark, world.tgt(t)) for t in FEEDS.values()}
    args = {
        "qa_dir": str(HERE.parent),
        "src_dir": str(HERE.parents[2] / "src"),
        "root": str(child_root),
        "tag": world.tag,
        "tables": tables,
        "feeds": FEEDS,
        "report": str(report_file),
    }
    env = dict(os.environ, TZ="Asia/Tokyo")
    with subprocess.Popen(
        [sys.executable, str(HERE / "hf_qa_adversarial_child.py"), json.dumps(args)],
        cwd=str(child_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as child:
        try:
            output, _ = child.communicate(timeout=420)
        except subprocess.TimeoutExpired:
            child.kill()
            child.communicate()
            raise
    report = json.loads(report_file.read_text(encoding="utf-8"))
    assert report.get("ok"), (report, output.decode("utf-8", "replace")[-3000:])
    assert report["jvm_tz"] == "Asia/Tokyo" and report["session_tz"] == "America/Los_Angeles"
    v2 = latest_version(spark, world.src())
    assert v2 == v1 + 1
    for load_type in FEEDS:
        assert report["loads"][load_type]["success"], report
        assert report["loads"][load_type]["source_version"] == v2

    for name in (world.src(), *(world.tgt(t) for t in FEEDS.values())):
        world.sql(f"REFRESH TABLE {name}")
    schema = schema_of(spark, world.src(), v2)
    source_rows = read_rows(spark, world.src(), v2)

    scd2 = read_rows(spark, world.tgt("t_scd2"))
    assert check_scd2_invariants(scd2, ["id"]) == []
    assert len(scd2) == len(before["t_scd2"]), (
        f"{len(scd2) - len(before['t_scd2'])} new SCD2 versions for identical rows"
    )
    assert_exact_rows(before["t_scd2"], scd2, list(scd2[0].keys()), label="SCD2 after child")

    cdc = read_rows(spark, world.tgt("t_cdc"))
    assert {r[RUN_ID] for r in cdc} == {"run-1"}, "the child rewrote identical CDC rows"
    assert_exact_rows(before["t_cdc"], cdc, list(cdc[0].keys()), label="CDC after child")

    full = read_rows(spark, world.tgt("t_full"))
    assert {r[RUN_ID] for r in full} == {"child-run"}
    assert {r["id"]: r[ROW_HASH] for r in full} == {
        r["id"]: r[ROW_HASH] for r in before["t_full"]
    }, "FULL_LOAD hashes differ between the two JVMs"
    assert_exact_rows(source_rows, full, ADV_COLUMNS, label="FULL after child")
    assert_documented_hashes(source_rows, schema, full, ["id"], ADV_COLUMNS, label="child FULL")
    for load_type, target in FEEDS.items():
        assert progress(spark, world.tgt(target)) == (load_type, str(v2))
    assert all(r[IS_CURRENT] for r in scd2)
