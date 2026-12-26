# Test results

Machine: 20 CPUs, 62 GB, Debian. Python 3.13.5, Java 21, PySpark 4.3.0, delta-spark 4.5.0. Another
project was building on it, so durations are rough. `W` is a scratch folder; `P` is `.venv/bin/`.

## Baseline (`b66cac0`, before any change)

| Command | Result | Time |
|---|---|---|
| `P/ruff check`, `P/ruff format --check`, `P/mypy`, `P/bandit -r src` | pass | |
| `P/pytest tests/unit` | 457 passed | |
| `P/pytest tests/integration` | 940 passed, **1 failed** | 712 s |

The failure, `test_the_child_uses_the_callers_current_catalog`, was there before the audit. It
depends on test order and on the active Spark session. `tests/qa` was not run as a baseline.

## New tests against the original code

They must fail there, or they prove nothing.

| Tests | On the original code |
|---|---|
| Columns without values, and the active session | 29 failed, 11 passed (the passing ones guard behaviour that was right) |
| `test_lease_many_targets.py` | 3 failed |
| `test_dq_one_pass.py` | 13 failed, 15 passed |

The five far-from-today date cases in `test_dq_one_pass.py` were added later and ran only on the
final code. The defect itself was seen by a specialist on the original code.

## Release 1.1.0

26 December 2026, on the code that is released. The checksum of all source files was the same before and
after the tests.

| What | Passed | Failed | Skipped | Time |
|---|---|---|---|---|
| `tests/qa/{full,dq,restore,append,adversarial,failure,concurrency,spark_delta,cdc,scd2}` and `tests/integration/{data_flow_manager,data_quality,orchestrator,load_dispatcher,examples}`, in 214 groups | 1450 | 0 | 0 | 4371 s |
| `tests/integration/platform`, `tests/qa/validation` | 758 | 0 | 0 | 128 s |
| `tests/qa/security`, `tests/qa/test_qa_harness_smoke.py` | 72 | 0 | 1, needs root | 129 s |
| `tests/unit` | 554 | 0 | 0 | 3 s |
| configurator tests | 146 | 0 | 2, need Windows | 13 s |
| `tests/packaging`, `tests/qa/packaging` in a clean copy | 27 | 0 | 1, `actionlint`; run by hand: pass | 6 s |
| ruff, format, mypy, bandit, `mkdocs build --strict`, `twine check`, the browser check of the report | pass | | | |

Together these are all 2,305 tests of `tests/integration` and `tests/qa`: 2,303 passed, 2 skipped. Not
repeated after the audit: `tests/scale` (2,000,000 rows).

The configurator tests first had 2 failures on this machine: they copied the logs that running the
example had left in its folder. They now leave those out.

The new tests were run on the code before the fixes too. The 7 of `test_qa_full_session_files.py` and the 2 for
an append load right after a restore failed there, as they must.

With Delta Lake 4.2, Spark 4.1 and Python 3.12, which is not a supported combination, the integration
and restore tests were run once, before the last fixes. What differed is in
`docs/guides/cloud-platforms.md`.

## Code of the audit (`43fcc6c`)

| Command | Passed | Failed | Skipped | Time |
|---|---|---|---|---|
| `P/ruff check src tests examples scripts configurator` | pass | | | |
| `P/ruff format --check src tests examples scripts` (the CI scope) | pass | | | |
| `P/mypy` (123 files) | pass | | | |
| `P/bandit -c pyproject.toml -r src` | no findings | | | |
| `P/pytest tests/unit` | 543 | 0 | 0 | 2 s |
| `P/pytest tests/integration tests/qa`, full regression (a) | 2244 | 0 | 1 | 4504 s |
| affected areas after the last fix (b) | 1062 | 1 timeout, then passed alone | 0 | 3843 s |
| `HF_SCALE=1 P/pytest tests/scale`, 2,000,000 rows (a) | 8 | 0 | 0 | 540 s |
| `python -m build`, `twine check` | pass | | | |
| `tests/packaging` and `tests/qa/packaging` in a clean copy | 28 | 0 | 0 | 3 s |
| `scripts/smoke_installed.py` with the installed wheel | pass | | | |
| browser check of the load report (`tests/ui`) | pass | | | |
| configurator tests | 146 | 0 | 2 | |

(a) ran before the last fix, (b) after it. The checksums of all Python files were the same before
and after each of them.

**The last fix.** Looking at the result of (a), the lead found that a keyed load refused a source
overwritten more than 7 days after its last load. The fix is reached only when Delta refuses a
version for its age. So not everything ran again, but all tests of `cdc`, `scd2`, `append`,
`adversarial`, `restore`, `spark_delta` and `failure`, and of `integration/data_flow_manager`.

**The timeout in (b).** `test_identical_rows_loaded_by_another_jvm_and_session_keep_their_hashes`
gives its child process 420 s and ran out of them; no assertion failed. Another project was building
on the machine (load average up to 122 on 20 CPUs), and tests that start processes took about twice
as long as in (a). It took 216 s in (a). Repeated alone, with nothing changed, it passed 3 of 3 times
in 197 s each.

The regression ran as many short processes, seven at a time, because one long process does not fit
the memory and time here. The 12 tests of the built packages ran in the clean copy instead.

Skipped: one test needs root; two of the configurator need Windows or WSL. **NOT TESTED:** the
QA tests in CI, object stores, Unity Catalog, Databricks. Coverage was not measured.

### The regression before it

2,254 tests: 2,225 passed, **17 failed**, 2 skipped, and one group of 10 hit its limit of 900 s.

| Failures | Cause |
|---|---|
| 2 | defect: a source version older than 7 days gave the wrong error; fixed |
| 2 | defect: `FULL_LOAD` with a `target.format` other than `delta` failed after loading; fixed |
| 2 | a new test expected a changed `CHAR(n)` column to load; it is refused on purpose. The test now expects the refusal and checks the recovery |
| 9 | stand-ins without a Spark session did not know the restore; they do now, same assertions |
| 1 | a heading in `API_REFERENCE.md` was read as a class name, and `dist/` held an old build |
| 1 | the list of `RunResult` fields lacked the new `restore_point_id` |
| timeout | too many slow tests in one process. The one that was running passes alone in 279 s; the groups are smaller now |

## Regression tests introduced

| File | Covers |
|---|---|
| `tests/qa/cdc/test_qa_columns_without_values.py` | A-02, A-03, A-04, A-12, A-13, A-14 |
| `tests/integration/data_flow_manager/lease_loads/test_active_session.py` | A-01 |
| `tests/integration/data_flow_manager/lease/test_lease_many_targets.py` | A-05, A-06, A-07 |
| `tests/integration/data_quality/stage3/test_dq_one_pass.py` | A-10, A-11, A-17 |
| `tests/unit/test_parallel_feeds.py` | A-08 |
| `tests/unit/test_audit_edge_values.py` | A-15, A-19 |
| `tests/qa/validation/test_qa_validation_feed_fields.py`, `test_qa_validation_yaml.py` | A-09, A-16, A-20 |
| `tests/integration/data_flow_manager/lease/test_lease_driver_renewal.py` | O-01 |
| `tests/qa/cdc/test_qa_required_fields_and_reads.py` | A-23, O-02, O-03, O-04, O-07 |
| `tests/qa/dq/test_qa_dq_shared_scans.py` | O-05, O-06 |
| `tests/unit/test_readme_links.py` | O-08 |
| `tests/qa/restore/`, `tests/unit/test_restore_parts.py` | system restore |
| `tests/qa/adversarial/test_qa_source_older_than_retention.py` (extended) | rarely changing sources |

A-18 has no test of its own. The change-set tests cover its result, and the shuffle was measured.

## Diff review

The lead reviewed the changes file by file while making them, read the diff of the lease, dispatcher and
incremental code again at the end, and searched the whole diff for secrets. No secret, temporary file or stray output is in it. The QA tests
write into tracked evidence files under `artifacts/`; those files were restored.
