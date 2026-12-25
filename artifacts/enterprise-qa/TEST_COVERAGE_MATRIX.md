# Test coverage matrix

> **Figures from before the last fixes.** The numbers here belong to commit `f55c4f2`. The
> complete regression, scale scenario and benchmark have not run on the final code yet; see
> `HANDOVER.md`.

Final full regression, 2026-12-24, on one machine (20 threads, 54 GB memory, WSL2 with
Ubuntu, local file system). Python 3.13.18, PySpark 4.3.0, delta-spark 4.5.0, OpenJDK 21.
It tested the library code of commit `f55c4f2`. The later commits only add the desktop app,
documents and a benchmark fix.

## Totals

| Suite | Passed | Failed | Skipped | Expected failures |
|---|---|---|---|---|
| Unit and integration | 1283 | 0 | 0 | 0 |
| QA (`tests/qa`) | 809 | 0 | 2 | 8 |
| Scale, 1K / 100K / 1M / 5M rows | 8 of 8 each | 0 | 0 | 0 |
| Desktop app (`configurator/tests`) | 146 | 0 | 2 | 0 |

Coverage by lines and branches, unit, integration and QA suites together: 94 %. The first
tested version (`eee3665`) had 109 failures in the QA suite.

The 8 expected failures belong to the four open defects (`DEFECT_REGISTER.md`). They are
strict: a change in behaviour turns the suite red.

## QA suite by area

| Area | Passed | Expected failures | Skipped |
|---|---|---|---|
| adversarial | 84 | 6 | 0 |
| append | 39 | 0 | 0 |
| cdc | 56 | 0 | 0 |
| concurrency | 36 | 0 | 0 |
| dq | 85 | 0 | 0 |
| failure | 90 | 0 | 0 |
| full | 47 | 2 | 0 |
| harness | 9 | 0 | 0 |
| packaging | 22 | 0 | 1 |
| scd2 | 19 | 0 | 0 |
| security | 63 | 0 | 1 |
| spark_delta | 43 | 0 | 0 |
| validation | 216 | 0 | 0 |

## Skipped

- A log folder owned by another user: needs root.
- `actionlint` on the workflow files: the tool is not installed on this machine.
- Desktop app: one test needs a Windows library and one needs a Windows path to a WSL
  folder. Both ran on Windows, where a test that needs the right to create file links and
  one that needs PySpark were skipped instead.

## Not run

| What | Why |
|---|---|
| Databricks, Unity Catalog, Spark Connect, S3, ADLS, GCS | No isolated test location |
| Several hosts or a cluster | One machine |
| Scale scenario at 10 million rows | Stopped after 5 of 8 tests: the test data outgrew the 28 GB memory disk. The five had passed. The benchmark covers 10 million rows with a shorter scenario |
| Other Python, Spark or Delta versions | Only the versions above |
| Native Windows and macOS for the library | WSL2 is the supported way on Windows |
| The desktop app's real window and its installer | Not opened, not built |

## Repeat it

```bash
pip install -e ".[dev]" pytest-cov pytest-xdist
HF_RESULTS_DIR=/path/with/space HF_JOBS=16 HF_SKIP="scale bench" bash scripts/run_full_regression.sh
HF_SCALE=1 HF_SCALE_ROWS=1000000 python -m pytest tests/scale -p no:cacheprovider
python tests/qa/perf/run_benchmark.py --rows 1000 1000000 --out /path/for/results
```

JUnit and coverage files of this run are in `evidence/final_regression/`.
