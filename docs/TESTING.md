---
title: "Testing: unit, Spark and Delta, QA and scale tests"
description: "How handu-flow is tested on real Spark and Delta tables, how to run each part of the suite, and how to write a test for a change."
---

# Testing

## Layout

```text
tests/
├── conftest.py        session Spark fixture (local, Delta enabled) and the Excel report
├── unit/              no Spark session; under a second
├── integration/       Spark + Delta on small local tables (5–100 rows), per lifecycle stage
├── qa/                black-box QA suite: data-integrity oracles, concurrency, crash, security
├── ui/                the load report used in a real browser (needs Node 22 and Chrome)
├── packaging/         checks of the built wheel and sdist (needs `python -m build` first)
├── fixtures/          project directories used by the integration tests
└── scale/             opt-in million-row tests; never run in CI
```

## Running

```bash
pytest tests/unit                       # fast
pytest tests/integration                # about 20 minutes on a laptop
python -m build && pytest tests/packaging
pytest tests                            # everything except scale (skipped)
```

Every run writes `tests/reports/pytest_report.xlsx` (ignored by Git).

## Full regression on one machine

`scripts/run_full_regression.sh` runs everything in one go: static and security analysis,
packaging, every suite with coverage and JUnit XML, clean installs of the wheel and
sdist, the scale tiers and the benchmark. It needs Java 17 or 21 and a virtual
environment with the dev extras:

```bash
pip install -e ".[dev]" pytest-cov pytest-xdist
HF_JOBS=16 HF_SKIP="scale bench" bash scripts/run_full_regression.sh
```

- Every step runs even if an earlier one failed; exit codes are in `SUMMARY.txt` of the
  results folder, which is outside the checkout (`HF_RESULTS_DIR`). The header of the
  script lists all settings.
- One Spark session warms the Ivy jar cache first: parallel workers that download the
  Delta jars into a cold cache at once corrupt it and fail with `JAVA_GATEWAY_EXITED`.
- The wheel and sdist are built (into a cleared `dist/`) before the functional suites,
  because `tests/qa/packaging` checks the files in `dist/`.
- Run it as a normal user. A test that needs root (a temporary directory owned by another
  user) is skipped with that reason, and tests of read-only folders need a user whom
  file permissions apply to.
- Each pytest worker has its own JVM (about 2 to 3 GB), warehouse and metastore. Start no
  other Spark work next to it: lease and concurrency tests depend on timing.
- To keep editing while it runs, start it in a separate `git worktree` with its own
  virtual environment.

## What is covered

- **unit**: public API exports, version, error-code catalogs (unique and well formed),
  load-type and check registries against validation, argument errors, the load report.
- **integration**: each lifecycle stage (configuration, validation rules, data quality
  checks, manifests, planning, dispatch, full load, orchestrator finish), the four load
  types including re-runs, schema changes and source restores, and end-to-end
  Orchestrator runs.
- **packaging**: wheel contents and metadata, sdist contents, installing the wheel in a
  clean virtual environment.

## Writing tests

- Use the session `spark` fixture and give each test its own database names (for
  example with a `uuid4` suffix), dropped at the end.
- Keep datasets tiny; assert on exact rows, not just counts.
- Use `tmp_path` for project directories; never write into the repository.
- Helper modules need unique file names (`hf_<area>_helpers.py`): the test folders are
  not packages.

## The load report in a browser

`tests/ui/check_report.mjs` opens made-up reports of up to 400 feeds in an installed Chrome,
Chromium or Edge, without a window. It zooms, drags, searches and opens feeds, and checks that
no line crosses a block, that all text has enough contrast in light and dark, and that the page
makes no request. It takes about half a minute and needs neither Spark nor a download:

```bash
python tests/ui/report_samples.py /tmp/report-pages
node tests/ui/check_report.mjs "$(command -v google-chrome)" /tmp/report-pages /tmp/report-check
```

## Scale tests

`tests/scale/` runs all four load types through the Orchestrator on millions of rows and
compares every target with an oracle rebuilt from the source's Delta history. They are
skipped unless `HF_SCALE=1`:

```bash
HF_SCALE=1 HF_SCALE_ROWS=2000000 HF_SPARK_DRIVER_MEMORY=8g pytest -v tests/scale
```

See `tests/scale/README.md`. They are for occasional manual runs, not CI.
