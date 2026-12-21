# Testing

## Layout

```text
tests/
├── conftest.py        session Spark fixture (local, Delta enabled) and the Excel report
├── unit/              no Spark session; under a second
├── integration/       Spark + Delta on small local tables (5–100 rows), per lifecycle stage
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

## What is covered

- **unit**: public API exports, version, error-code catalogs (unique and well formed),
  load-type and check registries against validation, argument errors.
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

## Scale tests

`tests/scale/` runs all four load types through the Orchestrator on millions of rows and
compares every target with an oracle rebuilt from the source's Delta history. They are
skipped unless `HF_SCALE=1`:

```bash
HF_SCALE=1 HF_SCALE_ROWS=2000000 HF_SPARK_DRIVER_MEMORY=8g pytest -v tests/scale
```

See `tests/scale/README.md`. They are for occasional manual runs, not CI.
