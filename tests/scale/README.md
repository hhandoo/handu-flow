# Scale tests

End-to-end tests of FULL_LOAD, APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 through the
Orchestrator on millions of rows. Skipped unless `HF_SCALE=1`.

```bash
HF_SCALE=1 HF_SCALE_ROWS=2000000 HF_SPARK_DRIVER_MEMORY=8g \
  python -m pytest -p no:cacheprovider -v --tb=short tests/scale 2>&1 | tee scale_run.log
```

Settings: `HF_SCALE_ROWS` (default 2,000,000), `HF_SPARK_MASTER` (local[*]),
`HF_SPARK_DRIVER_MEMORY` (8g), `HF_SPARK_SHUFFLE_PARTITIONS` (64), `HF_SCALE_WAREHOUSE`
(directory with free disk space; default a pytest temp dir).

The tests run in order and share one source table; each one changes the source, runs
the Orchestrator and checks all four targets against an oracle rebuilt from the
source's Delta history. A failure lists every problem of every target.
