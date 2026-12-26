# Changes made by this audit

Base: `b66cac0` on `dev`. The audit is commit `43fcc6c`. "Release 1.1.0" at the end lists what
came after it.

## Behaviour changes, with migration

| Change | Who notices | What to do |
|---|---|---|
| At most 32 feeds of a wave load at once (was: no limit) | Projects with more than 32 feeds in a wave | Set `[ORCHESTRATION] max_parallel_feeds` (1 to 256) |
| `INCREMENTAL_CDC`, `SCD_TYPE_2` refuse a load (`HF-LOAD-019`) that would leave old or missing values in a column | Projects that add a field to `enforce_schema`, or drop a column and add it again | Set the target property `handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON'` once |
| `FULL_LOAD` reloads after `enforce_schema` changed | Same | Nothing |
| `threshold: .nan` is rejected (`HF-VALIDATION-094`) | Feeds that use it | Write a number |
| An unreadable feed file gives `HF-VALIDATION-064`, an impossible date `-065` (was: unexpected error) | Callers that match on codes | Nothing, unless you matched the old error |
| A `VARCHAR(n)` target column is widened when its source column was | Owners of such targets | Nothing |
| The lease heartbeat uses up to 8 threads, and a commit may renew the lease first | Nobody, normally | Nothing |
| `enforce_schema` `nullable: false` is enforced (`HF-LOAD-005`) | Feeds whose source holds `NULL` in such a field | Before upgrading, correct the source or write `nullable: true` |
| Keyed loads refuse a `CHAR(n)` source column that became `VARCHAR` or `STRING` (`HF-LOAD-019`) | Owners of such sources | Set `handuflow.nextLoadMode` once |
| An unreadable Delta history stops the load (`HF-LOAD-009`) | Nobody, normally | Run again when it is readable |
| Each complete run adds a row to `t_system_restore` in the staging schema | Owners of the staging schema | Nothing, or `[RESTORE] enabled = false` |
| After a restore, runs load nothing until the hold is released | Callers of `restore()` | `release_restore_hold()` |

New: the restore calls of `Orchestrator` and their result classes, `RestoreError`,
`RunStage.RESTORE_HOLD`, `RunResult.restore_point_id`, `Orchestrator(..., storage_provider=...)`,
target property `handuflow.staleColumns`; codes `HF-CONFIGURATION-008`, `-009` and
`HF-RESTORE-001` to `-009`. No public name,
error code or exception class was removed or renamed. **Dependencies: no change.**

## Source files

| File (under `src/handuflow`) | Change |
|---|---|
| `restore/` (6 files), `platform/exceptions/{errors,domains}/restore.py`, `platform/configurator/dataclasses/restore.py` | **new**: system restore |
| `orchestrator/orchestrator.py`, `run_result.py`, `reporting/recorder.py`, `assets/report.{js,css}` | the restore calls, the hold, the restore point of a run; storage provider (A-22) |
| `data_flow_manager/driver_commit.py` | **new**: O-01 |
| `data_quality/shared_counts.py` | **new**: O-05 |
| `data_flow_manager/housekeeping.py`, `run_snapshot.py` | O-04, O-07; which commits a restore took back |
| `platform/configurator/dataclasses/orchestration.py` | **new**: the `[ORCHESTRATION]` settings |
| `platform/configurator/dataclasses/__init__.py`, `context.py`, `configurator.py` | read that section |
| `platform/exceptions/errors/configuration.py` | `HF-CONFIGURATION-008` |
| `data_flow_manager/load_dispatcher.py` | bounded pool; waiting feeds do not start after an interrupt |
| `data_flow_manager/lease.py` | A-01, A-05, A-06, A-07, O-01; renewals pause during a `RESTORE` |
| `data_flow_manager/load_strategy/incremental.py` | A-02, A-03, A-04, A-12, A-13, A-18, O-02; reads only commits in force after a system restore |
| `data_flow_manager/load_strategy/append_load.py` | the same, for `APPEND_LOAD` |
| `data_flow_manager/load_strategy/full_load.py` | A-14 |
| `data_flow_manager/load_strategy/base.py` | A-23, O-02, O-04, O-07; five unreferenced private methods removed |
| `data_flow_manager/load_strategy/scd_type_2.py` | O-03 |
| `data_quality/base.py`, `checks/{null,not_blank,duplicate,range}_check.py` | A-10, A-11, A-17, O-05, O-06 |
| `platform/validation/base.py` | unreferenced `_file_exists` removed |
| `platform/validation/validations/_common.py` | A-16, A-20 |
| `platform/validation/validations/enforce_data_quality_checks.py` | A-09 |
| `platform/logging/standard.py` | A-15 |
| `reporting/writer.py` | A-19 |

Outside the package: `configurator/handuflow_configurator/engine.py` and `guide.py` (the new
section), `MANIFEST.in` (`audit_reports/` stays out of the sdist).

## Deleted files

`src/handuflow/data_flow_manager/dataclass/transfer_config.py`: its only user was
`LoadStrategy._generate_transfer_config`, which nothing called. Checked: references in source,
tests, docs, configurator, scripts and CI; not exported; absent from the built wheel without effect.

130 of the 133 tracked files under `artifacts/enterprise-qa/`: reports and raw evidence of an earlier
quality round (owner's decision: keep only what is needed). They stay in the Git history before this
commit. Kept, because the documentation refers to them: `DEFECT_REGISTER.md`,
`PERFORMANCE_REPORT.md` and `designs/C30_LEASE_AND_C18_PINNING_DESIGN.md`. Checked: references in
documentation, tests, scripts, CI and packaging. Tests that wrote evidence there now write to
`tests/reports/`, which Git ignores.

## Documentation

`docs/restore.md` (rewritten: it was a design), `CONFIGURATION.md`, `ARCHITECTURE.md`, `API_REFERENCE.md`, `USER_GUIDE.md`, `load-types.md`,
`ERROR_CODES.md` (generated), `README.md`, `CHANGELOG.md`.

## Tests

New: `tests/unit/test_parallel_feeds.py`, `tests/unit/test_audit_edge_values.py`,
`tests/integration/data_flow_manager/lease/test_lease_many_targets.py`,
`tests/integration/data_flow_manager/lease_loads/test_active_session.py`,
`tests/integration/data_quality/stage3/test_dq_one_pass.py`,
`tests/qa/cdc/test_qa_columns_without_values.py`, `test_qa_required_fields_and_reads.py`,
`tests/integration/data_flow_manager/lease/test_lease_driver_renewal.py`,
`tests/qa/dq/test_qa_dq_shared_scans.py`, `tests/unit/test_readme_links.py`,
`tests/unit/test_restore_parts.py`, `tests/qa/restore/` (four files).

Changed:

- `lease/test_lease_fencing.py`: the commit margin test now makes the renewal fail, because a check
  renews first. It still requires the refusal.
- `tests/qa/dq/test_qa_dq_run_snapshot.py`: its blocking function waits on one row instead of all.
  It used to occupy both task slots and starve the commit it waited for. Same assertions.
- `tests/qa/validation/test_qa_validation_feed_fields.py`, `test_qa_validation_yaml.py`: new cases.

- `tests/qa/concurrency/`: three tests list the staging schema and now leave the new table out.
- `tests/unit/test_public_api.py`, `test_reporting.py`, `tests/ui/report_samples.py`: the new stage
  and field.
- Tests that wrote into `artifacts/` write to `tests/reports/`.

No test was removed, skipped or weakened.

## Release 1.1.0

After the audit. Reasons: `CODE_AUDIT.md`, "Found while preparing 1.1.0".

| File | Change |
|---|---|
| `data_flow_manager/load_strategy/incremental.py`, `driver_commit.py` | a source partitioned anew; a `RESTORE` as the newest commit |
| `data_flow_manager/run_snapshot.py`, `plan_inspection.py`, `data_quality/manager.py` | tables that are not Delta are refreshed |
| `data_flow_manager/sql_files.py` | **new**: reads SQL files; moved out of `load_strategy/base.py` |
| `restore/table_state.py` | compares the table id |
| `reporting/{feeds,recorder,compatibility}.py` | the report shows the right key and state |
| `platform/storage/providers/local.py` | deletes a folder also when another process deletes in it (Python 3.12) |
| `pyproject.toml`, `pr-validation.yml` | **Python 3.12 is supported** (was: 3.13) |
| `examples/`, `docs/guides/`, `docs/FAQ.md`, `docs/GLOSSARY.md`, `mkdocs.yml`, `docs.yml` | examples, guides and the documentation site |

The stand-ins for `shutil.rmtree` in `tests/integration/platform/storage/test_delete.py` take its
new argument. No test was removed, skipped or weakened. No dependency, public name or error code changed.
