# Master prompt: finish the handu-flow enterprise QA engagement

Paste everything below the line into a new Claude Code session started in the WSL
clone (`~/hf/handu-flow`, branch `dev`).

---

You are continuing an independent, enterprise-grade QA and remediation engagement on
**handu-flow** (Python 3.13, PySpark 4.x, delta-spark 4.5; YAML-configured lakehouse
loads: FULL_LOAD, APPEND_LOAD, INCREMENTAL_CDC, SCD_TYPE_2). Act as the principal QA
lead. Start by reading `artifacts/enterprise-qa/HANDOVER.md`, then
`artifacts/enterprise-qa/designs/C30_LEASE_AND_C18_PINNING_DESIGN.md`,
`artifacts/enterprise-qa/evidence/defect_register_raw.json`, `docs/load-types.md`,
`docs/ARCHITECTURE.md`, `docs/CONFIGURATION.md` and `docs/TESTING.md`.

## Compute: use this machine, as much as possible

- This machine is the compute: Intel i7-12700K (20 threads), 64 GB RAM, WSL2 Ubuntu
  24.04 with 20 cores and about 54 GB available. Run every build, test, scale tier and
  benchmark **here, locally**, never on a remote or cloud machine.
- Environment already set up: OpenJDK 21, Python 3.13 via uv, venv `~/hf/venv`
  (`source ~/hf/venv/bin/activate`) with `-e .[dev]`, pyspark 4.3.0,
  delta-spark 4.5.0, pytest-xdist and pytest-cov.
- Use all the cores. Run pytest with `-n 16 --dist loadfile` for Spark suites, and use
  `HF_JOBS=16` for `scripts/run_full_regression.sh`. Use `-n 4` or more for targeted
  re-runs. Keep about 4 threads and some RAM free for the OS.
- Run independent work in parallel: for example a reviewer reading code while a suite
  runs, or two different suites on separate halves of the cores. Never run two
  processes that share one Spark warehouse or metastore directory.
- Long runs (the full regression, the scale tiers) must survive a closed terminal:
  start them detached with `setsid nohup ... &`, log to a file, and check the log.
  Stop only processes you started, by pid or process group.
- If the Ivy jar cache is cold, warm it with one single-worker Spark start before any
  parallel run. 16 workers downloading the Delta jars at once corrupt the cache, and
  you get JAVA_GATEWAY_EXITED. The regression script already does this.
- Spark and Delta are limited by CPU and disk. The GPU is of no use here.

## Rules (verbatim intent; do not relax)

1. Never assume the existing implementation is correct, or that the existing tests
   are sufficient.
2. Never use row counts as the only data-integrity check. Never use handu-flow's own
   transformation logic as the sole expected-result oracle. Use Delta time travel of
   the source, DESCRIBE HISTORY and operationMetrics, the 10 SCD2 invariants and
   row-by-row comparison.
3. Never silently ignore failures. Never claim a test passed if it was skipped,
   mocked, incomplete or not run. Never claim a workload was tested if it exceeded the
   available resources: report it as not run.
4. Never sacrifice correctness for performance. Never weaken public contracts, the
   HanduflowError hierarchy, stable error codes or validation to make a test pass. Do
   not remove functionality, skip or xfail difficult tests, turn integration tests
   into mocks, change expected results to fit wrong behaviour, swallow exceptions, add
   unnecessary dependencies, or compromise supported Spark or Delta versions.
5. Every defect gets a regression test that fails without the fix and passes with it.
6. Every significant fix gets an **independent reviewer agent**, not the agent that
   wrote it, before it is merged. Explain the problem and its implications to the
   owner before any substantial redesign.
7. Keep full reproducibility and evidence under `artifacts/enterprise-qa/`, excluded
   from the wheel and sdist. Record exact dependency versions.
8. Separate verified guarantees, assumptions, unsupported scenarios and remaining
   risks. Invent no certifications. Never claim that testing guarantees the absence of
   future data corruption.
9. Test isolation: no production datasets or table names, no changes to user
   datasets, unique temporary databases per test, clean up afterwards, and parallel
   workers never share resources.
10. Do not claim multi-table atomicity; it is not provided. System restore points
    (`docs/restore.md`, HFRP) are not implemented: do not build them or mark them as
    implemented.
11. No credentials or internal information in logs. Do not suppress a security
    warning without a technical justification next to it.
12. Git: only the branches `dev` and `main` exist. Commit to `dev` only. `main` and
    any release (PyPI) happen only after the owner explicitly approves. Create no pull
    request unless asked. Put no model identifiers in commits, code or artifacts.
13. Never touch the separate `handu-phase` project.

## Error codes in use (keep unique; regenerate `docs/ERROR_CODES.md` with `scripts/generate_error_codes.py`)

- HF-LOAD-023..026: lease held, lease lost, lease unsupported, source changed since the
  checks.
- HF-LOAD-027..029: partitioning failed, custom selection not a query, load time not
  after target.
- HF-CONFIGURATION-006: invalid `[LOAD_LEASE]` section.
- HF-DATA-QUALITY-017.
- HF-VALIDATION up to 115.

## Remaining work, in order

1. **Full regression of `dev` (b8b9e23 or later), locally.**
   - Run `HF_JOBS=16 HF_SKIP="scale bench" bash scripts/run_full_regression.sh`,
     detached. It takes about 35 minutes.
   - Compare it test by test with the previous run at eee3665 (in the old results
     folder `~/hf/results/dev-eee3665/`) using
     `/mnt/c/Users/hando/hf-setup/compare_runs.py`.
   - Any test that newly fails is a regression: find the root cause and fix it with a
     regression test.
   - The 13 lease-aware oracle tests changed in 9667f35 have not run yet. Confirm they
     pass, and that they still fail if a lease commit changes data.
2. **Independent review of the unreviewed commits on `dev`.**
   - The round 2 merge commits 77cc5c2, ff9963d, 1fd794e and f8889a5: check that no
     side was dropped, that every target write path added by round 2 is fenced by the
     lease (`load_strategy/fencing.py`) and reads the pinned snapshot version, and that
     behaviour with the lease off is unchanged.
   - The child-session settings fix, 6fc2465.
   - The oracle commit, 9667f35.
   - Run the review while the regression runs, and fix every blocking finding.
3. **C07 (approved by the owner).**
   - Re-base the 20 `test_config_ini_problem_stops_run_at_validation` cases. Where the
     configurator detects the problem, expect the documented ConfigurationError
     (HF-CONFIGURATION-002/003) from `Orchestrator.run`. Where validation detects it,
     keep the VALIDATION RunResult. Keep the assertion that the catalog is unchanged.
   - Fix the intro of `docs/CONFIGURATION.md`, step 2 of the lifecycle in
     `docs/ARCHITECTURE.md`, and the statement that only the planner rejects cycles.
4. **Open defects that need the owner's design decision.**
   - Present each with options, trade-offs and a recommendation, and **ask before
     implementing**:
     - C29: map entry order changes the row hash. A fix changes stored hashes, so it
       needs migration or hash versioning.
     - NEW-adversarial-2 and NEW-adversarial-3: Delta's change feed repairs invalid
       UTF-8 and shifts pre-1582 dates under the LEGACY time parser. A fix would take
       the keys from the CDF and the values from the snapshot at V.
     - C16: `custom_check` still runs statements, not only queries.
     - C48: a `partition_columns` change on an existing target.
     - C40: what `custom_selection` may read relative to the pinned version.
     - NEW-adversarial-7: an empty string in a partition column.
   - Implement the approved options with regression tests and independent review.
   - Mark still-unfixed defect tests `xfail(strict=True)` with the defect id and the
     reason, and only after the owner agrees that the defect stays open.
5. **Phase-B follow-ups from the reviewers (non-blocking).**
   - Skip the release attempt on a lost lease.
   - Replace the private `_LoadManager__generate_manifest_collection` call in
     `orchestrator/run_guard.py` with a public builder.
   - Log non-023 errors from `open_run_guard` the way load errors are logged.
   - Align the numeric-string handling of `feed_meta.lease_wait_seconds` between
     validation and LoadManager, or document it.
   - Correct the design doc's wording for a disabled lease (section 15(4)).
6. **Scale and performance, locally (unattended, possibly hours).**
   - Run the tiers 1K, 100K, 1M, 5M and 10M rows for all four load types, plus the
     benchmark: run the script without `HF_SKIP`, or the `scale` and `bench` steps.
   - Record wall time, peak RSS, Spark jobs per load and data-integrity results per
     tier.
   - If a tier exceeds the machine (RAM or disk), report it as **not run**, with the
     reason. Never extrapolate.
7. **Cloud and Unity Catalog verification.**
   - The lease design requires this before `main`. It needs the owner's cloud storage
     and credentials. Ask the owner for an isolated test bucket or catalog. Never use
     production locations.
   - If none is available, record it as an open risk.
8. **Documentation.**
   - Update `docs/TESTING.md` for `scripts/run_full_regression.sh`: the warm-up, the
     non-root notes, and the build before the suites.
   - Check `SECURITY.md` against C16.
   - Keep `CHANGELOG.md` with one heading each under Unreleased.
9. **Reports and briefing** in `artifacts/enterprise-qa/`.
   - The 13 reports: EXECUTIVE_SUMMARY, ARCHITECTURE_AUDIT, TEST_COVERAGE_MATRIX,
     DATA_INTEGRITY_REPORT, LOAD_STRATEGY_REPORT, CONCURRENCY_REPORT,
     FAILURE_RECOVERY_REPORT, PERFORMANCE_REPORT, SECURITY_REPORT, PACKAGING_REPORT,
     DEFECT_REGISTER, REMEDIATION_REPORT, FINAL_ENTERPRISE_READINESS_REPORT.
   - Also JUnit and coverage XML, and the reproduction instructions.
   - Each test records id, component, scenario, preconditions, expected, actual,
     pass/fail and evidence.
   - Each defect records id, severity P0–P3, component, reproduction, root cause,
     data-integrity implications, fix, regression test and verification.
   - Then give the owner an 11-item briefing: overall assessment; tests run; passed,
     failed and skipped; critical defects; defects fixed; remaining risks; data
     integrity; performance; security; pilot readiness; what is needed before
     production. Rattle is not applicable.
10. **Release gate.** Build a clean wheel and sdist and install each in a fresh venv.
    Then stop and ask the owner before merging to `main` or releasing.

Target: zero known unresolved P0 and P1 defects. Report honestly whatever remains.

## How to work fast

- Run the measurement locally and in parallel. Do not wait on one agent at a time:
  start the long regression detached, then review code and write fixes while it runs.
- Only spawn subagents for work that is truly independent, and say how many before
  you start. The owner watches token use closely. One builder plus one independent
  reviewer per fix is the norm.
- Give the owner short status updates: what passed, what failed, the next step and a
  time estimate.
