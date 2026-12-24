# QA engagement handover (2026-12-24)

State of `dev` at hand-over. Work moves to the owner's local WSL clone.

## Verified on the owner's machine (WSL, 20 cores)
- Commit eee3665 (phase B: target lease C30 + run snapshot C18): ruff, mypy, bandit,
  pip-audit, build, twine, clean wheel/sdist installs all pass; existing suite 1092
  passed / 0 failed; QA suite 660 passed / 109 failed; coverage 93 %.

## On dev since then, NOT yet verified by a full run
- Round 2 merge (r2_dispatch, r2_incremental, r2_base), each fix independently
  reviewed and approved on its own branch; the merge itself was NOT independently
  reviewed (the reviewer was stopped). r2_base codes renumbered to HF-LOAD-027..029.
- P1 fix: fenced writes (lease child session) now get the caller's Spark session
  settings (`child_session` in `src/handuflow/data_flow_manager/lease.py`);
  regression tests in `tests/integration/data_flow_manager/lease_loads/test_child_session_settings.py`
  (fail without the fix, pass with it). Not yet independently reviewed.
- QA oracles made lease-aware (`change_free_lease_versions` in `tests/qa/hf_qa_helpers.py`),
  RunResult shape test, overlap test rewrite. These 13 tests were NOT run after the
  change (run stopped at hand-over).
- Regression script builds the wheel before the functional suites.

## Next steps
1. Full regression: `HF_JOBS=16 HF_SKIP="scale bench" bash scripts/run_full_regression.sh`.
   Expect remaining red only for the open defects below.
2. Independent review of: the round 2 merge commits (77cc5c2, ff9963d, 1fd794e, f8889a5),
   the child-session fix (6fc2465) and the oracle commit (9667f35).
3. C07: re-base the 20 `test_config_ini_problem_stops_run_at_validation` cases to the
   documented ConfigurationError (owner approved); fix CONFIGURATION.md intro and
   ARCHITECTURE.md lifecycle step 2 / planner-cycle wording.
4. Open defects that need an owner design decision (options are in the round 2
   results): C29 map entry order in the row hash; NEW-adversarial-2/3 Delta's change
   feed repairs invalid UTF-8 / shifts pre-1582 dates under LEGACY parser; C16
   custom_check still runs statements; C48 partition_columns change on an existing
   target; C40 what custom_selection may read; NEW-adversarial-7 empty string in a
   partition column.
5. Not run yet: scale tiers 1M/5M/10M and the benchmark; any run on cloud object
   storage or Unity Catalog (required by the lease design before main).
6. The 13 reports and the final briefing (artifacts/enterprise-qa/).

## Readiness
Not production-ready yet. Pilot on non-critical data is reasonable after steps 1-3.
Not provided by design: multi-table atomicity; fencing of non-handu-flow writers.
