# Production readiness

**Decision: ready for a controlled pilot on the tested versions. Not yet approved for petabyte
tables, hundreds of feeds, or cloud platforms, because none of these was tested.**

| Area | Status | Evidence |
|---|---|---|
| Load results of all four load types | PASS | `DATA_CORRECTNESS_AUDIT.md`; exact targets up to 1,000,000 rows |
| Known P0 and P1 defects | PASS | all fixed, each with a regression test (`CODE_AUDIT.md`) |
| Recovery after a crash | PASS, local | process-death tests of all four load types |
| Overlapping runs of one target | PASS, local | `tests/qa/concurrency` |
| System restore | PASS, local | `tests/qa/restore`, `tests/unit/test_restore_parts.py`; crash, overlap and rollback cases included |
| Regression of the audit | PASS, with a remark | 2,244 passed, 0 failed, 1 skipped; one later fix was covered by rerunning the affected areas, with one timeout that passed on repetition (`TEST_RESULTS.md`) |
| Final regression for 1.1.0 | PASS | 2,303 passed, 0 failed, 2 skipped (`TEST_RESULTS.md`) |
| 2,000,000 rows, all load types | PASS, one machine, code of the audit | `tests/scale` |
| Static analysis | PASS | ruff, mypy, bandit |
| Wheel and sdist, installed and run | PASS | `scripts/smoke_installed.py` |
| Security | PASS in the tested scope | `SECURITY_AUDIT.md` |
| Backward compatibility | PASS, with behaviour changes | `CHANGELOG_AUDIT.md` |
| Lease during a stage that fills the cluster | PASS, local | O-01: renewed without a Spark task |
| Going back further than the retention (about 7 days by default) | RISK ACCEPTED | documented limit, `docs/restore.md`; raise `vacuum_hours` ahead of time |
| Several targets as one transaction | RISK ACCEPTED | documented limit |
| More than 2,000,000 rows, hundreds of real feeds, restores of many large tables | NOT TESTED | |
| Object stores, Unity Catalog, Databricks, Fabric, Spark Connect | NOT TESTED | no environment; the notebooks in `examples/cloud` say so |
| Windows for the library | NOT TESTED | |
| Clock skew between hosts | NOT TESTED | |
| CI on `dev` (unit tests, small end-to-end run, security, Windows app) | PASS for `2c7d966` | the pull request also ran all integration tests; the changes for 1.1.0 are not pushed yet |
| QA tests and most restore tests in CI | NOT TESTED | no workflow runs them; they passed on one machine |
| Any FAIL or BLOCKED item | none | |

"Risk accepted" records the current design. The owner should confirm these two.

## Before production

1. If you ran an earlier release: set `handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON'` once on
   keyed targets whose source had a column dropped and added again, or whose `enforce_schema`
   gained a field. They may hold wrong values now.
2. Let the pull request to `main` pass: it runs all integration tests in CI.
3. Run a pilot on the real storage and catalog, and compare each target with its source.
4. Practise a restore there once, and decide how far back you must be able to go: that sets
   `vacuum_hours`.
5. Run `tests/scale` or your own large tables on the real cluster.
6. Size `max_parallel_feeds` and `duration_seconds` from that pilot.
