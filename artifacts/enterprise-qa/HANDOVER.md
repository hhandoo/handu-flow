# QA engagement handover (2026-12-25)

The work moves to another Linux machine. `MASTER_PROMPT.md` says what to do; this file says
where things stand.

## State

All confirmed defects have a fix with a regression test on `dev`. **The complete regression has
not run on the final code**, so `dev` is not yet proven ready for `main`.

| Commit | What it holds |
|---|---|
| `05eef9a` | First fixes of C29 (map part), C40, NEW-adversarial-2, -3 and the append after a repartitioning by hand |
| `3e01edc` | Commits of handu-flow's own lease are no longer taken for new data |
| `176e61e` | Append matching rewritten after the first review |
| `11c6a15` | Three findings of the second review |
| The commit that brings this file | `OPTIMIZE` counts as a new source version again; a third certain case in append matching; one stricter check |

## What was tested, and on which commit

| What | Commit | Result |
|---|---|---|
| Complete regression, scale scenario up to 5 million rows, benchmark up to 10 million | `f55c4f2`, before these fixes | All passed, 8 expected failures of the four defects open then |
| Static checks, packaging, unit and integration | `11c6a15` | All passed, 1314 unit and integration tests |
| QA suite (`tests/qa`) | `3e01edc` | 852 passed, 7 failed, 2 skipped. The 7 used the old rule for map hashes in the test's own oracle; they passed after it was corrected |
| QA suite (`tests/qa`) | `11c6a15` | **Stopped at about 80 %** when the machine ran out of memory. One failure until then: `test_source_optimize_commit_in_range_changes_nothing`. It was right, and the code was changed |
| GitHub CI and Security | `11c6a15` | Passed |
| Tests nearest to the last change | Final commit | 57 passed, 0 failed (append values, append core, chains, housekeeping). A run of 55 tests on maintenance, pinning, append and CDC, partly the same ones, passed just before one stricter check was added to the append matching |
| Complete regression, scale scenario, benchmark | Final commit | **Not run** |

## Independent review

Two reviewers who did not write the fixes tried to break them. The first had two rounds on the
append and change-feed code; all findings are fixed except these, which are accepted:

- An `APPEND_LOAD` without a unique column can be refused (`HF-LOAD-012`) although nothing was
  altered. Loud, and nothing is written.
- After a column was dropped and added again, a row with text that is not valid UTF-8 keeps its
  old value in it, as an ordinary row does.

13 random histories gave no wrong row in any load type; 7 of 24 append rounds were refused. The
last commit was reviewed by reading only. The second reviewer's four findings (custom queries,
housekeeping commits) were fixed in `176e61e`, but that reviewer has not checked the fixes.

Never tested by the reviewers: the append matching with the lease on, auto-compaction, files
removed by a real `VACUUM`, type widening inside a range with altered values, Databricks
collations.

## Figures in the reports

The defect texts are up to date. The numbers in `TEST_COVERAGE_MATRIX.md`,
`PERFORMANCE_REPORT.md`, `CONCURRENCY_REPORT.md`, `EXECUTIVE_SUMMARY.md` and
`FINAL_ENTERPRISE_READINESS_REPORT.md` are still those of `f55c4f2`.
