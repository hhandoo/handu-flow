# Executive summary

> **Figures from before the last fixes.** The numbers here belong to commit `f55c4f2`. The
> complete regression, scale scenario and benchmark have not run on the final code yet; see
> `HANDOVER.md`.

**handu-flow on `dev` is ready for a pilot on non-critical Delta tables. It is not yet
proven for production on a cloud platform.**

| Question | Answer |
|---|---|
| Does it load correct data? | Yes in every tested case. No confirmed defect is open |
| Serious defects (P1) | 8 found, 8 fixed |
| All confirmed defects | 92 found, 92 fixed |
| Final regression | 2092 passed, 0 failed, 2 skipped, 8 expected failures |
| Large data | All four load types correct at 10 million rows on one machine |
| Security | No open finding; configuration is trusted by design |
| Biggest gap | Never run on Databricks, Unity Catalog or a cloud object store |

## Why the released version should be replaced

The testers worked on the source code of release 1.0.1 (the same as commit `e58eb23`), so
that release has the defects found in the first round. Overlapping runs could append
rows twice, and some mistakes in the data or the configuration were passed over silently.
The fixes are on `dev` only, until a release is approved.

## What decides about production

1. A test on the target platform, with overlapping runs and a killed driver.
2. A pilot that compares every target with its source after each run.
3. A release from `main`: the published version 1.0.1 has none of these fixes.

Details: `FINAL_ENTERPRISE_READINESS_REPORT.md`.
