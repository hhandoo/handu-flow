# Final enterprise readiness report

## Verdict by use

| Use | Verdict |
|---|---|
| Development and tests | Ready |
| Pilot on non-critical tables, one driver, WSL2 or Linux with local or HDFS-like storage | **Ready**, with the conditions below |
| Production on Databricks, Unity Catalog or object storage | **Not proven**: no test there |
| Data where one missed update is not acceptable and text can be invalid UTF-8 | **Not ready** (NEW-adversarial-2) |
| Several tables that must change together | **Not supported** by design |

## Basis

| Area | State | Report |
|---|---|---|
| Data integrity | Good; four documented exceptions | `DATA_INTEGRITY_REPORT.md` |
| Load types | Good | `LOAD_STRATEGY_REPORT.md` |
| Overlapping runs | Good on one machine; not tested on several | `CONCURRENCY_REPORT.md` |
| Recovery | Good; no restore points | `FAILURE_RECOVERY_REPORT.md` |
| Performance | Measured up to 10 million rows on one machine | `PERFORMANCE_REPORT.md` |
| Security | Good within its trust model; no external test | `SECURITY_REPORT.md` |
| Packaging | Good; the new release workflow has not published yet | `PACKAGING_REPORT.md` |
| Licences | Good | `LICENSING_REVIEW.md` |
| Desktop app | Beta; its real window and installer are untested | `configurator/README.md` |

## Conditions for a pilot

1. Compare each target with its source after every run, independently of handu-flow.
2. Upgrade every scheduler and driver of a project at the same time.
3. Let nothing else write to the targets, and do not repartition the source of an
   `APPEND_LOAD` by hand.
4. Keep a copy of `APPEND_LOAD` and `SCD_TYPE_2` targets that cannot be rebuilt.
5. Watch for `HF-LOAD-023` (another run holds the target) and set the lease wait to fit
   the schedule.

## Needed before production

1. Tests on the real platform: overlapping runs, a killed driver, expiry of the lease, and
   whether Delta there keeps the commit information handu-flow relies on.
2. A pilot of a few weeks.
3. A decision on C29, C40, NEW-adversarial-2 and NEW-adversarial-3.
4. A test at the real data volume on the real cluster.
5. A release from `main`, approved by the owner.

## Limits of this assessment

The tests, the fixes and the reviews were made with AI assistance, by separate agents for
testing, verification, fixing and review. No outside company audited the code. All runs
used one machine and one combination of versions.
