# Master prompt: finish the handu-flow enterprise QA engagement

Paste everything below the line into a new Claude Code session on a Linux machine. It needs
nothing from the computer the work was done on before.

---

You are finishing an independent, enterprise-grade QA and remediation engagement on
**handu-flow** (Python 3.13, PySpark 4.x, delta-spark; YAML-configured lakehouse loads:
FULL_LOAD, APPEND_LOAD, INCREMENTAL_CDC, SCD_TYPE_2). Act as the principal QA lead. The fixes
are written and pushed to `dev`. **What is missing is the proof on the final code, the final
figures in the reports, and the pull request.** Do not start new features or redesigns.

Read first, in this order: `artifacts/enterprise-qa/HANDOVER.md` (exact state, what was and
was not tested), `artifacts/enterprise-qa/DEFECT_REGISTER.md`, `docs/load-types.md` (above all
"Values the change feed alters"), `docs/TESTING.md`.

## Step 0: set up the machine

1. Check the machine and write down what it has: `nproc`, `free -g`, `df -h . /dev/shm`.
2. Install Git, Java 21 (OpenJDK, `JAVA_HOME` set), Python 3.13 (`uv python install 3.13`
   works) and the GitHub CLI. Work as a normal user, not as root: some tests about file
   permissions mean nothing as root.
3. Get the code and the environment:

   ```bash
   git clone https://github.com/hhandoo/handu-flow.git && cd handu-flow && git checkout dev
   python3.13 -m venv .venv && source .venv/bin/activate
   pip install -e ".[dev]" pytest-cov pytest-xdist
   pip install pyspark==4.3.0 delta-spark==4.5.0
   ```

   The two pins repeat the versions tested so far. If pip refuses them, stop and find out why.
4. `gh auth status` must show an account that can push. If not, ask the owner to log in; never
   ask for a token in the chat.
5. Start Spark once with a single test before any parallel run, so that the Delta jars are
   downloaded once. Parallel first downloads corrupt the Ivy cache (`JAVA_GATEWAY_EXITED`).

   ```bash
   python -m pytest -q -p no:cacheprovider tests/qa/full/test_qa_full_chain.py
   ```

## Memory and long runs: read this before starting anything

- **One heavy run at a time.** The last overnight run was lost because a 13-worker regression,
  a second test run and a reviewer's Spark jobs together used up 54 GB, and Linux killed them.
  A reviewer agent may read code while a suite runs, but not start Spark.
- Allow about 3.5 GB of memory per pytest worker, and count data in `/dev/shm` as memory.
  With 54 GB, 12 workers is the ceiling; with 32 GB use 7. Watch `free -g` for the first
  minutes and stop your own run if less than 3 GB is available.
- Start long runs detached and log to a file, so that they survive a closed session:
  `setsid nohup ... > run.log 2>&1 &`. Before you start anything again after an interruption,
  check whether the old run is still writing.
- Never let two runs share a Spark warehouse, metastore or results folder. Delete test data
  directly after each part, and keep at least 40 GB of disk free.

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
    any release (PyPI) happen only after the owner explicitly approves. The owner has
    asked for one pull request, `dev` to `main`, when step 6 below is reached: open it,
    never merge it. Put no model identifiers in commits, code, artifacts or the pull
    request; the commit trailer is `Co-Authored-By: Claude <noreply@anthropic.com>`.
13. Never touch the separate `handu-phase` and `handu-forge` projects.
14. Never send the owner's email address or other private details to an outside service.

## Error codes in use (keep unique; regenerate `docs/ERROR_CODES.md` with `scripts/generate_error_codes.py`)

- HF-LOAD-023..026: lease held, lease lost, lease unsupported, source changed since the
  checks.
- HF-LOAD-027..029: partitioning failed, custom selection not a query, load time not
  after target.
- HF-CONFIGURATION-006: invalid `[LOAD_LEASE]` section.
- HF-DATA-QUALITY-017.
- HF-VALIDATION up to 115.

## Remaining work, in order

1. **Run the tests nearest to the last change.** They must all pass:

   ```bash
   python -m pytest -p no:cacheprovider -n 4 --dist worksteal \
     tests/unit/test_housekeeping.py \
     tests/integration/data_flow_manager/lease_loads/test_pinned_source.py \
     tests/qa/adversarial/test_qa_feed_values.py \
     tests/qa/adversarial/test_qa_feed_values_append.py \
     tests/qa/append tests/qa/cdc/test_qa_cdc_sequences.py tests/qa/full \
     tests/qa/spark_delta
   ```

2. **Full regression on the head of `dev`**, detached, about an hour on 20 threads:

   ```bash
   HF_RESULTS_DIR=/path/with/space/final HF_JOBS=12 HF_SKIP="scale bench" \
     bash scripts/run_full_regression.sh
   ```

   - Expected: no failure and **no expected failure** (there are no open defects any more).
     Known skips: a log folder of another user (needs root), and `actionlint` if missing.
   - A failure is a finding, not noise. Find the root cause, decide from the documentation
     whether the code or the test is wrong, fix it with a regression test, have an independent
     agent review a significant fix, and **repeat the whole regression on the final commit**.
3. **Scale scenario** at 1,000, 100,000, 1,000,000 and, if memory allows, 5,000,000 rows: 8 of
   8 tests each. The load code changed since the last scale run, so the old result does not count.

   ```bash
   HF_SCALE=1 HF_SCALE_ROWS=1000000 HF_SCALE_WAREHOUSE=/path/with/space/wh \
     HF_SPARK_MASTER="local[16]" HF_SPARK_DRIVER_MEMORY=20g HF_SPARK_SHUFFLE_PARTITIONS=64 \
     python -m pytest tests/scale -v -p no:cacheprovider
   ```

4. **Benchmark**, alone on the machine, all four load types:

   ```bash
   python tests/qa/perf/run_benchmark.py --rows 1000 100000 1000000 5000000 \
     --out /path/with/space/bench --master "local[16]" --driver-memory 20g \
     --shuffle-partitions 64 --timeout 3600
   ```

   Adapt cores and memory to the machine and record them. Another machine gives other times:
   replace the whole table, never mix two machines in it. If a tier does not fit, write "not
   run" and why. Never extrapolate.
5. **Put the results into the reports** in `artifacts/enterprise-qa/`. The texts about defects
   are already up to date. What is still from the older commit `f55c4f2`:
   - `TEST_COVERAGE_MATRIX.md`: every number, the 8 expected failures (now 0), the commit, the
     machine, the note at the top. `CONCURRENCY_REPORT.md`: test counts.
   - `PERFORMANCE_REPORT.md`: all tables and the note at the top. Mention that an `APPEND_LOAD`
     whose new rows hold values the change feed alters costs about five times as much as one
     without (one measurement on a busy machine, 3 million rows in 12 commits: 85 s against 17 s).
   - `EXECUTIVE_SUMMARY.md` and `FINAL_ENTERPRISE_READINESS_REPORT.md`: test totals, commit, the
     note at the top.
   - Evidence: JUnit and coverage files in `evidence/final_regression/`, benchmark results in
     `evidence/performance/`. Remove private paths and user names from them first.
   - Then `ruff check`, `ruff format --check`, `mypy src`, commit, push `dev`, and wait until
     CI, Security and Configurator are green on GitHub.
6. **Open the pull request `dev` to `main`** with `gh pr create`: what changed, the test totals,
   upgrade notes from `CHANGELOG.md`, and the limits below. Check its CI. **Do not merge it, do
   not enable auto-merge, do not publish a release**: the owner approves both.
7. **Brief the owner** in plain words: overall assessment; tests run, passed, failed, skipped;
   defects found and fixed; data integrity; performance; security; remaining risks; whether it is
   ready for a pilot; what is needed before production.

## Limits to state honestly in the pull request and the briefing

- Never run on Databricks, Unity Catalog, S3, ADLS or GCS, nor on several machines. This is the
  largest open risk; it needs an isolated test location from the owner, never production.
- No transaction across several tables; other programs that write to a target are not fenced off.
- The desktop app's real window and installer were never opened or built.
- The row hash of a `MAP` not stored sorted by key differs from the one of release 1.0.1. Keyed
  loads compare the values as well, so this is not taken for a change.
- An `APPEND_LOAD` can stop with `HF-LOAD-012` where the change feed's rows cannot be told apart
  for certain. That is intended: it writes nothing instead of guessing.
- An `APPEND_LOAD` behind a `FULL_LOAD` appends every row of each reload again, also of one
  caused by an `OPTIMIZE` of the first source. That is documented behaviour.
- "No open defect" means that none is known.

## How to work

- One builder and one independent reviewer per fix is the norm. Say how many agents you start;
  the owner watches token use.
- Give short status updates: what passed, what failed, what is next.
