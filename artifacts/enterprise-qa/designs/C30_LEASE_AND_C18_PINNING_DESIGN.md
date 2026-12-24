# Design: target lease (C30) and run snapshot (C18)

Status: **approved by the owner on 2026-12-24.** Answers to the open questions (section 15): (1) release the leases after POST_LOAD; (2) `wait_seconds` defaults to 0; (3) no read-only UNCHANGED fast path; (4) the lease is on by default, with `[LOAD_LEASE] enabled=false` as the documented opt-out; (5) verification on cloud storage and Unity Catalog comes later, before the merge to `main`. The work goes to `dev` only.

Correction after phase A: lease commits (acquire, renew, release, break) are change-free `UPDATE <target> SET c = c WHERE false` commits, not empty appends: an empty append writes one empty data file on an unpartitioned named table (judge0 P3). Only on a `delta.appendOnly` target, where Delta refuses UPDATE, is the lease commit an append of zero rows, which writes one empty data file. Where this document still says "empty append" or "zero-partition append" for a lease commit, read the change-free commit.

Date: 2026-12-24. Targets: Python 3.13, `pyspark>=4.1,<5`, `delta-spark>=4.5,<5` (pyproject.toml). Experiments ran on pyspark 4.3.0 and delta 4.5.0, `local[2]`, on a heavily loaded shared 4-CPU machine with a local file system.

Abbreviations: **V** = the source Delta version a run loads. **L** = the progress already recorded on the target (`handuflow.sourceVersion`). **Epoch** = lease generation number. **Scratch** = `/tmp/claude-0/s/646022601528/scratchpad/design/`.

---

## 1. The problem

**C30 (P1): overlapping runs.** Two runs of the same feed can work on the same target at the same time, for example a scheduler retry that starts while the first run is still busy, or two schedulers. Both read the same progress L. Round 1 added guards: an idempotent APPEND id (`txnAppId='handuflow:APPEND_LOAD:<target id>'`, `txnVersion=V`), re-checks of progress before and after the commit, and up to 3 re-plans before HF-LOAD-022 CONCURRENT_LOAD. These narrow the window but are not a lock, as docs/load-types.md "Overlapping runs" says. If the two runs pin different versions V1 < V2 from the same L, the APPEND id does not help (different txnVersions), and a run that pauses between its last check and its commit (GC pause, VM stall) can still append (L, V1] after the other run appended (L, V2]. The result is duplicated rows. The owner chose a **lease on the target**: one run per target, a second run waits or fails with a recoverable error, a crashed holder is taken over automatically, and a stale holder is fenced so its late writes cannot land.

**C18 (P2): PRE_LOAD checks a different version than the load loads.** Today every data-quality check reads the source with `spark.table(...)`, which resolves the latest version when the check executes, and each load later pins its own latest V. A commit that lands between PRE_LOAD and the load is loaded without ever being checked. The QA test `tests/qa/dq/test_qa_dq_orchestrator.py::test_rows_committed_after_the_pre_load_checks_are_not_loaded_unchecked` fails for both FULL_LOAD and APPEND_LOAD on current code (Scratch `c18/qa_c18_baseline.txt`: 2 failed). The owner chose a **run snapshot**: pin each feed's source version once before PRE_LOAD and give the same V to the checks and the load; chained feeds keep today's behaviour, documented; custom SQL and non-Delta sources log that they read latest; POST_LOAD reads each target at the version its load committed. Required order: **acquire lease -> pin V -> PRE_LOAD -> load -> POST_LOAD -> release.**

---

## 2. Decision in one paragraph

Use the **epoch-fenced lease stored in the target's own Delta log** (`lease_fenced`, the unanimous judge winner). Lease ownership is a Delta idempotent-transaction id: appId `handuflow:lease`, `txnVersion = epoch<<20 | seq`. Acquire, release and break are empty commits that carry this id; every handuflow commit that changes target data carries it too, so Delta itself refuses any data commit of an older epoch, inside the commit. Leases are acquired **per run, in the orchestrator**, for all targets of the run in sorted order, before the run snapshot is taken, and released after POST_LOAD. C18 is the run snapshot as designed, with the judges' corrections. Grafted from the runners-up: the acquire-validity deadline and the BROKEN idea (lease_table), the first-load create race handling and the merged progress step (lease_props), the operator status helper, and the end-to-end pause tests for all four load types.

---

## 3. The lease mechanism

### 3.1 Where the state lives

All state is in the target's Delta log. There is no lease table and no internal Delta class.

| Piece | Where | Role |
|---|---|---|
| Authority | Delta SetTransaction version for appId `handuflow:lease` | Decides who may write. Kept in snapshots and checkpoints; survives RESTORE (Scratch `fencing-first/e6_named_full_load.py` 3a/3b). |
| Token | `epoch<<20 \| seq` | Low 20 bits number the fenced commits within an epoch (max 1,048,575 per lease). |
| Description | `commitInfo.userMetadata` = `handuflow:lease:{json}` | Human/diagnostic record: op (acquire, renew, release, break), epoch, run_id, system_name, feeds, host, pid, Spark applicationId, duration_s, nonce, acquired_at. Informational only, never trusted for safety. |
| Epoch mirror (graft) | userMetadata of every fenced **data** commit: `handuflow:<run_id>:<uuid>;lease=<epoch>` | Lets a reader find the epoch even if lease records scrolled out of the history window. |
| Heartbeat | separate appId `handuflow:lease-hb`, `txnVersion = epoch<<20 \| n` | Renewal. Must NOT use the lease appId: a renew on the lease appId aborted the holder's own in-flight MERGE (`fencing-first/e2_fencing.py` c2), while the `-hb` appId did not (c1, c4). |

Reading state = `DESCRIBE HISTORY t LIMIT N` (default N=50), newest lease record and highest epoch seen in records and mirrors.

### 3.2 The two Delta rules that make it work

1. A write whose txnVersion is **not above** the table's current version for its appId is **skipped** (no commit). Checked when the transaction starts.
2. A write whose read snapshot is **older than** a winning commit that set the same appId fails with **ConcurrentTransactionException**.

Together: no fenced commit of epoch e can land after a commit of epoch e' > e, whether the stale write started after the takeover (rule 1) or was in flight (rule 2). No clock is involved.

### 3.3 Acquire

Done by the orchestrator, after validation, for every distinct target identity of the run (normalised with the shared `table_identity()`, see section 8), **in sorted order** (deadlock-free because every run uses the same order).

1. `t0 = monotonic()` **before** reading anything (graft from lease_table E2).
2. Read state: highest epoch E, newest record R.
3. Free if R is absent, or R.op is release or break. Live if R is acquire/renew of epoch E and not expired (3.6).
4. Live and `wait_seconds = 0`: release any leases this run already took (reverse order), raise **HF-LOAD-023 TARGET_LEASE_HELD**. Live and `wait_seconds > 0`: poll (reads only) every `poll_seconds` ±20% jitter until the run's total wait budget runs out, then the same.
5. Free or expired: commit an **empty** append with `txnAppId='handuflow:lease'`, `txnVersion=(E+1)<<20`, userMetadata = record(acquire, E+1). The empty frame must have **zero partitions** (built from an empty RDD) so the commit has no data file; tests assert `numFiles = 0`. (Judge0 `judge0/own/probe.py` P3: `createDataFrame([], schema)` wrote a 365 B empty file on a named table.) The userMetadata goes through a fresh child session's `spark.databricks.delta.commitInfo.userMetadata` conf.
6. Look for our nonce in history (the existing `_tagged_commit` pattern):
   - Found and returned before `t0 + duration - acquire_margin`: we hold epoch E+1.
   - Found but returned **after** that deadline: treat as not held (someone may legitimately have taken it over already; lease_table E2 saw a 66 s acquire against a 60 s lease). Go back to step 1 within the wait budget.
   - Not found (Delta skipped it): someone else is at E+1 or higher. Re-read. **Never bump the epoch blindly** (judge0): deepen the history read (50 -> 200 -> 800 -> whole log) until a record or mirror is found. Only if the whole remaining log has no lease record at all (log cleanup removed them, so no live holder can exist, because a live holder renews every duration/3 and log retention is 30 days) may the run search upward: propose 2E, 4E, ... then binary-search down. Skipped proposals cost nothing.
   - ConcurrentTransactionException, ProtocolChangedException or MetadataChangedException: another acquirer won. Re-read, back to step 2.

Why exactly one wins: all contenders propose E+1; a contender whose snapshot contains E+1 is skipped; one whose snapshot predates it fails rule 2.

### 3.4 First load (target missing)

A missing table cannot hold a lease, so the orchestrator records "deferred" for it. **The creating commit is the acquire**: `writeTo(t).using('delta').option('txnAppId','handuflow:lease').option('txnVersion', 1<<20)...create()` in a fresh child session whose `commitInfo.userMetadata` conf carries the acquire record. The session conf for txn is not honoured by `create()` (E6(1)), so txn must be an option; the userMetadata option is not recorded by the V2 writer (E8(a)) but the child-session conf is (judge0 P2). Without that record, a losing creator would read "no record = free" and could take over a live creator (judge0).

- Exactly one creator wins (E4: 6/6 rounds for writeTo, saveAsTable and path; E8(b) 5/5 with the token recorded).
- A loser gets ProtocolChangedException or TABLE_ALREADY_EXISTS. It maps this to the existing `_TargetMoved`, re-plans, and runs the normal acquire for that target (graft from lease_props): wait, or TARGET_LEASE_HELD.
- If it waited and then loads, its snapshot V may be older than the creator's recorded L. The C18 **superseded rule** (section 7.6) then raises CONCURRENT_LOAD, nothing written. If L = V the result is UNCHANGED.
- FULL_LOAD's first create uses `saveAsTable` with the same options (lease_table F10 shows the create records the txn).

### 3.5 Fenced writes (every commit that changes target data)

| Load type / commit | How the token is attached |
|---|---|
| APPEND_LOAD append | DataFrameWriter options `txnAppId/txnVersion` = lease token. This replaces round 1's `handuflow:APPEND_LOAD:<id>`/V while the lease is on (Delta takes one SetTransaction per write). Crash idempotency stays with the existing `__x_source_version` check in `_start_version`. The `'<appId>@<before>'` restore fallback is not used under the lease. |
| INCREMENTAL_CDC and SCD_TYPE_2 MERGE | `DeltaTable.forName(child, target).merge(...)` where `child = spark.newSession()` with `spark.databricks.delta.write.txnAppId/txnVersion` and `commitInfo.userMetadata` set. **One fresh child session per commit**: the conf is not auto-reset (E7 d). The shared session is never touched (E7 c), so parallel feeds are safe. |
| FULL_LOAD reload | **Keep `saveAsTable(mode='overwrite', overwriteSchema=true)`** and add the txn options. This fixes the fatal flaw both judges found: the proposed `writeTo().createOrReplace()` dropped `delta.enableChangeDataFeed` and user properties (judge0 P1, judge1 J5), while `saveAsTable` overwrite kept them and records the txn (lease_table F10; E6 3a/3b; in-flight stale overwrite fails, E6 4). Progress stays in a separate ALTER (3.7). Judge1 J5 also saw that today's path drops a column comment; that is existing behaviour, not changed here. |
| `_enforce_partitioning` rewrite | txn options on its overwrite. |
| First create | 3.4. |

After each fenced write: no tagged commit found = Delta skipped it -> **HF-LOAD-024 TARGET_LEASE_LOST**. ConcurrentTransactionException -> re-read the lease: lost -> TARGET_LEASE_LOST; still ours -> existing CONCURRENT_LOAD.

Before each target commit the run checks its **local validity**: `local_deadline - now >= commit_margin` and the heartbeat's lost flag is clear; otherwise TARGET_LEASE_LOST before writing.

### 3.6 Expiry and takeover

A record R is expired when either holds:

- (i) the waiter has seen the **same newest record** (same version and epoch) unchanged for `R.duration_s + skew_allowance_seconds` on its own `monotonic()` clock. Immune to clock differences between drivers.
- (ii) `now_utc - commit_timestamp(R) > R.duration_s + skew_allowance_seconds`. Fast path for long-dead holders; depends on driver-vs-storage clock skew staying within the allowance.

Takeover = the same acquire at E+1, record `op=acquire, taken_over_from=<run_id>`, logged at WARNING. E3 (`fencing-first/e3_takeover.py`, 8 s lease): B was refused for 11 s while A renewed; B took over 13.1 s after A went silent; A's later append and release were both skipped.

### 3.7 Progress commit (incremental loads)

ALTER TBLPROPERTIES does **not** record SetTransaction (E0 c, E6 5, lease_table E7 P1/P2), so it cannot be fenced. Rules:

1. **Progress anchor (new).** An ALTER that sets `handuflow.sourceVersion` is only issued after a fenced commit of this epoch for this load. If the load made no data commit, it first writes an empty fenced commit. (UNCHANGED loads write no progress today, `incremental.py` step 4.)
2. Lease check (local validity + lost flag) immediately before the ALTER.
3. One ALTER sets sourceVersion, loadType, sourceTableId; the round-1 `_check_progress_unchanged` read happens right before it, after the lease check, so the unfenced window is one statement (graft from lease_props). SQL cannot SET and UNSET in one ALTER, so `_clear_next_load_mode`'s UNSET follows with its own lease check.
4. Why a stale ALTER is harmless: A reaches its ALTER only after its fenced commit landed, so that commit precedes B's acquire in log order. A pinned before that commit; B pins after its acquire. So V_A <= V_B, and a late stale ALTER can only **lower** progress to a version whose data is already in the target. The next run re-applies the range, which docs "Re-runs" says is safe (APPEND by `__x_source_version`, CDC/SCD2 by hash no-ops, FULL by overwrite). If it lands while B is loading, B's round-1 progress checks re-plan. This is a reasoned argument; section 11 adds the test that was missing.
5. FULL_LOAD: same rules; its progress ALTER follows its fenced overwrite.

### 3.8 Renew (heartbeat)

One daemon thread per run renews every held lease every `duration_seconds/3`: empty zero-partition append on appId `handuflow:lease-hb`, record(renew). It runs from acquire through PRE_LOAD, all waves and POST_LOAD (the run snapshot makes PRE_LOAD time count against the lease). On success the local deadline becomes `send_time + duration - commit_margin`. After each heartbeat it re-reads state; a higher epoch or a break record sets the lost flag. Three failures in a row set the lost flag (the run can no longer prove it is live); each failure is a WARNING. A stale holder's heartbeat has a lower `-hb` token and is skipped. Waiters write nothing, so they never disturb a live holder.

### 3.9 Release

In `try/finally` on every path (success, HanduflowError, any Exception, KeyboardInterrupt via BaseException), after POST_LOAD, for each held target in reverse order: stop the heartbeat, commit an empty append on the lease appId with `epoch<<20 | next_seq`, record(release). Because release is itself a higher token on the same appId, a holder's own data commit that is somehow still running in the JVM after the Python side returned (KeyboardInterrupt, py4j error) cannot land after the release: it is skipped or gets ConcurrentTransactionException. This is exactly the fatal flaw judge0 found in lease_table, and this design is immune to it. If the run already lost the lease, no release is written. A failed release is logged at WARNING, attached to the original error with `add_note`, never replaces it, and the lease simply expires.

`LoadResult.target_version` stays the version after maintenance; release/heartbeat commits after it carry no data, and POST_LOAD reads the pinned target version (section 7), so they do not affect checks.

### 3.10 Manual break and status

- `handuflow.break_target_lease(spark, table_identifier, reason) -> int`: commits a forced acquire at epoch+1 (op=break) and then a release. The current holder is fenced at once (E3: an operator break at epoch 3 made B's next append be skipped). Safe against a live holder: it fails with TARGET_LEASE_LOST.
- `handuflow.lease_status(spark, table_identifier) -> dict` (graft, read-only): decodes the newest record: holder, run_id, host, epoch, age, expiry estimate.
- The TARGET_LEASE_HELD error context contains the exact break call.

### 3.11 Sequence (normal run, then a takeover)

```
Run A (orchestrator)        Target T _delta_log                 Run B
--------------------        -------------------                 -----
read history: free
acquire  ---- empty, txn lease=(1<<20) -------> v10 (epoch 1)
pin V_A (run snapshot)
PRE_LOAD on source@V_A
hb thread: --- empty, txn lease-hb=1<<20|1 ----> v11
                                                                  read history: live epoch 1
                                                                  wait_seconds=0 -> HF-LOAD-023
load: append --- txn lease=1<<20|1, data -----> v12
progress ALTER (after lease check) -----------> v13
POST_LOAD on target@v12 (committed version)
release  ---- empty, txn lease=1<<20|2 -------> v14 (release record)

--- takeover case: A is paused for longer than duration+skew ---
A: acquire epoch 1, pin, ... [GC pause]
                                                                  sees record unchanged for d+skew
                            v20 (epoch 2) <-- empty, txn lease=2<<20
                                                                  pin V_B, PRE_LOAD, load, release
A wakes: append txn lease=1<<20|1 -> SKIPPED by Delta (rule 1) -> HF-LOAD-024
(if the append was already in flight at v20: ConcurrentTransactionException -> HF-LOAD-024)
```

### 3.12 Maintenance

OPTIMIZE and VACUUM run under the lease after a lease check, before release. They cannot be fenced (E0 e, E6 6). A stale OPTIMIZE can only make the new holder's MERGE fail with a retryable Delta conflict; VACUUM keeps the validated 168 h retention. The partitioning rewrite is fenced.

---

## 4. What it guarantees, and what it does not

**Guarantees**

1. At most one run holds a given epoch of a target's lease. Observed 0 violations: E1 6 threads x 25 rounds (25 won, 125 ConcurrentTransactionException) and E1p 3 JVMs x 12 rounds, each cross-checked in `_delta_log`; judge0 and judge1 reproduced it (4 threads, 6 and 5 rounds). The naive "read property, ALTER" lease violated it in 25/25 rounds (E1) and 6/6 (judge0).
2. No fenced commit (APPEND, CDC/SCD2 MERGE, FULL overwrite, partition rewrite, first create) of a run whose lease expired, was taken over or broken can land after the newer epoch's commit, regardless of pauses or clocks. Stale starts are skipped (E2 a1-a3, E6 2b/3b, judge1 J2); in-flight ones fail (E2b: 4/4 APPEND, 4/4 MERGE, 0 stale rows; E6 4).
3. A holder's own late data commit cannot land after its own release (release is a higher token).
4. Safety never depends on a clock. Skew or a long pause can only cause an early takeover; the old run then fails with TARGET_LEASE_LOST.
5. A crashed holder is taken over automatically after duration + skew allowance. A manual break exists.
6. First load: exactly one run creates the target, and the creating commit is the acquire.
7. For incremental and FULL loads, a stale unfenced progress ALTER can at worst lower `handuflow.sourceVersion` to a version whose data is committed: re-work, not duplicates or lost rows.
8. The lease is released on every exit path; a failed release never masks the original error.
9. Lease commits are change-free `UPDATE ... WHERE false` commits: they change no row, add or remove no data file and write no change-feed row; streaming readers get no rows (E5). On a `delta.appendOnly` target they are appends of zero rows, which add one empty data file on an unpartitioned table but still no row and no change-feed row.
10. The shared SparkSession conf is never modified (E7).

**Not guaranteed (honest list)**

- **No multi-table atomicity.** The lease, the data commit and the progress commit are separate commits. Staging tables, sources and other targets are not covered (round-1 `_owned_staging` and `_check_staging_unchanged` stay). Restore points are out of scope.
- **Not every commit is fenced.** ALTER TBLPROPERTIES (progress, nextLoadMode UNSET), OPTIMIZE and VACUUM are guarded only by a lease check just before them. A stale nextLoadMode UNSET could remove an operator's newly set value; this is logged.
- **Only handuflow writers that run this version are fenced.** External writers, older handuflow versions, and `enabled=false` are not. All schedulers of a feed must be upgraded together.
- **Drop and recreate of a target during a load is not fenced** (the new table has no lease txn). A table-id check runs before each write but a window remains. Documented as "only with no load running".
- **`delta.setTransactionRetentionDuration`** on the target would make Delta forget txn ids. Such targets are refused with HF-LOAD-025.
- **S3 with several drivers** needs a put-if-absent log store (S3DynamoDBLogStore or a commit coordinator); without it Delta itself is unsafe. Local, HDFS, ADLS, GCS are fine.
- **Not tested**: cloud object stores, Unity Catalog (including catalog-managed commits), Spark Connect (cross-session DataFrames; mitigation: re-read staging inside the child session), Databricks Runtime. Concurrency coverage is small (<=6 threads, 3 processes).
- **Liveness cost.** A premature takeover or three failed heartbeats aborts a healthy long load. Each acquire/heartbeat costs a history read and a commit.
- **History growth** (section 6).

---

## 5. Configuration, defaults, error codes

New optional section in config.ini, validated by the configurator:

```ini
[LOAD_LEASE]
enabled = true                 ; false = round-1 behaviour exactly (documented opt-out)
duration_seconds = 900         ; 60..86400; must exceed the longest single target commit
wait_seconds = 0               ; 0..86400; 0 = refuse at once with HF-LOAD-023; total budget per run
poll_seconds = 15              ; < duration_seconds; +-20% jitter
skew_allowance_seconds = 300   ; >= 0
history_window = 50            ; first DESCRIBE HISTORY depth; deepens on demand
commit_margin_seconds = 300    ; default duration/3; required remaining validity before any commit
acquire_margin_seconds = 60    ; an acquire returning later than t0+duration-margin is not held
```

Per-feed override `feed_meta.lease_wait_seconds` (the run uses the maximum over its feeds). LoadResult (and FeedLoadResult/RunResult) gain defaulted fields: `lease_epoch: int | None = None`, `lease_waited_seconds: float = 0.0`, `lease_taken_over_from: str | None = None`, `lease_commits: int = 0`.

**New error codes** (next free numbers today; recheck at implementation against other in-flight fixes):

| Code | Name | Recoverable | Meaning |
|---|---|---|---|
| HF-LOAD-023 | TARGET_LEASE_HELD | yes | Another run holds the lease on a target of this run. Context: target, holder run_id, host, epoch, acquired_at, estimated expiry, seconds waited, break call. Nothing was written. |
| HF-LOAD-024 | TARGET_LEASE_LOST | yes | This run's lease expired, was taken over or broken. Context: step where detected, data_committed, new epoch. Nothing of this run was committed after the loss; progress may be lower than the data and the next run re-applies safely. |
| HF-LOAD-025 | TARGET_LEASE_UNSUPPORTED | no | Target sets `delta.setTransactionRetentionDuration`, or a lease commit cannot be written (read-only, permissions). Raised before anything is written. |
| HF-LOAD-026 | SOURCE_CHANGED_SINCE_CHECKS | yes | C18: source recreated, or custom_selection read a different version than PRE_LOAD checked. Nothing written. |
| HF-DATA-QUALITY-017 | SOURCE_CHANGED_DURING_CHECK | yes | C18: a custom_check's table moved from the pinned version while it ran (or was replaced). |
| HF-CONFIGURATION-0xx | (next free) | no | Invalid `[LOAD_LEASE]` value. |

HF-LOAD-022 CONCURRENT_LOAD gets an extra reason: "another run loaded source version L, newer than this run's snapshot V; nothing was written".

---

## 6. Cost per load

| Item | Cost |
|---|---|
| Commits on each target | +2 empty (acquire, release); +1 heartbeat per duration/3 (none for runs under about 5 min at 900 s; about 12 for a 1 h run); +1 progress anchor only when a load records progress without a data commit. First load: create is the acquire, so +1. |
| Reads | 1 DESCRIBE HISTORY per acquire and per lease check (about 4-5 per load), 0.9 s each locally (E5). Waiting = reads only. |
| Latency (local, loaded box, E5) | acquire about 2 s warm (9.85 s cold first call), release 2.16 s, heartbeat 1.89 s off the critical path. Roughly +5-8 s per run locally; cloud stores add their own commit latency. |
| Table side effects | Version numbers jump by >= 2 extra per load (time travel by version still works); DESCRIBE HISTORY shows WRITE entries tagged `handuflow:lease:`; checkpoints about 1.7-2x more often (the real cost on tables with very many files). No CDF rows, no streaming rows (E5). Empty blind appends do not abort external writers (unlike metadata commits). |
| UNCHANGED scheduled runs | Still pay +2 commits (an opt-in read-only fast path is open question 3). |

---

## 7. C18 design: run snapshot

### 7.1 Data model and carrier

New `src/handuflow/dataclasses/run_snapshot.py`: frozen slots dataclasses `PinnedTable(table_identifier, version: int | None, table_id: str | None)` and `RunSnapshot(sources, produced_sources, dq_pins, targets)` with MappingProxyType mappings and methods `source()`, `target_version()`, `with_targets()`, `repinned()`. Pins are keyed by table identity, so two feeds sharing a source share one pin. `ConfigurationContext` gets a last field `run_snapshot: RunSnapshot | None = None`, set with `dataclasses.replace` (E4 shows this works on the frozen slots dataclass). Strategies read it with `getattr(ctx, 'run_snapshot', None)` because QA helpers pass a SimpleNamespace stand-in. No public signature changes.

### 7.2 Resolver

New `src/handuflow/data_flow_manager/run_snapshot.py::resolve_run_snapshot(context)`:

- Builds the manifests (LoadManager's manifest building becomes a shared internal function) and the transitive `depends_on` closure per feed.
- A feed's source is **produced** (chained) when it equals the target of a feed in its closure (identity = shared `table_identity()`).
- **External** sources (everything else) are pinned: read table id, `history(1)` version, table id again; retry once if the ids differ.
- Missing table -> `version=None`; DQ and load then raise their existing TABLE_NOT_FOUND / SOURCE_NOT_FOUND (the snapshot never changes which error a user sees).
- **Views and non-Delta sources** (fix of judge1 point 3) -> `version=None`, unpinnable, WARNING when the feed has PRE_LOAD groups, behaviour unchanged. A view over Delta fails DESCRIBE DETAIL and has no versionAsOf; it must not become a new failure.
- Only a table that is Delta (per DESCRIBE DETAIL) and whose history read fails raises the existing SOURCE_UNREADABLE. `_read_delta_version` no longer folds errors into -1 on this path.
- **Undeclared chain** (source is the target of a feed not in its closure): treated as external, pinned, WARNING at run time, and a **validation WARNING** too (judge0 point 6), because in the same wave the read and the write are not ordered.
- One INFO line per pin, with run_id and lease epochs.

### 7.3 Checks

- Built-in checks (null, not_blank, duplicate, range) read `spark.read.format('delta').option('versionAsOf', V).table(name)` and verify the table id. A mismatch raises HF-DATA-QUALITY-017 with reason "replaced". E1 (`c18/exp_pinning.py`): a Delta DataFrame resolves latest at execution (4 rows, not 3), so pinning must be versionAsOf. E2: pinned DQ and load reads were identical while a writer made 8 commits.
- **custom_check** (user SQL, cannot be pinned): version sandwich. Latest version of the feed's table must equal the pin before and after both queries execute. E3 detected V10 -> V14 and showed the two queries of one check saw different versions. On a mismatch in PRE_LOAD the orchestrator re-pins only the moved tables and **re-runs only the groups that read those tables** (fix of judge1 point 4; read-only, so safe), up to 3 attempts, then raises HF-DATA-QUALITY-017 with table, pinned and seen versions. In POST_LOAD the same guard has no retry.
- **POST_LOAD** reads each target at `LoadResult.target_version` (the orchestrator keeps the PlanResult it discards today). None falls back to latest with an INFO line.
- CheckObj gains defaulted `pinned_version`, `pinned_table_id`; CheckResult optionally `table_version`.

### 7.4 Chained-feed decision

**Keep today's documented semantics, make them explicit, do not interleave.** A chained feed B (its source is the target of a feed in its `depends_on` closure):

- Is not in `snapshot.sources`; its **load** pins V when it starts, after the upstream wave committed, so B loads A's output from this run, as `depends_on` promises.
- Its PRE_LOAD groups still run in the PRE_LOAD stage, before any load, and check the upstream table **as it was before the run**. Fix of judge1 point 2 (contradiction): that DQ read **is pinned** at snapshot time (`dq_pins`), so all of B's checks see one version. The table must already exist (CONFIGURATION.md:184).
- A WARNING per such group: "checks <table> as it was before feed <A> loads it in this run; the rows this feed loads are only covered by POST_LOAD checks."
- Under run-scoped leases A's target is locked by this run for the whole run, so B's load-time pin sees exactly A's committed output.

Rejected: interleaving B's PRE_LOAD after A's load (breaks "a failed PRE_LOAD check => nothing was loaded", and A cannot be rolled back without multi-table atomicity); lagged chaining (B silently one cycle behind, contradicts depends_on); refusing PRE_LOAD on chained sources (breaks valid projects; could be an opt-in later).

### 7.5 Loads

- FULL_LOAD uses the snapshot V when present (E5: the real FullLoadStrategy pinned to V1 loaded 3 rows, 0 NULL ids, while latest was V2), verifies the table id, else HF-LOAD-026.
- FULL_LOAD with custom_selection and a pinned Delta source: latest must equal V before staging is written and after (staging is the only execution of the SQL). Mismatch -> HF-LOAD-026, target untouched. Applied only when the feed has PRE_LOAD groups: a **deliberate availability trade-off** (judge0 point 4) so feeds without checks do not fail needlessly.
- Incremental `_pin_source` uses the snapshot V on **every** retry attempt (never re-pins inside the `_MAX_ATTEMPTS` loop, `incremental.py:200`), and takes columns from V, not latest.

### 7.6 Superseded rule (always on)

In `_check_not_regressed` and FULL `_decide`: if V came from the snapshot, L > V, the table id is unchanged and latest(source) >= L, another run loaded past this snapshot -> **CONCURRENT_LOAD**, nothing written. Not SOURCE_VERSION_REGRESSED, whose advice "drop the target" would be destructive. A genuine regression (latest < L or a different table id) keeps SOURCE_VERSION_REGRESSED. This covers first-load waiters (3.4), lease expiry, `enabled=false` and direct API use.

### 7.7 Remaining C18 limits

- Chained feeds: PRE_LOAD does not check the rows the feed loads; only POST_LOAD does.
- Views and non-Delta sources are not pinned.
- The snapshot is per-table pins in one pass, not a cross-table consistent cut.
- custom_check / custom_selection SQL is guarded only for the feed's own table; other tables in the SQL read latest.
- Incremental loads apply the change range L+1..V; APPEND appends rows inserted then changed inside the range that no checked snapshot contained.
- Commits during PRE_LOAD wait for the next run; a long PRE_LOAD can let V age past CDF/VACUUM retention (loud: CHANGE_FEED_UNAVAILABLE / SOURCE_UNREADABLE; tested).
- Busy sources can make custom_check / custom_selection fail repeatedly (availability cost; mitigation: POST_LOAD checks).
- Direct `DataQualityManager` / `LoadManager` callers get no shared snapshot unless they set `run_snapshot`.
- POST_LOAD's target_version is read after maintenance; a foreign commit in between would be included (small window, same version the restore point records).

---

## 8. How the two designs fit together

Order inside `Orchestrator.run()`:

```
validate
 -> acquire leases (all existing targets, sorted; missing targets deferred to create)   [C30]
 -> start heartbeat
 -> resolve run snapshot (pin V per external source; DQ pins for chained sources)       [C18]
 -> PRE_LOAD (pinned reads; sandwich for custom_check; retry moved groups <= 3)
 -> load waves (strategies use the run's lease tokens and snapshot V; superseded rule)
 -> POST_LOAD (targets at committed versions)
 -> release all leases (finally), stop heartbeat
```

- The lease is acquired **before** pinning, so no other run can record L > V between the snapshot and the load (except a first-load waiter, handled by the superseded rule).
- **Release after POST_LOAD** (recommended; open question 1): otherwise another run could commit to a target between release and a POST_LOAD custom_check sandwich, causing a spurious HF-DATA-QUALITY-017.
- The orchestrator hands each strategy its target's lease (token, local deadline, lost flag) through the context (a defaulted `run_leases` mapping next to `run_snapshot`). A strategy executed directly without a run lease acquires its own inside `execute()`, with the same code.
- Chained targets stay locked for the whole run; that is intended.
- One shared identity function (`src/handuflow/dataclasses/address.py::table_identity`, extracted from validation's `__table_identity`) is used for lease keys, sorting, chain detection and validation, so a target addressed by different aliases still maps to one identity where the normaliser can tell (catalog default, case, backticks). Path vs name aliases are not merged, but this does not break fencing, because the lease lives in the table's own log.

---

## 9. Migration and rollout

- Zero-touch: an existing target has no lease txn and is treated as epoch 0; the first acquire is epoch 1. Round-1 `handuflow:APPEND_LOAD:*` txn entries stay in the log harmlessly and are used again only with `enabled=false`.
- Targets with `delta.setTransactionRetentionDuration` set are refused (HF-LOAD-025) until it is unset.
- Upgrade every scheduler/driver of a project at once; a mixed fleet has only round-1 guards.
- Downgrade: older versions ignore lease commits (they are change-free `UPDATE ... WHERE false` commits that change no row; zero-row appends on `delta.appendOnly` targets).
- C18 needs no data migration; docs change (section 10).

---

## 10. Files to change

New:
- `src/handuflow/data_flow_manager/lease.py`: TargetLease, RunLeases (sorted acquire, wait budget, release in reverse), heartbeat thread, history reader with deepening search, expiry rules, `fenced_write_options()`, `fenced_child_session()`, `break_target_lease`, `lease_status`.
- `src/handuflow/dataclasses/run_snapshot.py`, `src/handuflow/dataclasses/address.py`.
- `src/handuflow/data_flow_manager/run_snapshot.py` (resolver).

Changed:
- `src/handuflow/orchestrator/orchestrator.py`: acquire, snapshot, PRE_LOAD partial retry, keep PlanResult, targets into snapshot, release in finally.
- `src/handuflow/platform/configurator/dataclasses/context.py`: `run_snapshot`, `run_leases` fields.
- `src/handuflow/platform/configurator/configurator.py` (+ dataclasses): `[LOAD_LEASE]`.
- `src/handuflow/data_flow_manager/load_manager.py`: shared manifest building.
- `src/handuflow/data_flow_manager/load_strategy/base.py`: lease checks before `_set_table_properties`, `_optimize_table`, `_enforce_vacuum_on_table`; fenced `_enforce_partitioning`; conflict mapping; retention precondition; `_snapshot_source()`; table-id check.
- `.../load_strategy/incremental.py`: run lease or own acquire; fenced create; `_TargetMoved` on create race; `_pin_source` from snapshot; superseded rule; progress anchor; lease checks around `_record_progress` / `_clear_next_load_mode`.
- `.../load_strategy/append_load.py`: lease token as txn id; round-1 id and `@before` fallback only when disabled.
- `.../load_strategy/incremental_cdc.py`, `scd_type_2.py`: MERGE in a fresh child session per commit; skipped-merge detection.
- `.../load_strategy/full_load.py`: saveAsTable overwrite with txn options; snapshot V; custom_selection guard; superseded rule.
- `src/handuflow/data_quality/manager.py`, `base.py`, `checks/custom_check.py`, `dataclass/check_obj.py`, `dataclass/result.py`.
- `src/handuflow/platform/validation/validations/enforce_source_and_target.py` (shared identity; undeclared-chain warning); `enforce_feed_meta.py` and `dataclass/feed_meta.py` (`lease_wait_seconds`).
- `src/handuflow/data_flow_manager/dataclass/load_result.py`, `feed_load_result.py`.
- `src/handuflow/platform/exceptions/errors/load.py`, `data_quality.py`, `configuration.py`.
- `src/handuflow/__init__.py`, `src/handuflow/dataclasses/__init__.py`: exports.
- Docs: `docs/load-types.md` (rewrite "Overlapping runs": it is now a lease, with the not-fenced list, manual break, sizing, history cost; step 1 = snapshot V; superseded reason), `docs/CONFIGURATION.md`, `docs/ERROR_CODES.md`, `docs/API_REFERENCE.md`, `docs/ARCHITECTURE.md` (lease + snapshot steps), `README.md:249`, `docs/restore.md` (chained-feed note), `docs/CHANGELOG.md`.

---

## 11. Regression tests

Lease (`tests/qa/concurrency/` unless noted; timing-heavy suites at larger N on the owner's i7-12700K machine):
1. `test_qa_concurrency_lease_acquire.py`: 4-8 processes (`hf_qa_concurrency_child.py`) run one APPEND feed, R >= 20. wait=0: exactly one succeeds, others HF-LOAD-023, nothing written by them. wait>0: all succeed in sequence. Oracle multiset exact; exactly one acquire token per epoch in `_delta_log`; lease commits have `numFiles = 0`.
2. `test_qa_concurrency_overlap.py` (rewrite): the round-1 barrier after `_start_version` would deadlock under a lease, so hook acquisition instead. Add the **C30 reproduction V1 < V2** for APPEND, CDC, SCD2 and FULL: second run refused or waits, oracle exact, progress = latest.
3. `test_qa_concurrency_lease_fencing.py` (graft: end-to-end on the real strategies, all four load types): short lease, heartbeat off, pause hook after the last lease check, takeover, resume -> HF-LOAD-024, no stale commit in history, oracle exact. In-flight variant (slow UDF) -> HF-LOAD-024 from ConcurrentTransactionException.
4. Stale progress ALTER: pause between data commit and ALTER past expiry; assert progress only lowered and the next run converges (no APPEND duplicates; CDC state equals oracle; `check_scd2_invariants` passes).
5. `test_qa_concurrency_process_death.py` (extend): kill -9 holder; refused before expiry; takeover after, WARNING logged, `lease_taken_over_from` set; `break_target_lease` fences a live holder; `lease_status` output.
6. `test_qa_concurrency_lease_first_load.py`: N creators on a missing target; version 0 carries txn 1<<20 and the lease record; losers end UNCHANGED, HF-LOAD-023 or CONCURRENT_LOAD (superseded), never a raw ProtocolChangedException; FULL and incremental types.
7. `test_qa_concurrency_lease_release.py`: failure injected at every step (snapshot, PRE_LOAD, preconditions, staging, commit, ALTER, OPTIMIZE, VACUUM, POST_LOAD, KeyboardInterrupt): lease released, original error unchanged, failed release only in notes; partial run-scoped acquisition releases what it took.
8. `test_qa_concurrency_lease_heartbeat.py`: run longer than 3x the lease with a long PRE_LOAD is never taken over; heartbeat never conflicts with own APPEND, MERGE or **overwrite**.
9. Undercounted history: seeded log with lease records older than the window -> acquire deepens and never takes over a live holder; cleaned log -> upward search acquires.
10. Acquire returning after its local deadline is treated as not held (injected slow commit).
11. `test_qa_concurrency_idempotency.py` (extend): shared session conf clean after fenced MERGEs in parallel waves.
12. `test_qa_concurrency_logging.py` / logcost: log lines, exact extra history versions per load, LoadResult lease fields.
13. FULL_LOAD keeps `delta.enableChangeDataFeed` and user properties across a fenced reload (guards the judges' fatal flaw).
14. `tests/qa/append/test_qa_append_rerun.py`: rewrite `test_overlapping_runs_do_not_append_the_same_range_twice` for the lease; keep crash-after-append and restore tests passing; `enabled=false` variants keep round-1 behaviour.
15. `tests/qa/append/test_qa_append_changefeed.py`: downstream CDF/streaming readers see nothing from lease commits.
16. HF-LOAD-025 precondition; `[LOAD_LEASE]` config validation.

C18 (`tests/qa/dq/`): the existing `test_rows_committed_after_the_pre_load_checks_are_not_loaded_unchecked[FULL_LOAD|APPEND_LOAD]` **turns green**; same race for CDC and SCD2; mid-stage writer (all checks of a feed see V); custom_check re-pin and partial retry, then HF-DATA-QUALITY-017 after 3; POST_LOAD custom_check guard and pinned built-ins; custom_selection guard (HF-LOAD-026) and no guard without PRE_LOAD groups; chained A -> B (B loads A's new rows; B's PRE_LOAD pinned to pre-run version; WARNING); undeclared chain (pinned, warnings); source recreated -> HF-LOAD-026; retry keeps V; superseded -> CONCURRENT_LOAD, real RESTORE -> SOURCE_VERSION_REGRESSED; view source unchanged with WARNING; parquet source unchanged; missing source keeps old codes; Delta history failure -> SOURCE_UNREADABLE; shared-source pins identical; V aged past retention is loud; direct API and SimpleNamespace contexts unchanged; unit tests for RunSnapshot, closure, shared identity.

Existing tests that **turn green**: the two C18 parametrisations above (confirmed red today). For C30 I did not run the suite in this design round; the new V1 < V2 tests in items 2 and 14 are the C30 reproductions and are expected red on current code and green after.

---

## 12. Implementation plan

| Step | Work | Effort |
|---|---|---|
| 1 | Shared `table_identity`, error codes, `[LOAD_LEASE]` config + validation | 1 d |
| 2 | `lease.py`: history reader, acquire/expiry/deadline, heartbeat, release, break, status; unit tests | 2-3 d |
| 3 | Strategies: fenced writes (APPEND options, MERGE child session, FULL saveAsTable options, create), progress anchor, lease checks, conflict mapping | 2 d |
| 4 | Orchestrator: run-scoped sorted acquire, context carrier, release in finally | 1 d |
| 5 | C18: snapshot model, resolver, DQ pinning, sandwich, partial retry, load pins, superseded rule | 1.5-2 d |
| 6 | QA tests (section 11) | 3-4 d |
| 7 | Docs, CHANGELOG, review | 1 d |
| 8 | Large-N concurrency and process-death runs on the owner's machine; one pass on a cloud store and a Unity Catalog / Hive metastore if available | 1-2 d |

Total about **12-16 engineer-days**. Steps 1-4 and 5 can proceed in parallel once step 1 lands.

---

## 13. Alternatives considered

**lease_table (separate Delta lease table, conditional MERGE, fence on takeover).** Best normal-path cost (zero extra target commits) and readable state, with strong end-to-end evidence (E6b on the real AppendLoadStrategy). Rejected because the lease authority and the fence authority are different stores: a RELEASED predecessor is not fenced, so a holder's data commit still running in the JVM after its `finally` can land after release and duplicate a range (judge0 fatal flaw); aliases resolve to different lease rows; and it adds infrastructure (create race E5, permissions, housekeeping, LEASE_TABLE_UNAVAILABLE). Its validity-deadline rule and test style are grafted.

**lease_props (lease in table properties via CAS metadata commit).** Atomic acquire proven (30/30 rounds, log replay). Rejected because MERGE/overwrite transactions that start after a takeover are not fenced (reproduced by judges) and are only compensated by the zombie itself, which fails silently if the zombie dies, and corrupts SCD2 history; Mechanism A uses internal Delta classes not available on Spark Connect/Databricks; Mechanism B permanently upgrades target protocols; every lease commit is a metadata commit that aborts concurrent writers, including the holder's own MERGE. Its first-load race mapping and merged progress step are grafted.

**Naive "read property then ALTER".** Not atomic: 2-5 believers per round (E1: 25/25 rounds violated; lease_props race: 29/30).

**Document as unsupported.** Rejected by the owner.

| Design | Judge | Correctness | Fencing | Crash recovery | Simplicity | Cost | Evidence | Fatal flaws |
|---|---|---|---|---|---|---|---|---|
| lease_fenced | 0 | 8 | 9 | 8 | 7 | 6 | 8 | FULL createOrReplace drops properties (fixed, 3.5) |
| lease_fenced | 1 | 8 | 8 | 8 | 7 | 6 | 8 | same (fixed) |
| lease_table | 0 | 7 | 7 | 8 | 5 | 7 | 8 | unfenced release race |
| lease_table | 1 | 8 | 8 | 8 | 5 | 7 | 8 | none |
| lease_props | 0 | 5 | 5 | 7 | 3 | 5 | 8 | 3 (late zombie, SCD2 history, mechanism fragility) |
| lease_props | 1 | 5 | 5 | 6 | 3 | 5 | 8 | 4 (adds metadata-commit aborts) |

Both judges chose lease_fenced. C18: no fatal flaws from either judge; their corrections are applied in 7.2-7.5.

**Fatal flaws and other judge findings, and their status here**

| Finding | Status |
|---|---|
| FULL_LOAD `createOrReplace` drops CDF and user properties | Fixed: keep saveAsTable overwrite + txn options + separate ALTER (3.5) |
| Creator's version 0 lacks a lease record | Fixed: child-session userMetadata conf on create (3.4) |
| Blind epoch bump after an undercounted read | Fixed: deepening search, epoch mirror, upward search only when the whole log has no record (3.3) |
| Empty lease commit wrote a 365 B file | Fixed: zero-partition frame, test asserts numFiles=0 |
| Lease acquired after PRE_LOAD (owner order not met) | Fixed: run-scoped sorted acquire in the orchestrator (8) |
| Partial acquisition with wait=0 unspecified | Fixed: release taken leases in reverse, then HF-LOAD-023 (3.3) |
| Stale ALTER "lower only" argument untested | Strengthened by the progress anchor (3.7); test 4 added |
| Unfenceable ALTER/OPTIMIZE/VACUUM | Cannot be fixed on OSS Delta; guarded by lease checks, documented (4) |
| Drop/recreate of target not fenced | Cannot be fixed; table-id check narrows it; documented as operator rule |
| C18 chained-feed contradiction | Fixed: chained DQ reads pinned via `dq_pins` (7.4) |
| C18 views become new failures | Fixed: views unpinnable with WARNING (7.2) |
| C18 whole-stage retry | Fixed: retry only moved groups (7.3) |
| C18 undeclared chain in same wave | Validation WARNING added (7.2) |

---

## 14. Evidence index

All under Scratch unless noted; outputs are next to the scripts.

- `fencing-first/e1_acquire_threads.py`, `e1p_acquire_processes.py`: atomic acquire, 0 violations (25 and 12 rounds); naive ALTER 25/25 violated.
- `fencing-first/e2_fencing.py`, `e2b_inflight_repeat.py`: stale writes skipped; in-flight 4/4 + 4/4 ConcurrentTransactionException; stale ALTER commits; `-hb` heartbeat does not abort own writes, lease-appId renew does.
- `fencing-first/e3_takeover.py`: automatic takeover 13.1 s after silence (8 s lease); stale append/release skipped; manual break.
- `fencing-first/e4_create.py`, `e8_v2_writer_txn.py`: exactly one creator; create records the txn.
- `fencing-first/e5_costs.py`: no files/CDF/streaming rows; latencies.
- `fencing-first/e6_named_full_load.py`, `e7_session_mixing.py`: named tables, overwrite fencing, child-session MERGE with parent DataFrame, conf not auto-reset.
- `lease-table/e3_fencing.py` F10: saveAsTable overwrite with txn options records the txn.
- `judge0/own/probe.py` (`judge0/out_own_probe.log`): P1 createOrReplace drops properties; P2 child-session userMetadata recorded on create; P3 empty file from `createDataFrame([])`.
- `judge1/judge_leases.py` (`judge_leases.out`): J1-J5 reproductions, J5 property loss.
- `c18/exp_pinning.py` (`exp_pinning.out`), `judge1/exp_pinning_copy.py`: E1-E5 for C18; `c18/qa_c18_baseline.txt`: C18 QA test red.

---

## 15. Open questions for the owner

1. **Release after POST_LOAD, or right after the loads?** Recommended: after POST_LOAD (matches your order; avoids spurious custom_check failures). Cost: targets stay locked during POST_LOAD.
2. **Default `wait_seconds`: 0 (refuse at once) or a bounded wait?** Recommended: 0, so a scheduler sees HF-LOAD-023 at once and retries on its own schedule; feeds can override.
3. **Allow an opt-in read-only "UNCHANGED" pre-check before acquiring, to save 2 commits on idle schedules?** Recommended: not in this change; it deviates from acquire -> pin and can be added later as opt-in.
4. **Lease enabled by default?** Recommended: yes (`enabled=true`), with `enabled=false` as a documented opt-out. Correction (2026-12-24): the opt-out removes the lease only (no lease commits, no fencing); the run snapshot (C18) and the later fixes stay in force, so it does not restore round-1 behaviour exactly.
5. **Verification on cloud storage / Unity Catalog before merge to `main`?** Recommended: yes, one pass on whatever cloud workspace you have; until then the docs state these are untested.
