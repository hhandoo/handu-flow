# Failure and recovery report

Failures were injected at each step of a load: before and after the staging write, before
and after the target commit, before progress is recorded, during maintenance, in the
checks, and by killing the process.

| Failure | Target afterwards | What to do |
|---|---|---|
| Before the target commit | Unchanged | Run again |
| After the data, before progress is recorded | New data, old progress | Run again: the range is repeated without duplicates or losses |
| In `OPTIMIZE`, `VACUUM` or partitioning | Data and progress committed; the error says which step failed | Fix the cause; the next run does not repeat the failed maintenance by itself |
| One feed of a wave | Its own target unchanged; others may be loaded | Run again |
| Driver killed | As above, and the targets stay leased | Wait for the lease to expire, or call `break_target_lease`, then run again |
| Change feed no longer available | Unchanged, `HF-LOAD-012` | Snapshot comparison (`docs/load-types.md`); drop the target only as the last resort |
| Missing or corrupt source file | Unchanged, the load fails | Repair the source |

## Limits

- Recovery that drops an `APPEND_LOAD` or `SCD_TYPE_2` target **loses data the source no
  longer holds**. The documentation says so and asks for a copy first.
- There are no restore points. `docs/restore.md` is a design, not a feature.
- Loss of storage, a full disk and network faults of an object store were not tested.
