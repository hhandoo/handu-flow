# Load strategy report

What each load type promises, and what tests it. The expected rows are always rebuilt
from the source with Delta time travel, or in plain Python; never with handu-flow's own
transformation code.

| Load type | Promise | Tested with |
|---|---|---|
| `FULL_LOAD` | The target equals the source snapshot | Schema changes, recreated sources, custom SQL, column mapping, metadata-only commits |
| `APPEND_LOAD` | Every inserted row is appended exactly once | Repeated ranges, restored sources, updates and deletes that must be ignored, an upstream partitioning change |
| `INCREMENTAL_CDC` | The target equals the source snapshot by key | Mixed commits in one range, duplicate and NULL keys, key changes, delete and re-insert |
| `SCD_TYPE_2` | At most one current row per key; versions never overlap | The same changes, clocks that go backwards, repeated ranges |

All four are also run through adversarial values (1 MiB strings, decimal limits, NaN and
infinities, year 1 and 9999, binary data, nested types), changes of the session time zone, and
the scale tiers in `PERFORMANCE_REPORT.md`.

## Behaviour to know

- **`SCD_TYPE_2` keeps one version per key and run**, not one per source change.
- **`APPEND_LOAD` appends inserts only.** The snapshot comparison used for recovery also
  appends the new version of updated rows (`docs/load-types.md`).
- **A partitioning change made by hand** on the source of an `APPEND_LOAD` stops the load
  with `HF-LOAD-012`, since the change feed can show every row as new.
- **A custom query is read at one version of every table it names.** A change of any of them,
  of the query or of a view starts a reload. Tables read through a view or `IDENTIFIER()`
  cannot be fixed to a version; the next run corrects a change made during the load.
- **`APPEND_LOAD` behind a `FULL_LOAD`** appends every row of each reload.
- **An empty partition value is refused**, because Delta would store it as NULL.
- **A schema change that Delta cannot merge is refused**, not guessed.

No confirmed defect that affects loads is open (`DEFECT_REGISTER.md`).
