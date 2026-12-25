# Data integrity report

## How it was judged

Row counts are never the only check. The expected target is rebuilt without handu-flow's
code, from the source with Delta time travel or in plain Python, and compared as a full
multiset of rows, in both directions. For `SCD_TYPE_2` the history rules are checked as
well: at most one current row per key, no overlaps, no gaps except deletions. Row hashes
are recomputed in plain Python from the documented definition.

## Results

- All confirmed defects of the highest severity found (P1) are fixed: rows appended twice
  by overlapping runs, a target that differed after a restored source, duplicate keys
  loaded silently or deleting a live key, advice that led users to drop history, feeds that
  were loaded without validation, foreign rows taken from a staging table, and rows
  appended again after an upstream partitioning change or an upstream lease.
- All four load types match the expected rows on ordinary, adversarial and large data.
  See `TEST_COVERAGE_MATRIX.md` and `PERFORMANCE_REPORT.md` for the counts.
- A crash at any tested step leaves a target either unchanged or complete.

- Values that Delta's own change feed returns changed (text that is not valid UTF-8, dates in
  October 1582, some timestamps before 1900) are recognised and taken from the source table.
  Where an `APPEND_LOAD` cannot tell the right row for certain it fails with `HF-LOAD-012`
  and writes nothing.

## Where data can still be wrong

| Case | Effect |
|---|---|
| An `APPEND_LOAD` that reads a `FULL_LOAD` target | Every reload of that target is appended in full; this is what `APPEND_LOAD` does with an overwrite, but seldom what is wanted |
| Rows that release 1.0.1 already loaded wrong | Stay until their key changes, or until one snapshot comparison is asked for (`docs/load-types.md`) |
| Another program writes to a target | Not prevented |
| Deliveries that change several tables together | Tables can be at different versions after a failed run |

Advice for a pilot: compare each target with its source after every run (`EXCEPT ALL` in
both directions), independently of handu-flow's checks.
