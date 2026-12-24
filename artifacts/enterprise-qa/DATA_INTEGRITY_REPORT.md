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
  appended again after an upstream partitioning change.
- All four load types match the expected rows on ordinary, adversarial and large data.
  See `TEST_COVERAGE_MATRIX.md` and `PERFORMANCE_REPORT.md` for the counts.
- A crash at any tested step leaves a target either unchanged or complete.

## Where data can still be wrong

| Case | Effect |
|---|---|
| NEW-adversarial-2: text that is not valid UTF-8 | **An update can be missed** |
| NEW-adversarial-3: dates 1582-10-05 to -14 with the `LEGACY` time parser | An update can be missed |
| C29: `MAP` entries in another order | An extra `SCD_TYPE_2` version, no lost value |
| C40: `custom_selection` with joins | Rows newer than the pinned version, or a late refresh |
| A source of an `APPEND_LOAD` repartitioned by hand, as the first commit of a range or together with a column change | Every row appended again |
| Another program writes to a target | Not prevented |
| Deliveries that change several tables together | Tables can be at different versions after a failed run |

Advice for a pilot: compare each target with its source after every run (`EXCEPT ALL` in
both directions), independently of handu-flow's checks.
