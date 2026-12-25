# Remediation report

How the defects in `DEFECT_REGISTER.md` were fixed and how that was checked.

## Process

1. Testers wrote tests that show a defect. Independent verifiers ran each test again and
   confirmed the defect, corrected its severity, or rejected it.
2. Each fix came with a regression test. Someone other than the author reviewed the
   significant fixes.
3. Findings of those reviews were fixed and checked again.
4. The full suite ran on the result.

## Main changes

| Area | Change | Defects |
|---|---|---|
| Overlapping runs | A lease on each target; Delta rejects late commits | C30 |
| Checked rows are loaded rows | One pinned source version per run | C18 |
| Staging | One table per target; a load accepts only its own staging commit | C56, L-1 |
| Change feed | Errors told apart; ranges split at schema changes; repartitioning recognised; commits that change no row ignored | C25, C27, C48, L-2, L-8, L-9, NEW-cdc-1, NEW-spark_delta-2 |
| Re-runs | A restored source no longer leaves the target different | C24 |
| Values | Strict casts, stable hashes, no values silently turned into NULL | C29, NEW-adversarial-2, -3, L-10, C50, NEW-adversarial-1, -7, L-4 |
| Lost source files | The load fails instead of leaving rows out | C35, L-3 |
| Custom SQL | Exactly one read-only query, every named table at one version | C16, C40 |
| Validation | Every file that is loaded is validated; more mistakes are found before a run | C01 to C07, C09, NEW-validation-1 to -4 |
| Names and paths | Everything placed in SQL is quoted; logs stay in their folder | C10, C47, C59, C60, NEW-security-1 to -3 |
| Release | Pinned actions, safe re-runs, version check, tested versions in the title | C66, C72, C73 |

## Changes in behaviour a user can notice

- A run that meets another run of the same project fails with `HF-LOAD-023` unless it is
  allowed to wait.
- Statements in custom SQL, empty partition values and invalid casts are refused.
- Targets get lease commits in their history.
- **Upgrade every scheduler and driver of a project at the same time:** older versions do
  not respect the lease.

`CHANGELOG.md` has the full list.

- A reload of a `custom_selection` target also starts when a joined table, a view or the
  query changed. The first run after the upgrade loads such a target once.
- The row hash of a `MAP` that was not stored sorted by key differs from the one of earlier
  releases. The keyed load types compare the values too, so this is not taken for a change.

## The last round

The four defects that had been left open were fixed on 2026-12-24 and 25. Two reviewers who
had not written the fixes then tried to break them, each in two rounds. They found wrong rows
in the first version of these fixes; none of that was released. What the reviews changed:
`APPEND_LOAD` judges every commit at its own version and before any cast, keyed loads compare
only the keys in doubt, timestamps before 1900 are covered, and settings in a custom query
come from the session of the run.

## Not fixed

No confirmed defect is left open.
