# Security report

## Model

handu-flow runs inside the user's Spark driver with that user's rights. It opens no port
and stores no credentials. Configuration files are trusted input: whoever writes them can
read everything the Spark session can read. `SECURITY.md` states this.

## Results

| Check | Result |
|---|---|
| Bandit (static analysis) | No findings. Each suppressed rule has its reason next to it |
| `pip-audit` (known vulnerabilities in dependencies) | None known on the day of the run |
| CodeQL and the security workflow on GitHub | Passed for commit `1305b2c` |
| Injection through names, partition values, `OPTIMIZE` values and `ZORDER` columns | Fixed (C10, C47, NEW-security-3) and tested |
| Statements in custom SQL | Refused before anything runs (C16) |
| Log files outside the log folder, retention purge through links | Fixed (C59, C60, NEW-security-1, -2) |
| YAML alias expansion | Bounded (C62) |
| Release pipeline | Actions pinned to commits, no long-lived PyPI token |
| Licences | See `LICENSING_REVIEW.md` |

## Remaining risks

- A custom query can read any table of the session, and a wrong `sql_file` path can put
  text of that file into an error message or the log. Review configuration like code.
- Data quality errors and `DUPLICATE_KEY` errors can contain key values. Treat logs as
  sensitive when keys are.
- On a computer shared with other users, set a private `TMPDIR` and a strict umask.
- One test needs root and was skipped: a log folder owned by another user.
- No external penetration test was done.
