# Security audit

| Area | Status | Evidence |
|---|---|---|
| SQL injection through identifiers | PASS | Table and column names are quoted; a backtick in a source or target name is refused (`HF-VALIDATION-106`, `-107`). The new `ALTER TABLE ... ALTER COLUMN` quotes the name and formats an integer. Covered by `tests/qa/security`. |
| Custom SQL (`custom_check`, `custom_selection`) | RISK ACCEPTED | A project author's SQL runs with the job's rights, by design. By reading, it cannot carry a second statement. |
| YAML loading | PASS | Safe loader, duplicate keys refused, python tags refused (tested). An impossible date or 5,000-level nesting is now a validation error. |
| Path traversal | PASS | Log and report folders outside the project are refused; existing tests cover it. |
| System restore | PASS | Table names come from quoted identifiers, versions are integers, ids are compared as values and never put into SQL text. Whoever can write to the staging schema can change restore points, as with staging tables. |
| Report page | PASS (static) | Data is JSON with `<` escaped, the script sets text only, and the policy allows no network. NOT TESTED in a browser with hostile text in this audit. |
| Deserialisation, shell commands | PASS | bandit over `src` reports no finding. |
| VACUUM safety | PASS | Retention below 168 hours is refused before any write; the retention check stays on. |
| Secrets in the repository changes | PASS | See `TEST_RESULTS.md`, "Diff review". |
| Dependencies | PASS with a note | pip-audit reports advisories only for `pip` 25.1.1 in the development environment. It is a tool, not a dependency of the package. |
| Silent data skipping through a leaked session (A-01) | fixed | An integrity defect, not an access defect. |
| Cloud permissions, Unity Catalog, object store credentials | NOT TESTED | No such environment was available. |

No exploitable vulnerability was found in the tested scope.
