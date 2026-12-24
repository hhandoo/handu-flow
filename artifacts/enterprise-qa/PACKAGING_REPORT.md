# Packaging report

| Check | Result |
|---|---|
| Wheel and sdist build; `twine check` | Pass |
| Clean install of the wheel and of the sdist, each in a new environment, with a small load | Pass |
| Contents: no tests that need missing files, no local or QA files | Pass |
| Declared versions match the README | Tested |
| Release refuses a version that is not higher than the last tag | Tested with a stand-in for the GitHub command line |
| Re-running a partly finished upload | Tested the same way |
| Release title and notes name the tested Spark, Delta, Java and Python versions | Tested the same way |

## Not tested

- A real release with the new workflow: nothing was published.
- `actionlint` is not installed here, so that one test was skipped.
- Python, Spark and Delta versions other than the ones named in `TEST_COVERAGE_MATRIX.md`.
  The package accepts a wider range than the one combination that was tested.
- macOS and native Windows. Use WSL2 on Windows.
