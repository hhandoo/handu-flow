---
title: "Development: set up, conventions and pull requests"
description: "How to set up handu-flow for development, the everyday commands, the code conventions, and the way from a pull request to a release."
---

# Development

## Set up

```bash
git clone https://github.com/hhandoo/handu-flow.git
cd handu-flow
git checkout dev
python3.13 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

You also need Java 17 or 21 for the Spark tests.

## Everyday commands

| Task | Command |
|---|---|
| Format | `ruff format src tests examples scripts` |
| Lint | `ruff check src tests examples scripts` |
| Type check | `mypy` |
| Fast tests | `pytest tests/unit` |
| All tests | `pytest tests` (takes longer than `tests/integration` alone, since it includes `tests/qa`; Spark and Delta on small tables) |
| Security lint | `bandit -c pyproject.toml -r src` |
| Dependency audit | `pip-audit` |
| Build | `python -m build` |
| Check distributions | `python -m twine check dist/*` then `pytest tests/packaging` |
| Install the built wheel | `pip install "$(ls dist/*.whl)[spark]"` in a fresh venv |
| Docs site | `pip install -e ".[docs]" && mkdocs serve` |

CI runs the same commands; see `.github/workflows/`.

## Branches and pull requests

- `main`: released code only. Protected; changes arrive through a pull request from
  `dev`.
- `dev`: integration branch. Work on a feature branch from `dev` and open a pull request
  into `dev`.

```text
feature/x ──PR──▶ dev ──PR (release readiness)──▶ main ──manual release──▶ tag + PyPI
```

## Code conventions

- Python 3.12 and newer, type hints everywhere, `mypy` clean.
- Ruff for formatting and linting (line length 100).
- Errors: raise a `HanduflowError` subclass with an `ErrorDefinition` from the catalogs
  in `src/handuflow/platform/exceptions/errors/`. Add new codes at the end of a catalog;
  never reuse or renumber a code. Regenerate `docs/ERROR_CODES.md` when codes change.
- Logging: use the run's logger from the `ConfigurationContext`; never log credentials
  or full rows of data.
- New behaviour needs tests (see [TESTING.md](TESTING.md)) and a `CHANGELOG.md` entry
  under `Unreleased`.

## Development to release

1. Feature branch → PR into `dev` (`ci-dev.yml` must pass).
2. When `dev` is ready, open a PR `dev` → `main` (`pr-validation.yml` must pass and a
   reviewer approves).
3. After merging, start the release by hand ([RELEASE_PROCESS.md](RELEASE_PROCESS.md)).
