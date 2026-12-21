# Contributing to handu-flow

Thanks for helping. This page covers how changes get from an idea to a release.

## Before you start

- For anything larger than a small fix, open an issue first so the approach can be
  agreed before you write code.
- Security problems: do not open an issue; see [SECURITY.md](SECURITY.md).
- Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## Workflow

1. Fork the repository (or create a branch if you have access) from `dev`.
2. Set up a development environment: [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md).
3. Make the change with tests ([docs/TESTING.md](docs/TESTING.md)) and docs.
4. Add a line under `Unreleased` in [CHANGELOG.md](CHANGELOG.md).
5. Run the checks locally:

   ```bash
   ruff format src tests examples scripts
   ruff check src tests examples scripts
   mypy
   pytest tests/unit
   pytest tests/integration/<area you changed>
   ```

6. Open a pull request **into `dev`** and fill in the template. CI must pass and a
   maintainer reviews it.

`main` only receives the release pull request from `dev`.

## Guidelines

- Keep changes focused; avoid unrelated refactoring in the same pull request.
- Do not break the public API (`handuflow.__all__`) in a minor or patch release.
- Never renumber or reuse an error code.
- Tests use tiny datasets; no network access and no real credentials.

## Licence

By contributing you agree that your contribution is licensed under the
[MIT licence](LICENSE) of this project.
