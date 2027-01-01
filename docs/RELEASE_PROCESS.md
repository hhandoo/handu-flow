---
title: "Release process and versioning"
description: "How a handu-flow release is cut and published to GitHub and PyPI, which library versions it names, and what to do if a step fails."
---

# Release process

handu-flow follows [Semantic Versioning](https://semver.org/): `MAJOR.MINOR.PATCH`.

- **MAJOR**: incompatible change to the public API (`handuflow.__all__`), configuration
    format or load-type contract.
- **MINOR**: new backwards-compatible functionality.
- **PATCH**: backwards-compatible fixes.

The version is not written in any file. `setuptools-scm` takes it from the Git tag
`vMAJOR.MINOR.PATCH`; the release workflow pins it with `SETUPTOOLS_SCM_PRETEND_VERSION`
so the built files carry exactly the requested version. Builds off a tag get a
development version (`X.Y.Z.devN+g<sha>`) that the release workflow refuses to publish.

## Library versions of a release

PyPI fixes the format of file names and version numbers, so `handu-flow` files cannot be
called `handu-flow-1.1.0-spark-4.3.0`. The GitHub Release shows the versions instead.
`scripts/release_label.py` reads them from the clean environment the wheel was
smoke-tested in and produces:

- the title, `handu-flow 1.1.0 (Spark 4.3.0, Delta 4.5.0, Java 21, Python 3.13)`;
- a "Tested with" table above the release notes;
- an attached pip constraints file,
    `handu-flow-1.1.0-spark-4.3.0-delta-4.5.0-java-21-python-3.13.txt`.

These are the versions tested. The versions pip accepts are in `pyproject.toml`.

## Lifecycle

```text
feature branch ──PR──▶ dev        ci-dev.yml: format, lint, mypy, imports, unit tests, e2e smoke,
                                  load report page
dev ──PR──▶ main                  pr-validation.yml: quality, bandit, full tests, build,
                                  twine check, wheel + sdist installed in clean venvs
main ──Run workflow──▶ release.yml
     validate   version format, tag unused and version above the latest vX.Y.Z tag,
                PyPI version unused (only a 404 counts), CHANGELOG section present
     build      wheel + sdist with the exact version, twine check, packaging tests,
                clean-venv smoke test with the example project, library versions recorded
     app        desktop app for Windows, macOS and Linux: configurator.yml with this version
     release    ⏸ waits for approval of the `pypi` environment, then:
                tag vX.Y.Z + GitHub Release (dist files, desktop app, checksums, tested
                versions), publish wheel and sdist to PyPI (OIDC)
     verify     pip install handu-flow==X.Y.Z from PyPI and import it
```

Merging into `main` never publishes anything; a release is always started by hand and
approved.

## One-time setup (GitHub and PyPI)

These cannot be done from the repository and must be set up by a maintainer.

1. **Protect `main`** (Settings → Branches → Add rule, or a ruleset):

    - require a pull request before merging, with at least one approval;
    - require status checks: `Format, lint, types, security lint`,
        `Tests (Python 3.12)`, `Tests (Python 3.13)` and `Build and verify distributions` (from
        `pr-validation.yml`);
    - block force pushes and deletions.

2. **Create the `pypi` environment** (Settings → Environments → New environment):

    - required reviewers: the maintainers allowed to release;
    - deployment branches: `main` only.

3. **Register the Trusted Publisher on PyPI**
    (pypi.org → the `handu-flow` project → Manage → Publishing):

    - PyPI project name: `handu-flow`
    - Owner: `hhandoo`, repository: `handu-flow`
    - Workflow: `release.yml`, environment: `pypi`

4. **Publish the documentation site** (Settings → Pages → Source: "GitHub Actions"). `docs.yml` builds
    it from `main`. The package links to it, so check that <https://hhandoo.github.io/handu-flow/>
    opens before you start a release, and set it as the website of the repository.

5. Optional: enable **Private vulnerability reporting** (Settings → Code security) for
    [SECURITY.md](https://github.com/hhandoo/handu-flow/blob/main/SECURITY.md), and **Dependabot alerts**.

## Cutting a release

1. On `dev`, in `CHANGELOG.md`, rename `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD` (the day of the
    release) and add a new empty `## [Unreleased]` above it. Set `__version__` in
    `configurator/handuflow_configurator/__init__.py` to `X.Y.Z`: the desktop app has the version of the
    release, and `validate` stops when it does not.
2. Merge the release pull request `dev` → `main`.
3. Start the workflow:

    ```bash
    gh workflow run release.yml --ref main -f version=X.Y.Z
    ```

    or Actions → Release → Run workflow → branch `main`, version `X.Y.Z`.

4. Check the `validate`, `build` and `app` jobs, then approve the `pypi` deployment.
5. When `verify` passes, the release is complete:

    - tag `vX.Y.Z` and a GitHub Release with the wheel, the sdist, the desktop app
        (not signed: a Windows installer and zip, two macOS disk images, a Debian package, a Linux archive), and `SHA256SUMS.txt`;
    - `pip install handu-flow==X.Y.Z` works.

The conda package is separate: start `conda.yml` on the new tag, see
[Conda package](CONDA_PACKAGING.md#publish-a-version).

## If something fails

- **Before approval:** nothing was tagged or published. Fix on `dev`, merge to `main`
    again and re-run.
- **Tag and GitHub Release created, PyPI upload failed:** fix the cause (usually the
    Trusted Publisher settings) and re-run the failed jobs; the existing tag and release
    are kept and the same files are uploaded. Files PyPI already accepted before the failure
    are skipped (`skip-existing`), so a partial upload can be completed by a re-run. To
    abandon the version instead, delete them: `gh release delete vX.Y.Z --cleanup-tag`.
- **validate stops with "Could not check PyPI":** PyPI answered something other than
    200 or 404 (an outage or rate limit). Nothing was tagged or published; re-run later.
- **validate stops with "not above the latest release tag":** versions only move
    forward. Pick a version greater than the highest `vX.Y.Z` tag.
- **Published with a defect:** PyPI files cannot be replaced. Yank the version on PyPI
    and release `X.Y.(Z+1)`.

## Building locally

```bash
python -m build
python -m twine check --strict dist/*
pytest tests/packaging
python -m venv /tmp/try && /tmp/try/bin/pip install "$(ls dist/*.whl)[spark]"
(cd /tmp && /tmp/try/bin/python "$OLDPWD/scripts/smoke_installed.py")
```

## Workflow actions

Every third-party action in `.github/workflows` is pinned to a full commit SHA, with the
release it came from in a comment (`uses: actions/checkout@<sha> # v7.0.1`). To update
one, look up the commit of the new release tag (`git ls-remote
https://github.com/<owner>/<repo> refs/tags/<tag>^{}`, or the tag itself when it is
not annotated), replace both the SHA and the comment, and run `actionlint`.
