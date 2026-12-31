---
title: "Conda package: build, test and publish"
description: "How the handu-flow conda package is built with rattler-build, tested with Spark in a clean environment, and published to an Anaconda.org channel."
---

# Conda package

handu-flow can be published as a conda package to a channel on Anaconda.org, next to PyPI.
**No conda version has been published yet.** In the commands below, `YOUR_USERNAME` stands for the
Anaconda.org user or organization that will own the package.

| File | What it is for |
|---|---|
| `conda-recipe/recipe.yaml` | the recipe, in the `recipe.yaml` format of rattler-build |
| `conda-recipe/check_installed.py` | the test inside the package, run without Spark |
| `conda-recipe/environment.yml` | the tools, with the versions GitHub Actions uses too |
| `scripts/test_conda_package.py` | the test with Spark in a clean environment |
| `tests/unit/test_conda_recipe.py` | fails when the recipe and `pyproject.toml` differ |
| `.github/workflows/conda.yml` | builds, tests and publishes a release tag |

## What the package installs

| | From | Why |
|---|---|---|
| Python 3.12 or newer, PyYAML 6 | conda | the requirements in `pyproject.toml` |
| PySpark 4.1 or newer, delta-spark 4.5 or newer, both below 5 | pip, by the user | the `spark` extra, see below |
| Java 17 or 21 | conda (`openjdk`) or the system, by the user | Spark needs it |

As on PyPI, PySpark and Delta Lake are not installed with handu-flow, because managed platforms
bring their own. The conda package could not depend on them either: the newest delta-spark on
conda-forge is 3.0.0, for Spark 3.5, and Anaconda's default channel has none (checked in December
2026). A dependency no channel can satisfy would make the package impossible to install.

- `pip install "handu-flow[spark]"` in the conda environment adds both from PyPI. pip keeps the
    handu-flow that conda installed, and picks a PySpark that fits the delta-spark.
- The recipe has the same versions as `run_constraints`. They install nothing, but conda then refuses
    to put an older PySpark or delta-spark from a conda channel next to handu-flow.
- Install with conda first and with pip last. conda does not see what pip installed and can
    overwrite it, so make a new environment instead of changing an old one.

Packaging delta-spark in the same channel would avoid pip, but then its updates and security fixes
would be our work. If conda-forge gets a delta-spark 4.5, a second package that depends on both
is the better way.

The package is `noarch`: one file for every system. It has been built and tested with Spark on
Linux x86-64. The workflow also installs it on macOS and Windows, without Spark, before
it publishes.

## Set up the tools

You need Git and conda, mamba or micromamba. In the root of the repository:

```bash
conda env create -f conda-recipe/environment.yml
conda activate handu-flow-packaging
```

## Build

For a release, start from a new folder that holds the tag and nothing else:

```bash
git worktree add ../handu-flow-release vX.Y.Z
cd ../handu-flow-release
```

Then, there or in your checkout for a trial:

```bash
export HANDU_FLOW_VERSION="$(python -m setuptools_scm)"
rattler-build build --recipe conda-recipe/recipe.yaml --channel conda-forge --output-dir build/conda
```

- The version comes from the Git tag, as for PyPI: `X.Y.Z` on the tag `vX.Y.Z`, and a development
    version, which must not be published, after a later commit or a change to a tracked file. Without
    `HANDU_FLOW_VERSION` the build stops.
- The first tag that can be built this way is the first one that has `conda-recipe/`; 1.2.1 and
    earlier do not.
- The recipe takes the files of the folder except those Git ignores. A new file you have not
    committed goes into the package but does not change the version, hence the new folder for a release.
- Two builds of one commit install the same files. The package files themselves differ, because they
    hold the time and folder of the build. For that reason too, let GitHub Actions build releases.
- When a dependency, the Python version or the licence changes in `pyproject.toml`, change
    `conda-recipe/recipe.yaml` too. `pytest tests/unit/test_conda_recipe.py` says what differs.
- `build.number` stays 0. Raise it only to publish a corrected recipe for the same version, by hand:
    the workflow publishes each version once.

## Test

The build already ran the tests in the recipe, on Python 3.12 and 3.13: the files, the metadata,
the version, `pip check`, and that the import without Spark says what to install. To repeat them
on a finished package:

```bash
rattler-build test --channel conda-forge --package-file build/conda/noarch/handu-flow-"$HANDU_FLOW_VERSION"-*.conda
```

Then test it with Spark. This creates a temporary environment with handu-flow and Java from conda
and Spark from PyPI, and runs the example project, the unit tests and the end-to-end tests from a
copy of the repository without `src/`:

```bash
python scripts/test_conda_package.py build/conda "$HANDU_FLOW_VERSION"
```

Set `HF_CONDA_PYTHON=3.12` for another Python version, or name other tests at the end of the
command. To look into the package:

```bash
rattler-build package inspect --all build/conda/noarch/handu-flow-"$HANDU_FLOW_VERSION"-*.conda
```

## Publish from your computer

Log in once. The login is stored outside the repository. Without `--at` the command offers
anaconda.com first, whose login `anaconda upload` does not use:

```bash
anaconda login --at anaconda.org
anaconda whoami --at anaconda.org
```

Upload the tested file:

```bash
export ANACONDA_OWNER=YOUR_USERNAME
anaconda upload --fail --user "$ANACONDA_OWNER" build/conda/noarch/handu-flow-"$HANDU_FLOW_VERSION"-*.conda
```

`--fail` stops when the file is already there. Do not use `--force`: it replaces a file that
people may have installed. To try the upload out first, add `--label test`; only people who add
`-c YOUR_USERNAME/label/test` then find the package. Publish it for everyone later with:

```bash
anaconda move --from-label test --to-label main "$ANACONDA_OWNER/handu-flow/$HANDU_FLOW_VERSION"
```

## Publish from GitHub Actions

### One-time setup

Do it in this order: the variable in step 4 switches publishing on.

1. **Create the `anaconda` environment** (Settings → Environments → New environment):

    - required reviewers: the maintainers allowed to release. Without them nobody is asked before
        the upload;
    - deployment branches and tags: "Selected branches and tags", with the tag rule `v*.*.*`.

2. **Create an access token** on anaconda.org (Settings → Access) with the scopes `api:read` and
    `api:write` only and an expiry date, or with the CLI. This one lasts 90 days and
    is written to a file outside the repository that only you can read:

    ```bash
    (umask 077; anaconda org auth --create --name handu-flow-github --scopes "api:read api:write" --max-age 7776000 --out ~/anaconda-token)
    ```

    For an organization, add `--org YOUR_ORGANIZATION`.

3. **Store it as the secret `ANACONDA_API_TOKEN` of that environment**, not of the repository, and
    delete the file:

    ```bash
    gh secret set ANACONDA_API_TOKEN --env anaconda < ~/anaconda-token
    rm ~/anaconda-token
    ```

4. **Set the repository variable `ANACONDA_OWNER`** (not a variable of the environment) to the user
    or organization:

    ```bash
    gh variable set ANACONDA_OWNER --body YOUR_USERNAME
    ```

### Publish a version

1. Make the release as described in [Release process](RELEASE_PROCESS.md).
2. Start the workflow on its tag. A tag you push yourself starts it, but GitHub starts nothing for
    a tag made by `release.yml`:

    ```bash
    gh workflow run conda.yml --ref vX.Y.Z
    ```

3. Check the jobs, then approve the `anaconda` deployment.

```text
validate   the tag is vX.Y.Z and on main, setuptools-scm gives X.Y.Z, the recipe matches
           pyproject.toml and its dependencies resolve
build      package with its tests, test with Spark, checksum, artifact of the run
install    the same file on macOS and Windows, without Spark
publish    ⏸ waits for approval of the `anaconda` environment, then: checksum, version not on
           Anaconda.org yet (only a 404 counts), upload
verify     installs X.Y.Z from the channel and checks it
report     says in the summary of the run whether it was published
```

While `ANACONDA_OWNER` is not set, `publish` is skipped, and the tested package is an artifact of the
run.

### If something fails

- **Before the upload:** nothing was published. A defect in the recipe needs a new release, because
    the workflow builds what the tag holds.
- **"is already on Anaconda.org":** the version was uploaded before. Versions are never replaced.
- **The upload is refused with 401 or 403:** the token expired or lacks a scope. Create a new one,
    replace the secret and re-run the failed jobs.
- **`verify` fails:** the package is published. The channel can take some minutes to show it, so
    re-run the failed job.
- **Published with a defect:** release `X.Y.(Z+1)`. `anaconda move --from-label main --to-label broken
    YOUR_USERNAME/handu-flow/X.Y.Z` hides the defective version from the channel without deleting it.

## Check what was published

```bash
conda search --override-channels -c YOUR_USERNAME handu-flow
python scripts/test_conda_package.py YOUR_USERNAME X.Y.Z
```

The second command runs the whole test with Spark on the published package. The page of the package is
`https://anaconda.org/YOUR_USERNAME/handu-flow`.

After the first publication, put the real channel name into the README and
[Installation](INSTALLATION.md), and remove the notes that nothing has been published.
