"""QA packaging: static and executable checks of .github/workflows (no network, no dist).

Shell steps are taken from the workflow YAML and run with bash the way GitHub runs them
(``bash --noprofile --norc -eo pipefail``) inside a temporary git repository, with a fake
``curl`` on PATH so the PyPI checks never reach the network.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

import pytest
import yaml
from hf_qa_packaging_support import REPO, WORKFLOWS

pytestmark = pytest.mark.packaging


def _workflow(name: str) -> dict[str, Any]:
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


def _triggers(workflow: dict[str, Any]) -> dict[str, Any]:
    # PyYAML reads the bare key `on` as True.
    return workflow.get("on", workflow.get(True))  # type: ignore[call-overload]


def _runs(job: dict[str, Any]) -> list[str]:
    return [step["run"] for step in job.get("steps", []) if "run" in step]


def _step(job: dict[str, Any], name: str) -> dict[str, Any]:
    return next(step for step in job["steps"] if step.get("name") == name)


def _pytest_targets(commands: list[str]) -> set[str]:
    targets: set[str] = set()
    for command in commands:
        for line in command.splitlines():
            if "pytest" not in line:
                continue
            for word in line.split():
                if word.startswith("tests"):
                    targets.add(word.rstrip("/"))
    return targets


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "user.email=qa@example.invalid",
            "-c",
            "user.name=qa",
            *args,
        ],
        check=True,
        capture_output=True,
    )


def _release_sandbox(
    tmp_path: Path, changelog: str, tags: list[str], curl_status: str
) -> dict[str, str]:
    if shutil.which("git") is None or shutil.which("bash") is None:
        pytest.skip("git and bash are needed to run the release steps")
    repo = tmp_path / "repo"
    repo.mkdir(parents=True)
    _git(repo, "init", "-q", "-b", "main")
    (repo / "CHANGELOG.md").write_text(changelog, encoding="utf-8")
    _git(repo, "add", "CHANGELOG.md")
    _git(repo, "commit", "-q", "-m", "release notes")
    for tag in tags:
        _git(repo, "tag", tag)
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    curl = fake_bin / "curl"
    curl.write_text(
        f"#!/bin/sh\nprintf '%s' '{curl_status}'\nexit 7\n"
        if curl_status == "000"
        else f"#!/bin/sh\nprintf '%s' '{curl_status}'\n",
        encoding="utf-8",
    )
    curl.chmod(0o755)
    py3 = fake_bin / "python3"
    py3.symlink_to(sys.executable)
    return {
        "cwd": str(repo),
        "PATH": f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
    }


def _run_step(
    script: str, sandbox: dict[str, str], version: str
) -> subprocess.CompletedProcess[str]:
    env = {"PATH": sandbox["PATH"], "VERSION": version, "HOME": sandbox["cwd"]}
    return subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
        cwd=sandbox["cwd"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


VALIDATE_STEPS = (
    "Version is MAJOR.MINOR.PATCH",
    "Tag does not exist yet",
    "Version is not on PyPI yet",
    "Changelog has a section for this version",
)


def _validate_job_passes(sandbox: dict[str, str], version: str) -> tuple[bool, list[str]]:
    job = _workflow("release.yml")["jobs"]["validate"]
    log: list[str] = []
    for name in VALIDATE_STEPS:
        result = _run_step(_step(job, name)["run"], sandbox, version)
        log.append(
            f"{name}: rc={result.returncode} {result.stdout.strip()} {result.stderr.strip()}"
        )
        if result.returncode != 0:
            return False, log
    return True, log


CHANGELOG = "# Changelog\n\n## [Unreleased]\n\n## [{v}] - 2026-12-01\n\n- notes for {v}\n"


# ------------------------------------------------------------------------------ CI (dev)


def test_ci_dev_runs_what_release_process_documents() -> None:
    """docs/RELEASE_PROCESS.md "Lifecycle": "feature branch --PR--> dev  ci-dev.yml: format,
    lint, mypy, imports, unit tests, e2e smoke". Checks ci-dev.yml does at least that, on
    pushes and pull requests into dev (QA-REFUTES nothing: documents the baseline)."""
    workflow = _workflow("ci-dev.yml")
    triggers = _triggers(workflow)
    assert triggers["push"]["branches"] == ["dev"]
    assert triggers["pull_request"]["branches"] == ["dev"]
    commands = [c for job in workflow["jobs"].values() for c in _runs(job)]
    joined = "\n".join(commands)
    for needle in ("ruff format --check", "ruff check", "mypy", "import handuflow"):
        assert needle in joined
    assert {"tests/unit", "tests/integration/orchestrator/end_to_end"} <= _pytest_targets(commands)


def test_full_integration_and_packaging_suites_gate_the_pr_into_main() -> None:
    """Pins documented behaviour; QA review C64: not a defect, see verifier reasoning.

    docs/RELEASE_PROCESS.md "Lifecycle" assigns ``ci-dev.yml`` the lightweight checks
    (unit tests, e2e smoke) and ``pr-validation.yml`` the "full tests, build, twine check"
    on ``dev --PR--> main``; "One-time setup" step 1 makes its jobs required status checks
    on main. Oracle: the documented lifecycle text and required check names, checked
    against the workflow YAML (ci-dev stays narrow; the full unit, integration and
    packaging suites run on every pull request into main)."""
    lifecycle = (REPO / "docs" / "RELEASE_PROCESS.md").read_text(encoding="utf-8")
    assert "ci-dev.yml: format, lint, mypy, imports, unit tests, e2e smoke" in lifecycle
    assert "pr-validation.yml: quality, bandit, full tests, build" in lifecycle

    ci_dev = _workflow("ci-dev.yml")
    dev_targets = _pytest_targets([c for job in ci_dev["jobs"].values() for c in _runs(job)])
    assert dev_targets == {"tests/unit", "tests/integration/orchestrator/end_to_end"}

    validation = _workflow("pr-validation.yml")
    assert _triggers(validation)["pull_request"]["branches"] == ["main"]
    jobs = validation["jobs"]
    targets = _pytest_targets([c for job in jobs.values() for c in _runs(job)])
    assert {"tests/unit", "tests/integration", "tests/packaging"} <= targets, sorted(targets)
    names = {
        str(job.get("name", "")).replace("${{ matrix.python-version }}", "3.13")
        for job in jobs.values()
    }
    for required in (
        "Format, lint, types, security lint",
        "Tests (Python 3.13)",
        "Build and verify distributions",
    ):
        assert f"`{required}`" in lifecycle, required
        assert required in names, (required, sorted(names))


# ------------------------------------------------------------------------------ release


def test_release_runs_the_documented_build_checks_before_publishing() -> None:
    """Pins documented behaviour; QA review C65: not a defect, see verifier reasoning.

    docs/RELEASE_PROCESS.md "Lifecycle": release.yml runs ``validate`` then ``build``
    ("wheel + sdist with the exact version, twine check, packaging tests, clean-venv smoke
    test with the example project") before ``release``; the unit and integration suites
    run in pr-validation.yml, whose jobs main's branch protection requires ("One-time
    setup" step 1, covered by
    test_full_integration_and_packaging_suites_gate_the_pr_into_main). Oracle: that text,
    checked against the jobs ``release`` transitively needs."""
    lifecycle = (REPO / "docs" / "RELEASE_PROCESS.md").read_text(encoding="utf-8")
    assert "twine check, packaging tests," in lifecycle
    assert "clean-venv smoke test with the example project" in lifecycle
    workflow = _workflow("release.yml")
    release_needs: set[str] = set()
    pending = ["release"]
    while pending:
        needs = workflow["jobs"][pending.pop()].get("needs", [])
        for name in [needs] if isinstance(needs, str) else needs:
            if name not in release_needs:
                release_needs.add(name)
                pending.append(name)
    # "app" builds the desktop app that the GitHub Release carries since this version.
    assert release_needs == {"validate", "build", "app"}, sorted(release_needs)
    commands = [c for name in release_needs for c in _runs(workflow["jobs"][name])]
    joined = "\n".join(commands)
    assert "tests/packaging" in _pytest_targets(commands)
    assert "twine check --strict" in joined
    assert "smoke_installed.py" in joined


def test_release_carries_the_desktop_app_but_pypi_does_not() -> None:
    """The app is built with the released version and attached with checksums. The PyPI step
    uploads all of dist/, so the app must be downloaded to another folder."""
    workflow = _workflow("release.yml")
    app = workflow["jobs"]["app"]
    assert app["uses"] == "./.github/workflows/configurator.yml"
    assert app["with"] == {"version": "${{ inputs.version }}"}
    build = _workflow("configurator.yml")["jobs"]["build"]
    uploads = [
        s["with"]["name"].replace("${{ matrix.system }}", entry["system"])
        for s in build["steps"]
        if "upload-artifact" in str(s.get("uses", ""))
        for entry in build["strategy"]["matrix"]["include"]
    ]
    assert sorted(uploads) == [
        f"handu-flow-configurator-{system}"
        for system in ("linux", "macos-arm64", "macos-x64", "windows")
    ]
    job = workflow["jobs"]["release"]
    folders = {
        s["with"].get("name") or s["with"]["pattern"]: s["with"].get("path")
        for s in job["steps"]
        if "download-artifact" in str(s.get("uses", ""))
    }
    for upload in uploads:  # each one is fetched, and only into app/
        assert [path for name, path in folders.items() if fnmatch(upload, name)] == ["app"]
    assert [name for name, path in folders.items() if path == "dist"] == ["dist"]
    commands = "\n".join(_runs(job))
    assert "dist/* app/* SHA256SUMS.txt" in commands
    for ending in (
        "-setup.exe",
        "-win64.zip",
        "-macos-arm64.dmg",
        "-macos-x64.dmg",
        "-linux-x64.tar.xz",
        "-linux-x64.deb",
    ):
        assert f'"$(ls app/*{ending} | wc -l)" -eq 1' in commands, ending
    publish = next(s for s in job["steps"] if "gh-action-pypi-publish" in str(s.get("uses", "")))
    assert "packages-dir" not in (publish.get("with") or {})  # default: dist/


def test_git_ignores_no_file_that_the_desktop_app_is_built_from() -> None:
    """app.spec once fell under ``*.spec``: the build worked here and not from a clone."""

    folder = REPO / "configurator" / "packaging"
    files = [str(path) for path in folder.rglob("*") if path.is_file() and path.suffix != ".pyc"]
    assert str(folder / "app.spec") in files
    found = subprocess.run(
        ["git", "check-ignore", "--no-index", *files], cwd=REPO, capture_output=True, text=True
    )
    assert (found.returncode, found.stdout) == (1, ""), found.stdout + found.stderr


def test_pypi_upload_can_be_rerun_after_partial_upload() -> None:
    """Regression for QA defect C66 (fixed). docs/RELEASE_PROCESS.md "If something fails": "Tag and GitHub Release
    created, PyPI upload failed: ... re-run the failed jobs; the existing tag and release are
    kept and the same files are uploaded." If the wheel was accepted before the failure, a
    re-run uploads it again; PyPI answers 400 "File already exists" unless the publisher
    skips existing files. The publish step must set ``skip-existing: true``."""
    job = _workflow("release.yml")["jobs"]["release"]
    publish = next(s for s in job["steps"] if "gh-action-pypi-publish" in str(s.get("uses", "")))
    options = publish.get("with") or {}
    assert str(options.get("skip-existing", "false")).lower() == "true", options


def test_pypi_precheck_fails_closed_when_pypi_is_unreachable(tmp_path: Path) -> None:
    """Regression for QA defect C66 (fixed) (second part). docs/RELEASE_PROCESS.md "Lifecycle": "validate: ... tag
    and PyPI version unused". Only a 404 proves the version is unused; when the lookup
    fails the check must stop. The fake curl behaves like real ``curl -s -w %{http_code}``:
    a network error prints 000 and exits 7 (bash -e then stops the step: fails closed,
    correct); an HTTP 503 or 429 prints the code and exits 0, and the step treats it as
    "not on PyPI" (fails open: defect). No network."""
    step = _step(_workflow("release.yml")["jobs"]["validate"], "Version is not on PyPI yet")
    for status, should_pass in (("404", True), ("200", False), ("000", False), ("503", False)):
        sandbox = _release_sandbox(tmp_path / status, CHANGELOG.format(v="1.0.2"), [], status)
        result = _run_step(step["run"], sandbox, "1.0.2")
        assert (result.returncode == 0) == should_pass, (status, result.returncode, result.stdout)


def test_release_validate_rejects_malformed_and_existing_versions(tmp_path: Path) -> None:
    """docs/RELEASE_PROCESS.md "Lifecycle": "validate: version format, tag and PyPI version
    unused, CHANGELOG section present". The validate steps, run for real (fake curl = 404),
    accept a correct new version and reject a malformed one, an existing tag and a version
    without a CHANGELOG section."""
    sandbox = _release_sandbox(
        tmp_path / "ok", CHANGELOG.format(v="1.0.2"), ["v1.0.0", "v1.0.1"], "404"
    )
    passed, log = _validate_job_passes(sandbox, "1.0.2")
    assert passed, log
    for version, changelog_for in (
        ("1.0", "1.0"),
        ("v1.0.2", "v1.0.2"),
        ("01.0.2", "01.0.2"),
        ("1.0.1", "1.0.1"),
        ("1.0.3", "1.0.2"),
    ):
        sandbox = _release_sandbox(
            tmp_path / f"bad{version}",
            CHANGELOG.format(v=changelog_for),
            ["v1.0.0", "v1.0.1"],
            "404",
        )
        passed, log = _validate_job_passes(sandbox, version)
        assert not passed, (version, log)


def test_release_refuses_a_desktop_app_of_another_version(tmp_path: Path) -> None:
    """1.2.1 was released with app 0.2.1; since 1.3.0 both have the same version."""
    step = _step(
        _workflow("release.yml")["jobs"]["validate"], "The desktop app has this version too"
    )
    sandbox = _release_sandbox(tmp_path, "notes", [], "404")
    folder = Path(sandbox["cwd"]) / "configurator" / "handuflow_configurator"
    folder.mkdir(parents=True)
    for app, accepted in (("1.3.0", True), ("0.2.1", False), ("1.3.01", False), ("1x3.0", False)):
        (folder / "__init__.py").write_text(f'"""App."""\n\n__version__ = "{app}"\n')
        result = _run_step(step["run"], sandbox, "1.3.0")
        assert (result.returncode == 0) == accepted, (app, result.stdout)


def test_release_refuses_a_version_below_the_latest_tag(tmp_path: Path) -> None:
    """Regression for QA defect C72 (fixed). docs/RELEASE_PROCESS.md: "handu-flow follows Semantic Versioning"; a
    PATCH/MINOR/MAJOR release moves the version forward ("release `X.Y.(Z+1)`"). Invariant,
    not stated in docs: validate refuses a version not greater than the highest existing
    ``v*`` tag. Actual: after v1.0.0 and v1.0.1, version 0.9.0 with a CHANGELOG section passes
    every validate step (and gh release create would mark it Latest)."""
    sandbox = _release_sandbox(
        tmp_path / "low", CHANGELOG.format(v="0.9.0"), ["v1.0.0", "v1.0.1"], "404"
    )
    passed, log = _validate_job_passes(sandbox, "0.9.0")
    assert not passed, log


# ------------------------------------------------------------------------------ supply chain


SHA = re.compile(r"^[^@\s]+@[0-9a-f]{40}$")


def test_actions_are_pinned_to_commit_shas() -> None:
    """Regression for QA defect C73 (fixed). SECURITY.md: "Releases are published from GitHub Actions with PyPI
    Trusted Publishing, without long-lived API tokens." The publishing job holds
    ``id-token: write`` and ``contents: write``; a movable tag/branch ref (``@release/v1``,
    ``@v7``) lets whoever moves it run code with those rights. Invariant, not stated in
    docs: every third-party ``uses:`` is pinned to a full 40-character commit SHA (at least
    in the job that publishes)."""
    unpinned: list[str] = []
    for path in sorted(WORKFLOWS.glob("*.yml")):
        for job_name, job in yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"].items():
            for step in job.get("steps", []):
                uses = step.get("uses")
                if uses and not uses.startswith("./") and not SHA.match(uses):
                    unpinned.append(f"{path.name}:{job_name}: {uses}")
    publish = [u for u in unpinned if u.startswith("release.yml:release:")]
    assert publish == [], publish
    assert unpinned == [], unpinned


def test_release_publish_job_permissions_are_scoped() -> None:
    """docs/RELEASE_PROCESS.md: "Nothing is tagged or published until a reviewer approves
    the `pypi` environment" and publishing "uses PyPI Trusted Publishing (OIDC)". The
    workflow default is read-only; only the release job gets id-token/contents write, behind
    the ``pypi`` environment, and only from main."""
    workflow = _workflow("release.yml")
    assert workflow["permissions"] == {"contents": "read"}
    assert set(_triggers(workflow)) == {"workflow_dispatch"}
    writers = {
        name
        for name, job in workflow["jobs"].items()
        if any(v == "write" for v in (job.get("permissions") or {}).values())
    }
    assert writers == {"release"}
    release = workflow["jobs"]["release"]
    assert release["environment"]["name"] == "pypi"
    assert release["permissions"] == {"contents": "write", "id-token": "write"}
    assert workflow["jobs"]["validate"]["steps"][0]["if"] == "github.ref != 'refs/heads/main'"
    for job in workflow["jobs"].values():
        for step in job.get("steps", []):
            assert "${{ inputs." not in str(step.get("run", "")), step  # no script injection


def test_github_release_shows_the_tested_library_versions(tmp_path: Path) -> None:
    """docs/RELEASE_PROCESS.md "Library versions of a release": the title, the notes and an
    attached constraints file name the versions. Runs the real step with a fake ``gh``; the
    files for PyPI stay alone in dist/, because PyPI refuses any other file."""
    sandbox = _release_sandbox(tmp_path, "notes", [], "404")
    repo = Path(sandbox["cwd"])
    (repo / "dist").mkdir()
    (repo / "dist" / "handu_flow-1.1.0-py3-none-any.whl").write_text("wheel")
    (repo / "release-notes.md").write_text("the notes\n")
    label = repo / "release-label"
    label.mkdir()
    title = "handu-flow 1.1.0 (Spark 4.3.0, Delta 4.5.0, Java 21, Python 3.13)"
    pins = "handu-flow-1.1.0-spark-4.3.0-delta-4.5.0-java-21-python-3.13.txt"
    (label / "title.txt").write_text(title + "\n")
    (label / "compatibility.md").write_text("the versions\n")
    (label / pins).write_text("pyspark==4.3.0\n")
    fake_gh = tmp_path / "bin" / "gh"
    fake_gh.write_text('#!/bin/sh\n[ "$2" = view ] && exit 1\nprintf "%s\\n" "$@" > gh-args\n')
    fake_gh.chmod(0o755)

    job = _workflow("release.yml")["jobs"]["release"]
    script = next(s["run"] for s in job["steps"] if "gh release create" in s.get("run", ""))
    script = f"export GITHUB_REPOSITORY=o/r GITHUB_SHA=abc\n{script}"
    result = _run_step(script, sandbox, "1.1.0")

    assert result.returncode == 0, result.stderr
    args = (repo / "gh-args").read_text().splitlines()
    assert args[args.index("--title") + 1] == title
    assert f"release-label/{pins}" in args
    assert (repo / args[args.index("--notes-file") + 1]).read_text() == "the versions\nthe notes\n"
    assert [p.name for p in (repo / "dist").iterdir()] == ["handu_flow-1.1.0-py3-none-any.whl"]


# ------------------------------------------------------------------------------ conda package


def _run_conda_step(
    tmp_path: Path, job: str, name: str, statuses: dict[str, str] | None = None, **env: str
) -> subprocess.CompletedProcess[str]:
    """Run one step of conda.yml. The fake ``curl`` answers by the path after the host."""
    if shutil.which("bash") is None:
        pytest.skip("bash is needed to run the steps")
    tmp_path.mkdir(parents=True, exist_ok=True)
    curl = tmp_path / "curl"
    cases = "".join(f"*/{path}) printf {code} ;;\n" for path, code in (statuses or {}).items())
    curl.write_text(f'#!/bin/sh\nfor url; do :; done\ncase "$url" in\n{cases}*) exit 7 ;;\nesac\n')
    curl.chmod(0o755)
    return subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c"]
        + [_step(_workflow("conda.yml")["jobs"][job], name)["run"]],
        cwd=tmp_path,
        env={
            "PATH": f"{tmp_path}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
            "GITHUB_OUTPUT": str(tmp_path / "output"),
            "GITHUB_REF": "ref",
            **env,
        },
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_conda_workflow_accepts_only_release_tags(tmp_path: Path) -> None:
    triggers = _triggers(_workflow("conda.yml"))
    assert triggers == {
        "push": {"tags": ["v[0-9]+.[0-9]+.[0-9]+"]},
        "workflow_dispatch": None,
    }
    for kind, name, accepted in (
        ("tag", "v1.3.0", True),
        ("branch", "v1.3.0", False),
        ("branch", "main", False),
        ("tag", "1.3.0", False),
        ("tag", "v1.3", False),
        ("tag", "v01.3.0", False),
        ("tag", "v1.3.0rc1", False),
    ):
        result = _run_conda_step(
            tmp_path / f"{kind}-{name}",
            "validate",
            "Only from a release tag",
            GITHUB_REF_TYPE=kind,
            GITHUB_REF_NAME=name,
        )
        assert (result.returncode == 0) == accepted, (kind, name, result.stdout)
    assert (tmp_path / "tag-v1.3.0" / "output").read_text() == "version=1.3.0\n"


def test_conda_publishing_stops_unless_the_version_is_surely_unused(tmp_path: Path) -> None:
    for account, release, accepted in (
        ("200", "404", True),
        ("200", "200", False),
        ("200", "503", False),
        ("200", "429", False),
        ("404", "404", False),
        ("503", "404", False),
    ):
        result = _run_conda_step(
            tmp_path / f"{account}-{release}",
            "publish",
            "Version is not on Anaconda.org yet",
            {"user/someone": account, "release/someone/handu-flow/1.3.0": release},
            OWNER="someone",
            VERSION="1.3.0",
        )
        assert (result.returncode == 0) == accepted, (account, release, result.stdout)
    offline = _run_conda_step(
        tmp_path / "offline",
        "publish",
        "Version is not on Anaconda.org yet",
        OWNER="someone",
        VERSION="1.3.0",
    )
    assert offline.returncode != 0


def test_conda_token_reaches_only_the_upload_step() -> None:
    workflow = _workflow("conda.yml")
    assert workflow["permissions"] == {"contents": "read"}
    assert not [name for name, job in workflow["jobs"].items() if "permissions" in job]
    with_secret = [
        (name, step.get("name"))
        for name, job in workflow["jobs"].items()
        for step in job["steps"]
        if "secrets." in str(step)
    ]
    assert with_secret == [("publish", "Upload")]
    assert (WORKFLOWS / "conda.yml").read_text(encoding="utf-8").count("secrets.") == 1
    publish = workflow["jobs"]["publish"]
    assert publish["environment"]["name"] == "anaconda"
    assert set(publish["needs"]) == {"validate", "build", "install"}
    upload = _step(publish, "Upload")["run"]
    assert "anaconda upload --fail " in upload and "--force" not in upload
    for job in workflow["jobs"].values():
        for step in job["steps"]:
            assert "${{" not in str(step.get("run", "")), step  # no script injection


def test_conda_upload_without_a_token_fails(tmp_path: Path) -> None:
    result = _run_conda_step(tmp_path, "publish", "Upload", ANACONDA_API_TOKEN="", OWNER="someone")
    assert result.returncode != 0
    assert "ANACONDA_API_TOKEN" in result.stdout


def _actionlint() -> str | None:
    found = shutil.which("actionlint")
    sibling = Path(sys.executable).with_name("actionlint")
    return found or (str(sibling) if sibling.exists() else None)


def test_workflows_pass_actionlint() -> None:
    """Workflow syntax and expression check (actionlint, offline). Skips when actionlint
    is not installed."""
    tool = _actionlint()
    if tool is None:
        pytest.skip("actionlint is not installed (pip install actionlint-py)")
    result = subprocess.run(
        [tool, *sorted(str(p) for p in WORKFLOWS.glob("*.yml"))],
        capture_output=True,
        text=True,
        cwd=REPO,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
