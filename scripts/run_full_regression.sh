#!/usr/bin/env bash
# Full regression of handu-flow on one machine: every test suite, scale and performance
# tiers, static and security analysis, and clean installs of the built wheel and sdist.
#
# Run from the repository root, inside a virtual environment with the dev extras:
#
#     python3.13 -m venv .venv && source .venv/bin/activate
#     pip install -e ".[dev]" pytest-cov pytest-xdist
#     bash scripts/run_full_regression.sh
#
# Every step runs even if an earlier one fails; each step's exit code is recorded in
# SUMMARY.txt. Results go to a folder OUTSIDE the checkout (default
# ~/handuflow-regression-<UTC timestamp>) and are packed into <folder>.tar.gz at the end.
#
# Settings (environment variables, defaults sized for 12+ cores and 64 GB RAM):
#   HF_RESULTS_DIR       results folder (default ~/handuflow-regression-<timestamp>)
#   HF_JOBS              parallel pytest workers for the functional suites (default 8;
#                        1 runs them serially)
#   HF_SCALE_TIERS       rows for the scale suite (default "1000000 5000000 10000000")
#   HF_BENCH_TIERS       rows for the benchmark (default "1000 100000 1000000 5000000 10000000")
#   HF_SPARK_MASTER      Spark master for scale and benchmark (default local[16])
#   HF_SPARK_DRIVER_MEMORY  driver memory for scale and benchmark (default 32g)
#   HF_SPARK_SHUFFLE_PARTITIONS  shuffle partitions for scale and benchmark (default 64)
#   HF_SKIP              space-separated step names to skip, e.g. "scale bench"
#                        (steps: env static functional packaging install scale bench)
#
# Nothing here uses production data: every test builds its own temporary warehouse,
# Derby metastore and uniquely named databases, and removes them afterwards.

set -u
set -o pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="${HF_RESULTS_DIR:-$HOME/handuflow-regression-$STAMP}"
JOBS="${HF_JOBS:-8}"
SCALE_TIERS="${HF_SCALE_TIERS:-1000000 5000000 10000000}"
BENCH_TIERS="${HF_BENCH_TIERS:-1000 100000 1000000 5000000 10000000}"
export HF_SPARK_MASTER="${HF_SPARK_MASTER:-local[16]}"
export HF_SPARK_DRIVER_MEMORY="${HF_SPARK_DRIVER_MEMORY:-32g}"
export HF_SPARK_SHUFFLE_PARTITIONS="${HF_SPARK_SHUFFLE_PARTITIONS:-64}"
SKIP=" ${HF_SKIP:-} "

mkdir -p "$OUT"/{env,static,functional,packaging,install,scale,bench}
SUMMARY="$OUT/SUMMARY.txt"
: >"$SUMMARY"

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$OUT/run.log"; }

# run_step <name> <log file> <command...>: run, tee output to the log, record the result.
run_step() {
    local name="$1" logfile="$2"
    shift 2
    local start end rc
    start=$(date +%s)
    log "START $name"
    "$@" >"$logfile" 2>&1
    rc=$?
    end=$(date +%s)
    printf '%-40s exit=%-3s %6ss  %s\n' "$name" "$rc" "$((end - start))" "${logfile#"$OUT"/}" >>"$SUMMARY"
    log "END   $name exit=$rc ($((end - start))s)"
    return 0
}

skipped() {
    if [[ "$SKIP" == *" $1 "* ]]; then
        printf '%-40s SKIPPED (HF_SKIP)\n' "$1" >>"$SUMMARY"
        log "SKIP  $1"
        return 0
    fi
    return 1
}

command -v java >/dev/null || { echo "java not found: install OpenJDK 17 or 21" >&2; exit 2; }
python -c "import sys; assert sys.version_info >= (3, 13), sys.version" ||
    { echo "Python 3.13+ is required (activate the venv)" >&2; exit 2; }
python -c "import pyspark, delta, pytest" ||
    { echo "install the dev extras: pip install -e '.[dev]' pytest-cov pytest-xdist" >&2; exit 2; }

XDIST=()
if [[ "$JOBS" != "1" ]]; then
    if python -c "import xdist" 2>/dev/null; then
        XDIST=(-n "$JOBS" --dist loadfile)
    else
        log "pytest-xdist not installed: functional suites run serially"
    fi
fi
COV=()
python -c "import pytest_cov" 2>/dev/null && COV=(--cov=src/handuflow --cov-branch --cov-report=)

log "results: $OUT"

# ------------------------------------------------------------------------------ env
if ! skipped env; then
    {
        echo "git: $(git rev-parse HEAD) ($(git rev-parse --abbrev-ref HEAD))"
        git status --short | head -50
        echo "python: $(python --version 2>&1)"
        java -version 2>&1
        uname -a
        lscpu 2>/dev/null | grep -E 'Model name|^CPU\(s\)|Thread|Core'
        free -g 2>/dev/null
        df -h "$OUT" "$REPO" 2>/dev/null
        echo "settings: JOBS=$JOBS SCALE_TIERS=[$SCALE_TIERS] BENCH_TIERS=[$BENCH_TIERS]"
        echo "          MASTER=$HF_SPARK_MASTER DRIVER_MEMORY=$HF_SPARK_DRIVER_MEMORY SHUFFLE=$HF_SPARK_SHUFFLE_PARTITIONS"
    } >"$OUT/env/environment.txt" 2>&1
    pip freeze >"$OUT/env/pip_freeze.txt" 2>&1
    printf '%-40s recorded\n' env >>"$SUMMARY"
fi

# ------------------------------------------------------------------------------ static
if ! skipped static; then
    run_step "ruff check" "$OUT/static/ruff_check.txt" ruff check src tests examples scripts
    run_step "ruff format --check" "$OUT/static/ruff_format.txt" ruff format --check src tests examples scripts
    run_step "mypy" "$OUT/static/mypy.txt" mypy
    run_step "bandit" "$OUT/static/bandit.txt" bandit -c pyproject.toml -r src -f txt
    bandit -c pyproject.toml -r src -f json -o "$OUT/static/bandit.json" >/dev/null 2>&1 || true
    run_step "pip-audit" "$OUT/static/pip_audit.txt" pip-audit --skip-editable
fi

# ------------------------------------------------------------------------------ warm-up
# Spark resolves the Delta jars into the Ivy cache when a session first starts. Parallel
# xdist workers doing that at once on a cold cache corrupt each other's downloads and
# every JVM exits (JAVA_GATEWAY_EXITED), so one session fills the cache first.
run_step "warm Spark/Delta jar cache" "$OUT/env/warm_jar_cache.txt" python -c '
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
builder = (SparkSession.builder.master("local[1]").appName("handu-flow jar cache warm-up")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
spark = configure_spark_with_delta_pip(builder).getOrCreate()
print("Spark", spark.version, "with Delta ready")
spark.stop()
'

# ------------------------------------------------------------------------------ packaging
# Builds the wheel and sdist into dist/ (cleared first: it holds build output only).
# Runs before the functional suites: tests/qa/packaging reads dist/, so it must hold
# the build of the commit under test, never one left by an earlier run.
if ! skipped packaging; then
    rm -rf dist build
    run_step "build wheel+sdist" "$OUT/packaging/build.txt" python -m build
    run_step "twine check" "$OUT/packaging/twine.txt" sh -c 'twine check dist/*'
    cp dist/* "$OUT/packaging/" 2>/dev/null
    HF_PYTEST_REPORT_FILE="$OUT/packaging/report.xlsx" run_step \
        "pytest packaging" "$OUT/packaging/pytest.txt" \
        python -m pytest tests/packaging tests/qa/packaging -p no:cacheprovider \
        --junitxml="$OUT/packaging/junit.xml" --basetemp="$OUT/packaging/tmp"
    rm -rf "$OUT/packaging/tmp"
fi

# ------------------------------------------------------------------------------ functional
# Existing suite (unit + integration) and the QA suite, with coverage and JUnit XML.
# Every pytest process (and xdist worker) gets its own Spark warehouse and metastore
# under pytest's tmp dir, so parallel workers never share tables.
if ! skipped functional; then
    # pytest-cov erases every .coverage.* file next to its data file when a run starts,
    # so each suite keeps its data in its own folder.
    mkdir -p "$OUT/functional/cov_existing" "$OUT/functional/cov_qa"
    export COVERAGE_FILE="$OUT/functional/cov_existing/.coverage"
    HF_PYTEST_REPORT_FILE="$OUT/functional/existing_report.xlsx" run_step \
        "pytest existing (unit+integration)" "$OUT/functional/existing.txt" \
        python -m pytest tests/unit tests/integration -p no:cacheprovider \
        "${XDIST[@]}" "${COV[@]}" --junitxml="$OUT/functional/existing_junit.xml" \
        --basetemp="$OUT/functional/tmp_existing"
    export COVERAGE_FILE="$OUT/functional/cov_qa/.coverage"
    HF_PYTEST_REPORT_FILE="$OUT/functional/qa_report.xlsx" run_step \
        "pytest QA (tests/qa)" "$OUT/functional/qa.txt" \
        python -m pytest tests/qa -p no:cacheprovider \
        "${XDIST[@]}" "${COV[@]}" --junitxml="$OUT/functional/qa_junit.xml" \
        --basetemp="$OUT/functional/tmp_qa"
    if [[ ${#COV[@]} -gt 0 ]]; then
        ALL="$OUT/functional/.coverage.all"
        COVERAGE_FILE="$ALL" coverage combine --keep \
            "$OUT/functional/cov_existing/.coverage" "$OUT/functional/cov_qa/.coverage" \
            >"$OUT/functional/coverage_combine.txt" 2>&1
        COVERAGE_FILE="$ALL" coverage report >"$OUT/functional/coverage_all.txt" 2>&1
        COVERAGE_FILE="$ALL" coverage xml -o "$OUT/functional/coverage_all.xml" >/dev/null 2>&1
        COVERAGE_FILE="$OUT/functional/cov_existing/.coverage" coverage report \
            >"$OUT/functional/coverage_existing.txt" 2>&1
    fi
    unset COVERAGE_FILE
    rm -rf "$OUT/functional/tmp_existing" "$OUT/functional/tmp_qa"
fi

# ------------------------------------------------------------------------------ install
# Installs each built distribution in a fresh venv and smoke-tests it from outside the
# checkout (so the import cannot resolve to src/).
if ! skipped install; then
    PY="$(command -v python3.13 || command -v python)"
    for kind in wheel sdist; do
        if [[ "$kind" == wheel ]]; then art=$(ls dist/*.whl 2>/dev/null | head -1); else art=$(ls dist/*.tar.gz 2>/dev/null | head -1); fi
        venv="$OUT/install/venv_$kind"
        if [[ -z "$art" ]]; then
            printf '%-40s exit=NA  no %s in dist/ (packaging step skipped or failed)\n' "install $kind" "$kind" >>"$SUMMARY"
            continue
        fi
        run_step "install $kind (clean venv)" "$OUT/install/$kind.txt" sh -c "
            '$PY' -m venv '$venv' &&
            '$venv/bin/pip' install --quiet '$REPO/$art[spark]' &&
            cd '$OUT/install' &&
            '$venv/bin/python' '$REPO/scripts/smoke_installed.py'"
        rm -rf "$venv"
    done
fi

# ------------------------------------------------------------------------------ scale
# All four load types through the Orchestrator at each tier, checked against an oracle
# rebuilt from the source's Delta history.
if ! skipped scale; then
    for rows in $SCALE_TIERS; do
        HF_SCALE=1 HF_SCALE_ROWS="$rows" HF_SCALE_WAREHOUSE="$OUT/scale/warehouse_$rows" \
            HF_PYTEST_REPORT_FILE="$OUT/scale/report_$rows.xlsx" run_step \
            "scale $rows rows" "$OUT/scale/scale_$rows.txt" \
            python -m pytest tests/scale -v -p no:cacheprovider \
            --junitxml="$OUT/scale/junit_$rows.xml" --basetemp="$OUT/scale/tmp_$rows"
        rm -rf "$OUT/scale/warehouse_$rows" "$OUT/scale/tmp_$rows"
    done
fi

# ------------------------------------------------------------------------------ bench
# Runs alone (nothing else running) so timings are not distorted. One fresh JVM per
# (tier, load type); results in bench/*.json and bench/*.md.
if ! skipped bench; then
    # shellcheck disable=SC2086
    run_step "benchmark [$BENCH_TIERS]" "$OUT/bench/benchmark.txt" \
        python tests/qa/perf/run_benchmark.py --rows $BENCH_TIERS --out "$OUT/bench" \
        --master "$HF_SPARK_MASTER" --driver-memory "$HF_SPARK_DRIVER_MEMORY" \
        --shuffle-partitions "$HF_SPARK_SHUFFLE_PARTITIONS" --timeout 7200
fi

# ------------------------------------------------------------------------------ pack
# Short pass/fail lines for the summary, then one archive to send back.
{
    echo
    echo "pytest result lines:"
    for f in "$OUT"/functional/*.txt "$OUT"/packaging/pytest.txt "$OUT"/scale/scale_*.txt; do
        [[ -f "$f" ]] || continue
        printf '  %-28s %s\n' "${f#"$OUT"/}" "$(grep -E '^=+ .*(passed|failed|error|skipped).* =+$' "$f" | tail -1)"
    done
    [[ -f "$OUT/functional/coverage_all.txt" ]] &&
        echo "  coverage (all suites): $(grep -E '^TOTAL' "$OUT/functional/coverage_all.txt")"
} >>"$SUMMARY"

tar -czf "$OUT.tar.gz" -C "$(dirname "$OUT")" "$(basename "$OUT")"
log "done: $SUMMARY"
log "send back: $OUT.tar.gz"
cat "$SUMMARY"
