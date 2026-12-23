#!/usr/bin/env bash
# QA packaging: run the installed-package end-to-end script and the QA harness smoke test
# in each clean venv, one JVM at a time. Usage: run_matrix.sh <venv-name>...
# Venvs live in $PKG (scratchpad); logs go next to this script.
set -u
PKG=${PKG:-/tmp/claude-0/s/646022601528/scratchpad/pkg}
E=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$E/../../../.." && pwd)
# A copy of the harness outside the repo (no pyproject pythonpath=src), so the INSTALLED
# handuflow is imported, not the source tree.
SMOKE=$PKG/smoke_tests
rm -rf "$SMOKE" && mkdir -p "$SMOKE/tests/qa"
cp "$REPO/tests/conftest.py" "$SMOKE/tests/"
cp "$REPO/tests/qa/conftest.py" "$REPO/tests/qa/hf_qa_helpers.py" \
   "$REPO/tests/qa/test_qa_harness_smoke.py" "$SMOKE/tests/qa/"
printf '[pytest]\naddopts = -p no:cacheprovider\n' > "$SMOKE/pytest.ini"
for v in "$@"; do
  py=$PKG/$v/bin/python
  wd=$PKG/wd_$v
  rm -rf "$wd"
  (cd "$PKG" && timeout 900 "$py" -I "$E/hf_qa_packaging_e2e.py" "$wd") > "$E/e2e_$v.log" 2>&1
  e2e=$?
  (cd "$SMOKE" && HF_PYTEST_REPORT_FILE=$PKG/report_$v.xlsx timeout 900 "$py" -m pytest -q -rA \
     tests/qa/test_qa_harness_smoke.py --junitxml="$E/junit_smoke_$v.xml") > "$E/smoke_$v.log" 2>&1
  smoke=$?
  echo "$v e2e_rc=$e2e smoke_rc=$smoke $(grep -o '"pyspark": "[^"]*"' "$E/e2e_$v.log")" | tee -a "$E/matrix_results.txt"
done
