"""SECURITY.md trust model versus what this QA area demonstrated (C63).

SECURITY.md "Scope and practices" today says only: feed YAML, config.ini and custom SQL
files are trusted input; custom_selection and custom_check "run the SQL they contain";
"Protect these files like code".

Each entry below is a capability that tests in tests/qa/security demonstrated against
the current code. A trust model that operators can rely on has to name each of them
(Regression for QA defect C63, fixed; invariant, not stated in docs: the policy must describe what a
configuration author can actually do). The check is a case-insensitive search for any
of the listed phrases.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

SECURITY_MD = Path(__file__).resolve().parents[3] / "SECURITY.md"

CAPABILITIES = {
    # test_qa_security_custom_sql.py
    # Statements were once run (C16, fixed); a query can still read every table.
    "custom SQL must be one read-only query, which can read any table the session can": [
        r"exactly one read-only query[\s\S]*is refused before anything runs"
        r"[\s\S]*read any table the session can reach",
    ],
    # test_qa_security_paths.py (C61)
    "sql_file can read any file the driver can read; contents can reach the logs": [
        r"sql_file",
    ],
    # test_qa_security_identifiers.py / test_qa_security_optimize.py (C10, C47)
    "names, optimize where/zorder values are spliced into SQL text": [
        r"identifier",
        r"optimize",
        r"spliced",
        r"injection",
    ],
    # test_qa_security_tmp_and_permissions.py (C60)
    "log writes go through a shared temp directory; default file permissions": [
        r"/tmp",
        r"temporary (file|director)",
        r"temp (file|director)",
        r"file permission",
        r"umask",
    ],
    # test_qa_security_log_retention.py / test_qa_security_paths.py (C59)
    "log_directory_name can point outside the project; the purge deletes day folders": [
        r"log_directory_name",
        r"retention",
        r"purge",
    ],
}


@pytest.mark.parametrize("capability", sorted(CAPABILITIES))
def test_security_md_names_demonstrated_capability(capability: str) -> None:
    """Regression for QA defect C63 (fixed). SECURITY.md must name this demonstrated capability."""
    text = SECURITY_MD.read_text(encoding="utf-8")
    patterns = CAPABILITIES[capability]
    assert any(re.search(p, text, re.IGNORECASE) for p in patterns), (
        f"SECURITY.md does not mention: {capability} (searched {patterns})"
    )


def test_security_md_states_custom_sql_is_trusted() -> None:
    """QA-REFUTES part of C63: the documented part is present (custom_selection and
    custom_check run the SQL they contain; the files are trusted input)."""
    text = SECURITY_MD.read_text(encoding="utf-8")
    assert "custom_selection" in text and "custom_check" in text
    assert re.search(r"trusted input", text, re.IGNORECASE)
