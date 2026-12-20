"""Stage 2: the validation error catalog that every rule reports from."""

from __future__ import annotations

import re
from collections import defaultdict

from handuflow.platform.exceptions.definition import ErrorDefinition
from handuflow.platform.exceptions.errors.validation import ValidationErrors

DEFINITIONS = {
    name: value
    for name, value in vars(ValidationErrors).items()
    if isinstance(value, ErrorDefinition)
}


def test_every_code_has_the_validation_format() -> None:
    """
    Codes should look like HF-VALIDATION-NNN and messages should not be blank.
    """
    bad = {
        name: definition.code
        for name, definition in DEFINITIONS.items()
        if not re.fullmatch(r"HF-VALIDATION-\d{3}", definition.code)
        or not definition.message.strip()
    }

    assert not bad


def test_every_error_has_its_own_code() -> None:
    """
    A code should identify one error, so a user can look it up.
    """
    names_by_code: dict[str, list[str]] = defaultdict(list)
    for name, definition in DEFINITIONS.items():
        names_by_code[definition.code].append(name)
    shared = {code: names for code, names in sorted(names_by_code.items()) if len(names) > 1}

    assert not shared, (
        f"{len(shared)} codes are shared by {sum(map(len, shared.values()))} of "
        f"{len(DEFINITIONS)} errors, e.g. "
        + "; ".join(f"{code}: {', '.join(names)}" for code, names in list(shared.items())[:3])
    )
