"""Load planning error definitions for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class PlanningErrors:
    """Error catalog for planning feeds into dependency-ordered waves. Codes: HF-PLANNING-NNN."""

    DUPLICATE_UNIQUE_IDENTIFIER = ErrorDefinition(
        code="HF-PLANNING-001",
        message="Duplicate unique_identifier: '{unique_identifier}'.",
    )

    UNKNOWN_DEPENDENCY = ErrorDefinition(
        code="HF-PLANNING-002",
        message="Feed '{feed_id}' depends_on unknown dependency '{dependency}'.",
    )

    SELF_DEPENDENCY = ErrorDefinition(
        code="HF-PLANNING-003",
        message="Feed '{feed_id}' cannot depend on itself.",
    )

    CIRCULAR_DEPENDENCY = ErrorDefinition(
        code="HF-PLANNING-004",
        message="Circular dependency detected in feed configuration: {feeds}.",
    )
