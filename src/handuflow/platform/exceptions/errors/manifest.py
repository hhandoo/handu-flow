"""Load manifest error definitions for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class ManifestErrors:
    """Error catalog for building load manifests from feed YAML files. Codes: HF-MANIFEST-NNN."""

    FEED_READ_ERROR = ErrorDefinition(
        code="HF-MANIFEST-001",
        message="The feed file could not be read or is not valid YAML.",
    )

    INVALID_FEED_DOCUMENT = ErrorDefinition(
        code="HF-MANIFEST-002",
        message="The feed file is empty or is not a YAML mapping.",
    )

    MISSING_FEED_FIELD = ErrorDefinition(
        code="HF-MANIFEST-003",
        message="The feed file is missing the required field '{field}'.",
    )

    INVALID_FEED_FIELD = ErrorDefinition(
        code="HF-MANIFEST-004",
        message="The feed file has an invalid value for '{field}': {reason}",
    )

    INVALID_FEED_SECTION = ErrorDefinition(
        code="HF-MANIFEST-005",
        message="The feed file section '{field}' must be a mapping.",
    )
