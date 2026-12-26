"""Restore error definitions for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class RestoreErrors:
    """Error catalog for restore points and restores.

    Codes: HF-RESTORE-NNN.
    """

    RUNS_ON_HOLD = ErrorDefinition(
        code="HF-RESTORE-001",
        message="Runs of this system are on hold because of a restore: {reason}",
    )

    RESTORE_POINT_NOT_FOUND = ErrorDefinition(
        code="HF-RESTORE-002",
        message=(
            "There is no such restore point for this system; list_restore_points() shows the "
            "ones there are."
        ),
    )

    NOT_RESTORABLE = ErrorDefinition(
        code="HF-RESTORE-003",
        message="Nothing was changed: not every table can be put back to the wanted version.",
    )

    RESTORE_ROLLED_BACK = ErrorDefinition(
        code="HF-RESTORE-004",
        message=(
            "The restore failed. Every table is back in the state it had before the restore, "
            "and nothing else changed."
        ),
    )

    RESTORE_INCOMPLETE = ErrorDefinition(
        code="HF-RESTORE-005",
        message=(
            "The restore failed and left some tables restored and others not. Runs stay on "
            "hold until restore() or undo_restore() succeeds."
        ),
    )

    NOTHING_TO_UNDO = ErrorDefinition(
        code="HF-RESTORE-006",
        message=(
            "There is no restore to undo: none was made, or runs were allowed again since. "
            "Restore a restore point instead."
        ),
    )

    RESTORE_UNFINISHED = ErrorDefinition(
        code="HF-RESTORE-007",
        message=(
            "The hold cannot be released: the last restore did not finish, so the tables may "
            "not fit together. Finish it with restore() or undo_restore() first; "
            "release_restore_hold(force=True) accepts the tables as they are."
        ),
    )

    METADATA_UNUSABLE = ErrorDefinition(
        code="HF-RESTORE-008",
        message="The restore metadata of the staging schema could not be used.",
    )

    CHANGED_MEANWHILE = ErrorDefinition(
        code="HF-RESTORE-009",
        message=(
            "Nothing was changed: another restore, undo or release was made while this call "
            "waited for it. Look at restore_history(), then call again if it is still wanted."
        ),
    )
