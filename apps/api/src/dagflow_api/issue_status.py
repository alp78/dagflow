"""Unified issue status constants.

All code that references issue statuses must import from this module
instead of using string literals. Adding a new status requires:
1. INSERT into control.issue_status_registry
2. Add the constant here
3. Add to the appropriate set (ACTIVE / RESOLVED)
"""

PENDING_CORRECTION = "pending_correction"
CORRECTED = "corrected"
ORIGINAL = "original"
SUPERSEDED = "superseded"

ACTIVE_STATUSES = frozenset({PENDING_CORRECTION})
RESOLVED_STATUSES = frozenset({CORRECTED, SUPERSEDED})
ALL_STATUSES = frozenset({PENDING_CORRECTION, CORRECTED, ORIGINAL, SUPERSEDED})
