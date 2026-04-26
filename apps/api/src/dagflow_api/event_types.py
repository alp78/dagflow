from enum import StrEnum


class SseEventType(StrEnum):
    CELL_EDIT = "cell-edit"
    ROW_EDIT = "row-edit"
    RECALC = "recalc"
    REVERT_EDITS = "revert-edits"
    HOLDING_ROW_ADDED = "holding-row-added"
    HOLDING_ROWS_DELETED = "holding-rows-deleted"
    HOLDING_ROWS_RESTORED = "holding-rows-restored"

    CELLS_LOCKED = "cells-locked"
    CELLS_UNLOCKED = "cells-unlocked"

    APPROVAL_REQUESTED = "approval-requested"
    APPROVAL_DECIDED = "approval-decided"
    APPROVAL_COMPLETED = "approval-completed"
    APPROVAL_REJECTED = "approval-rejected"

    CAPTURE_STARTED = "capture-started"
    CAPTURE_COMPLETE = "capture-complete"
    SOURCES_DELETED = "sources-deleted"
    PIPELINE_LAUNCHED = "pipeline-launched"
    PIPELINE_STEP_UPDATE = "pipeline-step-update"
    PIPELINE_COMPLETE = "pipeline-complete"
    DATASET_VALIDATED = "dataset-validated"
    WORKSPACE_APPROVED = "workspace-approved"
    WORKBENCH_RESET = "workbench-reset"
    EXPORTS_DELETED = "exports-deleted"

    PIPELINE_TOGGLED = "pipeline-toggled"
