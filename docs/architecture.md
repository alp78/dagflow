# Dagflow Architecture Notes

## Runtime shape

- Dagster handles orchestration and control-plane concerns.
- dbt owns persisted transforms across `staging`, `intermediate`, `marts`, and `export`.
- PostgreSQL owns review/runtime logic through stored procedures, audit tables, and guard triggers.
- FastAPI is the only browser-facing write surface.
- React hosts the reviewer shell, dashboard, and Dagster embedding.

## Control tables

- `control.pipeline_registry` stores pipeline registration metadata and adapter bindings.
- `control.dataset_registry` binds datasets to review/export contracts.
- `control.pipeline_state` stores enablement and top-level approval state.
- `control.issue_status_registry` enumerates valid issue lifecycle statuses (FK-enforced on `audit.review_data_issues`).
- `control.action_registry` enumerates trackable user/system actions. Adding a row here registers a new action — no code changes needed. Drives `is_wipe_protected` behavior and display labels.
- `workflow.dataset_review_state` stores run-aware dataset review state.

## Audit schema

- `audit.change_log` — append-only cell-level edit ledger. `status` column: `NULL` (pending), `'valid'` (final edit at validation), `'invalid'` (superseded). Protected by an immutability trigger (`audit.protect_change_log`) — direct DELETE requires `SET LOCAL dagflow.allow_audit_delete = 'true'`.
- `audit.review_data_issues` — data quality issue lifecycle (pending_correction → corrected/original/superseded). FK to `control.issue_status_registry`.
- `audit.workflow_events` — action log for user-initiated and system actions. `is_wipe_protected` column preserves rows across workspace resets. Written by SQL functions (state transitions) and Python (`DagflowRepository.log_action()` for button actions).

## Guard triggers

- `audit.guard_review_update` blocks direct UPDATE on editable review columns. Allowed paths set GUC flags: `dagflow.inside_apply_cell_edit` (set by `review.apply_cell_edit`) or `dagflow.allow_unlogged_update` (set by `calc.recalc_*`, `review.add_holding_row`, `review.delete_holding_rows`).
- `audit.protect_change_log` blocks direct DELETE on `audit.change_log`. Wipe functions set `dagflow.allow_audit_delete = 'true'`.

## Review flow

1. Land source records into `raw.*`.
2. Transform through dbt into persisted marts.
3. Publish reviewer-facing rows into `review.*`.
4. Reviewers edit via API-backed stored procedures (`review.apply_cell_edit`). Each edit writes to `audit.change_log` atomically. `review.compute_row_hash()` recomputes a content-addressable hash after each edit.
5. Created rows (`review.add_holding_row`) and deleted rows (`review.delete_holding_rows`) call recalc within the same SQL transaction.
6. `workflow.validate_dataset` stamps `audit.change_log.status` (valid/invalid) before transitioning state to `'approved'`. Two passes: per-column for regular edits, per-row for created rows.
7. Post-review export models read from `review.*` into `export.*`.

## Cleanup hierarchy

- **Reset Workbench**: wipes DB rows, dbt target, Dagster history. Preserves source files, export bundles, and wipe-protected action events (`capture_sources`, `reset_workbench`, `delete_source_files`).
- **Delete Source Files**: wipes everything including source files and all action events except `reset_workbench` and `delete_source_files` self-logs.

## Failure and lineage

- `observability.pipeline_failures` and `observability.pipeline_failure_rows` persist queryable failures.
- `observability.pipeline_asset_metrics` records per-step timing and row counts.
- `lineage.row_lineage_edges` tracks row-level movement across layers.
- API endpoints expose failure rows and lineage traces to the UI.

## AI context chain

Each pipeline step generates an LLM narrative (via Claude) describing what happened, what business logic was applied, and what quality signals were observed. Context accumulates across steps — each step sees all prior narratives.

- **Config**: `ai_context` block in `config.json` per workflow (`enabled`, `model`). Read via `workflow_config.ai_context_config()`.
- **Engine**: `ai_context.py` in `dagflow_dagster` — `generate_step_context()` builds a prompt from step metadata + prior contexts + business context, calls Claude, returns `{narrative, model, generated_at}`.
- **Storage**: `pipeline_step_runs.metadata.ai_context` (JSONB key). Written via `_update_step_ai_context()` using JSONB `||` merge after `complete_pipeline_step()`.
- **Integration**: `_maybe_generate_context()` in `asset_helpers.py` called after every step. `ControlPlaneResource.generate_ai_context()` orchestrates.
- **Export**: `pipeline_context.parquet` — one row per step with narrative. Extracted before `_flatten_jsonb()` in `write_unified_export_bundle()`.
- **UI**: DAG detail panel renders `ai_context` as styled narrative block. Tooltip shows availability indicator.
- **Error handling**: Never on critical path. Failures log a warning, pipeline continues.

## Multi-workflow target architecture

The platform is designed to scale to 50 independent workflows. Current state: one workflow (`security_shareholder`). A staged refactoring plan exists in `prompts/refactor-v2/`.

Target:
- One shared PostgreSQL cluster, one `control_plane` database, one database per workflow.
- One Dagster deployment, one code location per workflow.
- Workflow definitions config-driven, compiled from manifests.
- Platform code must not depend on workflow names, dataset names, or source types.
- Realtime collaboration Postgres-backed (replacing current in-memory SSE state).

What is already generic:
- DB schema (`observability`, `audit`, `lineage`, `control` tables have `pipeline_code`/`dataset_code` columns)
- `workflow_config.py` lookup functions
- Connector registry + lazy instantiation via `connector_class` in config
- `sync_config.py` generates per-workflow Docker services, workspace.yaml, dbt_project.yml
- `asset_helpers.py` (zero hardcoded workflow references)
- `ReviewWorkbench.tsx` (fully config-driven from API responses)

What still needs refactoring (see `docs/refactor-v2-audit.md` for full inventory):
- `runner.py`, `workflow.py` router, `resources.py._collect_asset_provenance()` have hardcoded `security_shareholder` references
- `ai_context.py` system prompt hardcodes SEC EDGAR domain language
- `App.tsx` has hardcoded WORKFLOWS array
- `dag_topology.json` consumer is single-workflow

Second workflow validation target: ESG Risk Signal Pipeline (`docs/esg-ai.md`).
