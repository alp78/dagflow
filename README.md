# Dagflow

[![Test](https://github.com/alp78/dagflow/actions/workflows/test.yml/badge.svg)](https://github.com/alp78/dagflow/actions/workflows/test.yml)
[![Lint](https://github.com/alp78/dagflow/actions/workflows/lint.yml/badge.svg)](https://github.com/alp78/dagflow/actions/workflows/lint.yml)
[![Migrations Validate](https://github.com/alp78/dagflow/actions/workflows/migrations-validate.yml/badge.svg)](https://github.com/alp78/dagflow/actions/workflows/migrations-validate.yml)
[![Licence](https://img.shields.io/badge/licence-Apache_2.0-1F6FEB)](LICENSE)
![Python](https://img.shields.io/python/required-version-toml?tomlFilePath=https%3A%2F%2Fraw.githubusercontent.com%2Falp78%2Fdagflow%2Fmain%2Fpyproject.toml&logo=python&logoColor=white)
![Dagster](https://img.shields.io/badge/Dagster-orchestration-4F43DD)
![dbt](https://img.shields.io/badge/dbt-transformation-FF694B)
![SQL Server](https://img.shields.io/badge/SQL_Server-data_warehouse-CC2927)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-review_workspace-4169E1?logo=postgresql&logoColor=white)

Dagflow is a multi-workflow data pipeline platform with universe-scoped review and a SQL Server data warehouse. Each workflow captures external data, transforms it through dbt, publishes it into a SQL Server warehouse, then loads universe-filtered slices into PostgreSQL for human review. Reviewed data is exported as Parquet bundles and written back to the warehouse with SCD2 versioning. Multiple reviewers work concurrently with real-time synchronization via centralized SSE. One Dagster instance orchestrates all workflows; each workflow runs in its own database, API container, and Dagster code location.

## How It Works

```
External sources
  → Capture & land (CSV + Parquet + manifest)
  → Load to raw Postgres tables
  → dbt transform (flat models, CTEs only)
  → Ingest to SQL Server warehouse (gold store)
  → Load universe-filtered slice into Postgres (review workspace)
  → Human review & editing (React UI, multi-user, approval workflow)
  → Approve & export (Parquet bundles + SCD2 writeback to warehouse)
```

Every workflow follows this same pipeline shape. The platform provides the machinery; workflows provide the domain logic.

### Universe Model

Workflows support multiple **universes** — configurable subsets of the security pool. A universe is defined by a CSV membership file (e.g., all DAX securities, an ETF subset, a client-specific list). Runs are scoped to `(pipeline_code, universe_code, business_date)`. Only one dataset is loaded for review at a time; the Home page shows which universe + date is active.

### SQL Server Data Warehouse

The SQL Server warehouse (`dagflow_warehouse`) is the gold store. It holds:
- **Baseline data** (`dw.securities`, `dw.holdings`) — mart-quality data from source ingestion
- **Reviewed data** (`dw.reviewed_securities`, `dw.reviewed_holdings`) — post-review data with SCD2 versioning per universe

Multiple review passes on the same (universe, date) create new SCD2 versions. PostgreSQL is ephemeral; the warehouse retains full history.

## Architecture

### Workflow Isolation

Each workflow is a self-contained package under `workflows/<name>/` with its own:

- **Database** — dedicated PostgreSQL database for review, audit, observability, raw, and mart data
- **API container** — dedicated FastAPI instance serving only its own data
- **Dagster code location** — separate gRPC container for asset definitions
- **Source landing directory** — isolated filesystem path for captured source files
- **Export directory** — isolated filesystem path for validated Parquet bundles

The shared state consists of the **control database** (`dagflow_control`) for pipeline registry, authentication, calendars, universe membership, and cross-workflow metadata, and the **SQL Server warehouse** (`dagflow_warehouse`) for the historical gold store with SCD2 versioning.

### Config-Driven Design

Each workflow is defined by a YAML manifest at `workflows/<name>/workflow.yaml`. The manifest declares the workflow's complete identity:

- **Pipeline and datasets** — pipeline code, dataset codes, review table names, parent/child relationships, approval dependencies
- **Sources** — external data feeds, adapter types, derivation chains between sources
- **Pipeline steps** — step keys, labels, groups, sort order (drives the DAG and observability)
- **Export contract** — which datasets to export, export table names, bundle structure
- **Universes** — named security subsets with CSV membership files and parent relationships
- **Approval rules** — per-column/per-action approval levels, rejection support
- **UI configuration** — which tabs to show, which tabs require an exported run
- **AI context** — whether to generate per-step AI narratives, which model to use
- **Infrastructure** — database name, Docker service ports, healthcheck settings

Running `make sync-config` compiles all manifests into runtime artifacts that the stack consumes directly:

- `config.json` — unified runtime configuration (read by Python via `workflow_config.py`)
- `docker-compose.override.yml` — per-workflow API and Dagster containers with port assignments
- `workspace.yaml` — Dagster workspace with all code locations
- `dbt_project.yml` — dbt project configuration
- `_compiled_steps.py` — pipeline step definitions for the observability layer
- `nginx-upstreams.conf` — nginx routing rules for per-workflow API containers

No generated file is ever edited directly. To add a workflow, write one YAML manifest and run `make sync-config` — the platform generates all Docker services, Dagster code locations, dbt configuration, and nginx routing automatically.

### Connector System

Each workflow has a single connector class implementing the `WorkflowConnector` protocol. The connector owns all domain-specific logic:

- Source fetching — how to retrieve data from external APIs or file systems
- CSV projection — which columns to keep and how to name them
- Deserialization — rebuilding typed records from landed CSV files
- Raw table loading — INSERT SQL for the workflow's raw tables

Platform code (`resources.py`, `repository.py`, all routers) is completely workflow-agnostic. It dispatches to connectors generically — no `if workflow == "..."` branches anywhere. A new workflow plugs in through the connector protocol and manifest configuration without modifying any platform code.

### Dagster Orchestration

One Dagster instance runs all workflows. Each workflow registers:

- **Main job** — capture → load → dbt transform → publish review snapshot
- **Export job** — dbt export models → write Parquet bundle → finalize
- **Validation sensor** — watches for approved review state, triggers the export job automatically

Assets use deterministic `run_id` values keyed on `(pipeline_code, universe_code, business_date)` for idempotent re-runs. Every asset calls `ensure_pipeline_run()` before recording pipeline steps, ensuring the observability record exists even when assets are re-materialized in isolation.

The export job runs separately from the main job and shares the same `run_id` via Dagster run tags. A sensor monitors the review state and fires the export when all datasets are approved.

### dbt Transform Layer

dbt models are flat — no staging or intermediate layers. Each model uses CTEs internally and filters by `run_id` to process only the current pipeline run's data. Models do not use `ref()` across dataset domains to avoid DAG crossings.

Two types of dbt models per workflow:

- **Mart models** — transform raw data into review-ready tables (`schema='marts'`)
- **Export models** — shape approved review data for delivery (`schema='export'`, tagged with `'exports'`)

### Database Schema

Each workflow database contains these schemas:

| Schema | Purpose |
|--------|---------|
| `raw` | Typed raw tables loaded from source files, tagged with `run_id` |
| `marts` | dbt-transformed tables ready for review |
| `review` | Editable review workbench tables (one per dataset) |
| `export` | dbt export tables shaped for delivery |
| `audit` | Change log (append-only), workflow events, data quality issues |
| `observability` | Pipeline runs, step runs, asset metrics, failure records |
| `workflow` | SQL functions: publish snapshot, validate, finalize export |
| `ai` | Chat conversations and messages for pipeline Q&A |

The control database (`dagflow_control`) contains:

| Schema | Purpose |
|--------|---------|
| `control` | Pipeline registry, dataset registry, pipeline state (keyed by pipeline+universe), universe registry, universe members, source file registry, calendar days, issue status registry, action registry, cell locks, auth |

### Storage Model

**Three-tier storage:**

1. **SQL Server warehouse** (`dagflow_warehouse`) — the gold store. Retains all mart-quality data and reviewed data with SCD2 versioning. Survives all resets.
2. **PostgreSQL** — operational workspace. Holds one active dataset (universe + business_date) at a time for review. Can be wiped and rebuilt from the warehouse.
3. **Filesystem** — source landing files (CSV + canonical Parquet + manifest), cache (immutable downloads), and export Parquet bundles.

Reset clears PostgreSQL review, audit, and observability data while preserving the warehouse, source files, and AI chat history.

## Pipeline Lifecycle

### 1. Capture Sources

External data is fetched and landed as immutable files. Each source produces a CSV, a canonical Parquet file, and a manifest with checksums. The source file registry tracks what has been captured for each business date.

### 2. Load to Raw

Captured files are bulk-loaded into typed PostgreSQL tables in the `raw` schema. Each row is tagged with the pipeline's `run_id` and `business_date`. Raw table loads are idempotent — prior data for the same `run_id` is cleaned before inserting.

### 3. Transform (dbt)

dbt builds mart tables from raw data. Models are flat with internal CTEs, filtered by `run_id`. dbt tests run automatically as part of the build. All models are `materialized='table'` — drop and recreate on each run.

### 4. Publish Review Snapshot

Mart rows are published into the review workbench tables. The SQL function uses DELETE-then-INSERT for the given `run_id`, making it safe to re-run after failures. The pipeline state transitions to `pending_review`.

### 5. Human Review

Reviewers inspect and edit data in the React UI. The review workbench supports:

- **Universe selection** — dropdown to pick which security subset to review (hidden when only one universe)
- **Inline cell editing** — click to edit, Enter commits, with immediate server-side recalculation of dependent columns
- **Row creation and soft-delete** — reviewers can create new rows or soft-delete existing ones (reversible)
- **Multi-level approval workflow** — edits on configured columns require 1-2 approvals from other users before the change is ratified. Approvals can be **rejected**, which reverts the edit to its original value. Cells with pending approvals are **frozen** — visually marked and blocked from further editing until resolved.
- **Data quality issues** — the system detects anomalies and surfaces them as actionable issues with correction tracking
- **Multi-user concurrency** — centralized SSE via a single `SseProvider` context with one `EventSource` per browser tab. Components subscribe to typed events via `useSseEvent()`. All edits, approvals, pipeline progress, and state changes propagate in real-time to all connected users across all tabs.
- **Cell locking** — prevents concurrent edits on the same cell with visual indicators showing who holds the lock

All cell decorations (border colors, dots, badges) are server-driven — derived from database state on every fetch, never from client-side diffs.

### 6. Approve & Export

Validation marks the review as approved. A Dagster sensor detects the approval, triggers the export job, which:

1. Runs dbt export models to shape approved review data
2. Writes a unified Parquet bundle (enriched data, issues, superseded edits, audit trail, step timings, AI narratives, manifest with checksums)
3. Writes back reviewed data to the SQL Server warehouse with SCD2 versioning (closes prior versions, inserts new current rows)
4. Finalizes each dataset's review state to `exported`
5. Syncs the `exported` state to the control database, enabling post-export UI tabs

### 7. Reset

Two cleanup paths, both config-driven:

- **Reset Workbench** — clears all review, audit, observability, and transform data. Preserves source files, cache, and AI chat history. Resets Dagster run history and sensor cursors.
- **Delete Source Files** — clears everything including source files for a business date. The cache directory is never auto-cleaned.

## Multi-User Real-Time Sync

The review workbench supports concurrent reviewers with real-time synchronization:

- **Transport** — Server-Sent Events (SSE) backed by PostgreSQL `LISTEN/NOTIFY`. A `PgEventBus` receives notifications on a direct Postgres connection and dispatches to local async subscribers.
- **Centralized SSE** — one `SseProvider` React context opens a single `EventSource` per browser tab. Components subscribe via `useSseEvent(eventTypes, handler)` — no component creates its own connection. Reconnection (exponential backoff, user-visible banners) is handled centrally.
- **Typed events** — all 23 SSE event types are defined in `event_types.py` (Python `StrEnum`) and `shared-types` (TypeScript `SSE_EVENT_TYPES` const). No bare string literals anywhere in the event chain.
- **Session identity** — each browser tab generates a unique `SESSION_ID`. SSE events carry `_sid` for same-origin filtering. The `SseProvider` dispatches only to subscribers that opted in to own-session events.
- **Cell locking** — `PgLockStore` backed by `control.cell_locks` table. Locks are acquired on edit start, released on commit or disconnect. 5-minute TTL safety net.
- **Zero polling** — pipeline step progress and completion are pushed via SSE (`pipeline-step-update`, `pipeline-complete` events emitted from Dagster). No `setInterval` or recursive `setTimeout` polling anywhere in the UI.
- **What syncs** — cell edits, row edits, recalculations, row creation/deletion/restoration, pipeline step progress, pipeline completion, approval requests/decisions/rejections, dataset validation, source operations, workbench reset, pipeline activate/deactivate. All sync events fire from the final step of multi-step mutations to ensure consistency.

## Audit & Observability

### Audit Trail

- **Change log** — every cell edit records old value, new value, editor name, and timestamp. Protected by an immutability trigger — deletion requires an explicit GUC flag. Direct column UPDATE is blocked by a guard trigger — mutations must go through `apply_cell_edit()`.
- **Workflow events** — state transitions (approve, export, reset, capture) with actor and metadata. Wipe-protected events survive workbench reset.
- **Data quality issues** — detected anomalies with a status lifecycle: `pending_correction` → `corrected`/`original` (paired), or `superseded` on re-scan.
- **Change validation** — on approval, all change log entries are stamped as `valid` (the final edit) or `invalid` (superseded by a later edit).

### Pipeline Observability

- **Pipeline runs** — run-level status, timing, and metadata
- **Pipeline steps** — step-level execution tracking with start/end times, row counts, and per-step AI-generated business context narratives
- **Asset metrics** — per-asset row counts and timing grouped by pipeline stage
- **Failure records** — structured error capture with severity, step, and stage context

### AI Context Chain

Each pipeline step can generate an AI narrative describing what happened, what business logic was applied, and what quality signals were observed. Context accumulates — each step sees all prior step narratives. The narratives are stored in step metadata and exported as `pipeline_context.parquet` in the bundle.

## UI

The React frontend has two views: a **home page** (with sidebar navigation) and per-workflow **review pages** opened in separate browser tabs.

### Home Page

The root URL (`/`) has a sidebar with two top-level pages:

#### Workflows Page

Shows a card for each workflow with:

- **Status indicator** — green (data loaded, in review), blue (exported), grey (empty/no dataset loaded)
- **Loaded dataset info** — when a dataset is loaded: business date, universe name, approval state. When empty: "No dataset loaded" message guiding the user to open the workbench.
- **Action buttons**: **Open** (opens review in new tab), **Dagster** (shows Dagster iframe), **Datasets** (shows dataset profiles), **Swagger** (shows API docs)

Swagger and Datasets content is displayed inline below the cards — not in separate pages.

#### Warehouse Page

A SQL Server data warehouse explorer with 6 sub-views:

| View | Purpose |
|------|---------|
| **Securities** | Browse all securities by business date. Filter by version source (ingestion/review), search by ticker. Click any row for a detail modal. |
| **Holdings** | Browse holdings by business date. Filter by security identifier and version source. |
| **Changes** | Null-safe ingestion-vs-review diffs across securities or holdings, including all comparable fields and row create/delete states. |
| **Audit Evidence** | Browse warehouse audit evidence: pipeline runs, steps, change log, approvals, data quality issues, and export bundles. |
| **Time Series** | Enter a ticker and column to see values across all business dates. Bar chart visualization (green=ingestion, blue=review, yellow=changed) with tabular data showing delta %. |
| **Version History** | Full SCD2 version history for any ticker. Shows closed historical rows (dimmed) and current rows. |

Features: pipeline selector (auto-detects which pipeline has warehouse data), labeled filter groups, URL-backed filters, saved filters, pagination, sorting, CSV export, row count display, version badges (green "ingestion", blue "review"), clickable rows with detail modal, and action buttons to jump between time series and history views.

### Workflow Review Pages

Clicking "Open" on a workflow card opens `#/{workflow}/review` in a new browser tab. The review page has a top tab bar with 5 tabs:

| Tab | Purpose | Requires Export |
|-----|---------|:-:|
| **Review** | Collaborative review workbench with inline editing and DAG visualization | No |
| **Queries** | SQL workbench with schema browser and CSV export | Yes |
| **Audit** | Export calendar, bundle browser, review action viewer | Yes |
| **Observability** | 9-panel pipeline observability (steps, metrics, assets, failures, lineage, files, events, run, manifest) | Yes |
| **AI** | Streaming chat Q&A about pipeline runs using full run context | Yes |

No sidebar. No workflow switching from within the review pages — return to the home page to open a different workflow. Each workflow runs in its own browser tab with its own SSE connection and pipeline state.

### DAG Visualization

The UI DAG is generated from actual Dagster asset definitions by `ops/scripts/generate_dag_topology.py` using the Graphviz `dot` engine for zero-crossing hierarchical layout. It is never hand-edited. Nodes show real-time step status with breathing animation for running steps. Hovering shows stage, duration, and row counts. Clicking opens a detail panel with full metadata and Dagster links.

### AI Assistant

An interactive chat interface for querying pipeline run data. Uses Claude with full run context assembly (steps, issues, lineage, data summaries). Conversations are persistent per user, scoped by run and pipeline. Streaming responses with token/cost tracking.

## Infrastructure

### Docker Services

All services use `restart: unless-stopped` for self-healing.

**Shared services** (static in `docker-compose.yml`):

| Service | Purpose |
|---------|---------|
| `postgres` | PostgreSQL 16 (hosts all workflow + control databases) |
| `pgbouncer` | Connection pooler |
| `sqlserver` | SQL Server 2022 (data warehouse with SCD2 history) |
| `dagster-webserver` | Dagster UI |
| `dagster-daemon` | Sensor and schedule runner |
| `minio` | S3-compatible object storage |
| `ui` | React frontend + nginx reverse proxy |

**Per-workflow services** (generated in `docker-compose.override.yml` by `make sync-config`):

| Service pattern | Purpose |
|----------------|---------|
| `api-<workflow>` | FastAPI backend for one workflow |
| `dagster-user-code-<workflow>` | Dagster code location (gRPC) |

nginx routes API requests by URL prefix (`/w/<pipeline_code>/`) to the correct upstream API container. Global routes (`/warehouse/`, `/workflows`, `/pipelines`, `/auth/`, `/datasets/`) are proxied to a default upstream. Each workflow opens in its own browser tab — workflow identity is determined by URL hash, and the module-level `_activePipelineCode` is set once per page lifecycle.

### Local Development

```bash
make sync-config                              # Compile manifests → generated files
docker compose up -d                          # Start all services
docker compose up -d --build <service>        # Rebuild a specific service
cd apps/ui-react && npx tsc --noEmit          # Type-check UI
docker compose logs <service> --tail=30       # Check logs
```

Migrations are split by database scope:

```bash
# Control DB
cat db/migrations/control/<NNN>.sql | docker compose exec -T postgres psql -U postgres -d dagflow_control

# Per-workflow DB
cat db/migrations/workflow/<NNN>.sql | docker compose exec -T postgres psql -U postgres -d <workflow_db_name>
```

Multi-user testing: open multiple browser windows or incognito sessions against the same local stack. Each tab gets a unique session ID for SSE filtering and cell lock isolation.

## Project Structure

```
dagflow/
  config.json                              # Compiled workflow registry (do not edit)
  workflows/
    <name>/
      workflow.yaml                        # Manifest (source of truth)
      universes/                           # Universe CSV membership files
        default.csv                        # Empty = all securities (no filter)
      src/<package>/
        connector.py                       # WorkflowConnector implementation
        definitions.py                     # ASSETS, JOBS, SENSORS
        topology.py                        # Asset narratives + dbt translator
        pipelines/<pipeline>/assets.py     # Dagster assets
      dbt/models/
        *.sql                              # Flat mart + export models
        sources.yml / schema.yml           # Source definitions + tests
  apps/
    api/src/dagflow_api/                   # FastAPI backend (workflow-agnostic)
      routers/                             # HTTP endpoints by domain
        warehouse.py                         # SQL Server warehouse query API
      repository.py                        # Database access layer
      events.py                            # SSE event bus (PgEventBus)
      locks.py                             # Cell lock store (PgLockStore)
    dagster/src/dagflow_dagster/           # Dagster orchestration (shared)
      resources.py                         # ControlPlaneResource
      runner.py                            # Pipeline execution + reset
      warehouse.py                         # SQL Server WarehouseClient (SCD2)
      schedules.py                         # Sensor builders
      asset_helpers.py                     # Shared asset utilities
    ui-react/src/                          # React frontend
      App.tsx                              # Router: home page vs workflow review
      SseContext.tsx                        # Centralized SSE provider (single EventSource)
      HomePage.tsx                         # Workflow card grid with inline content area
      WorkflowCard.tsx                     # Per-workflow card with loaded dataset info
      CaptureLockContext.tsx               # Capture date lock context (uses SSE)
      NotificationContext.tsx              # Shared notification system
      tabs/                                # One component per review tab
        WarehouseTab.tsx                   # SQL Server warehouse explorer (5 views)
        review/ApprovalPanel.tsx           # Approval cards with approve/reject buttons
      api.ts                               # API client
      generated/dag_topology.json          # Auto-generated DAG (do not edit)
  packages/
    pipeline-framework/                    # Shared pipeline utilities, calendars
    source-adapters/                       # WorkflowConnector protocol + registry
    shared-types/                          # TypeScript type definitions
  db/migrations/                           # Postgres migrations (control/ + workflow/ subdirs)
  db/warehouse/                            # SQL Server warehouse DDL + SCD2 procedures
  ops/scripts/                             # Manifest compiler, DAG generator
  prompts/                                 # Staged implementation guides
    refactor-v2/                           # Platform refactor toward 50-workflow scale
    selfheal/                              # Idempotency, structured errors, UI notifications
    phase-b-implementation.md              # SQL Server warehouse implementation guide
    test-universe-warehouse-e2e.md         # End-to-end test scenario
```

## Design Principles

1. **Workflows are isolated** — no data, schema, or runtime state leaks between workflows
2. **Config is compiled** — YAML manifests are the source of truth, generated files are never edited
3. **Platform code is workflow-agnostic** — shared code dispatches through protocols and config, never conditionals
4. **The connector owns domain logic** — one class per workflow implements the standard protocol
5. **Server is the source of truth** — all UI state derives from server responses, never local diffs
6. **Mutations publish typed SSE events** — every mutation broadcasts via `PgEventBus`; event types defined in `event_types.py`; UI subscribes via `useSseEvent()` through a single `SseProvider` — no polling, no secondary DOM event buses
7. **Audit is immutable** — change log is append-only, protected by database triggers
8. **Pipeline steps are idempotent** — re-runs after crashes produce the same result
9. **PostgreSQL is operational; SQL Server is historical** — Postgres holds one active dataset; the warehouse retains all versions via SCD2
10. **Universes scope review** — runs are keyed on `(pipeline_code, universe_code, business_date)`, one dataset loaded at a time
11. **Approvals gate and can be rejected** — edits on configured columns require multi-level approval; rejection reverts the change; pending cells are frozen
12. **dbt models are flat** — CTEs within models, no staging layers, no cross-domain refs
13. **The DAG is generated** — introspected from Dagster definitions, never hand-edited
14. **Errors are never silent** — structured error responses with severity, displayed to users via colored banners

## Licence and author

Dagflow is published under the [Apache 2.0 licence](LICENSE). You may use, change and redistribute it, companies included, as long as you keep the copyright notice and the [NOTICE](NOTICE) file. The software comes without warranty.

Designed and developed by [PERINGER](https://peringer.ch), IT services in French-speaking Switzerland: data platforms, AI and custom software.
