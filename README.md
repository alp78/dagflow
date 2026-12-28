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
  → Capture & store (CSV + Parquet + manifest)
  → Load to raw Postgres tables
  → dbt transform (flat models, CTEs only)
  → Ingest to SQL Server warehouse (gold store)
  → Load universe-filtered slice into Postgres (review workspace)
  → Human review & editing (React UI, multi-user, approval workflow)
  → Approve & export (Parquet bundles + SCD2 writeback to warehouse)
```

Every workflow follows this same pipeline shape. The platform provides the machinery; workflows provide the domain logic.

### Universe Model

Workflows support multiple **universes**: configurable subsets of the security pool. A CSV membership file defines each universe, for example all DAX securities or a client-specific list. Runs are scoped to `(pipeline_code, universe_code, business_date)`. Only one dataset is loaded for review at a time; the Home page shows which universe + date is active.

### SQL Server Data Warehouse

The SQL Server warehouse (`dagflow_warehouse`) is the gold store.

It holds two sets of tables:

- **Baseline data:** mart-quality data from source ingestion, in `dw.securities` and `dw.holdings`
- **Reviewed data:** post-review data with SCD2 versioning per universe, in `dw.reviewed_securities` and `dw.reviewed_holdings`

Multiple review passes on the same (universe, date) create new SCD2 versions. PostgreSQL is ephemeral; the warehouse retains full history.

## Architecture

### Workflow Isolation

Each workflow is a self-contained package under `workflows/<name>/` with its own:

- **Database:** dedicated PostgreSQL database for review, audit, observability, raw, and mart data
- **API container:** dedicated FastAPI instance serving only its own data
- **Dagster code location:** separate gRPC container for asset definitions
- **Source directory:** isolated filesystem path for captured source files
- **Export directory:** isolated filesystem path for validated Parquet bundles

Two databases hold the shared state:

- **Control database** (`dagflow_control`): registries, authentication, calendars and universe membership
- **SQL Server warehouse** (`dagflow_warehouse`): the historical gold store with SCD2 versioning

### Config-Driven Design

Each workflow is defined by a YAML manifest at `workflows/<name>/workflow.yaml`. The manifest declares the workflow's complete identity:

- **Pipeline and datasets:** pipeline code, dataset codes, review table names, parent/child relationships, approval dependencies
- **Sources:** external data feeds, adapter types, derivation chains between sources
- **Pipeline steps:** step keys, labels, groups, sort order (drives the DAG and observability)
- **Export contract:** which datasets to export, export table names, bundle structure
- **Universes:** named security subsets with CSV membership files and parent relationships
- **Approval rules:** per-column/per-action approval levels, rejection support
- **UI configuration:** which tabs to show, which tabs require an exported run
- **AI context:** whether to generate per-step AI narratives, which model to use
- **Infrastructure:** database name, Docker service ports, healthcheck settings

Running `make sync-config` compiles all manifests into runtime artifacts that the stack consumes directly:

- `config.json`: unified runtime configuration (read by Python via `workflow_config.py`)
- `docker-compose.override.yml`: per-workflow API and Dagster containers with port assignments
- `workspace.yaml`: Dagster workspace with all code locations
- `dbt_project.yml`: dbt project configuration
- `_compiled_steps.py`: pipeline step definitions for the observability layer
- `nginx-upstreams.conf`: nginx routing rules for per-workflow API containers

No generated file is ever edited directly. To add a workflow, write one YAML manifest and run `make sync-config`. The command generates the Docker services, the Dagster code locations, the dbt configuration and the nginx routing.

### Connector System

Each workflow has a single connector class implementing the `WorkflowConnector` protocol. The connector owns all domain-specific logic:

- Source fetching: how to retrieve data from external APIs or file systems
- CSV projection: which columns to keep and how to name them
- Deserialization: rebuilding typed records from the captured CSV files
- Raw table loading: INSERT SQL for the workflow's raw tables

Platform code (`resources.py`, `repository.py`, all routers) is workflow-agnostic. It dispatches to connectors generically, with no `if workflow == "..."` branch. A new workflow plugs in through the connector protocol and manifest configuration without modifying any platform code.

### Dagster Orchestration

One Dagster instance runs all workflows. Each workflow registers:

- **Main job:** capture → load → dbt transform → publish review snapshot
- **Export job:** dbt export models → write Parquet bundle → finalize
- **Validation sensor:** watches for approved review state, triggers the export job automatically

Assets use deterministic `run_id` values keyed on `(pipeline_code, universe_code, business_date)` for idempotent re-runs. Every asset calls `ensure_pipeline_run()` before recording pipeline steps, ensuring the observability record exists even when assets are re-materialized in isolation.

The export job runs separately from the main job and shares the same `run_id` via Dagster run tags. A sensor monitors the review state and fires the export when all datasets are approved.

### dbt Transform Layer

dbt models are flat, without staging or intermediate layers. Each model uses CTEs internally and filters by `run_id` to process only the current pipeline run's data. Models do not use `ref()` across dataset domains to avoid DAG crossings.

Each workflow has two types of dbt models:

- **Mart models:** transform raw data into review-ready tables (`schema='marts'`)
- **Export models:** shape approved review data for delivery (`schema='export'`, tagged with `'exports'`)

### Database Schema

Each workflow database contains these schemas:

- `raw`: typed raw tables loaded from source files, tagged with `run_id`
- `marts`: dbt-transformed tables ready for review
- `review`: editable review workbench tables (one per dataset)
- `export`: dbt export tables shaped for delivery
- `audit`: change log (append-only), workflow events, data quality issues
- `observability`: pipeline runs, step runs, asset metrics, failure records
- `workflow`: SQL functions that publish snapshots, validate them and finalize exports
- `ai`: chat conversations and messages for pipeline Q&A

The control database (`dagflow_control`) has one schema, `control`, which contains:

- Pipeline registry and dataset registry
- Pipeline state, keyed by pipeline and universe
- Universe registry and universe members
- Source file registry
- Calendar days
- Issue status registry and action registry
- Cell locks
- Authentication

### Storage Model

Data is stored in three tiers.

**SQL Server warehouse**

- Gold store, in `dagflow_warehouse`
- All mart-quality data and reviewed data, with SCD2 versioning
- Survives every reset

**PostgreSQL**

- Operational workspace for review
- One active dataset at a time, identified by universe and business date
- Can be wiped and rebuilt from the warehouse

**Filesystem**

- Captured source files: CSV, canonical Parquet and manifest
- Cache of immutable downloads
- Exported Parquet bundles

Reset clears PostgreSQL review, audit, and observability data while preserving the warehouse, source files, and AI chat history.

## Pipeline Lifecycle

### 1. Capture Sources

External data is fetched and stored as immutable files. Each source produces a CSV, a canonical Parquet file, and a manifest with checksums. The source file registry tracks what has been captured for each business date.

### 2. Load to Raw

Captured files are bulk-loaded into typed PostgreSQL tables in the `raw` schema. Each row is tagged with the pipeline's `run_id` and `business_date`. Raw table loads are idempotent: prior data for the same `run_id` is cleaned before inserting.

### 3. Transform (dbt)

dbt builds mart tables from raw data. Models are flat with internal CTEs, filtered by `run_id`. dbt tests run automatically as part of the build. All models are `materialized='table'`, dropped and recreated on each run.

### 4. Publish Review Snapshot

Mart rows are published into the review workbench tables. The SQL function uses DELETE-then-INSERT for the given `run_id`, making it safe to re-run after failures. The pipeline state transitions to `pending_review`.

### 5. Human Review

Reviewers inspect and edit data in the React UI. The review workbench has seven functions.

**Universe selection**

- A dropdown selects which security subset to review (hidden when there is only one universe).

**Inline cell editing**

- A click opens the cell and Enter commits the edit.
- The server recalculates the dependent columns at once.

**Row creation and soft-delete**

- Reviewers can create new rows and soft-delete existing ones. A soft-delete is reversible.

**Multi-level approval workflow**

- Edits on configured columns require 1-2 approvals from other users before the change is ratified.
- Approvals can be **rejected**, which reverts the edit to its original value.
- Cells with pending approvals are **frozen**: visually marked and blocked from further editing until resolved.

**Data quality issues**

- The system detects anomalies and surfaces them as issues with correction tracking.

**Multi-user concurrency**

- One `SseProvider` context opens a single `EventSource` per browser tab.
- Components subscribe to typed events via `useSseEvent()`.
- Every edit, approval and state change reaches all connected users in real time.

**Cell locking**

- A lock prevents concurrent edits on the same cell, and the cell shows who holds it.

All cell decorations (border colors, dots, badges) are server-driven: derived from database state on every fetch, never from client-side diffs.

### 6. Approve & Export

Validation marks the review as approved. A Dagster sensor detects the approval, triggers the export job, which:

1. Runs dbt export models to shape approved review data
2. Writes a unified Parquet bundle (enriched data, issues, superseded edits, audit trail, step timings, AI narratives, manifest with checksums)
3. Writes back reviewed data to the SQL Server warehouse with SCD2 versioning (closes prior versions, inserts new current rows)
4. Finalizes each dataset's review state to `exported`
5. Syncs the `exported` state to the control database, enabling post-export UI tabs

### 7. Reset

Two cleanup paths exist, both config-driven.

**Reset Workbench**

- Clears all review, audit, observability, and transform data.
- Preserves source files, cache, and AI chat history.
- Resets Dagster run history and sensor cursors.

**Delete Source Files**

- Clears everything including source files for a business date.
- The cache directory is never auto-cleaned.

## Multi-User Real-Time Sync

The review workbench supports concurrent reviewers with real-time synchronization.

**Transport**

- Server-Sent Events (SSE) backed by PostgreSQL `LISTEN/NOTIFY`.
- A `PgEventBus` receives notifications on a direct Postgres connection and dispatches to local async subscribers.

**Centralized SSE**

- One `SseProvider` React context opens a single `EventSource` per browser tab.
- Components subscribe via `useSseEvent(eventTypes, handler)`, and no component creates its own connection.
- Reconnection (exponential backoff, user-visible banners) is handled centrally.

**Typed events**

- All 23 SSE event types are defined in `event_types.py` (Python `StrEnum`) and `shared-types` (TypeScript `SSE_EVENT_TYPES` const).
- The event chain contains no bare string literal.

**Session identity**

- Each browser tab generates a unique `SESSION_ID`.
- SSE events carry `_sid` for same-origin filtering.
- The `SseProvider` dispatches only to subscribers that opted in to own-session events.

**Cell locking**

- `PgLockStore` stores the locks in the `control.cell_locks` table.
- A lock is acquired when the edit starts and released on commit or disconnect.
- An abandoned lock expires after 5 minutes.

**Zero polling**

- Pipeline step progress and completion are pushed via SSE (`pipeline-step-update`, `pipeline-complete` events emitted from Dagster).
- The UI contains no `setInterval` or recursive `setTimeout` polling.

**Synchronized events**

- Cell edits, row edits and recalculations
- Row creation, deletion and restoration
- Pipeline step progress and completion
- Approval requests, decisions and rejections
- Dataset validation
- Source operations
- Workbench reset
- Pipeline activation and deactivation

All synchronized events fire from the final step of multi-step mutations to ensure consistency.

## Audit & Observability

### Audit Trail

**Change log**

- Every cell edit records old value, new value, editor name, and timestamp.
- An immutability trigger protects the log, and deletion requires an explicit GUC flag.
- A guard trigger blocks direct column updates: mutations must go through `apply_cell_edit()`.

**Workflow events**

- State transitions such as approve or export are recorded with actor and metadata.
- Wipe-protected events survive workbench reset.

**Data quality issues**

- Detected anomalies with a status lifecycle: `pending_correction` → `corrected`/`original` (paired), or `superseded` on re-scan.

**Change validation**

- On approval, all change log entries are stamped as `valid` (the final edit) or `invalid` (superseded by a later edit).

### Pipeline Observability

- **Pipeline runs:** run-level status, timing, and metadata
- **Pipeline steps:** step-level execution tracking with start/end times, row counts, and per-step AI-generated business context narratives
- **Asset metrics:** per-asset row counts and timing grouped by pipeline stage
- **Failure records:** structured error capture with severity, step, and stage context

### AI Context Chain

Each pipeline step can generate an AI narrative describing what happened, what business logic was applied, and what quality signals were observed. Context accumulates: each step sees all prior step narratives. The narratives are stored in step metadata and exported as `pipeline_context.parquet` in the bundle.

## UI

The React frontend has two views: a **home page** (with sidebar navigation) and per-workflow **review pages** opened in separate browser tabs.

### Home Page

The root URL (`/`) has a sidebar with two top-level pages:

#### Workflows Page

The page shows one card per workflow, with three elements.

**Status indicator**

- Green: data loaded, in review
- Blue: exported
- Grey: no dataset loaded

**Loaded dataset info**

- With a dataset loaded, the card shows the business date, the universe name and the approval state.
- Without one, the message "No dataset loaded" directs the user to the workbench.

**Action buttons**

- Open: opens the review in a new tab
- Dagster: shows the Dagster iframe
- Datasets: shows the dataset profiles
- Swagger: shows the API documentation

Swagger and Datasets content is displayed inline below the cards, not in separate pages.

#### Warehouse Page

This page explores the SQL Server data warehouse through six sub-views.

**Securities**

- Browse all securities by business date.
- Filter by version source (ingestion/review), search by ticker.
- Click any row for a detail modal.

**Holdings**

- Browse holdings by business date.
- Filter by security identifier and version source.

**Changes**

- Null-safe comparison of ingestion and review, for securities or holdings
- All comparable fields, with created and deleted rows

**Audit Evidence**

- Pipeline runs and steps
- Change log and approvals
- Data quality issues
- Export bundles

**Time Series**

- Enter a ticker and column to see values across all business dates.
- The bar chart shows ingestion in green, review in blue and changes in yellow.
- The table shows the change in percent.

**Version History**

- Full SCD2 version history for any ticker
- Current rows, with closed historical rows dimmed

**Shared functions**

- Pipeline selector, which detects the pipelines that have warehouse data
- Labeled filter groups, saved filters and filters stored in the URL
- Pagination and sorting
- CSV export
- Row count
- Version badges: green for ingestion, blue for review
- Detail modal on each row
- Buttons between the time series and history views

### Workflow Review Pages

Clicking "Open" on a workflow card opens `#/{workflow}/review` in a new browser tab. The review page has a top tab bar with five tabs:

- **Review**: collaborative review workbench with inline editing and DAG visualization
- **Queries**: SQL workbench with schema browser and CSV export
- **Audit**: export calendar, bundle browser, review action viewer
- **Observability**: 9-panel pipeline observability (steps, metrics, assets, failures, lineage, files, events, run, manifest)
- **AI**: streaming chat Q&A about pipeline runs using full run context

Every tab except Review requires an exported run.

The review pages have no sidebar and no workflow switch: return to the home page to open a different workflow. Each workflow runs in its own browser tab with its own SSE connection and pipeline state.

### DAG Visualization

The UI DAG is generated from actual Dagster asset definitions by `ops/scripts/generate_dag_topology.py` using the Graphviz `dot` engine for zero-crossing hierarchical layout. It is never hand-edited. Nodes show real-time step status with breathing animation for running steps. Hovering shows stage, duration, and row counts. Clicking opens a detail panel with full metadata and Dagster links.

### AI Assistant

The assistant is a chat interface for questions about a pipeline run. It uses Claude and sends it the context of the run: steps, issues, lineage and data summaries. Conversations are stored per user, by run and pipeline. Responses are streamed, and their token count and cost are tracked.

## Infrastructure

### Docker Services

All services use `restart: unless-stopped` for self-healing.

**Shared services, static in `docker-compose.yml`**

- `postgres`: PostgreSQL 16 (hosts all workflow + control databases)
- `pgbouncer`: connection pooler
- `sqlserver`: SQL Server 2022 (data warehouse with SCD2 history), an amd64 image
- `dagster-webserver`: Dagster UI
- `dagster-daemon`: sensor and schedule runner
- `ui`: React frontend + nginx reverse proxy

**Per-workflow services, generated in `docker-compose.override.yml` by `make sync-config`**

- `api-<workflow>`: FastAPI backend for one workflow
- `dagster-user-code-<workflow>`: Dagster code location (gRPC)

nginx routes API requests by URL prefix (`/w/<pipeline_code>/`) to the API container of the workflow. Global routes (`/warehouse/`, `/workflows`, `/pipelines`, `/auth/`, `/datasets/`) go to the API of the workflow that sets `serves_global_routes: true` in its manifest. nginx looks an API up by name when a request needs it, so an API container that restarted is found at its new address without a restart of `ui`. Each workflow opens in its own browser tab. The URL hash determines the workflow identity, and the module-level `_activePipelineCode` is set once per page lifecycle.

### Local Development

```bash
make sync-config                              # Compile manifests → generated files
docker compose up -d                          # Start all services
make db-init                                  # Create the databases, the registry and the warehouse
docker compose up -d --build <service>        # Rebuild a specific service
cd apps/ui-react && npx tsc --noEmit          # Type-check UI
docker compose logs <service> --tail=30       # Check logs
```

On Apple silicon, SQL Server runs under emulation and needs Rosetta: turn on "Use Rosetta for x86_64/amd64 emulation on Apple Silicon" in the settings of Docker Desktop. SQL Server does not start under QEMU.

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

1. **Workflows are isolated:** no data, schema, or runtime state leaks between workflows
2. **Config is compiled:** YAML manifests are the source of truth, generated files are never edited
3. **Platform code is workflow-agnostic:** shared code dispatches through protocols and config, never conditionals
4. **The connector owns domain logic:** one class per workflow implements the standard protocol
5. **Server is the source of truth:** all UI state derives from server responses, never local diffs
6. **Mutations publish typed SSE events:** every mutation broadcasts via `PgEventBus`; event types defined in `event_types.py`; UI subscribes via `useSseEvent()` through a single `SseProvider`, without polling or secondary DOM event buses
7. **Audit is immutable:** change log is append-only, protected by database triggers
8. **Pipeline steps are idempotent:** re-runs after crashes produce the same result
9. **PostgreSQL is operational; SQL Server is historical:** Postgres holds one active dataset; the warehouse retains all versions via SCD2
10. **Universes scope review:** runs are keyed on `(pipeline_code, universe_code, business_date)`, one dataset loaded at a time
11. **Approvals gate and can be rejected:** edits on configured columns require multi-level approval; rejection reverts the change; pending cells are frozen
12. **dbt models are flat:** CTEs within models, no staging layers, no cross-domain refs
13. **The DAG is generated:** introspected from Dagster definitions, never hand-edited
14. **Errors are never silent:** structured error responses with severity, displayed to users via colored banners

## Licence and author

Dagflow is published under the [Apache 2.0 licence](LICENSE). You may use, change and redistribute it, companies included, as long as you keep the copyright notice and the [NOTICE](NOTICE) file. The software comes without warranty.

Designed and developed by [PERINGER](https://peringer.ch), IT services in French-speaking Switzerland: data platforms, AI and custom software.
