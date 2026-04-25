# Dagflow

Dagflow is a multi-workflow data pipeline platform. Each workflow captures external data, transforms it through dbt, publishes it into a collaborative review workbench, and exports validated Parquet bundles once review is complete. Multiple reviewers work concurrently with real-time synchronization. One Dagster instance orchestrates all workflows; each workflow runs in its own database, API container, and Dagster code location.

## How It Works

```
External sources
  → Capture & land (CSV + Parquet + manifest)
  → Load to raw Postgres tables
  → dbt transform (flat models, CTEs only)
  → Publish review snapshot
  → Human review & editing (React UI, multi-user)
  → Approve & export (Parquet bundles + full audit trail)
```

Every workflow follows this same pipeline shape. The platform provides the machinery; workflows provide the domain logic.

## Architecture

### Workflow Isolation

Each workflow is a self-contained package under `workflows/<name>/` with its own:

- **Database** — dedicated PostgreSQL database for review, audit, observability, raw, and mart data
- **API container** — dedicated FastAPI instance serving only its own data
- **Dagster code location** — separate gRPC container for asset definitions
- **Source landing directory** — isolated filesystem path for captured source files
- **Export directory** — isolated filesystem path for validated Parquet bundles

The only shared state is the **control database** (`dagflow_control`), which holds the pipeline registry, authentication, calendars, and cross-workflow metadata.

### Config-Driven Design

Each workflow is defined by a YAML manifest at `workflows/<name>/workflow.yaml`. The manifest declares the workflow's complete identity:

- **Pipeline and datasets** — pipeline code, dataset codes, review table names, parent/child relationships, approval dependencies
- **Sources** — external data feeds, adapter types, derivation chains between sources
- **Pipeline steps** — step keys, labels, groups, sort order (drives the DAG and observability)
- **Export contract** — which datasets to export, export table names, bundle structure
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

Assets use deterministic `run_id` values keyed on `(pipeline_code, business_date)` for idempotent re-runs. Every asset calls `ensure_pipeline_run()` before recording pipeline steps, ensuring the observability record exists even when assets are re-materialized in isolation.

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
| `control` | Pipeline registry, dataset registry, pipeline state, source file registry, calendar days, issue status registry, action registry, cell locks, auth |

### Storage Model

PostgreSQL is an operational workspace, not a historical store. The filesystem is the durable boundary:

- **Source landing** — captured source files (CSV + canonical Parquet + manifest) per source per business date
- **Cache** — immutable downloaded archives from external sources (never auto-cleaned)
- **Export bundles** — immutable Parquet delivery artifacts per pipeline/date/run

The database can be wiped and rebuilt from source files at any time. Reset clears all review, audit, and observability data while preserving source files and AI chat history.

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

- **Inline cell editing** — click to edit, Enter commits, with immediate server-side recalculation of dependent columns
- **Row creation and soft-delete** — reviewers can create new rows or soft-delete existing ones (reversible)
- **Data quality issues** — the system detects anomalies and surfaces them as actionable issues with correction tracking
- **Multi-user concurrency** — SSE-based real-time sync of all edits across connected browsers
- **Cell locking** — prevents concurrent edits on the same cell with visual indicators showing who holds the lock

All cell decorations (border colors, dots, badges) are server-driven — derived from database state on every fetch, never from client-side diffs.

### 6. Approve & Export

Validation marks the review as approved. A Dagster sensor detects the approval, triggers the export job, which:

1. Runs dbt export models to shape approved review data
2. Writes a unified Parquet bundle (enriched data, issues, superseded edits, audit trail, step timings, AI narratives, manifest with checksums)
3. Finalizes each dataset's review state to `exported`
4. Syncs the `exported` state to the control database, enabling post-export UI tabs

### 7. Reset

Two cleanup paths, both config-driven:

- **Reset Workbench** — clears all review, audit, observability, and transform data. Preserves source files, cache, and AI chat history. Resets Dagster run history and sensor cursors.
- **Delete Source Files** — clears everything including source files for a business date. The cache directory is never auto-cleaned.

## Multi-User Real-Time Sync

The review workbench supports concurrent reviewers with real-time synchronization:

- **Transport** — Server-Sent Events (SSE) backed by PostgreSQL `LISTEN/NOTIFY`. A `PgEventBus` receives notifications on a direct Postgres connection and dispatches to local async subscribers. The `EventBus` protocol allows future transport swaps (e.g., WebSockets) without rewriting collaboration semantics.
- **Session identity** — each browser tab generates a unique `SESSION_ID`. SSE events carry `_sid` for same-origin filtering so the originating tab skips its own events.
- **Cell locking** — `PgLockStore` backed by `control.cell_locks` table. Locks are acquired on edit start, released on commit or disconnect. 5-minute TTL safety net. The `LockStore` protocol enables implementation swaps.
- **What syncs** — cell edits, row edits, recalculations, row creation/deletion/restoration, pipeline status changes, approval state, source operations, workbench reset. All sync events fire from the final step of multi-step mutations to ensure consistency.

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

The React frontend has two views: a **home page** and per-workflow **review pages** opened in separate browser tabs.

### Home Page

The root URL (`/`) shows a card for each workflow with:

- Status indicator (green if data loaded, grey if empty), pipeline metadata, approval state
- Pipeline layers strip (expandable to reveal the embedded Dagster UI)
- Action buttons: **Open** (opens review in new tab), **Dagster** (shows Dagster iframe), **Datasets** (shows dataset profiles), **Swagger** (shows API docs)

No sidebar, no tab bar. Swagger and Datasets content is displayed inline below the cards — not in separate pages.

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
| `postgres` | PostgreSQL 16 (hosts all databases) |
| `pgbouncer` | Connection pooler |
| `dagster-webserver` | Dagster UI |
| `dagster-daemon` | Sensor and schedule runner |
| `minio` | S3-compatible object storage |
| `ui` | React frontend + nginx reverse proxy |

**Per-workflow services** (generated in `docker-compose.override.yml` by `make sync-config`):

| Service pattern | Purpose |
|----------------|---------|
| `api-<workflow>` | FastAPI backend for one workflow |
| `dagster-user-code-<workflow>` | Dagster code location (gRPC) |

nginx routes API requests by URL prefix (`/w/<pipeline_code>/`) to the correct upstream API container. Each workflow opens in its own browser tab — workflow identity is determined by URL hash, and the module-level `_activePipelineCode` is set once per page lifecycle.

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
      repository.py                        # Database access layer
      events.py                            # SSE event bus (PgEventBus)
      locks.py                             # Cell lock store (PgLockStore)
    dagster/src/dagflow_dagster/           # Dagster orchestration (shared)
      resources.py                         # ControlPlaneResource
      runner.py                            # Pipeline execution + reset
      schedules.py                         # Sensor builders
      asset_helpers.py                     # Shared asset utilities
    ui-react/src/                          # React frontend
      App.tsx                              # Router: home page vs workflow review
      HomePage.tsx                         # Workflow card grid with inline content area
      WorkflowCard.tsx                     # Per-workflow card with status + actions
      tabs/                                # One component per review tab
      api.ts                               # API client
      NotificationContext.tsx              # Shared notification system
      generated/dag_topology.json          # Auto-generated DAG (do not edit)
  packages/
    pipeline-framework/                    # Shared pipeline utilities, calendars
    source-adapters/                       # WorkflowConnector protocol + registry
    shared-types/                          # TypeScript type definitions
  db/migrations/                           # SQL migrations (control/ + workflow/ subdirs)
  ops/scripts/                             # Manifest compiler, DAG generator
  prompts/                                 # Staged implementation guides
    refactor-v2/                           # Platform refactor toward 50-workflow scale
    selfheal/                              # Idempotency, structured errors, UI notifications
```

## Design Principles

1. **Workflows are isolated** — no data, schema, or runtime state leaks between workflows
2. **Config is compiled** — YAML manifests are the source of truth, generated files are never edited
3. **Platform code is workflow-agnostic** — shared code dispatches through protocols and config, never conditionals
4. **The connector owns domain logic** — one class per workflow implements the standard protocol
5. **Server is the source of truth** — all UI state derives from server responses, never local diffs
6. **Mutations publish events** — every review mutation broadcasts SSE so other users see changes
7. **Audit is immutable** — change log is append-only, protected by database triggers
8. **Pipeline steps are idempotent** — re-runs after crashes produce the same result
9. **PostgreSQL is operational** — the filesystem is the durable boundary, the database can be rebuilt
10. **dbt models are flat** — CTEs within models, no staging layers, no cross-domain refs
11. **The DAG is generated** — introspected from Dagster definitions, never hand-edited
12. **Errors are never silent** — structured error responses with severity, displayed to users via colored banners
