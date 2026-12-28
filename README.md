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

Dagflow is a data pipeline platform in which people review the data before it is published. A workflow captures external data, transforms it with dbt and shows it in a review workbench, where several reviewers correct it together and approve each other's changes. The approved data is exported as a Parquet bundle and versioned in a SQL Server warehouse, with the audit of every edit, approval and run.

- **Review before publication:** a rule in the workflow can require one or two approvals by other reviewers, for an edit or for the export itself.
- **Full history:** SQL Server keeps every version of every row, the ingested baseline and the reviewed data side by side.
- **Several workflows on one platform:** each workflow has its own database, API container and Dagster code location, declared in one YAML manifest.
- **Live for every reviewer:** edits, cell locks and pipeline progress reach all open browsers through server-sent events, without polling.

![The Dagflow review workbench: the pipeline graph, the run under review, a correction waiting for approval and the grid of securities](docs/screenshots/review.png)

## Intended users

- Data teams whose reference data has to be checked by people before it reaches downstream systems
- Engineers who want a worked example of Dagster, dbt, FastAPI and React built around a human review step

The repository holds two workflows. `security_shareholder` is complete: it reviews company tickers, share counts and institutional holdings published by the SEC. `esg_risk_signal` is a second workflow in the making: its manifest, its connector and its containers exist, its pipeline assets do not yet.

## How it works

```
External sources
  → Capture and store (CSV, Parquet and manifest)
  → Load into raw PostgreSQL tables
  → dbt transform (flat models, CTEs only)
  → Publish the review snapshot (PostgreSQL) and ingest the baseline (SQL Server)
  → Human review and editing (React UI, several reviewers, approvals)
  → Approve and export (Parquet bundle, reviewed versions and audit written to SQL Server)
```

Every workflow follows this same pipeline shape. The platform provides the machinery; workflows provide the domain logic.

### Universe model

A workflow declares **universes**: named subsets of its securities, each with a CSV membership file. A run is keyed on `(pipeline_code, universe_code, business_date)`, and so are the pipeline state and the versions in the warehouse. One dataset is loaded for review at a time, and the home page shows which one.

The current state of the code has one limit. The workflows declare a single universe, `default`, which holds every security. The filter that reduces a review to the members of a universe exists in the warehouse client and is not yet called by the load step.

### SQL Server data warehouse

The warehouse (`dagflow_warehouse`) is the historical store. PostgreSQL holds only the dataset under review, and a reset wipes it.

**Domain tables**

- One schema per workflow, named after its pipeline code, with the tables `securities` and `holdings`
- Baseline and reviewed data in the same table, told apart by `version_source`: `ingestion` or `review`
- SCD2 versioning: `valid_from`, `valid_to` and `is_current` on every row

**Audit tables**

- One schema, `audit`, shared by all workflows
- `pipeline_runs`: one row for each state a run is recorded in, when it is loaded and when it is exported
- `pipeline_steps`: one row for each step of a run
- `change_log`: the cell edits of an exported run
- `approval_requests` and `approval_decisions`: the approvals of an exported run
- `data_quality_issues`: the issues of an exported run, one row for each offending column
- `export_bundles`: one row for each export

A date that is loaded a second time closes the versions of the first load and becomes the new baseline. A review that changes a row closes the baseline version of that row and adds a `review` version.

## The application

The data in these screenshots is public: tickers, share counts and 13F holdings published by the SEC. The reviewers alice and bob are test names.

| | |
|---|---|
| **Review**, a correction waiting for its two approvals<br/>![Review](docs/screenshots/review.png) | **Review grid**, the corrected value, the columns recalculated from it and the holdings of the security<br/>![Review grid](docs/screenshots/review-grid.png) |
| **Lineage**, the history of a corrected row, with its author and reason<br/>![Lineage](docs/screenshots/lineage.png) | **Audit**, the exported bundle and its counts of corrections<br/>![Audit](docs/screenshots/audit.png) |
| **Observability**, each step of the run with its duration and row count<br/>![Observability](docs/screenshots/observability.png) | **Queries**, SQL on the workflow database, next to its schemas<br/>![Queries](docs/screenshots/queries.png) |
| **Warehouse**, the versions of each security, closed ones dimmed<br/>![Warehouse](docs/screenshots/warehouse-securities.png) | **Audit evidence**, the steps of every run as the warehouse keeps them<br/>![Audit evidence](docs/screenshots/warehouse-evidence.png) |
| **Home**, one card per workflow with its loaded dataset<br/>![Home](docs/screenshots/home.png) | **Version history**, one security from its ingested versions to the reviewed one<br/>![Version history](docs/screenshots/warehouse-history.png) |

## Installation

The whole stack runs in Docker. The Python environment on the host is only used to initialise the databases, to compile the manifests and to run the checks.

### Requirements

- Docker with Compose v2, as shipped with Docker Desktop
- [uv](https://docs.astral.sh/uv/), which installs Python 3.13 itself when the machine has none
- `make` and `git`
- 2 GB of memory for SQL Server alone, in addition to the other nine containers
- These ports free on the host:
  - UI: 3000
  - Dagster: 3001
  - PostgreSQL: 5432
  - pgbouncer: 6432
  - SQL Server: 1433
  - The two APIs: 8001 and 8002

Microsoft publishes the SQL Server image for amd64 only. On Apple silicon it runs under emulation and needs Rosetta: turn on "Use Rosetta for x86_64/amd64 emulation on Apple Silicon" in the settings of Docker Desktop. SQL Server does not start under QEMU.

### Steps

The first command block gets the code and creates the settings file. `.env` holds the ports, the passwords and the limits of the SEC capture.

```bash
git clone https://github.com/alp78/dagflow.git
cd dagflow
cp .env.example .env
```

Two settings in `.env` deserve a look before the first start.

**The identity sent to the SEC**

- `EDGAR_IDENTITY`: the SEC asks every automated client to name itself, so put your own name and e-mail address there.

**The size of the capture**

- `SEC_SECURITY_FOCUS_LIMIT`: 80 securities by default
- `SEC_13F_FILING_LIMIT`: 50 filings by default
- `SEC_13F_LOOKBACK_DAYS`: 14 days by default

With these defaults a capture takes about half a minute and a load gives 80 securities. The screenshots of this page were taken with a limit of 12 securities.

The second block builds and starts everything:

```bash
make py-sync
make up
make db-init
```

- `make py-sync` creates the virtual environment `.dagflow` with every package of the workspace.
- `make up` builds the images and starts the ten containers. The first build takes several minutes.
- `make db-init` applies the migrations to the control database and to each workflow database, seeds the registry and creates the warehouse. It waits for SQL Server, which is the last service to accept connections.

The application is then at [http://localhost:3000](http://localhost:3000) and Dagster at [http://localhost:3001](http://localhost:3001). During the first minute the APIs are still importing their code, and the page answers with an error 502.

The compose file is meant for a development machine: it publishes the database ports on every network interface, with the passwords of `.env.example`. Change the passwords, or bind the ports to `127.0.0.1`, before running it on a shared network.

### A first review, from capture to export

The application asks for a name and no password: the name is the identity of the reviewer. An approval has to come from somebody else than its requester, so a full pass needs two names, and three for a column that takes two approvals. A private browser window per reviewer is enough.

1. On the home page, press **Open** on the card "Securities & Holdings". The review opens in a new tab.
2. Choose a business day in the calendar and press **Get Data**. The sources are captured from the SEC.
3. Press **Load Data**. The steps of the pipeline graph turn green one after the other, then the grid shows the securities. A security with a data issue is listed above the grid.
4. Click a cell, type a value and press Enter. An edit of the shares outstanding asks for a reason and waits for two approvals. The cell is frozen until they are given.
5. As another reviewer, open the same page: the request is in the **Approvals** panel, with **Approve** and **Reject**. A rejection puts the former value back.
6. Press **Approve & Export**. The export also takes one approval from another reviewer. Once it is given, the export job starts by itself and the status becomes `exported` within half a minute.
7. The four other tabs of the review page are now open, and the **Warehouse** page of the home page shows the versions and the audit.
8. Press **Reset Workbench** to load another date, or the same one again.

The two AI functions are optional:

- The AI tab needs `ANTHROPIC_API_KEY` in `.env`.
- The step narratives need the same key and `ai_context.enabled: true` in the manifest of the workflow.

### Stopping and removing

`make down` stops the containers and keeps the data.

```bash
make down
```

This command also deletes the volumes: the PostgreSQL databases, the warehouse and the Dagster history.

```bash
docker compose down --volumes
```

The captured source files and the exported bundles are plain files under `workflows/<name>/` and are not touched by either command.

### Faults seen at installation

- **Error 502 on every page:** the APIs are still starting. They also restart in a loop until `make db-init` has created their tables.
- **`exec format error` in the logs of `sqlserver`:** the amd64 emulation of the host is missing or is not Rosetta.
- **A port is already in use:** change its variable in `.env`, such as `UI_PORT` or `POSTGRES_PORT`, and start again. The ports of the two APIs are fixed.
- **Get Data fails:** the capture calls the SEC over the network from the API container, and the reason is in its log, `docker compose logs api-security-shareholder`.

## Architecture

### Workflow isolation

Each workflow is a self-contained package under `workflows/<name>/` with its own:

- **Database:** dedicated PostgreSQL database for review, audit, observability, raw, and mart data
- **API container:** dedicated FastAPI instance serving only its own data
- **Dagster code location:** separate gRPC container for asset definitions
- **Source directory:** isolated filesystem path for captured source files
- **Export directory:** isolated filesystem path for validated Parquet bundles

Two databases hold the shared state:

- **Control database** (`dagflow_control`): registries, authentication, calendars and universe membership
- **SQL Server warehouse** (`dagflow_warehouse`): the historical store with SCD2 versioning

### Config-driven design

Each workflow is defined by a YAML manifest at `workflows/<name>/workflow.yaml`. The manifest declares the identity of the workflow:

- **Pipeline and datasets:** pipeline code, dataset codes, review table names, parent/child relationships, approval dependencies
- **Sources:** external data feeds, adapter types, derivation chains between sources
- **Pipeline steps:** step keys, labels, groups, sort order (drives the DAG and observability)
- **Export tables:** the tables each dataset exports
- **Universes:** named security subsets with CSV membership files
- **Approval rules:** approval levels per column and per action, and whether a reason is required
- **UI configuration:** which tabs to show, which tabs require an exported run
- **AI context:** whether to generate per-step AI narratives, which model to use
- **Database name** and the environment variables of the connector
- **Global routes:** whether the API of this workflow answers the routes that belong to no workflow

Running `make sync-config` compiles all manifests into the files the stack reads:

- `config.json`: unified runtime configuration (read by Python via `workflow_config.py`)
- `docker-compose.override.yml`: per-workflow API and Dagster containers, and the databases the pooler serves
- `workspace.yaml`: Dagster workspace with all code locations
- `dbt_project.yml`: dbt project configuration
- `_compiled_steps.py`: pipeline step definitions for the observability layer
- `nginx-upstreams.conf`: nginx routing rules for per-workflow API containers

No generated file is ever edited directly, and the tests compare the committed compose and nginx files with the output of the generator. To add a workflow, write one YAML manifest and run `make sync-config`.

### Connector system

Each workflow has a single connector class implementing the `WorkflowConnector` protocol. The connector owns all domain-specific logic:

- Source fetching: how to retrieve data from external APIs or file systems
- CSV projection: which columns to keep and how to name them
- Deserialization: rebuilding typed records from the captured CSV files
- Raw table loading: INSERT SQL for the workflow's raw tables

Platform code (`resources.py`, `repository.py`, all routers) is workflow-agnostic. It dispatches to connectors generically, with no `if workflow == "..."` branch. A new workflow plugs in through the connector protocol and manifest configuration without modifying any platform code.

### Dagster orchestration

One Dagster instance runs all workflows. Each workflow registers:

- **Main job:** capture → load → dbt transform → publish review snapshot
- **Export job:** dbt export models → write Parquet bundle → finalize
- **Validation sensor:** watches for approved review state, triggers the export job automatically

Assets use deterministic `run_id` values keyed on `(pipeline_code, universe_code, business_date)` for idempotent re-runs. A date that is loaded again therefore carries the same `run_id`. Every asset calls `ensure_pipeline_run()` before recording pipeline steps, so that the observability record exists even when assets are re-materialized in isolation.

The export job runs separately from the main job and shares the same `run_id` via Dagster run tags. A sensor monitors the review state and fires the export when all datasets are approved.

### dbt transform layer

dbt models are flat, without staging or intermediate layers. Each model uses CTEs internally and filters by `run_id` to transform only the rows of the current pipeline run. Models do not use `ref()` across dataset domains to avoid DAG crossings.

Each workflow has two types of dbt models:

- **Mart models:** transform raw data into review-ready tables (`schema='marts'`)
- **Export models:** shape approved review data for delivery (`schema='export'`, tagged with `'exports'`)

### Database schema

Each workflow database contains these schemas:

- `raw`: typed raw tables loaded from source files, tagged with `run_id`
- `marts`: dbt-transformed tables ready for review
- `review`: editable review workbench tables (one per dataset)
- `export`: dbt export tables shaped for delivery
- `audit`: change log (append-only), workflow events, data quality issues, approval requests and decisions
- `observability`: pipeline runs, step runs, asset metrics, failure records
- `workflow`: SQL functions that publish snapshots, validate them and finalize exports
- `ai`: chat conversations and messages for pipeline Q&A

The control database (`dagflow_control`) has one schema, `control`, which contains:

- Pipeline registry and dataset registry
- Pipeline state, keyed by pipeline and universe
- Universe registry and universe members
- Source file registry
- Export bundle registry
- Calendar days
- Issue status registry and action registry
- Cell locks
- Authentication

### Storage model

Data is stored in three tiers.

**SQL Server warehouse**

- Historical store, in `dagflow_warehouse`
- Every ingested and reviewed version, with SCD2 versioning, and the audit
- Survives every reset

**PostgreSQL**

- Operational workspace for review
- One active dataset at a time, identified by universe and business date
- Wiped by a reset, then loaded again from the captured source files

**Filesystem**

- Captured source files: CSV, canonical Parquet and manifest
- Cache of immutable downloads
- Exported Parquet bundles

## Pipeline lifecycle

### 1. Capture sources

External data is fetched and stored as immutable files. Each source produces three files:

- A CSV file
- A canonical Parquet file
- A manifest with checksums

The source file registry tracks the sources captured for each business date.

### 2. Load to raw

Captured files are bulk-loaded into typed PostgreSQL tables in the `raw` schema. Each row is tagged with the pipeline's `run_id` and `business_date`. Raw table loads are idempotent: prior data for the same `run_id` is cleaned before inserting.

### 3. Transform (dbt)

dbt builds mart tables from raw data. Models are flat with internal CTEs, filtered by `run_id`. dbt tests run automatically as part of the build. All models are `materialized='table'`, dropped and recreated on each run.

### 4. Publish the review snapshot

Mart rows are published into the review workbench tables. The SQL function uses DELETE-then-INSERT for the given `run_id`, making it safe to re-run after failures. The step then does three things:

- It scans the data for quality issues.
- It ingests the mart rows into the warehouse as the baseline of the date, closing the versions that were current.
- It records the run and its steps in the audit of the warehouse.

The pipeline state transitions to `pending_review`.

### 5. Human review

Reviewers inspect and edit data in the React UI. The review workbench has seven functions.

**Universe selection**

- A dropdown selects which security subset to review (hidden when there is only one universe).

**Inline cell editing**

- A click opens the cell and Enter commits the edit.
- The server recalculates the dependent columns at once.

**Row creation and soft-delete**

- Reviewers can create new rows and soft-delete existing ones. A soft-delete is reversible.

**Multi-level approval workflow**

- Edits on configured columns require one or two approvals from other users before the change is ratified.
- A rule can require a reason, which the reviewer gives when the edit is committed.
- A reviewer cannot approve their own request.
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

### 6. Approve and export

**Approve & Export** validates the workspace. It is refused while an edit is still waiting for approval. When the manifest holds a `validate_export` rule, the click opens an approval request, and the validation happens when another reviewer approves it.

A Dagster sensor detects the approved state and triggers the export job, which:

1. Runs the dbt export models to shape the approved review data
2. Writes one Parquet bundle with a manifest that holds the checksum and row count of every file
3. Marks each dataset as `exported`
4. Writes the reviewed rows to the warehouse as new versions and closes the versions they replace
5. Writes the audit of the run to the warehouse, as listed under [SQL Server data warehouse](#sql-server-data-warehouse)
6. Marks the run as `exported`, which opens the other tabs of the review page, and records the bundle in the registry of the control database

The bundle holds these files, all Parquet except the manifest:

- The data: `holdings_enriched` and `securities`
- The corrections: `data_issues` and `superseded`
- The trace of the run: events, steps, metrics, failures, quality results and row lineage
- The AI narratives, when they are enabled
- `manifest.json`

### 7. Reset

Two cleanup paths exist, both config-driven.

**Reset Workbench**

- Clears all review, audit, observability, and transform data, pending approval requests included.
- Preserves the warehouse, the source files, the cache and the AI chat history.
- Resets Dagster run history and sensor cursors.
- Is available on a run under review and on an exported run, not while an approved run is being exported.

**Delete Source Files**

- Clears everything including source files for a business date.
- The cache directory is never auto-cleaned.

## Multi-user real-time sync

The review workbench supports concurrent reviewers with real-time synchronization.

**Transport**

- Server-Sent Events (SSE) backed by PostgreSQL `LISTEN/NOTIFY`.
- A `PgEventBus` receives notifications on a direct Postgres connection and dispatches to local async subscribers.

**Centralized SSE**

- One `SseProvider` React context opens a single `EventSource` per browser tab.
- Components subscribe via `useSseEvent(eventTypes, handler)`, and no component creates its own connection.
- Reconnection (exponential backoff, user-visible banners) is handled centrally.

**Typed events**

- Every SSE event type is defined once in `event_types.py` (Python `StrEnum`) and once in `shared-types` (TypeScript `SSE_EVENT_TYPES` const).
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

## Audit and observability

### Audit trail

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

**Warehouse audit**

- The audit of the workflow database is cleared by a reset.
- The `audit` schema of the warehouse keeps it, in the tables listed under [SQL Server data warehouse](#sql-server-data-warehouse).
- A run that is reset before its export keeps its record there: the run and the steps of its load.

### Pipeline observability

- **Pipeline runs:** run-level status, timing, and metadata
- **Pipeline steps:** step-level execution tracking with start/end times, row counts, and per-step AI-generated business context narratives
- **Asset metrics:** per-asset row counts and timing grouped by pipeline stage
- **Failure records:** structured error capture with severity, step, and stage context

### AI context chain

Each pipeline step can generate an AI narrative that describes the step, the business logic it applied and the quality signals it observed. Context accumulates: each step sees all prior step narratives. The narratives are stored in step metadata and exported as `pipeline_context.parquet` in the bundle. They are off by default and need `ANTHROPIC_API_KEY`.

## UI

The React frontend has two views: a **home page** (with sidebar navigation) and per-workflow **review pages** opened in separate browser tabs.

### Home page

The root URL (`/`) has a sidebar with two top-level pages:

#### Workflows page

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

#### Warehouse page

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

### Workflow review pages

Clicking "Open" on a workflow card opens `#/{workflow}/review` in a new browser tab. The review page has a top tab bar with five tabs:

- **Review**: collaborative review workbench with inline editing and DAG visualization
- **Queries**: SQL workbench with schema browser and CSV export
- **Audit**: export calendar, bundle browser, review action viewer
- **Observability**: 9-panel pipeline observability (steps, metrics, assets, failures, lineage, files, events, run, manifest)
- **AI**: streaming chat Q&A about pipeline runs using full run context

Every tab except Review requires an exported run.

The review pages have no sidebar and no workflow switch: return to the home page to open a different workflow. Each workflow runs in its own browser tab with its own SSE connection and pipeline state.

### DAG visualization

The UI DAG is generated from actual Dagster asset definitions by `ops/scripts/generate_dag_topology.py` using the Graphviz `dot` engine for zero-crossing hierarchical layout. It is never hand-edited. Nodes show real-time step status with breathing animation for running steps. Hovering shows stage, duration, and row counts. Clicking opens a detail panel with full metadata and Dagster links.

### AI assistant

The assistant is a chat interface for questions about a pipeline run. It uses Claude and sends it the context of the run: steps, issues, lineage and data summaries. Conversations are stored per user, by run and pipeline. Responses are streamed, and their token count and cost are tracked.

## Infrastructure

### Docker services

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

### Development

The services mount the repository, so a change to the Python code is picked up when the service restarts. A change to the UI needs its image rebuilt.

```bash
docker compose restart api-security-shareholder
make ui-rebuild
make logs
```

The checks are the ones CI runs. The UI checks need Node 20 or later and pnpm 10, the version pinned in `package.json`.

```bash
make lint
make typecheck
make test
make format
```

After a change to a `workflow.yaml`, compile the manifests again and commit the generated files with it:

```bash
make sync-config
```

Migrations are plain SQL files under `db/migrations/control/` and `db/migrations/workflow/`, applied in order by `ops/scripts/manage_db.py`, which records each file with its checksum. `make db-init` applies the files that are new. An empty workflow database first receives the legacy set in `db/migrations/`.

Multi-user testing: open multiple browser windows or private sessions against the same local stack. Each tab gets a unique session ID for SSE filtering and cell lock isolation.

## Project structure

```
dagflow/
  config.json                              # Compiled workflow registry (do not edit)
  docker-compose.yml                       # Shared services
  docker-compose.override.yml              # Per-workflow services (generated)
  Makefile                                 # up, db-init, lint, test, sync-config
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
      warehouse.py                         # SQL Server WarehouseClient (SCD2, audit)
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
        WarehouseTab.tsx                   # SQL Server warehouse explorer (6 views)
        review/ApprovalPanel.tsx           # Approval cards with approve/reject buttons
      api.ts                               # API client
      generated/dag_topology.json          # Auto-generated DAG (do not edit)
  packages/
    pipeline-framework/                    # Workflow manifest model, shared pipeline utilities, calendars
    source-adapters/                       # WorkflowConnector protocol + registry
    shared-types/                          # TypeScript type definitions
  db/migrations/                           # Postgres migrations (control/ + workflow/ subdirs)
  db/warehouse/                            # SQL Server warehouse DDL
  ops/scripts/                             # Manifest compiler, migration runner, warehouse initialisation, DAG generator
  infra/terraform/                         # Terraform modules and environments
  docs/screenshots/                        # The screenshots of this page
```

## Design principles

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
11. **Approvals gate and can be rejected:** edits on configured columns and the export require approval by another reviewer; rejection reverts the change; pending cells are frozen
12. **dbt models are flat:** CTEs within models, no staging layers, no cross-domain refs
13. **The DAG is generated:** introspected from Dagster definitions, never hand-edited
14. **Errors are never silent:** structured error responses with severity, displayed to users via colored banners

## Licence and author

Dagflow is published under the [Apache 2.0 licence](LICENSE). You may use, change and redistribute it, companies included, as long as you keep the copyright notice and the [NOTICE](NOTICE) file. The software comes without warranty.

Designed and developed by [PERINGER](https://peringer.ch), IT services in French-speaking Switzerland: data platforms, AI and custom software.
