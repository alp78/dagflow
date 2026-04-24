# Dagflow Codebase Health Audit Report

**Date**: 2026-04-24
**Scope**: Full-stack audit — Python (API + Dagster), React/TypeScript UI, PostgreSQL, dbt, Docker, Terraform/GCP, GitHub Actions, AI layer

---

## Executive Summary

1. **Real API keys committed in `.env`** — Anthropic, OpenFIGI, and Finnhub keys on disk; must be rotated immediately
2. **Arbitrary SQL execution via workbench** — regex blocklist is bypassable; no read-only DB role enforced
3. **All API endpoints accept unauthenticated requests** — `get_current_user` falls back to `"anonymous"`, never returns 401
4. **No DB connection pooling in Dagster** — 30-50 raw `psycopg.connect()` calls per pipeline run
5. **Blocking LLM stream holds threadpool threads** — sync `def` endpoint with synchronous Anthropic streaming
6. **Full AI run context re-sent every conversation turn** — unbounded token billing, no caching
7. **Docker images copy entire monorepo, run as root, bust cache on every build**
8. **Terraform prod/test source `../dev` directly** — dev changes silently affect production infrastructure
9. **No deploy concurrency guard in GitHub Actions** — parallel `terraform apply` possible
10. **Project-wide IAM grants** — `storage.objectAdmin` and `secretmanager.secretAccessor` on all buckets/secrets

---

## 1. Dead Code and Drift

### Critical

| ID | Finding | File | Fix |
|----|---------|------|-----|
| DC-1 | `ask_run()` — complete dead function in AI Q&A module; predates streaming implementation | `run_qa.py:143-190` | Delete function; keep `SYSTEM_PROMPT` and `_format_run_context` |

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| DC-2 | `write_validated_export_csv()` — dead import and dead function from old CSV export path | `assets.py:17`, `asset_helpers.py:~410` | Delete import and function |
| DC-3 | `build_pipeline_sensor()` — no-op stub sensor evaluated every tick, wastes Dagster worker thread | `schedules.py:13-22`, `definitions.py` | Remove from schedules and SENSORS list |
| DC-4 | `run_export_for_run()` — dead function, predates sensor-based export trigger | `runner.py:462-473` | Delete |
| DC-5 | `pipeline_schedulable()` — dead method, superseded by manifest system | `resources.py:187` | Delete |
| DC-6 | `write_export_csv()` + `write_export_bundle()` — dead export wrappers from old per-dataset path | `resources.py:2558` | Delete both |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| DC-7 | `_pipeline_is_current_for_date()` — dead private function | `runner.py:105-113` | Delete |
| DC-8 | `source_descriptor_index()` — no production callers | `workflow_config.py:149` | Delete or move to test helpers |
| DC-9 | `mart_table_for_dataset()`, `db_name_for_workflow()` — test-only functions in production | `workflow_config.py:99,157` | Move to test helpers |
| DC-10 | `Settings.parsed_workflow_direct_urls()` — dead method in API config | `config.py:37` | Delete |
| DC-11 | `get_adapters()` — dead export in source-adapters | `registry.py:14` | Delete |
| DC-12 | Redundant late import of `export_rows_check` inside function body | `assets.py:~478` | Remove duplicate import |
| DC-13 | `sortRows()` in UI — accepts rows, returns them unchanged (no-op) | `utils.ts` | Implement sorting or delete |
| DC-14 | `ManifestPanel` duplicated — `ManifestPanel2` in ObservabilityTab vs `ManifestPanel` in AuditTab | `ObservabilityTab.tsx`, `AuditTab.tsx` | Extract shared component |
| DC-15 | Pointless `useMemo` on constant + empty `useEffect` | `ObservabilityTab.tsx:600-607` | Delete both |

### Low

| ID | Finding | File | Fix |
|----|---------|------|-----|
| DC-16 | `ReviewState` StrEnum — defined, exported, never used | `contracts.py:11` | Wire in or remove |
| DC-17 | Duplicate `LOCK_TTL_SECONDS = 300` in two files | `events.py`, `locks.py` | Single source, import |
| DC-18 | `PipelineToggleRequest.changed_by` — dead request field | `schemas.py` | Remove field |
| DC-19 | Hardcoded `default="security_shareholder"` in audit router query params | `audit.py` | Use empty default or config lookup |
| DC-20 | `PIPELINE_CODE` unused import in ESG stub with `# noqa` | `esg definitions.py:4` | Remove when ESG is wired up |
| DC-21 | Duplicate issue status constants in `resources.py` vs `issue_status.py` | `resources.py:17-20` | Document intentional duplication |

---

## 2. Performance Issues

### Critical

| ID | Finding | File | Fix |
|----|---------|------|-----|
| PF-1 | No DB connection pooling in Dagster — 30-50 raw `psycopg.connect()` per pipeline run | `resources.py` (throughout) | Add `psycopg_pool.ConnectionPool` in `setup_for_execution()` |
| PF-2 | Blocking LLM stream holds sync threadpool thread for 30-60s+ | `routers/ai.py` | Convert to `async def` with `AsyncAnthropic` |

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| PF-3 | Unbounded `fetchall()` in export — hundreds of thousands of rows loaded into memory | `resources.py:~1931-2070` | Use server-side cursor + streaming Parquet write |
| PF-4 | UNION ALL double-executed for count + data in audit page | `repository.py:~1713-1933` | Use `count(*) OVER()` window function |
| PF-5 | Correlated subquery per review table per change_log row in audit CASE | `repository.py:~1686-1700` | Replace with LEFT JOINs + COALESCE |
| PF-6 | Correlated subquery per column per created row | `repository.py:~1634-1683` | Use CTE with conditional aggregation |
| PF-7 | N+1 `SELECT count(*)` per dbt table in `count_dbt_output_rows()` | `resources.py:~1289-1308` | Single query using `pg_stat_user_tables` |
| PF-8 | New `anthropic.Anthropic()` client per AI request — no HTTP keep-alive reuse | `routers/ai.py` | Module-level singleton client |
| PF-9 | Three sequential pool checkouts in `_attach_child_edited_columns()` | `repository.py:~763-867` | Combine into single query with conditional aggregation |
| PF-10 | Double bootstrap on ReviewWorkbench mount — two concurrent API fetch chains | `ReviewWorkbench.tsx:~1017-1027` | Remove unconditional `useEffect`; rely on `isActive` effect |
| PF-11 | Docker: `COPY . .` before dependency install busts cache on every code change | `apps/api/Dockerfile`, `apps/dagster/Dockerfile` | Copy `pyproject.toml`/`uv.lock` first, then `uv sync`, then `COPY` source |
| PF-12 | Docker: entire monorepo copied into each image — inflated size, broad invalidation | Same Dockerfiles | Multi-stage build; copy only required files |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| PF-13 | Double connection checkout in `assemble_run_context()` | `repository.py:~2036-2040` | Resolve pipeline_code inside main connection block |
| PF-14 | `log_action()` uses two separate pool connections for registry lookup + insert | `repository.py:~331-376` | Single `INSERT...SELECT` CTE |
| PF-15 | `SELECT *` in `list_review_rows()` — fetches unused columns (hashes, blobs) | `repository.py:~749` | Enumerate needed columns explicitly |
| PF-16 | Missing index on `audit.review_data_issues(run_id, issue_status)` | `db/migrations/` | Add partial index |
| PF-17 | `information_schema.columns` queried uncached per dataset per audit page | `repository.py:~1702-1711` | Cache in module-level dict |
| PF-18 | Correlated NOT EXISTS self-join in `get_row_action_counts()` | `repository.py:~2202-2249` | Pre-compute created row_pks in CTE |
| PF-19 | Correlated subquery in `get_workflow_events()` WHERE clause | `repository.py:~2169-2200` | Resolve business_date in CTE |
| PF-20 | Connection pool `max_size=10` undersized for multi-user workbench | `db.py` | Raise to 25-50; add `pool_timeout=10` |
| PF-21 | `computeNodeStatuses()` not memoized in DAG component | `ReviewWorkbench.tsx:~93-247` | Wrap in `useMemo` |
| PF-22 | Per-row Python CSV projection loop for 50k+ rows | `resources.py:~658-662` | Use `psycopg` COPY protocol for bulk insert |
| PF-23 | Single uvicorn worker by default | `apps/api/Dockerfile` | Use gunicorn with uvicorn workers |
| PF-24 | Double `getRowActionCounts` API call in AuditTab on run selection | `AuditTab.tsx:~727,748` | Merge into single effect |
| PF-25 | JSONB field extraction per row in `fn_review_data_issues` not indexable | `019_review_workbench_perf.sql` | Store display fields as native columns or add functional index |

---

## 3. Security Issues

### Critical

| ID | Finding | File | Fix |
|----|---------|------|-----|
| SE-1 | **Real API keys in `.env`** — Anthropic (`sk-ant-api03-...`), OpenFIGI, Finnhub keys on disk | `.env:49-51` | **Rotate immediately**; confirm never committed via `git log` |
| SE-2 | **Arbitrary SQL via workbench** — regex blocklist bypassable via comments, `DO` blocks, `COPY` | `repository.py:4482`, `workbench.py:13-41` | Use a dedicated read-only Postgres role; `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` |

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| SE-3 | f-string SQL injection from config-sourced table/column names | `repository.py:1588,1604,2104,2300+` | Use `psycopg.sql.Identifier` for all table/column interpolation |
| SE-4 | All endpoints unauthenticated — `get_current_user` falls back to `"anonymous"` | `dependencies.py:20-37` | Add `require_authenticated_user` dependency returning 401 |
| SE-5 | Local auth: any username, no password, creates session immediately | `auth.py:36`, `local_provider.py:15` | Block `auth_provider=local` when `app_env=production` |
| SE-6 | Session token returned in JSON response body (defeats `httponly` cookie) | `routers/auth.py:57-62` | Remove `token` field from JSON response |
| SE-7 | IDOR: conversation endpoints don't verify ownership | `routers/ai.py:118-132` | Add `current_user` check on conversation operations |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| SE-8 | Default `postgres:postgres` / `minio:minio123` credentials in Settings defaults | `config.py:13-19`, `docker-compose.yml` | Remove password defaults; require explicit setting outside local dev |
| SE-9 | MinIO console exposed on `0.0.0.0:9001` with default credentials | `docker-compose.yml:42-52` | Bind to `127.0.0.1` |
| SE-10 | CORS `allow_methods=["*"]`, `allow_headers=["*"]` | `main.py:220-226` | Restrict to specific methods and headers |
| SE-11 | Swagger UI loaded from CDN without Subresource Integrity | `main.py:109-205` | Add `integrity=` attributes or self-host |
| SE-12 | Postgres (5432) and PgBouncer (6432) exposed on `0.0.0.0` | `docker-compose.yml:10,39` | Bind to `127.0.0.1` |
| SE-13 | Dagster webserver exposed without auth on port 3001 | `docker-compose.yml:111` | Bind to `127.0.0.1` or add auth |
| SE-14 | Docker containers run as root | `apps/api/Dockerfile`, `apps/dagster/Dockerfile` | Add non-root `USER` directive |
| SE-15 | Docker base images not pinned by digest | Dockerfiles, `docker-compose.yml` | Pin with `@sha256:` |
| SE-16 | Prompt injection in AI Q&A — user question concatenated directly with run context | `routers/ai.py:66`, `run_qa.py:170` | Wrap context in XML delimiters; add anti-injection system prompt |
| SE-17 | `storage.objectAdmin` and `secretmanager.secretAccessor` granted project-wide | `main.tf:86-92,115-119` | Scope to specific buckets/secrets |
| SE-18 | Cloud Run `allow_public_access` defaults to `true` | `cloud_run_service/variables.tf:67` | Default to `false` |
| SE-19 | Secret values stored in Terraform state via `secret_data` | `secret_manager/main.tf:15` | Populate secrets outside Terraform |
| SE-20 | DB password in Cloud Run plaintext env vars (not Secret Manager) | `main.tf:15-24` | Use `secret_env` injection |
| SE-21 | Cookie `samesite` configuration issues | `routers/auth.py:64-72` | Use `samesite="strict"` |
| SE-22 | Raw psycopg exceptions propagate as 500s — SQL exposed in error details | `repository.py:1017-1020`, `workbench.py:80-81` | Catch and wrap in HTTPException with sanitized message |

### Low

| ID | Finding | File | Fix |
|----|---------|------|-----|
| SE-23 | Query history in `localStorage` without expiry | `QueriesTab.tsx:24-36` | Use session storage or add maxAge |
| SE-24 | Hardcoded `DAGSTER_PG_URL` with literal credentials | `docker-compose.yml:74` | Use `${POSTGRES_PASSWORD}` variable |
| SE-25 | `pnpm install --no-frozen-lockfile` in CI | `.github/workflows/test.yml:31` | Use `--frozen-lockfile` |
| SE-26 | GitHub Actions pinned by tag, not SHA | `.github/workflows/*.yml` | Pin by commit SHA |
| SE-27 | Audit log `actor` spoofable via `X-Dagflow-User` header | `dependencies.py:34-37` | Prefix unverified identities; fix after SE-4 |
| SE-28 | SHA-256 token hashing without server-side key | `session_store.py:13` | Use HMAC with server secret |
| SE-29 | 30-day sessions with no idle timeout | `config.py:24` | Add 8-hour idle timeout |
| SE-30 | No request body size limits | `main.py` | Add middleware to cap body size |

---

## 4. Bad Patterns, Hacks, and Organic Cruft

### Critical

| ID | Finding | File | Fix |
|----|---------|------|-----|
| BP-1 | Cross-package circular dependency — API imports from Dagster (`dagflow_dagster.workflow_config`) | `run_qa.py:119`, `repository.py:13-28` | Extract `workflow_config` to a shared package |

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| BP-2 | God module: `repository.py` — all DB operations for entire platform in one file | `repository.py` (4500+ lines) | Split into `ChatRepository`, `ReviewRepository`, `AuditRepository`, `WorkflowRepository` |
| BP-3 | God component: `ReviewWorkbench.tsx` — ~1500 lines, 30+ state hooks, 8 responsibilities | `ReviewWorkbench.tsx` | Extract custom hooks: `useReviewSSE`, `useReviewRows`, `useCellLocking`, `useIssues` |
| BP-4 | Business logic in route handlers (model selection, conversation creation, message assembly) | `routers/ai.py:44-66` | Move to service/repository layer |
| BP-5 | Error messages saved as assistant messages — contaminates AI conversation history | `routers/ai.py:101-105` | Don't persist error strings; use SSE error event only |
| BP-6 | Silent `except Exception: pass` in data-fetch path — context silently incomplete | `run_qa.py:137-138` | Log exception; let it propagate |
| BP-7 | Cost calculation hardcoded to Sonnet pricing regardless of actual model used | `routers/ai.py:19-20,91` | Use model-keyed cost lookup dict |
| BP-8 | `_format_run_context` uses private-name convention for a public function | `run_qa.py` | Rename to `format_run_context` |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| BP-9 | Silent exception swallowing in 6+ UI components (`.catch(() => {})`) | `App.tsx`, `ReviewWorkbench.tsx`, `AuditTab.tsx`, `AiTab.tsx`, `ObservabilityTab.tsx` | At minimum `console.error`; show error state in UI |
| BP-10 | SSE stream parsed via manual string splitting — multi-chunk frames can be corrupted | `AiTab.tsx` | Buffer incomplete lines across chunks or use native `EventSource` |
| BP-11 | `step_metadata` serialized in full into AI prompt — unbounded token inflation | `ai_context.py` | Filter to known useful subset before serializing |
| BP-12 | `config.json` manually modified in working tree (should be generated by `make sync-config`) | `config.json` (git status: modified) | Apply changes to `workflow.yaml` and recompile |
| BP-13 | Duplicate calendar widget implementations | `ReviewWorkbench.tsx`, `AuditTab.tsx` | Extract shared component |
| BP-14 | `DATASET_REGISTRY` column lists hardcoded in UI, can drift from server | `constants.ts` | Expose `GET /review/{dataset}/config` endpoint |
| BP-15 | Hardcoded `"us_sec"` calendar code in AuditTab | `AuditTab.tsx:~587` | Read from workflow config |

---

## 5. Maintainability and Structure

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| MT-1 | Untyped row data propagates everywhere: `Record<string, unknown>` | `types.ts`, `shared-types/index.ts` | Define concrete `ReviewRow` interface |
| MT-2 | Missing effect dependencies — stale closures in App.tsx and ReviewWorkbench.tsx | `App.tsx:~155-162`, `ReviewWorkbench.tsx:~1298` | Add missing deps or wrap in `useCallback` |
| MT-3 | `handleTabChange` not memoized — stale closure risk | `App.tsx` | Wrap in `useCallback` |
| MT-4 | Local `DatasetConfig` type conflicts with shared-types `DatasetConfig` | `constants.ts` vs `shared-types/index.ts` | Import and extend from shared-types |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| MT-5 | No error boundaries — unhandled render exception crashes entire app | All tab components | Wrap each tab in `<ErrorBoundary>` |
| MT-6 | `askRunStream` bypasses `request<T>()` helper — auth headers can drift | `api.ts` | Route through same header construction logic |
| MT-7 | Unsafe role cast without runtime validation in AiTab | `AiTab.tsx` | Add runtime guard |
| MT-8 | No abort signal forwarded to stream reader after cancel | `AiTab.tsx` | Break out of read loop after `reader.cancel()` |
| MT-9 | `fetch_prior_contexts` opens new DB connection per call (no pooling) | `ai_context.py` | Accept connection as parameter |
| MT-10 | No validation that Anthropic response has content blocks | `ai_context.py` | Check `response.content` before accessing `[0].text` |

### Low

| ID | Finding | File | Fix |
|----|---------|------|-----|
| MT-11 | DAG nodes have no keyboard support (no `role`, `tabIndex`, `onKeyDown`) | `ReviewWorkbench.tsx` | Add accessibility attributes |

---

## 6. API Endpoint Health

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| AE-1 | `POST /ai/ask`, `POST /ai/conversations/{id}/title` accept raw `dict` — no Pydantic validation | `routers/ai.py:24,138` | Define `AskRequest` and `RenameRequest` Pydantic models |
| AE-2 | No rate limiting anywhere — AI endpoint can exhaust thread pool and Anthropic rate limit | `routers/ai.py:23` | Add per-user throttle (slowapi or custom middleware) |
| AE-3 | No timeout on Anthropic client or SEC EDGAR calls — can hang indefinitely | `routers/ai.py:73`, `workflow.py:177` | Set explicit `timeout=` on clients |
| AE-4 | `/workbench/execute`, `queries/*`, `lineage/*`, most `audit/*` have zero auth dependency | Various routers | Apply `require_authenticated_user` router-level dependency |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| AE-5 | Most endpoints missing `response_model=` — accidental over-serialization risk | Multiple routers | Add response models to all endpoints |
| AE-6 | No idempotency keys on cell-edit, add-row, capture-sources — network retry creates duplicates | `review.py`, `workflow.py` | Add idempotency key header |
| AE-7 | `/health` returns `{"status": "ok"}` unconditionally — no dependency checks | `health.py:8-10` | Check DB, event bus, LLM API reachability |
| AE-8 | Long-running sync handlers (capture, reset) hold threadpool slots for minutes | `workflow.py` | Move to background tasks with polling |

### Low

| ID | Finding | File | Fix |
|----|---------|------|-----|
| AE-9 | Offset-based pagination on audit actions; snapshots default to `limit=5000` | `audit.py`, `review.py` | Consider cursor/keyset pagination |

---

## 7. Database Operation Idempotency

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| DI-1 | Raw table INSERT lacks ON CONFLICT — partial `executemany` failure leaves empty table for run_id | `connector.py:458-463` | Acceptable (wrapped in transaction) but document retry semantics |
| DI-2 | `delete_source_files_for_date` spans two DB connections non-atomically; filesystem delete before DB commit | `resources.py:968-1018` | Restructure: DB deletes first (both in same transaction if possible), filesystem last |
| DI-3 | TOCTOU race on `active_capture_date` — concurrent captures both pass the guard | `workflow.py:186-189` | Use Postgres advisory lock on pipeline code |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| DI-4 | `pipeline_asset_metrics` bare INSERT accumulates duplicates on re-run | `resources.py:1275-1287` | Add `ON CONFLICT (run_id, asset_name, metric_name) DO UPDATE` |
| DI-5 | Lineage written after review snapshot commit — failure leaves stale lineage | `resources.py:3191` | Move lineage write inside transaction |

---

## 8. AI Context Layer

### Critical

| ID | Finding | File | Fix |
|----|---------|------|-----|
| AI-1 | Full run context re-sent on every conversation turn — 10x token billing, context window exhaustion | `routers/ai.py:66` | Send context only on first turn; use `cache_control` breakpoints |
| AI-2 | Prompt injection via unvalidated run context (security names, filer names in prompt) | `run_qa.py`, `routers/ai.py:66` | Wrap context in `<run_context>` XML delimiters; add anti-injection system instruction |

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| AI-3 | Context assembly has no size guard — 10k holdings rows produce massive context | `repository.py` (`assemble_run_context`) | Apply `LIMIT 100` and token count estimate |
| AI-4 | No per-user or per-run token quota — unbounded LLM cost | `routers/ai.py` | Add daily cost ceiling per user ($5 default) |
| AI-5 | `max_tokens=8192` hardcoded regardless of model | `routers/ai.py:79` | Use model capabilities lookup |
| AI-6 | No output schema validation on AI-generated context narratives | `ai_context.py` | Check length + refusal heuristic |
| AI-7 | No prompt caching — system prompt re-billed on every request | `ai_context.py`, `routers/ai.py` | Add `cache_control: {"type": "ephemeral"}` on system block |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| AI-8 | System prompts hardcode SEC EDGAR domain language | `run_qa.py`, `ai_context.py` | Parameterize per workflow |
| AI-9 | No evaluation harness — no way to detect prompt regression or quality drift | n/a | Add test fixtures with mock Anthropic client |
| AI-10 | No caching of repeated identical `assemble_run_context` calls | `repository.py` | Add TTL cache keyed by `run_id` |

---

## 9. Infrastructure (Terraform + GCP)

### Critical

| ID | Finding | File | Fix |
|----|---------|------|-----|
| TF-1 | No `concurrency:` block on `deploy.yml` — parallel `terraform apply` possible | `.github/workflows/deploy.yml` | Add `concurrency: deploy-${{ inputs.environment }}` |

### High

| ID | Finding | File | Fix |
|----|---------|------|-----|
| TF-2 | prod/test `source = "../dev"` — dev changes silently affect prod infra | `envs/prod/main.tf:2`, `envs/test/main.tf:2` | Extract shared module with version constraints |
| TF-3 | `storage.objectAdmin` + `secretmanager.secretAccessor` project-wide | `envs/dev/main.tf:79-120` | Scope to specific buckets/secrets |
| TF-4 | DB password interpolated into Cloud Run plaintext env vars + Terraform state | `envs/dev/main.tf:15-24` | Use Secret Manager `secret_env` |
| TF-5 | Dagster VM has external IP by default; no firewall rules defined | `dagster_vm/variables.tf:38`, `networking/main.tf` | Disable external IP; add explicit firewall rules |
| TF-6 | All GitHub Actions pinned by mutable tag, not SHA | `.github/workflows/*.yml` | Pin by commit SHA |
| TF-7 | Five CI workflows have no `permissions:` block — inherit repo-level write | `lint.yml`, `test.yml`, `build-containers.yml`, etc. | Add `permissions: contents: read` |
| TF-8 | No Docker layer caching in CI builds | `build-push.yml`, `build-containers.yml` | Use `docker buildx` with GitHub Actions cache |

### Medium

| ID | Finding | File | Fix |
|----|---------|------|-----|
| TF-9 | WIF attribute condition allows any branch to impersonate prod SA | `workload_identity_federation/main.tf:20` | Add branch condition for prod pool |
| TF-10 | No `lifecycle { prevent_destroy }` on Cloud SQL, GCS, Artifact Registry | Various modules | Add lifecycle blocks |
| TF-11 | `auto_create_subnetworks = true` with no Private Google Access | `networking/main.tf:4` | Switch to custom-mode VPC with explicit subnets |
| TF-12 | GCS buckets have no lifecycle/retention policies | `gcs_bucket/main.tf` | Add lifecycle rules |
| TF-13 | `disk_autoresize` with no ceiling | `cloud_sql_postgres/main.tf:13` | Set `disk_autoresize_limit` |
| TF-14 | Cloud Run services publicly accessible with no WAF/IAP | `cloud_run_service/main.tf` | Set ingress to internal LB only |
| TF-15 | `required_version >= 1.8.0` — no upper bound | `versions.tf` (all envs) | Pin to `>= 1.9.0, < 2.0.0` |
| TF-16 | State bucket versioning/encryption not managed; all envs share one bucket | `versions.tf` | Separate buckets or per-env IAM |
| TF-17 | No `tsc --noEmit` CI gate despite CLAUDE.md requirement | `.github/workflows/lint.yml` | Add typecheck step |
| TF-18 | No automated dev-to-prod promotion gate | `deploy.yml` | Add GitHub Environment protection rules |
| TF-19 | Mutable `:latest` tag pushed alongside SHA tag | `build-push.yml:53-57` | Stop pushing `:latest` from CI |
| TF-20 | No integration/E2E tests in CI | `test.yml` | Add docker-compose up + API health check |
| TF-21 | VM startup script fetches Docker Compose from `releases/latest` (unpinned) | `dagster_vm/main.tf:12` | Pin version + checksum verify |

### Low

| ID | Finding | File | Fix |
|----|---------|------|-----|
| TF-22 | `.terraform.lock.hcl` gitignored — provider version drift possible | `.gitignore:28` | Commit lock files |
| TF-23 | Most module variables lack `description` | Multiple `variables.tf` | Add descriptions |
| TF-24 | No env-level `outputs.tf` | `envs/*/` | Add outputs for API URL, Cloud SQL connection, etc. |
| TF-25 | `tfvars.example` uses placeholder `my-gcp-project` with no validation | `terraform.tfvars.example` | Add validation block on `project_id` |
| TF-26 | CI migration step lacks `set -euo pipefail` | `deploy.yml` | Add error handling |
| TF-27 | UI dev container re-runs `pnpm install` on every start | `apps/ui-react/Dockerfile` | Remove from CMD; use `--frozen-lockfile` |

---

## 10. Cross-Cutting Observations

**No TODO/FIXME/HACK/XXX markers found** in any Python file — unusually clean.

**No commented-out code blocks** (>2 lines) found in Python.

**dbt models are all `materialized='table'`** — no incremental risk, appropriate for the use case.

**Audit trail is generally well-implemented** — `created_at`, immutability triggers, guard triggers on editable columns, `changed_by` always server-side.

**`config.json` is manually modified** in the working tree (`git status: M`), violating the "never edit directly" rule in CLAUDE.md.

---

## Do Not Touch Without Discussion

These changes alter observable behavior, break run history, or risk data loss:

1. **Dagster asset key renames** — breaks Dagster's run history and materialization tracking
2. **dbt model renames** — breaks downstream SQL functions referencing those table names
3. **Database column renames or drops** — requires coordinated migration + SQL function + dbt model + API + UI changes
4. **Terraform resources that would trigger replacement**: Cloud SQL instance (data loss), GCS buckets (data loss), service accounts (breaks WIF), VPC network (breaks all peering)
5. **`repository.py` split** — the God module refactor (BP-2) is the highest-impact structural change; coordinate with all router files
6. **Authentication enforcement** (SE-4) — adding 401s will break any existing tooling/scripts that call the API without auth
7. **Workbench SQL read-only role** (SE-2) — must test that all legitimate queries still execute; some may use `SET` or session variables
8. **PgBouncer pool mode changes** — `transaction` mode has implications for prepared statements and session state

---

## Prioritized Remediation Plan

### Phase 1: Non-Behavioral Cleanup (Low Risk)
**Scope**: Dead code removal, unused imports, duplicate constants, dead UI components
**Files touched**: `run_qa.py`, `assets.py`, `asset_helpers.py`, `schedules.py`, `runner.py`, `resources.py`, `workflow_config.py`, `config.py`, `registry.py`, `schemas.py`, `definitions.py`, `utils.ts`, `ObservabilityTab.tsx`
**Risk**: None — removing unreachable code
**Rollback**: `git revert`
**Test strategy**: Run existing test suite before and after; verify no import errors

### Phase 2: Security Fixes (High Priority)
**Scope**: Rotate keys, read-only workbench role, auth enforcement, SQL injection fixes, CORS tightening, Docker non-root, port binding, prompt injection defense
**Files touched**: `.env`, `repository.py`, `dependencies.py`, `main.py`, `routers/auth.py`, `routers/ai.py`, `workbench.py`, `docker-compose.yml`, all Dockerfiles
**Risk**: Medium — auth enforcement is **BREAKING** for existing unauthenticated clients
**Rollback**: Feature flag auth enforcement; DB role is additive
**Test strategy**: Auth integration tests; SQL injection test cases; manual workbench SQL testing

### Phase 3: Idempotency and Correctness (High Priority for Financial System)
**Scope**: Cross-DB atomicity fix, TOCTOU race fix, duplicate metric prevention, context-only-on-first-turn, error-not-saved-as-message
**Files touched**: `resources.py`, `workflow.py`, `routers/ai.py`, `run_qa.py`
**Risk**: Low-Medium — behavioral changes in edge cases only
**Rollback**: Per-function revert
**Test strategy**: Unit tests for each fix; manual verification of capture + export flow

### Phase 4: Performance Fixes (Measurable Impact)
**Scope**: Connection pooling, async AI endpoint, Anthropic client singleton, query optimizations (correlated subqueries, double-execute), Docker cache optimization, multi-stage builds
**Files touched**: `resources.py`, `db.py`, `repository.py`, `routers/ai.py`, Dockerfiles
**Risk**: Medium — connection pooling changes affect all DB operations
**Rollback**: Per-change revert; pool size is configuration
**Test strategy**: Before/after timing on audit page, export, pipeline run; Docker build time comparison

### Phase 5: Structural Refactors (Requires Discussion)
**Scope**: `repository.py` split, `ReviewWorkbench.tsx` decomposition, shared component extraction, Terraform module restructure, `workflow_config` shared package extraction
**Files touched**: All router files, all tab components, Terraform env directories
**Risk**: High — touches every service boundary
**Rollback**: Feature branch; phased merge
**Test strategy**: Full test suite; manual UI testing; `terraform plan` on all environments
