from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import date

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

from dagflow_api.config import get_settings
from dagflow_api.db import Database
from dagflow_api.errors import register_exception_handlers
from dagflow_api.routers import (
    ai,
    approvals,
    audit,
    datasets,
    failures,
    health,
    lineage,
    pipelines,
    queries,
    review,
    warehouse,
    workbench,
    workflow,
    workflows,
)
from dagflow_api.routers import auth as auth_router

logger = logging.getLogger(__name__)

CALENDAR_YEAR_SPAN = 5


def _seed_calendars(dsn: str) -> None:
    from dagflow_pipeline_framework.calendars import populate_calendar

    today = date.today()
    start = date(today.year - CALENDAR_YEAR_SPAN, 1, 1)
    end = date(today.year, 12, 31)

    import json
    from pathlib import Path

    config = json.loads((Path(__file__).resolve().parents[4] / "config.json").read_text())
    codes: set[str] = set()
    for wf in config.get("workflows", []):
        cc = wf.get("calendar_code")
        if cc:
            codes.add(cc)

    for code in sorted(codes):
        try:
            n = populate_calendar(dsn, code, start, end)
            logger.info("Seeded calendar %s: %d days (%s to %s)", code, n, start, end)
        except Exception:
            logger.exception("Failed to seed calendar %s", code)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    from dagflow_api.events import initialize_bus, shutdown_bus

    settings = get_settings()
    workflow_urls = settings.parsed_workflow_urls()
    wf_url = next(iter(workflow_urls.values()))
    app.state.database = Database(wf_url)

    from dagflow_api.db import DatabaseRegistry

    app.state.db_registry = DatabaseRegistry(
        control_url=settings.control_database_url,
        workflow_urls=workflow_urls,
        control_direct_url=settings.control_direct_database_url,
    )

    _seed_calendars(settings.control_direct_database_url)

    await initialize_bus(
        control_db=app.state.db_registry.control,
        direct_dsn=settings.control_direct_database_url,
    )

    from dagflow_api.auth.provider_factory import get_auth_provider

    app.state.auth_provider = get_auth_provider(settings, app.state.db_registry.control)

    from dagflow_api.auth.session_store import SessionStore

    store = SessionStore(app.state.db_registry.control, session_days=settings.auth_session_days)
    purged = store.purge_expired_sessions()
    if purged:
        logger.info("Purged %d expired auth sessions", purged)

    yield

    await shutdown_bus()
    app.state.database.close()
    app.state.db_registry.close()


app = FastAPI(
    title="Dagflow API",
    version="0.1.0",
    description="Typed backend for Dagflow review, workflow, lineage, and observability actions.",
    lifespan=lifespan,
    docs_url=None,
)

register_exception_handlers(app)


@app.get("/docs", include_in_schema=False)
async def custom_swagger_ui() -> HTMLResponse:
    return HTMLResponse("""<!DOCTYPE html><html><head>
<title>Dagflow API — Swagger</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css">
<style>
body{background:#1a1d24!important;color:#e8eaed!important;margin:0}
.swagger-ui{background:#1a1d24;color:#e8eaed}
.swagger-ui .topbar{display:none}
.swagger-ui .info .title{color:#e8eaed}
.swagger-ui .info .description,.swagger-ui .renderedMarkdown p{color:#a3a8b2}
.swagger-ui .scheme-container{background:#232730;border-color:#333842;box-shadow:none}
.swagger-ui .opblock-tag{color:#e8eaed!important;border-color:#333842}
.swagger-ui .opblock-tag:hover{background:#2a2e38}
.swagger-ui .opblock{border-color:#333842;background:#232730}
.swagger-ui .opblock .opblock-summary{border-color:#333842}
.swagger-ui .opblock .opblock-summary-description,.swagger-ui .opblock .opblock-summary-path{color:#a3a8b2}
.swagger-ui .opblock .opblock-section-header{background:#2a2e38;border-color:#333842}
.swagger-ui .opblock .opblock-section-header h4,.swagger-ui .opblock .opblock-section-header label{color:#e8eaed}
.swagger-ui .opblock-body pre{background:#1e2129!important;color:#e8eaed}
.swagger-ui .opblock-body pre span{color:#e8eaed!important}
.swagger-ui .opblock.opblock-get{border-color:#4f8ff7;background:rgba(79,143,247,.08)}
.swagger-ui .opblock.opblock-get .opblock-summary{border-color:#4f8ff7}
.swagger-ui .opblock.opblock-post{border-color:#3ecf7a;background:rgba(62,207,122,.08)}
.swagger-ui .opblock.opblock-post .opblock-summary{border-color:#3ecf7a}
.swagger-ui .opblock.opblock-delete{border-color:#ef6b6b;background:rgba(239,107,107,.08)}
.swagger-ui .opblock.opblock-delete .opblock-summary{border-color:#ef6b6b}
.swagger-ui .opblock.opblock-put{border-color:#e8a23e;background:rgba(232,162,62,.08)}
.swagger-ui .opblock.opblock-put .opblock-summary{border-color:#e8a23e}
.swagger-ui table thead tr td,.swagger-ui table thead tr th{color:#a3a8b2;border-color:#333842}
.swagger-ui table tbody tr td{color:#e8eaed;border-color:#333842}
.swagger-ui .model-box,.swagger-ui .model-container{background:#232730!important;border-color:#333842!important}
.swagger-ui .model,.swagger-ui .model-title{color:#e8eaed}
.swagger-ui section.models{border-color:#333842}
.swagger-ui section.models h4{color:#e8eaed}
.swagger-ui .parameter__name{color:#e8eaed}
.swagger-ui .parameter__type,.swagger-ui .response-col_description{color:#a3a8b2}
.swagger-ui .parameter__in,.swagger-ui .prop-format{color:#7a7f8a}
.swagger-ui .response-col_status{color:#e8eaed}
.swagger-ui .responses-inner{background:transparent}
.swagger-ui .btn{border-color:#444a56;color:#a3a8b2}
.swagger-ui .btn:hover{background:#2a2e38}
.swagger-ui select{background:#1e2129;color:#e8eaed;border-color:#333842}
.swagger-ui input[type=text],.swagger-ui textarea{background:#1e2129;color:#e8eaed;border-color:#333842}
.swagger-ui .loading-container{background:#1a1d24}
.swagger-ui .filter .operation-filter-input{background:#1e2129;color:#e8eaed;border-color:#333842}
.swagger-ui .prop-type{color:#4f8ff7}
.swagger-ui .response-control-media-type__accept-message{color:#a3a8b2}
.swagger-ui .markdown p,.swagger-ui .markdown li{color:#a3a8b2}
.swagger-ui .expand-methods svg,.swagger-ui .expand-operation svg{fill:#a3a8b2}
.swagger-ui section.models{background:#232730!important;border-color:#333842!important;border-radius:6px}
.swagger-ui section.models h4{color:#e8eaed!important;border-color:#333842!important}
.swagger-ui section.models h4 span{color:#e8eaed!important}
.swagger-ui section.models h4 svg{fill:#a3a8b2!important}
.swagger-ui .model-container{background:#2a2e38!important;border:1px solid #3a3f4a!important;border-radius:4px!important;margin:6px 0!important;padding:8px 12px!important}
.swagger-ui .model-box{background:transparent!important}
.swagger-ui .model{color:#eef0f4!important}
.swagger-ui .model .property{color:#f5f6f8!important}
.swagger-ui .model .property.primitive{color:#7ab4ff!important}
.swagger-ui .prop-type{color:#7ab4ff!important}
.swagger-ui .prop-format{color:#8b8fa8!important}
.swagger-ui .model .star{color:#ef6b6b!important}
.swagger-ui .model-title{background:transparent!important}
.swagger-ui .model-title__text{color:#7ab4ff!important;font-weight:600!important;background:transparent!important}
.swagger-ui .model-toggle::after{background:transparent!important}
.swagger-ui .model-toggle{background:transparent!important}
.swagger-ui svg.arrow{fill:#a3a8b2!important}
.swagger-ui button.model-box-control{background:transparent!important;border:none!important}
.swagger-ui .model-box-control svg{fill:#a3a8b2!important}
.swagger-ui .model-box-control:hover svg{fill:#e8eaed!important}
.swagger-ui .brace-open,.swagger-ui .brace-close{color:#8b8fa8!important}
.swagger-ui .model-hint{color:#8b8fa8!important;background:transparent!important}
.swagger-ui .inner-object{border-left:1px solid #444a56!important}
.swagger-ui .response-col_links{color:#a3a8b2}
.swagger-ui .tab li{color:#a3a8b2!important;border-color:#333842!important}
.swagger-ui .tab li.active{color:#e8eaed!important}
.swagger-ui .opblock-description-wrapper,.swagger-ui .opblock-external-docs-wrapper,
.swagger-ui .opblock-title_normal{color:#a3a8b2}
.swagger-ui .copy-to-clipboard{background:#2a2e38!important;border-color:#333842!important}
.swagger-ui .copy-to-clipboard button{background:transparent!important}
.swagger-ui .download-contents{color:#4f8ff7!important;background:transparent!important}
.swagger-ui .microlight{background:#1e2129!important;color:#e8eaed!important}
.swagger-ui .highlight-code .microlight code{color:#e8eaed!important}
.swagger-ui .example,.swagger-ui .examples-select{background:#1e2129!important;color:#e8eaed!important}
.swagger-ui .json-schema-2-txt,.swagger-ui .renderedMarkdown code{background:#2a2e38!important;color:#e8eaed!important}
.swagger-ui svg:not(.arrow){fill:#a3a8b2!important}
.swagger-ui section.models span,.swagger-ui section.models button{background:transparent!important;color:#eef0f4!important}
.swagger-ui section.models .model-toggle:not(.collapsed){background:transparent!important}
.swagger-ui section.models .pointer span{background:transparent!important}
.swagger-ui section.models span.model-title__text{color:#f5f6f8!important;font-size:14px!important}
.swagger-ui section.models .prop-type{color:#7ab4ff!important}
.swagger-ui section.models .prop-enum{color:#e8a23e!important;background:#2a2e38!important;border:1px solid #444a56!important;border-radius:3px!important}
</style>
</head><body>
<div id="swagger-ui"></div>
<script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
<script>
SwaggerUIBundle({url:'/openapi.json',dom_id:'#swagger-ui',presets:[SwaggerUIBundle.presets.apis,SwaggerUIBundle.SwaggerUIStandalonePreset],layout:'BaseLayout',deepLinking:true,filter:true,syntaxHighlight:{theme:'monokai'},docExpansion:'list'});
function fixColors(){
  document.querySelectorAll('.model-title__text').forEach(function(el){el.style.cssText='color:#f0f1f3;font-weight:600;background:transparent';});
  document.querySelectorAll('.model .property').forEach(function(el){el.style.color='#f0f1f3';});
  document.querySelectorAll('.model span').forEach(function(el){if(!el.classList.contains('prop-type')&&!el.classList.contains('prop-format'))el.style.background='transparent';});
  document.querySelectorAll('.prop-type').forEach(function(el){el.style.color='#7ab4ff';});
  document.querySelectorAll('.model-toggle--collapse svg, .model-toggle svg, .expand-operation svg, .expand-methods svg').forEach(function(el){el.style.fill='#a3a8b2';});
  document.querySelectorAll('.model-box-control').forEach(function(el){el.style.background='transparent';el.style.border='none';});
}
new MutationObserver(fixColors).observe(document.getElementById('swagger-ui'),{childList:true,subtree:true});
setInterval(fixColors,1000);
</script>
</body></html>""")  # noqa: E501  minified Swagger styles and script


_settings = get_settings()
_origins = [o.strip() for o in _settings.allowed_origins.split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(health.router)
app.include_router(approvals.router)
app.include_router(ai.router)
app.include_router(pipelines.router)
app.include_router(audit.router)
app.include_router(review.router)
app.include_router(workflow.router)
app.include_router(datasets.router)
app.include_router(failures.router)
app.include_router(lineage.router)
app.include_router(queries.router)
app.include_router(workbench.router)
app.include_router(workflows.router)
app.include_router(warehouse.router)
app.include_router(auth_router.router)
