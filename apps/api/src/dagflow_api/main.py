from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import date

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from dagflow_api.config import get_settings
from dagflow_api.db import Database
from dagflow_api.routers import (
    audit,
    dashboard,
    failures,
    health,
    lineage,
    pipelines,
    queries,
    review,
    workbench,
    workflow,
)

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
    import asyncio
    from dagflow_api.events import set_loop
    set_loop(asyncio.get_running_loop())

    settings = get_settings()
    app.state.database = Database(settings.database_url)
    _seed_calendars(settings.direct_database_url)
    yield
    app.state.database.close()


app = FastAPI(
    title="Dagflow API",
    version="0.1.0",
    description="Typed backend for Dagflow review, workflow, lineage, and observability actions.",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(health.router)
app.include_router(pipelines.router)
app.include_router(audit.router)
app.include_router(review.router)
app.include_router(workflow.router)
app.include_router(dashboard.router)
app.include_router(failures.router)
app.include_router(lineage.router)
app.include_router(queries.router)
app.include_router(workbench.router)
