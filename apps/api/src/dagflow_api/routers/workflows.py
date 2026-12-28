from __future__ import annotations

from dagflow_dagster.workflow_config import load_config
from fastapi import APIRouter

router = APIRouter(prefix="/workflows", tags=["workflows"])


@router.get("")
def list_workflows() -> list[dict]:
    cfg = load_config()
    result: list[dict] = []
    for wf in cfg.get("workflows", []):
        dataset_codes = [ds["dataset_code"] for ds in wf.get("datasets", [])]
        display_label = wf.get("display_label") or wf["name"].replace("_", " ").title()
        result.append(
            {
                "workflow_key": wf["name"],
                "display_label": display_label,
                "calendar_code": wf.get("calendar_code", ""),
                "pipeline_codes": [wf["name"]],
                "dataset_codes": dataset_codes,
                "ui_tabs": wf.get(
                    "ui_tabs",
                    [
                        "pipeline",
                        "swagger",
                        "datasets",
                        "review",
                        "queries",
                        "audit",
                        "observability",
                        "ai",
                    ],
                ),
                "ui_tabs_require_export": wf.get(
                    "ui_tabs_require_export",
                    [
                        "queries",
                        "audit",
                        "observability",
                        "ai",
                    ],
                ),
            }
        )
    return result
