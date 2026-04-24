"""Generic workflow configuration loader.

Reads config.json and provides lookup helpers so pipeline code never
hardcodes workflow-specific table names, dataset codes, or source names.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any


def _find_config() -> Path:
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "config.json"
        if candidate.exists():
            return candidate
    raise FileNotFoundError("config.json not found in any parent directory")


@lru_cache(maxsize=1)
def load_config() -> dict[str, Any]:
    return json.loads(_find_config().read_text())


@lru_cache(maxsize=1)
def _workflow_index() -> dict[str, dict[str, Any]]:
    return {wf["name"]: wf for wf in load_config()["workflows"]}


@lru_cache(maxsize=1)
def _dataset_index() -> dict[str, dict[str, Any]]:
    index: dict[str, dict[str, Any]] = {}
    for wf in load_config()["workflows"]:
        for ds in wf.get("datasets", []):
            ds_copy = dict(ds)
            ds_copy["pipeline_code"] = wf["name"]
            index[ds["dataset_code"]] = ds_copy
    return index


@lru_cache(maxsize=1)
def _source_index() -> dict[str, dict[str, Any]]:
    index: dict[str, dict[str, Any]] = {}
    for wf in load_config()["workflows"]:
        for src in wf.get("sources", []):
            src_copy = dict(src)
            src_copy["pipeline_code"] = wf["name"]
            index[src["source_name"]] = src_copy
    return index


def get_workflow(pipeline_code: str) -> dict[str, Any]:
    return _workflow_index()[pipeline_code]


def get_dataset(dataset_code: str) -> dict[str, Any]:
    return _dataset_index()[dataset_code]


def get_source(source_name: str) -> dict[str, Any]:
    return _source_index()[source_name]


def resolve_pipeline_code(code: str) -> str:
    """Resolve a dataset_code or pipeline_code to the canonical pipeline_code."""
    if code in _workflow_index():
        return code
    ds = _dataset_index().get(code)
    if ds:
        return ds["pipeline_code"]
    return code


def datasets_for_pipeline(pipeline_code: str) -> list[dict[str, Any]]:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        return []
    return wf.get("datasets", [])


def sources_for_pipeline(pipeline_code: str) -> list[dict[str, Any]]:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        return []
    return wf.get("sources", [])


def review_table_for_dataset(dataset_code: str) -> str:
    ds = _dataset_index().get(dataset_code)
    if not ds:
        raise KeyError(f"Unknown dataset_code: {dataset_code}")
    return ds["review_table"]


def mart_table_for_dataset(dataset_code: str) -> str:
    ds = _dataset_index().get(dataset_code)
    if not ds:
        raise KeyError(f"Unknown dataset_code: {dataset_code}")
    return ds["mart_table"]


def review_order_for_dataset(dataset_code: str) -> str:
    ds = _dataset_index().get(dataset_code)
    if not ds:
        return "review_row_id"
    return ds.get("review_order_by", "review_row_id")


def workspace_relations_for_pipeline(pipeline_code: str) -> list[str]:
    """All DB relations to truncate/vacuum when clearing a pipeline workspace."""
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        return []
    relations: list[str] = []
    for ds in wf.get("datasets", []):
        relations.append(ds["review_table"])
        relations.append(ds["mart_table"])
        relations.extend(ds.get("raw_tables", []))
        relations.extend(ds.get("export_tables", []))
    relations.extend(wf.get("extra_workspace_relations", []))
    return list(dict.fromkeys(relations))  # dedupe preserving order


def dataset_codes_for_pipeline(pipeline_code: str) -> list[str]:
    return [ds["dataset_code"] for ds in datasets_for_pipeline(pipeline_code)]


def requires_approval_of(dataset_code: str) -> str | None:
    ds = _dataset_index().get(dataset_code)
    if not ds:
        return None
    return ds.get("requires_approval_of")


def ai_context_config(pipeline_code: str) -> dict[str, Any] | None:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        return None
    cfg = wf.get("ai_context")
    if not cfg or not cfg.get("enabled"):
        return None
    return {"enabled": True, "model": cfg.get("model", "claude-sonnet-4-6")}


def source_descriptor_index() -> dict[str, tuple[str, int]]:
    """Returns {source_name: (adapter_type, adapter_index)} for all workflows."""
    return {
        src["source_name"]: (src["adapter_type"], src["adapter_index"])
        for src in _source_index().values()
    }


def db_name_for_workflow(pipeline_code: str) -> str:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        raise KeyError(f"Unknown pipeline_code: {pipeline_code}")
    return wf.get("db_name", f"dagflow_{pipeline_code}")


def all_pipeline_codes() -> list[str]:
    return [wf["name"] for wf in load_config()["workflows"]]


def export_tables_for_dataset(dataset_code: str) -> list[str]:
    ds = _dataset_index().get(dataset_code)
    if not ds:
        raise KeyError(f"Unknown dataset_code: {dataset_code}")
    return ds.get("export_tables", [])


def pipeline_run_metadata(pipeline_code: str) -> dict[str, Any]:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        return {}
    return dict(wf.get("run_metadata") or {})


def asset_check_specs_for_pipeline(pipeline_code: str) -> dict[str, list[str]]:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        return {}
    return dict(wf.get("asset_check_specs") or {})


def asset_catalog_for_pipeline(pipeline_code: str) -> list[dict[str, Any]]:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        return []
    return list(wf.get("asset_catalog") or [])


@dataclass(frozen=True)
class WorkflowRuntime:
    pipeline_code: str
    dataset_codes: list[str]
    workspace_pipeline_codes: tuple[str, ...]
    relations: dict[str, str]


@lru_cache(maxsize=32)
def get_workflow_runtime(pipeline_code: str) -> WorkflowRuntime:
    wf = _workflow_index().get(pipeline_code)
    if not wf:
        raise KeyError(f"Unknown pipeline_code: {pipeline_code!r}")
    ds_codes = dataset_codes_for_pipeline(pipeline_code)
    workspace = tuple(
        [pipeline_code] + list(wf.get("companion_pipelines") or [])
    )
    relations = {
        pc: ("primary" if pc == pipeline_code else "companion")
        for pc in workspace
    }
    return WorkflowRuntime(
        pipeline_code=pipeline_code,
        dataset_codes=ds_codes,
        workspace_pipeline_codes=workspace,
        relations=relations,
    )
