from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("dagflow.run_qa")

SYSTEM_PROMPT = (
    "You are a pipeline analyst assistant for the Dagflow platform. You have access to "
    "the complete context from a pipeline run, including step narratives, operational "
    "metadata, data quality issues, and lineage information.\n\n"
    "Answer the user's question using ONLY the context provided. Be specific — reference "
    "exact row counts, step names, issue codes, and formulas from the context. If the "
    "context doesn't contain enough information to answer, say so explicitly.\n\n"
    "Do not speculate beyond what the data shows. If the user asks about a specific "
    "entity (e.g., a ticker), check the lineage and issue data for that entity.\n\n"
    "Format your answer as clear, readable prose. Use bullet points for lists. "
    "When presenting row counts, use the exact numbers from the context — do not "
    "round or estimate. When showing tables, use only columns for which you have "
    "actual data values. Keep answers concise but thorough."
)


def format_run_context(context: dict[str, Any]) -> str:
    parts: list[str] = []

    run = context.get("run")
    if run:
        parts.append(
            f"## Pipeline Run\n"
            f"- Pipeline: {run.get('pipeline_code', '?')}\n"
            f"- Business date: {run.get('business_date', '?')}\n"
            f"- Status: {run.get('status', '?')}\n"
            f"- Started: {run.get('started_at', '?')}\n"
            f"- Ended: {run.get('ended_at', '?')}"
        )

    steps = context.get("steps", [])
    if steps:
        parts.append("## Pipeline Steps (ordered by execution)")
        parts.append("| Step | Group | Status | Duration | Rows |")
        parts.append("|------|-------|--------|----------|------|")
        for s in steps:
            rc = s.get("row_count")
            dur = s.get("duration_seconds")
            dur_str = f"{dur}s" if dur is not None else "—"
            rc_str = f"{rc:,}" if rc is not None else "—"
            parts.append(
                f"| {s.get('step_label', '?')} | {s.get('step_group', '?')} | "
                f"{s.get('status', '?')} | {dur_str} | {rc_str} |"
            )
        narratives = []
        for s in steps:
            meta = s.get("metadata") or {}
            ai = meta.get("ai_context") if isinstance(meta, dict) else None
            if isinstance(ai, dict) and ai.get("narrative"):
                narratives.append(f"**{s.get('step_label', '?')}**: {ai['narrative']}")
        if narratives:
            parts.append("\n### AI-Generated Step Context")
            parts.append("\n".join(f"- {n}" for n in narratives))

    issues = context.get("issues", [])
    if issues:
        issue_lines = [
            f"- {iss.get('issue_code', '?')} [{iss.get('issue_status', '?')}]: "
            f"{iss.get('count', '?')} occurrences — {iss.get('message', '')}"
            for iss in issues
        ]
        total = sum(iss.get("count", 0) for iss in issues if iss.get("issue_status") != "original")
        pending = sum(
            iss.get("count", 0) for iss in issues if iss.get("issue_status") == "pending_correction"
        )
        corrected = sum(
            iss.get("count", 0) for iss in issues if iss.get("issue_status") == "corrected"
        )
        parts.append(
            f"## Data Quality Issues (total: {total}, pending: {pending}, corrected: {corrected})\n"
            + "\n".join(issue_lines)
        )

    issue_entities = context.get("issue_entities", [])
    if issue_entities:
        entity_lines = [
            f"- {e.get('entity_name', '?')} ({e.get('entity_detail', '?')}): "
            f"{e.get('issue_code', '?')} [{e.get('issue_status', '?')}]"
            f" — {e.get('issue_message', '')}"
            for e in issue_entities
        ]
        parts.append("## Affected Entities (per-row issue detail)\n" + "\n".join(entity_lines))

    lineage = context.get("lineage")
    if lineage and lineage.get("total_edges", 0) > 0:
        lin_lines = []
        for s in lineage.get("summary", []):
            lin_lines.append(
                f"- {s.get('dataset_code', '?')}: {s.get('from_table', '?')} → "
                f"{s.get('to_table', '?')} ({s.get('edge_count', '?')} rows)"
            )
        parts.append(f"## Lineage ({lineage['total_edges']} edges)\n" + "\n".join(lin_lines))

    metrics = context.get("metrics", [])
    if metrics:
        met_lines = [
            f"- {m.get('asset_name', '?')}/{m.get('metric_name', '?')}: "
            f"{m.get('row_count', '?')} rows"
            for m in metrics
        ]
        parts.append("## Asset Metrics\n" + "\n".join(met_lines))

    pipeline_code = context.get("pipeline_code")

    def _num(v: Any) -> str:
        if v is None:
            return "null"
        if isinstance(v, float):
            return f"{v:,.4f}" if abs(v) < 1 else f"{v:,.2f}"
        return f"{v:,}" if isinstance(v, int) else str(v)

    dataset_rows = context.get("dataset_rows", {})
    if dataset_rows and pipeline_code:
        try:
            from dagflow_dagster.workflow_config import datasets_for_pipeline

            for ds in datasets_for_pipeline(pipeline_code):
                dc = ds["dataset_code"]
                rows = dataset_rows.get(dc, [])
                if not rows:
                    continue
                ctx_cols = ds.get("context_columns", [])
                if not ctx_cols:
                    ctx_cols = list(rows[0].keys()) if rows else []
                if not ctx_cols:
                    continue
                tbl = ds.get("review_table", dc)
                title = dc.replace("_", " ").title()
                parts.append(f"## {title} (from {tbl})")
                parts.append(
                    "| " + " | ".join(c.replace("_", " ").title() for c in ctx_cols) + " |"
                )
                parts.append("|" + "|".join("------" for _ in ctx_cols) + "|")
                for row in rows:
                    parts.append("| " + " | ".join(_num(row.get(c)) for c in ctx_cols) + " |")
        except Exception:
            pass

    return "\n\n".join(parts)
