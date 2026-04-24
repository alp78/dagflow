from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime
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


def _format_run_context(context: dict[str, Any]) -> str:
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
        pending = sum(iss.get("count", 0) for iss in issues if iss.get("issue_status") == "pending_correction")
        corrected = sum(iss.get("count", 0) for iss in issues if iss.get("issue_status") == "corrected")
        parts.append(
            f"## Data Quality Issues (total: {total}, pending: {pending}, corrected: {corrected})\n"
            + "\n".join(issue_lines)
        )

    issue_entities = context.get("issue_entities", [])
    if issue_entities:
        entity_lines = [
            f"- {e.get('entity_name', '?')} ({e.get('entity_detail', '?')}): "
            f"{e.get('issue_code', '?')} [{e.get('issue_status', '?')}] — {e.get('issue_message', '')}"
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
            f"- {m.get('asset_name', '?')}/{m.get('metric_name', '?')}: {m.get('row_count', '?')} rows"
            for m in metrics
        ]
        parts.append("## Asset Metrics\n" + "\n".join(met_lines))

    pipeline_code = context.get("pipeline_code")
    dataset_labels: dict[str, str] = {}
    if pipeline_code:
        try:
            from dagflow_dagster.workflow_config import datasets_for_pipeline
            for ds in datasets_for_pipeline(pipeline_code):
                dc = ds["dataset_code"]
                tbl = ds.get("review_table", dc)
                dataset_labels[dc] = f"all rows from {tbl}"
        except Exception:
            pass

    securities = context.get("securities", [])
    if securities:
        def _num(v: Any) -> str:
            if v is None:
                return "null"
            if isinstance(v, float):
                return f"{v:,.4f}" if abs(v) < 1 else f"{v:,.2f}"
            return f"{v:,}" if isinstance(v, int) else str(v)
        sec_label = dataset_labels.get("security_master", "all rows from review.security_master_daily")
        # TODO: derive column headers from context_columns config
        parts.append(f"## Securities Data ({sec_label})")
        parts.append("| Ticker | Issuer | Exchange | Shares Outstanding | Free Float % | Investability | Free Float Shares | Investable Shares | Materiality Score | Status | Edits |")
        parts.append("|--------|--------|----------|-------------------|-------------|--------------|------------------|------------------|------------------|--------|-------|")
        for s in securities:
            parts.append(
                f"| {s.get('ticker', '?')} | {s.get('issuer_name', '?')} | {s.get('exchange', '?')} | "
                f"{_num(s.get('shares_outstanding_raw'))} | {_num(s.get('free_float_pct_raw'))} | "
                f"{_num(s.get('investability_factor_raw'))} | {_num(s.get('free_float_shares'))} | "
                f"{_num(s.get('investable_shares'))} | {_num(s.get('review_materiality_score'))} | "
                f"{s.get('approval_state', '?')} | {s.get('manual_edit_count', 0)} |"
            )

    holdings = context.get("holdings_summary", [])
    if holdings:
        hold_label = dataset_labels.get("shareholder_holdings", "per security, from review.shareholder_holdings_daily")
        # TODO: derive column headers from context_columns config
        parts.append(f"## Holdings Summary ({hold_label})")
        parts.append("| Ticker | # Holders | Total Shares Held | Total Market Value | Avg % Outstanding |")
        parts.append("|--------|-----------|------------------|-------------------|------------------|")
        for h in holdings:
            parts.append(
                f"| {h.get('ticker', '?')} | {h.get('holder_count', 0)} | "
                f"{h.get('total_shares_held', 0):,.0f} | {h.get('total_market_value', 0):,.0f} | "
                f"{float(h.get('avg_pct_outstanding', 0) or 0):.4f} |"
            )

    return "\n\n".join(parts)


def ask_run(
    run_context: dict[str, Any],
    question: str,
    model: str = "claude-sonnet-4-6",
) -> dict[str, Any]:
    api_key = os.environ.get("ANTHROPIC_API_KEY", "")
    if not api_key:
        return {
            "answer": "AI Q&A is not available — ANTHROPIC_API_KEY is not configured.",
            "model": None,
            "context_steps_used": 0,
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        }

    try:
        import anthropic
    except ImportError:
        return {
            "answer": "AI Q&A is not available — anthropic package is not installed.",
            "model": None,
            "context_steps_used": 0,
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        }

    formatted_context = _format_run_context(run_context)
    steps_used = len(run_context.get("steps", []))

    user_message = f"## Run Context\n\n{formatted_context}\n\n## Question\n\n{question}"

    try:
        client = anthropic.Anthropic(api_key=api_key)
        response = client.messages.create(
            model=model,
            max_tokens=1024,
            system=SYSTEM_PROMPT,
            messages=[{"role": "user", "content": user_message}],
        )
        answer = response.content[0].text.strip()
    except Exception as exc:
        logger.warning("AI Q&A failed: %s", exc, exc_info=True)
        answer = f"AI Q&A failed: {exc}"

    return {
        "answer": answer,
        "model": model,
        "context_steps_used": steps_used,
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
