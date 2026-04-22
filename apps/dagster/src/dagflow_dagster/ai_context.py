from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

logger = logging.getLogger("dagflow.ai_context")


@dataclass(frozen=True)
class PriorContext:
    step_key: str
    step_label: str
    narrative: str


def fetch_prior_contexts(run_id: UUID, db_url: str) -> list[PriorContext]:
    import psycopg

    query = """
    SELECT step_key, step_label,
           metadata -> 'ai_context' ->> 'narrative' AS narrative
    FROM observability.pipeline_step_runs
    WHERE run_id = %s
      AND metadata -> 'ai_context' ->> 'narrative' IS NOT NULL
    ORDER BY sort_order
    """
    try:
        with psycopg.connect(db_url) as conn:
            with conn.cursor() as cur:
                cur.execute(query, (run_id,))
                rows = cur.fetchall()
        return [PriorContext(str(r[0]), str(r[1]), str(r[2])) for r in rows]
    except Exception:
        logger.warning("Failed to fetch prior contexts for run %s", run_id, exc_info=True)
        return []


def read_dbt_model_sql(workflow_path: str, model_names: list[str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "config.json"
        if candidate.exists():
            models_dir = parent / workflow_path / "dbt" / "models"
            for name in model_names:
                path = models_dir / f"{name}.sql"
                if path.exists():
                    result[name] = path.read_text(encoding="utf-8")
            break
    return result


def _build_prompt(
    step_label: str,
    step_narrative_purpose: str,
    step_narrative_significance: str,
    step_metadata: dict[str, Any],
    prior_contexts: list[PriorContext],
    business_context_parts: list[str],
) -> tuple[str, str]:
    system = (
        "You are a data pipeline context narrator for Dagflow, a platform that "
        "ingests SEC EDGAR financial data (company tickers, XBRL facts, 13-F "
        "institutional holdings filings), transforms it through dbt models that "
        "derive investability metrics, publishes it for human analyst review with "
        "automated data quality checks, and exports approved data as Parquet bundles.\n\n"
        "Generate a concise, factual narrative for the pipeline step described below. "
        "Focus on:\n"
        "- What data was processed, how many rows, from which sources\n"
        "- Key business logic applied — name specific formulas, thresholds, and "
        "heuristics (e.g., free_float_pct formula, 15% anomaly threshold, filer "
        "deduplication strategy)\n"
        "- Data quality observations — issue counts by category, what the issues mean "
        "for downstream consumers\n"
        "- What was included or excluded and why (approval gates, column drops, "
        "derived-source relationships)\n\n"
        "Write 2-4 sentences. Use specific numbers from the step results. "
        "Explain WHY business logic exists, not just what it does — e.g., "
        "'holdings_exceed_outstanding typically indicates multi-class share structure "
        "where SEC XBRL reports the wrong share class.' "
        "Reference prior step context to build a coherent narrative chain across "
        "the full pipeline run."
    )

    filtered_meta = {
        k: v for k, v in step_metadata.items()
        if k != "ai_context" and v is not None
    }
    meta_text = json.dumps(filtered_meta, indent=2, default=str)

    if prior_contexts:
        prior_parts = [
            f"{i + 1}. [{ctx.step_label}] {ctx.narrative}"
            for i, ctx in enumerate(prior_contexts)
        ]
        prior_section = "## Prior Pipeline Context\n" + "\n\n".join(prior_parts)
    else:
        prior_section = "## Prior Pipeline Context\n(This is the first step — no prior context.)"

    biz_section = ""
    if business_context_parts:
        biz_section = "## Additional Business Context\n" + "\n\n".join(business_context_parts)

    user = (
        f"## Pipeline Step: {step_label}\n"
        f"Purpose: {step_narrative_purpose}\n"
        f"Significance: {step_narrative_significance}\n\n"
        f"## Step Results\n{meta_text}\n\n"
        f"{prior_section}\n\n"
        f"{biz_section}\n\n"
        "Generate a concise business context narrative for this step."
    ).strip()

    return system, user


def generate_step_context(
    client: Any,
    *,
    step_key: str,
    step_label: str,
    step_narrative_purpose: str,
    step_narrative_significance: str,
    step_metadata: dict[str, Any],
    prior_contexts: list[PriorContext],
    business_context_parts: list[str],
    model: str = "claude-sonnet-4-6",
) -> dict[str, Any]:
    system, user = _build_prompt(
        step_label,
        step_narrative_purpose,
        step_narrative_significance,
        step_metadata,
        prior_contexts,
        business_context_parts,
    )
    response = client.messages.create(
        model=model,
        max_tokens=512,
        system=system,
        messages=[{"role": "user", "content": user}],
    )
    narrative = response.content[0].text.strip()
    return {
        "narrative": narrative,
        "model": model,
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
