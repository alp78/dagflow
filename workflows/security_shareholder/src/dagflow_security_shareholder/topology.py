from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DagsterDbtTranslatorSettings

from dagflow_dagster.dbt_topology import (
    AssetNarrative,
    asset_description,
    asset_metadata,
    raw_asset_key,
)

PIPELINE_CODE = "security_shareholder"

# ── Manual asset narratives (4 unified pipeline steps) ─────────────────────────

MANUAL_ASSET_NARRATIVES: dict[str, AssetNarrative] = {
    "source_capture": AssetNarrative(
        key_name="security_shareholder__source_capture",
        title="Capture sources",
        purpose=(
            "Fetches four source files from SEC EDGAR: (1) company tickers — CIK-to-ticker "
            "mappings with recent holder counts and reported institutional share totals; "
            "(2) company facts — XBRL shares-outstanding figures per CIK; (3) 13-F holdings "
            "— individual filer-security positions with shares held and market value from "
            "recent quarterly filings (configurable lookback window, default 90 days); "
            "(4) 13-F filers — derived from the holdings source, one row per unique filer "
            "with the most recent report period. Ticker resolution uses edgartools first, "
            "then falls back to OpenFIGI and Finnhub for CUSIP-to-ticker mapping."
        ),
        significance=(
            "Anchors the entire pipeline run as immutable landing artifacts. Row counts "
            "and SHA-256 checksums per source file are the primary data quality signals. "
            "The company-facts source filters to the single XBRL fact 'shares_outstanding' — "
            "other SEC facts are intentionally excluded."
        ),
    ),
    "contract_load": AssetNarrative(
        key_name="security_shareholder__contract_load",
        title="Load to raw",
        purpose=(
            "Bulk-inserts all four captured CSV source files into typed Postgres raw tables: "
            "raw.sec_company_tickers, raw.sec_company_facts, raw.holdings_13f, and "
            "raw.holdings_13f_filers. Each row is tagged with run_id and business_date. "
            "The connector's load_source() method owns the INSERT SQL and JSONB wrapping."
        ),
        significance=(
            "Creates the replayable warehouse boundary. These raw tables are the single "
            "source of truth for all downstream dbt transformations — no external API "
            "calls happen after this point."
        ),
    ),
    "review_snapshot": AssetNarrative(
        key_name="security_shareholder__review_snapshot",
        title="Publish review",
        purpose=(
            "Publishes curated mart rows into review.security_master_daily and "
            "review.shareholder_holdings_daily, then scans for data quality issues. "
            "Security checks: missing_ticker, missing_issuer_name, "
            "invalid_shares_outstanding (<=0), holdings_exceed_outstanding (total "
            "institutional holdings > shares outstanding — typically multi-class share "
            "problem), shares_outstanding_anomaly (>15% change vs prior period). "
            "Holding checks: missing_security_identifier, missing_filer_name, "
            "invalid_shares_held (<=0), invalid_market_value (<0)."
        ),
        significance=(
            "This is the human approval boundary. Every issue flagged here requires "
            "analyst review and potential cell-level correction before the dataset can "
            "be exported. The holdings_exceed_outstanding check is the most business-critical "
            "as it often indicates the SEC XBRL data reports the wrong share class."
        ),
    ),
    "csv_export": AssetNarrative(
        key_name="security_shareholder__csv_export",
        title="Write Exports",
        purpose=(
            "Writes the unified export bundle as Parquet files: holdings_enriched "
            "(denormalized holdings joined with security columns), securities (standalone "
            "reference), data_issues (original/corrected pairs for issue corrections), "
            "superseded (original/superseded pairs for non-issue edits), workflow_events, "
            "run_metadata, pipeline_steps, and manifest.json with checksums and row counts."
        ),
        significance=(
            "Delivers the complete reviewed daily dataset as a self-contained bundle. "
            "Only rows with approval_state 'approved' or 'exported' are included. "
            "Override values are baked into the effective columns — the raw vs override "
            "distinction is preserved only in the data_issues and superseded audit files."
        ),
    ),
}

# ── dbt asset narratives (4 flat models) ──────────────────────────────────────

DBT_ASSET_NARRATIVES: dict[tuple[str, str], AssetNarrative] = {
    ("security_shareholder", "securities"): AssetNarrative(
        key_name="security_shareholder__securities",
        title="Securities",
        purpose=(
            "Joins raw.sec_company_tickers (CIK, ticker, issuer_name, exchange, plus "
            "holder_count_recent_window, reported_shares_recent_window, "
            "top_holder_shares_recent_window from source_payload) with "
            "raw.sec_company_facts (filtered to fact_name='shares_outstanding') via CIK. "
            "Derives: free_float_pct = 1 - (reported_institutional_shares / outstanding), "
            "clamped to [0,1] — a heuristic treating all 13-F institutional holders as "
            "non-float. investability_factor = 1 - (top_holder_shares / total_institutional), "
            "clamped to [0,1] — measures ownership concentration risk. "
            "free_float_shares = outstanding * free_float_pct. "
            "investable_shares = outstanding * free_float_pct * investability_factor. "
            "review_materiality_score = investable_shares / 1,000,000 — used to prioritize "
            "review order by investable market significance."
        ),
        significance=(
            "The governed security dimension. All derived metrics are heuristics based on "
            "13-F institutional filings, not definitive float calculations. Securities "
            "with null shares_outstanding (no matching XBRL fact) will have null derived "
            "metrics. This table feeds the review workbench and the holdings join."
        ),
    ),
    ("security_shareholder", "holdings"): AssetNarrative(
        key_name="security_shareholder__holdings",
        title="Holdings",
        purpose=(
            "Deduplicates raw.holdings_13f_filers by (run_id, filer_cik), keeping the "
            "most recent report_period and accession_number. Joins raw.holdings_13f to "
            "the deduped filer, then left-joins to securities by ticker = security_identifier. "
            "Derives: derived_price_per_share = market_value / shares_held (when both > 0). "
            "holding_pct_of_outstanding = shares_held / shares_outstanding (when > 0). "
            "portfolio_weight = market_value / filer_total_market_value (when > 0). "
            "Holdings that do not match a security by ticker get null security_id and "
            "security_name falls back to security_identifier."
        ),
        significance=(
            "The governed ownership fact table. Filer dedup means each filer appears once "
            "per run with their most recent filing. The ticker-based join to securities "
            "can miss holdings where the 13-F CUSIP does not resolve to a known ticker — "
            "these unmatched rows are preserved with null security linkage."
        ),
    ),
    ("security_shareholder", "securities_export"): AssetNarrative(
        key_name="security_shareholder__securities_export",
        title="Securities Export",
        purpose=(
            "Filters review.security_master_daily to approval_state IN ('approved', "
            "'exported') for the current run. Emits only: ticker, issuer_name, "
            "investable_shares, review_materiality_score. Drops: cik, exchange, "
            "shares_outstanding_raw, free_float_pct_raw, investability_factor_raw, "
            "free_float_shares, all override and source provenance columns."
        ),
        significance=(
            "The last warehouse state before Parquet export. The column exclusions are "
            "intentional — downstream consumers receive only the final investable_shares "
            "and materiality score, not the intermediate float/investability components."
        ),
    ),
    ("security_shareholder", "holdings_export"): AssetNarrative(
        key_name="security_shareholder__holdings_export",
        title="Holdings Export",
        purpose=(
            "Filters review.shareholder_holdings_daily to approval_state IN ('approved', "
            "'exported') for the current run. Emits only: filer_name, security_name, "
            "shares_held (from shares_held_raw), holding_pct_of_outstanding. Drops: "
            "filer_cik, market_value, derived_price_per_share, portfolio_weight, all "
            "override and source provenance columns."
        ),
        significance=(
            "The last warehouse state before Parquet export. Market value, price per "
            "share, and portfolio weight are dropped — downstream consumers use "
            "holding_pct_of_outstanding as the primary sizing metric."
        ),
    ),
}


def manual_asset_narrative(asset_code: str) -> AssetNarrative:
    return MANUAL_ASSET_NARRATIVES[asset_code]


def manual_asset_key(asset_code: str) -> dg.AssetKey:
    return raw_asset_key(manual_asset_narrative(asset_code).key_name)


def dbt_asset_narrative(pipeline_code: str, model_name: str) -> AssetNarrative:
    fallback_title = model_name.replace("_", " ").title()
    return DBT_ASSET_NARRATIVES.get(
        (pipeline_code, model_name),
        AssetNarrative(
            key_name=f"{pipeline_code}__{model_name}",
            title=fallback_title,
            purpose="Transforms the landed warehouse contract into a downstream-ready dataset.",
            significance="Supports the reviewed daily dataset and its downstream export path.",
        ),
    )


def dbt_asset_key(pipeline_code: str, model_name: str) -> dg.AssetKey:
    return dg.AssetKey([dbt_asset_narrative(pipeline_code, model_name).key_name])


# ── dbt translator ─────────────────────────────────────────────────────────────

_SCHEMA_FOR_TAG = {
    "exports": "export",
}


def _schema_for_resource(resource_props: Mapping[str, Any]) -> str:
    tags = set(resource_props.get("tags", []))
    if "exports" in tags:
        return "export"
    config_schema = resource_props.get("config", {}).get("schema")
    if config_schema:
        return config_schema
    return resource_props.get("schema", "marts")


def group_for_resource(resource_props: Mapping[str, Any]) -> str:
    tags = set(resource_props.get("tags", []))
    if "exports" in tags:
        return "validated_export"
    return "warehouse_transform"


class SecurityShareholderDbtTranslator(DagsterDbtTranslator):
    def __init__(self) -> None:
        super().__init__(
            settings=DagsterDbtTranslatorSettings(
                enable_asset_checks=True,
                enable_source_tests_as_checks=True,
            )
        )

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        if dbt_resource_props.get("resource_type") == "source":
            return super().get_asset_key(dbt_resource_props)
        return dbt_asset_key(PIPELINE_CODE, str(dbt_resource_props["name"]))

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        return group_for_resource(dbt_resource_props)

    def get_description(self, dbt_resource_props: Mapping[str, Any]) -> str:
        group_name = self.get_group_name(dbt_resource_props) or "warehouse_transform"
        relation = (
            f"{_schema_for_resource(dbt_resource_props)}."
            f"{dbt_resource_props.get('alias') or dbt_resource_props['name']}"
        )
        narrative = dbt_asset_narrative(PIPELINE_CODE, str(dbt_resource_props["name"]))
        base_description = super().get_description(dbt_resource_props)
        return asset_description(
            narrative,
            layer=group_name,
            tool="dbt",
            database="Postgres",
            relation=relation,
            materialization=dbt_resource_props.get("config", {}).get("materialized", "table"),
            base_description=base_description,
        )

    def get_metadata(self, dbt_resource_props: Mapping[str, Any]) -> dict[str, Any]:
        metadata = dict(super().get_metadata(dbt_resource_props))
        relation_name = (
            f"{_schema_for_resource(dbt_resource_props)}."
            f"{dbt_resource_props.get('alias') or dbt_resource_props['name']}"
        )
        metadata.update(
            asset_metadata(
                dbt_asset_narrative(PIPELINE_CODE, str(dbt_resource_props["name"])),
                pipeline_code=PIPELINE_CODE,
                layer=self.get_group_name(dbt_resource_props) or "warehouse_transform",
                tool="dbt",
                database="postgres",
                relation=relation_name,
                materialization=dbt_resource_props.get("config", {}).get(
                    "materialized", "table"
                ),
            )
        )
        return metadata

    def get_tags(self, dbt_resource_props: Mapping[str, Any]) -> dict[str, str]:
        tags = dict(super().get_tags(dbt_resource_props))
        tags.update(
            {
                "dagflow_pipeline": PIPELINE_CODE,
                "dagflow_layer": self.get_group_name(dbt_resource_props)
                or "warehouse_transform",
                "dagflow_tool": "dbt",
            }
        )
        return tags

    def get_asset_spec(
        self,
        manifest: Mapping[str, Any],
        unique_id: str,
        project: Any | None,
    ) -> dg.AssetSpec:
        base_spec = super().get_asset_spec(manifest, unique_id, project)
        resource_props = self.get_resource_props(manifest, unique_id)

        extra_deps: list[dg.AssetDep] = []
        node = manifest.get("nodes", {}).get(unique_id, {})
        for src_name, tbl_name in node.get("sources", []):
            src_uid = f"source.{manifest['metadata']['project_name']}.{src_name}.{tbl_name}"
            src_props = manifest.get("sources", {}).get(src_uid)
            if src_props:
                extra_deps.append(dg.AssetDep(self.get_asset_key(src_props)))

        merged_deps = list(base_spec.deps) + extra_deps
        return base_spec.replace_attributes(
            group_name=self.get_group_name(resource_props),
            kinds={"dbt", "postgres"},
            deps=merged_deps,
        )


DAGFLOW_DBT_TRANSLATOR = SecurityShareholderDbtTranslator()
