from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import dagster as dg
from dagflow_dagster.dbt_topology import (
    AssetNarrative,
    asset_description,
    asset_metadata,
    raw_asset_key,
)
from dagster_dbt import DagsterDbtTranslator, DagsterDbtTranslatorSettings

PIPELINE_CODE = "esg_risk_signal"

MANUAL_ASSET_NARRATIVES: dict[str, AssetNarrative] = {
    "source_capture": AssetNarrative(
        key_name="esg_risk_signal__source_capture",
        title="Capture sources",
        purpose=(
            "Fetches four source files: (1) EPA GHGRP facility-level greenhouse gas "
            "emissions; (2) OSHA workplace violation records; (3) SEC 10-K risk factor "
            "disclosures (full text); (4) SEC DEF 14A proxy filings for board "
            "composition and executive compensation data."
        ),
        significance=(
            "Anchors the ESG pipeline run with immutable landing artifacts. EPA and "
            "OSHA provide quantitative E and S signals; SEC filings provide qualitative "
            "disclosure text and governance metrics for AI classification and scoring."
        ),
    ),
    "contract_load": AssetNarrative(
        key_name="esg_risk_signal__contract_load",
        title="Load to raw",
        purpose=(
            "Bulk-inserts all captured source files into typed Postgres raw tables: "
            "raw.epa_ghgrp_emissions, raw.osha_violations, raw.sec_10k_risk_factors, "
            "raw.sec_def14a_proxy."
        ),
        significance=(
            "Creates the replayable warehouse boundary. All AI classification and "
            "scoring operates on these raw tables — no external API calls after this."
        ),
    ),
    "review_snapshot": AssetNarrative(
        key_name="esg_risk_signal__review_snapshot",
        title="Publish review",
        purpose=(
            "Publishes AI-scored ESG rows into review tables and scans for data quality "
            "issues. Score checks: missing pillar scores, low confidence warnings. "
            "Disclosure checks: unclassified paragraphs, missing topic categories. "
            "Controversy checks: unresolved cross-source contradictions."
        ),
        significance=(
            "The human approval boundary for AI-generated ESG assessments. Analysts "
            "validate AI reasoning, dismiss or accept controversies, and override "
            "pillar scores before the dataset can be exported."
        ),
    ),
    "csv_export": AssetNarrative(
        key_name="esg_risk_signal__parquet_export",
        title="Write Exports",
        purpose=(
            "Writes the unified export bundle as Parquet files: ESG scores per company, "
            "classified disclosures, controversy records, audit trail, and manifest."
        ),
        significance=(
            "Delivers the complete reviewed ESG dataset. Only approved rows are "
            "included. AI reasoning chains are preserved in pipeline_context.parquet "
            "for regulatory compliance and audit trail."
        ),
    ),
}

DBT_ASSET_NARRATIVES: dict[tuple[str, str], AssetNarrative] = {
    ("esg_risk_signal", "esg_scores"): AssetNarrative(
        key_name="esg_risk_signal__esg_scores",
        title="ESG Scores",
        purpose=(
            "Joins EPA emissions, OSHA violations, and proxy governance data per company. "
            "AI scores Environmental, Social, and Governance pillars (0-100) with "
            "confidence levels and supporting reasoning."
        ),
        significance=(
            "The governed ESG dimension. Pillar scores combine quantitative regulatory "
            "data with AI-classified qualitative signals from 10-K disclosures."
        ),
    ),
    ("esg_risk_signal", "esg_disclosures"): AssetNarrative(
        key_name="esg_risk_signal__esg_disclosures",
        title="ESG Disclosures",
        purpose=(
            "AI-classified 10-K risk factor paragraphs with topic category (15 ESG "
            "sub-categories), disclosure quality (substantive/boilerplate/forward_looking), "
            "and sentiment (positive/negative/neutral)."
        ),
        significance=(
            "Provides the qualitative evidence layer for ESG scoring. Each paragraph "
            "classification includes specific textual evidence for auditability."
        ),
    ),
    ("esg_risk_signal", "esg_controversies"): AssetNarrative(
        key_name="esg_risk_signal__esg_controversies",
        title="ESG Controversies",
        purpose=(
            "Cross-source contradiction detection: greenwashing signals, disclosure gaps, "
            "governance mismatches, social disconnects. Each controversy references the "
            "conflicting sources and suggests analyst actions."
        ),
        significance=(
            "The highest-value ESG signal. Contradictions between quantitative regulatory "
            "data and qualitative disclosures often indicate material ESG risks."
        ),
    ),
    ("esg_risk_signal", "esg_scores_export"): AssetNarrative(
        key_name="esg_risk_signal__esg_scores_export",
        title="ESG Scores Export",
        purpose="Filters approved ESG scores for export with pillar scores and confidence.",
        significance="Terminal export state for ESG score consumers.",
    ),
    ("esg_risk_signal", "esg_disclosures_export"): AssetNarrative(
        key_name="esg_risk_signal__esg_disclosures_export",
        title="ESG Disclosures Export",
        purpose="Filters approved disclosure classifications for export.",
        significance="Terminal export state for disclosure consumers.",
    ),
    ("esg_risk_signal", "esg_controversies_export"): AssetNarrative(
        key_name="esg_risk_signal__esg_controversies_export",
        title="ESG Controversies Export",
        purpose="Filters non-dismissed controversies for export.",
        significance="Terminal export state for controversy consumers.",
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
            purpose="Transforms the landed data into a downstream-ready dataset.",
            significance="Supports the reviewed dataset and its downstream export path.",
        ),
    )


def dbt_asset_key(pipeline_code: str, model_name: str) -> dg.AssetKey:
    return dg.AssetKey([dbt_asset_narrative(pipeline_code, model_name).key_name])


class EsgRiskSignalDbtTranslator(DagsterDbtTranslator):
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
        tags = set(dbt_resource_props.get("tags", []))
        if "exports" in tags:
            return "validated_export"
        return "warehouse_transform"

    def get_description(self, dbt_resource_props: Mapping[str, Any]) -> str:
        group_name = self.get_group_name(dbt_resource_props) or "warehouse_transform"
        config_schema = dbt_resource_props.get("config", {}).get("schema", "marts")
        relation = (
            f"{config_schema}.{dbt_resource_props.get('alias') or dbt_resource_props['name']}"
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
        config_schema = dbt_resource_props.get("config", {}).get("schema", "marts")
        relation_name = (
            f"{config_schema}.{dbt_resource_props.get('alias') or dbt_resource_props['name']}"
        )
        metadata.update(
            asset_metadata(
                dbt_asset_narrative(PIPELINE_CODE, str(dbt_resource_props["name"])),
                pipeline_code=PIPELINE_CODE,
                layer=self.get_group_name(dbt_resource_props) or "warehouse_transform",
                tool="dbt",
                database="postgres",
                relation=relation_name,
                materialization=dbt_resource_props.get("config", {}).get("materialized", "table"),
            )
        )
        return metadata

    def get_tags(self, dbt_resource_props: Mapping[str, Any]) -> dict[str, str]:
        tags = dict(super().get_tags(dbt_resource_props))
        tags.update(
            {
                "dagflow_pipeline": PIPELINE_CODE,
                "dagflow_layer": self.get_group_name(dbt_resource_props) or "warehouse_transform",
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


DAGFLOW_DBT_TRANSLATOR = EsgRiskSignalDbtTranslator()
