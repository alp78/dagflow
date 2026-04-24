"""Characterization tests for AI context chain (prompt building, generation)."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import uuid4

from dagflow_dagster.ai_context import (
    PriorContext,
    _build_prompt,
    fetch_prior_contexts,
    generate_step_context,
)


def test_build_prompt_returns_system_and_user_messages():
    system, user = _build_prompt(
        step_label="Load Raw",
        step_narrative_purpose="Load source files into raw schema",
        step_narrative_significance="Foundation for all downstream transforms",
        step_metadata={"row_count": 100, "source": "sec_company_tickers"},
        prior_contexts=[],
        business_context_parts=[],
    )
    assert isinstance(system, str) and len(system) > 50
    assert isinstance(user, str) and len(user) > 50


def test_build_prompt_includes_step_label_in_user_message():
    _, user = _build_prompt(
        step_label="Capture Tickers",
        step_narrative_purpose="Download SEC tickers",
        step_narrative_significance="First data source",
        step_metadata={},
        prior_contexts=[],
        business_context_parts=[],
    )
    assert "Capture Tickers" in user


def test_build_prompt_includes_prior_context_chain():
    prior = [
        PriorContext("step_1", "Step One", "First step completed successfully."),
        PriorContext("step_2", "Step Two", "Second step processed 500 rows."),
    ]
    _, user = _build_prompt(
        step_label="Step Three",
        step_narrative_purpose="Third step",
        step_narrative_significance="Builds on previous steps",
        step_metadata={},
        prior_contexts=prior,
        business_context_parts=[],
    )
    assert "Step One" in user
    assert "Step Two" in user
    assert "Prior Pipeline Context" in user


def test_build_prompt_strips_ai_context_from_metadata():
    _, user = _build_prompt(
        step_label="Load Raw",
        step_narrative_purpose="purpose",
        step_narrative_significance="significance",
        step_metadata={"row_count": 42, "ai_context": {"narrative": "should be stripped"}},
        prior_contexts=[],
        business_context_parts=[],
    )
    assert "should be stripped" not in user
    assert "42" in user


def test_build_prompt_includes_business_context_parts():
    _, user = _build_prompt(
        step_label="dbt Transform",
        step_narrative_purpose="Transform raw data",
        step_narrative_significance="Applies business logic",
        step_metadata={},
        prior_contexts=[],
        business_context_parts=["SELECT * FROM raw.holdings", "-- dedup logic here"],
    )
    assert "SELECT * FROM raw.holdings" in user
    assert "Additional Business Context" in user


def test_build_prompt_system_uses_generic_fallback():
    system, _ = _build_prompt(
        step_label="Test",
        step_narrative_purpose="test",
        step_narrative_significance="test",
        step_metadata={},
        prior_contexts=[],
        business_context_parts=[],
    )
    assert "configurable pipeline stages" in system


def test_build_prompt_system_uses_business_description():
    system, _ = _build_prompt(
        step_label="Test",
        step_narrative_purpose="test",
        step_narrative_significance="test",
        step_metadata={},
        prior_contexts=[],
        business_context_parts=[],
        business_description="SEC EDGAR financial data pipeline",
    )
    assert "SEC EDGAR" in system


def test_build_prompt_system_uses_esg_business_description():
    system, _ = _build_prompt(
        step_label="Score ESG Pillars",
        step_narrative_purpose="AI scoring of E, S, G pillars",
        step_narrative_significance="Core ESG signal generation",
        step_metadata={},
        prior_contexts=[],
        business_context_parts=[],
        business_description=(
            "ESG Risk Signal Pipeline that ingests EPA greenhouse gas emissions, "
            "OSHA workplace violations, and SEC 10-K risk factor disclosures."
        ),
    )
    assert "ESG" in system
    assert "EPA" in system
    assert "configurable pipeline stages" not in system


def test_generate_step_context_calls_client_and_returns_narrative():
    @dataclass
    class FakeContent:
        text: str = "Test narrative about the pipeline step."

    @dataclass
    class FakeResponse:
        content: list = None

        def __post_init__(self):
            self.content = [FakeContent()]

    class FakeMessages:
        def create(self, **kwargs):
            return FakeResponse()

    class FakeClient:
        messages = FakeMessages()

    result = generate_step_context(
        FakeClient(),
        step_key="test_step",
        step_label="Test Step",
        step_narrative_purpose="Test purpose",
        step_narrative_significance="Test significance",
        step_metadata={"row_count": 10},
        prior_contexts=[],
        business_context_parts=[],
    )

    assert result["narrative"] == "Test narrative about the pipeline step."
    assert "model" in result
    assert "generated_at" in result


def test_fetch_prior_contexts_returns_empty_on_connection_failure(monkeypatch):
    import psycopg

    original_connect = psycopg.connect

    def failing_connect(*args, **kwargs):
        raise Exception("Connection refused")

    monkeypatch.setattr(psycopg, "connect", failing_connect)
    result = fetch_prior_contexts(uuid4(), "postgresql://bad:5432/bad")
    assert result == []
