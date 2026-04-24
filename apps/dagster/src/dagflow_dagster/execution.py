from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineStepDefinition:
    step_key: str
    label: str
    group: str
    sort_order: int
    seed_on_prepare: bool = True


try:
    from dagflow_dagster._compiled_steps import COMPILED_PIPELINE_STEP_DEFINITIONS

    PIPELINE_STEP_DEFINITIONS = COMPILED_PIPELINE_STEP_DEFINITIONS
except ImportError:
    PIPELINE_STEP_DEFINITIONS: dict[str, tuple[PipelineStepDefinition, ...]] = {}  # type: ignore[no-redef]


def pipeline_step_definitions(pipeline_code: str) -> tuple[PipelineStepDefinition, ...]:
    return PIPELINE_STEP_DEFINITIONS.get(pipeline_code, ())


def pipeline_step_definition(
    pipeline_code: str,
    step_key: str,
) -> PipelineStepDefinition | None:
    for step in pipeline_step_definitions(pipeline_code):
        if step.step_key == step_key:
            return step
    return None


def export_step_key(pipeline_code: str) -> str:
    return f"{pipeline_code}_export_bundle"
