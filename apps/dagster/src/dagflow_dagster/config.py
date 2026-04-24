from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings


def _workspace_root() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "config.json").exists():
            return parent
    return Path(__file__).resolve().parents[4]


class DagsterSettings(BaseSettings):
    app_env: str = "local"
    database_url: str = "postgresql://postgres:postgres@pgbouncer:6432/dagflow"
    direct_database_url: str = "postgresql://postgres:postgres@postgres:5432/dagflow"
    control_direct_database_url: str = "postgresql://postgres:postgres@postgres:5432/dagflow_control"
    workflow_direct_database_url: str = ""
    workflow_direct_database_urls: str = ""
    dbt_profiles_dir: str = "/workspace/dbt"
    export_root_dir: str = ""
    landing_root_dir: str = ""
    edgar_identity: str = "Dagflow local dev support@dagflow.local"
    sec_13f_lookback_days: int = 14
    sec_13f_filing_limit: int = 50
    sec_security_focus_limit: int = 80
    openfigi_api_key: str | None = None
    finnhub_api_key: str | None = None
    anthropic_api_key: str | None = None

    def parsed_workflow_direct_urls(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for entry in self.workflow_direct_database_urls.split(";"):
            entry = entry.strip()
            if "=" in entry:
                name, url = entry.split("=", 1)
                result[name.strip()] = url.strip()
        return result

    @property
    def dbt_project_dir(self) -> Path:
        return Path(__file__).resolve().parents[4] / "dbt"

    @property
    def resolved_dbt_profiles_dir(self) -> Path:
        configured_path = Path(self.dbt_profiles_dir)
        if configured_path.exists():
            return configured_path
        return self.dbt_project_dir

    @property
    def resolved_landing_root_dir(self) -> Path:
        if not self.landing_root_dir:
            return _workspace_root()
        configured_path = Path(self.landing_root_dir)
        if configured_path.is_absolute():
            return configured_path
        return _workspace_root() / configured_path

    @property
    def resolved_export_root_dir(self) -> Path:
        if not self.export_root_dir:
            return _workspace_root()
        configured_path = Path(self.export_root_dir)
        if configured_path.is_absolute():
            return configured_path
        return _workspace_root() / configured_path

    def landing_root_for_workflow(self, pipeline_code: str) -> Path:
        if self.landing_root_dir:
            return self.resolved_landing_root_dir
        from dagflow_dagster.workflow_config import get_workflow
        wf = get_workflow(pipeline_code)
        return _workspace_root() / wf["path"] / "source_landing"

    def export_root_for_workflow(self, pipeline_code: str) -> Path:
        if self.export_root_dir:
            return self.resolved_export_root_dir
        from dagflow_dagster.workflow_config import get_workflow
        wf = get_workflow(pipeline_code)
        return _workspace_root() / wf["path"] / "generated_exports"


@lru_cache(maxsize=1)
def get_settings() -> DagsterSettings:
    return DagsterSettings()
