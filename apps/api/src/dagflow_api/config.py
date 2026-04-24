from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: str = "local"
    database_url: str = "postgresql://postgres:postgres@pgbouncer:6432/dagflow"
    direct_database_url: str = "postgresql://postgres:postgres@postgres:5432/dagflow"
    control_database_url: str = "postgresql://postgres:postgres@pgbouncer:6432/dagflow_control"
    control_direct_database_url: str = "postgresql://postgres:postgres@postgres:5432/dagflow_control"
    workflow_database_urls: str = "security_shareholder=postgresql://postgres:postgres@pgbouncer:6432/dagflow_security_shareholder;esg_risk_signal=postgresql://postgres:postgres@pgbouncer:6432/dagflow_esg_risk_signal"
    workflow_direct_database_urls: str = "security_shareholder=postgresql://postgres:postgres@postgres:5432/dagflow_security_shareholder;esg_risk_signal=postgresql://postgres:postgres@postgres:5432/dagflow_esg_risk_signal"
    business_timezone: str = "UTC"
    minio_endpoint: str = "minio:9000"
    minio_access_key: str = "minio"
    minio_secret_key: str = "minio123"
    minio_secure: bool = False
    auth_provider: str = "local"
    auth_session_days: int = 30
    auth_cookie_secure: bool = False
    allowed_origins: str = "http://localhost:3000,http://localhost:8000"

    def parsed_workflow_urls(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for entry in self.workflow_database_urls.split(";"):
            entry = entry.strip()
            if "=" in entry:
                name, url = entry.split("=", 1)
                result[name.strip()] = url.strip()
        return result

    def parsed_workflow_direct_urls(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for entry in self.workflow_direct_database_urls.split(";"):
            entry = entry.strip()
            if "=" in entry:
                name, url = entry.split("=", 1)
                result[name.strip()] = url.strip()
        return result


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
