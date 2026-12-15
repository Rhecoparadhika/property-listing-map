"""Runtime settings loaded from environment variables / `.env`.

Secrets and environment-specific values belong here. Structural configuration
(websites, selectors, layer names, ...) lives in `constant.py`.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Annotated

from dotenv import load_dotenv
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from property_etl.config.constant import PROJECT_ROOT

# Export `.env` into os.environ (without overriding real env vars) so that
# subprocesses such as the dbt CLI (profiles.yml uses env_var()) and Dagster
# `EnvVar(...)` resources see the same values.
load_dotenv(PROJECT_ROOT / ".env", override=False)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # General
    app_env: str = "local"
    log_level: str = "INFO"
    timezone: str = "Asia/Jakarta"

    # PostgreSQL
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = "etl_user"
    postgres_password: str = "etl_password"
    postgres_db: str = "property_dw"

    # Object storage (SeaweedFS / MinIO / any S3-compatible on-prem storage)
    object_storage_endpoint: str = "http://localhost:8333"
    object_storage_access_key: str = "etl_access_key"
    object_storage_secret_key: str = "etl_secret_key_change_me"
    object_storage_region: str = "us-east-1"
    object_storage_bucket: str = "property-lakehouse"
    object_storage_secure: bool = False

    # Crawler
    # NoDecode: read "olx,rumah123" as CSV instead of JSON
    enabled_websites: Annotated[list[str], NoDecode] = Field(default_factory=list)
    crawler_max_pages: int | None = None
    crawler_respect_robots_txt: bool = True
    crawler_headless: bool = True
    crawler_proxy: str | None = None
    crawler_save_raw_html: bool = True
    # Regions: crawl every province's search pages (Aceh -> Papua) where a site
    # supports it; CRAWL_PROVINCES limits the list (empty = all 38 provinces)
    crawl_by_province: bool = True
    crawl_provinces: Annotated[list[str], NoDecode] = Field(default_factory=list)

    # Listing detail pages (full description, specs, GPS, nearby places).
    # Per run and per site, new listings first, then listings whose card changed,
    # then details older than DETAIL_REFRESH_DAYS. 0 = no limit (slow: ~4 s/page).
    detail_crawl_enabled: bool = True
    # 0 means all pending detail targets.  A finite cap remains available via
    # DETAIL_MAX_PER_RUN for short/scheduled incremental runs.
    detail_max_per_run: int = 0
    detail_refresh_days: int = 30

    # CSV export of silver/gold tables (relative paths are under the project root)
    export_csv_enabled: bool = True
    export_dir: Path = Path("exports")

    # dbt / dagster
    dbt_target: str = "dev"
    dbt_threads: int = 4
    pipeline_cron: str = "0 2 * * 1"  # weekly, Monday 02:00

    @field_validator("enabled_websites", "crawl_provinces", mode="before")
    @classmethod
    def _split_csv(cls, value):
        if value is None or value == "":
            return []
        if isinstance(value, str):
            return [v.strip().lower() for v in value.split(",") if v.strip()]
        return value

    @field_validator("crawler_max_pages", "crawler_proxy", mode="before")
    @classmethod
    def _empty_to_none(cls, value):
        return None if value == "" else value

    @property
    def export_path(self) -> Path:
        return self.export_dir if self.export_dir.is_absolute() else PROJECT_ROOT / self.export_dir

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
