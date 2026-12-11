"""Dagster resources (configured from `.env` via Settings)."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from dagster import ConfigurableResource, EnvVar
from dagster_dbt import DbtCliResource, DbtProject

from property_etl.config import constant as C
from property_etl.config.settings import Settings, get_settings
from property_etl.storage import ObjectStorageClient, PostgresClient


class PostgresResource(ConfigurableResource):
    host: str
    port: int
    user: str
    password: str
    dbname: str

    def get_client(self) -> PostgresClient:
        return PostgresClient(self.host, self.port, self.user, self.password, self.dbname)


class ObjectStorageResource(ConfigurableResource):
    endpoint: str
    access_key: str
    secret_key: str
    bucket: str
    region: str = "us-east-1"
    secure: bool = False

    def get_client(self) -> ObjectStorageClient:
        return ObjectStorageClient(self.endpoint, self.access_key, self.secret_key,
                                   self.bucket, self.region, self.secure)


class CrawlerSettingsResource(ConfigurableResource):
    """Exposes the pydantic Settings to assets (keeps `.env` the single source)."""

    def get(self) -> Settings:
        return get_settings()


def _ensure_venv_on_path() -> None:
    """dagster-dbt's `prepare_if_dev` looks for `dbt` on PATH. When Dagster is started
    without activating the venv (e.g. by the Windows logon task), add the interpreter's
    Scripts/bin folder so the venv's dbt is found."""
    scripts_dir = str(Path(sys.executable).parent)
    paths = os.environ.get("PATH", "").split(os.pathsep)
    if scripts_dir not in paths:
        os.environ["PATH"] = os.pathsep.join([scripts_dir, *paths])


_ensure_venv_on_path()
dbt_project = DbtProject(project_dir=C.DBT_PROJECT_DIR, profiles_dir=C.DBT_PROFILES_DIR)
# In `dagster dev`, (re)build target/manifest.json automatically.
dbt_project.prepare_if_dev()


def _dbt_executable() -> str:
    """Prefer the dbt installed next to the running interpreter (venv not activated)."""
    scripts_dir = Path(sys.executable).parent
    for name in ("dbt.exe", "dbt"):
        candidate = scripts_dir / name
        if candidate.exists():
            return str(candidate)
    return shutil.which("dbt") or "dbt"


def build_resources(settings: Settings | None = None) -> dict:
    s = settings or get_settings()
    # Secrets via EnvVar -> resolved at runtime and masked in the Dagster UI.
    return {
        "postgres": PostgresResource(
            host=s.postgres_host, port=s.postgres_port, user=s.postgres_user,
            password=EnvVar("POSTGRES_PASSWORD"), dbname=s.postgres_db,
        ),
        "object_storage": ObjectStorageResource(
            endpoint=s.object_storage_endpoint,
            access_key=EnvVar("OBJECT_STORAGE_ACCESS_KEY"),
            secret_key=EnvVar("OBJECT_STORAGE_SECRET_KEY"),
            bucket=s.object_storage_bucket,
            region=s.object_storage_region, secure=s.object_storage_secure,
        ),
        "crawler_settings": CrawlerSettingsResource(),
        "dbt": DbtCliResource(project_dir=dbt_project, target=s.dbt_target,
                              dbt_executable=_dbt_executable()),
    }
