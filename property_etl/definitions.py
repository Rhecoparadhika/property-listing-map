"""Dagster entry point: `dagster dev` (see [tool.dagster] in pyproject.toml)."""

from __future__ import annotations

from dagster import Definitions

from property_etl.pipelines.assets import all_assets
from property_etl.pipelines.jobs import all_jobs
from property_etl.pipelines.resources import build_resources
from property_etl.pipelines.schedules import all_schedules

defs = Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
    resources=build_resources(),
)
