from __future__ import annotations

from dagster import DefaultScheduleStatus, ScheduleDefinition

from property_etl.config.settings import get_settings
from property_etl.pipelines.jobs import full_pipeline_job

_settings = get_settings()

# Weekly full run (crawl -> bronze -> silver -> gold -> CSV backup).
# ON by default: it fires as long as the Dagster daemon is running
# (scripts/start_dagster.ps1, registered as a Windows logon task). If the PC was off
# at the scheduled time, the daemon launches the missed run as soon as it is back.
weekly_pipeline_schedule = ScheduleDefinition(
    name="weekly_full_medallion_pipeline",
    job=full_pipeline_job,
    cron_schedule=_settings.pipeline_cron,
    execution_timezone=_settings.timezone,
    default_status=DefaultScheduleStatus.RUNNING,
    description="Weekly full medallion pipeline (PIPELINE_CRON, default Monday 02:00 Asia/Jakarta).",
)

all_schedules = [weekly_pipeline_schedule]
