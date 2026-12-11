"""EXPORT: local CSV backup of the bronze / silver / gold tables (runs after dbt)."""

from dagster import AssetExecutionContext, AssetKey, MaterializeResult, MetadataValue, asset

from property_etl.config import constant as C
from property_etl.pipelines.resources import CrawlerSettingsResource, PostgresResource
from property_etl.storage.csv_export import export_tables
from property_etl.utils.time import local_today

EXPORT_CSV_KEY = AssetKey([C.DAGSTER_GROUP_EXPORT, "listings_csv"])


@asset(
    key=EXPORT_CSV_KEY,
    # dbt asset keys are [schema, model] (see dbt_assets.py), e.g. gold/fct_listings
    deps=[AssetKey(table.split(".")) for table in C.EXPORT_TABLES],
    group_name=C.DAGSTER_GROUP_EXPORT,
    kinds={"csv"},
    description="Backup bronze/silver/gold tables to local CSV files "
    "(<EXPORT_DIR>/<date>/<layer>/<table>.csv and <EXPORT_DIR>/latest/<layer>/).",
)
def listings_csv(
    context: AssetExecutionContext,
    postgres: PostgresResource,
    crawler_settings: CrawlerSettingsResource,
) -> MaterializeResult:
    settings = crawler_settings.get()
    if not settings.export_csv_enabled:
        context.log.info("EXPORT_CSV_ENABLED=false, skipping CSV export")
        return MaterializeResult(metadata={"skipped": True})

    files = export_tables(
        postgres.get_client(),
        settings.export_path,
        local_today(settings.timezone).isoformat(),
    )
    for f in files:
        if f.skipped:
            context.log.warning(f"skipped {f.table}: {f.skipped}")
        else:
            context.log.info(f"exported {f.table}: {f.rows} rows -> {f.path}")
    done = [f for f in files if not f.skipped]
    return MaterializeResult(
        metadata={
            "export_dir": MetadataValue.path(str(settings.export_path)),
            "files": MetadataValue.json({f.table: str(f.path) for f in done}),
            "rows": MetadataValue.json({f.table: f.rows for f in done}),
            "skipped": MetadataValue.json({f.table: f.skipped for f in files if f.skipped}),
        }
    )
