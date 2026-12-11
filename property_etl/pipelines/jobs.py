from __future__ import annotations

from dagster import AssetSelection, define_asset_job

from property_etl.config import constant as C
from property_etl.pipelines.assets import (
    EXPORT_CSV_KEY,
    RAW_LISTING_DETAILS_KEY,
    RAW_LISTINGS_KEY,
    detail_assets,
)

bronze_selection = AssetSelection.groups(C.DAGSTER_GROUP_BRONZE)
transform_selection = AssetSelection.groups(
    C.DAGSTER_GROUP_SILVER, C.DAGSTER_GROUP_GOLD, C.DAGSTER_GROUP_EXPORT
)

# crawl -> object storage -> bronze table -> silver -> gold -> CSV
full_pipeline_job = define_asset_job(
    name="full_medallion_pipeline",
    selection=AssetSelection.all(),
    description="Crawl all enabled websites, load bronze, build silver & gold with dbt.",
)

crawl_job = define_asset_job(
    name="bronze_crawl_and_load",
    selection=bronze_selection,
    description="Crawl websites into object storage and load bronze.raw_listings.",
)

transform_job = define_asset_job(
    name="dbt_silver_gold",
    selection=transform_selection,
    description="Rebuild silver and gold from what is already in bronze, then export CSV.",
)

# Re-load files that are in object storage but not yet in Postgres (no crawl)
reload_bronze_job = define_asset_job(
    name="reload_bronze_from_object_storage",
    selection=AssetSelection.assets(RAW_LISTINGS_KEY, RAW_LISTING_DETAILS_KEY) | transform_selection,
)

# Only the detail pages of already-crawled listings (+ silver/gold/CSV). Run it
# repeatedly (or schedule it) to backfill details DETAIL_MAX_PER_RUN at a time.
detail_job = define_asset_job(
    name="listing_details_and_transform",
    selection=AssetSelection.assets(*[a.key for a in detail_assets], RAW_LISTING_DETAILS_KEY)
    | transform_selection,
    description="Fetch listing detail pages for known listings, load bronze, rebuild silver/gold, CSV.",
)

export_csv_job = define_asset_job(
    name="export_csv",
    selection=AssetSelection.assets(EXPORT_CSV_KEY),
    description="Write the current silver/gold tables to local CSV files only.",
)

all_jobs = [full_pipeline_job, crawl_job, transform_job, reload_bronze_job, detail_job, export_csv_job]
