from property_etl.pipelines.assets.bronze import (
    RAW_LISTINGS_KEY,
    build_crawl_assets,
    build_crawl_batches_spec,
    build_raw_listings_asset,
)
from property_etl.pipelines.assets.dbt_assets import dbt_medallion_assets
from property_etl.pipelines.assets.details import (
    RAW_LISTING_DETAILS_KEY,
    build_detail_assets,
    build_raw_listing_details_asset,
)
from property_etl.pipelines.assets.export import EXPORT_CSV_KEY, listings_csv

crawl_assets = build_crawl_assets()
raw_listings_asset = build_raw_listings_asset(crawl_assets)
detail_assets = build_detail_assets()
raw_listing_details_asset = build_raw_listing_details_asset(detail_assets)
crawl_batches_spec = build_crawl_batches_spec([*crawl_assets, *detail_assets])

bronze_assets = [
    *crawl_assets,
    raw_listings_asset,
    *detail_assets,
    raw_listing_details_asset,
    crawl_batches_spec,
]
all_assets = [*bronze_assets, dbt_medallion_assets, listings_csv]

__all__ = [
    "EXPORT_CSV_KEY",
    "RAW_LISTINGS_KEY",
    "RAW_LISTING_DETAILS_KEY",
    "all_assets",
    "bronze_assets",
    "crawl_assets",
    "dbt_medallion_assets",
    "detail_assets",
]
