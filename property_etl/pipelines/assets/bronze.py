"""BRONZE layer assets.

1. `bronze/<site>_listing_files`  (one asset per website in constant.WEBSITES)
   crawl -> raw HTML + raw JSONL (gzip) in on-prem object storage (MinIO)
2. `bronze/raw_listings`
   object storage -> Postgres `bronze.raw_listings` (JSONB, exactly-once via
   `bronze.ingestion_manifest`). This key matches the dbt source
   `source('bronze', 'raw_listings')`, so dbt models depend on it in Dagster.
"""

import re
from datetime import date
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetsDefinition,
    AssetSpec,
    Backoff,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)

from property_etl.config import constant as C
from property_etl.config.models import SiteConfig
from property_etl.config.settings import get_settings
from property_etl.crawlers import build_crawler
from property_etl.pipelines.resources import (
    CrawlerSettingsResource,
    ObjectStorageResource,
    PostgresResource,
)
from property_etl.utils.time import local_today, utc_now

RAW_LISTINGS_KEY = AssetKey([C.SCHEMA_BRONZE, C.BRONZE_TABLE_RAW_LISTINGS])
_KEY_PARTS = re.compile(r"source=([^/]+)/ingestion_date=([^/]+)/batch_id=([^/]+)/")


def crawl_asset_key(site: SiteConfig) -> AssetKey:
    return AssetKey([C.LAYER_BRONZE, f"{site.name}_listing_files"])


# =============================================================================
# 1. Crawl assets (factory)
# =============================================================================
def build_crawl_asset(site: SiteConfig) -> AssetsDefinition:
    key = crawl_asset_key(site)

    @asset(
        key=key,
        group_name=C.DAGSTER_GROUP_BRONZE,
        kinds={"python", "s3"},
        description=f"Crawl {site.display_name} ({site.base_url}) and land raw HTML/JSONL "
        "in on-prem object storage (bronze).",
        tags={"layer": C.LAYER_BRONZE, "source": site.name, **site.tags},
        metadata={"base_url": site.base_url, "fetcher": site.fetcher.value,
                  "start_urls": MetadataValue.json([u.url for u in site.start_urls]),
                  "province_start_urls": MetadataValue.json(
                      [u.url for u in site.province_start_urls])},
        retry_policy=RetryPolicy(max_retries=C.DAGSTER_ASSET_RETRIES,
                                 delay=C.DAGSTER_ASSET_RETRY_DELAY_SECONDS,
                                 backoff=Backoff.EXPONENTIAL),
        check_specs=[AssetCheckSpec("has_records", asset=key,
                                    description="Crawl produced at least one listing")],
        # Limit parallel browsers: set a pool limit for "crawler" in dagster.yaml
        pool="crawler",
    )
    def _crawl_asset(
        context: AssetExecutionContext,
        object_storage: ObjectStorageResource,
        postgres: PostgresResource,
        crawler_settings: CrawlerSettingsResource,
    ) -> MaterializeResult:
        settings = crawler_settings.get()
        storage = object_storage.get_client()
        pg = postgres.get_client()
        storage.ensure_bucket()
        pg.ensure_bronze_schema()

        started_at = utc_now()
        ingestion_date = local_today(settings.timezone).isoformat()
        batch_id = f"{started_at:%Y%m%dT%H%M%SZ}_{site.name}_{context.run_id[:8]}"
        pg.start_batch(batch_id, site.name, context.run_id, started_at)

        object_keys: list[str] = []
        html_pages = 0
        buffer: list[dict[str, Any]] = []
        key_kwargs = {"source": site.name, "ingestion_date": ingestion_date, "batch_id": batch_id}
        obj_meta = {"source": site.name, "batch_id": batch_id, "run_id": context.run_id}

        def flush(force: bool = False) -> None:
            while buffer and (force or len(buffer) >= C.RECORDS_PER_OBJECT):
                chunk = buffer[: C.RECORDS_PER_OBJECT]
                del buffer[: C.RECORDS_PER_OBJECT]
                obj_key = C.OBJECT_KEY_LISTINGS.format(part=len(object_keys) + 1, **key_kwargs)
                storage.put_jsonl_gz(obj_key, chunk, {**obj_meta, "records": str(len(chunk))})
                object_keys.append(obj_key)

        crawler = build_crawler(site, settings, context.log, batch_id)
        try:
            for page in crawler.crawl():
                if settings.crawler_save_raw_html:
                    html_pages += 1
                    storage.put_html_gz(
                        C.OBJECT_KEY_RAW_HTML.format(page=html_pages, **key_kwargs),
                        page.fetch.html,
                        {**obj_meta, "url": page.fetch.final_url[:1024],
                         "scraped_at": page.fetch.fetched_at.isoformat()},
                    )
                buffer.extend(page.records)
                flush()
            flush(force=True)
        except Exception as exc:
            pg.finish_batch(batch_id, "failed", {**crawler.stats.as_dict(), "fatal": str(exc)},
                            len(object_keys), utc_now())
            raise

        stats = crawler.stats.as_dict()
        if stats["records"] == 0:
            status = "failed"
        elif stats["pages_failed"]:
            status = "partial"
        else:
            status = "success"
        pg.finish_batch(batch_id, status, stats, len(object_keys), utc_now())

        return MaterializeResult(
            metadata={
                "batch_id": batch_id,
                "status": status,
                "records": stats["records"],
                "pages_ok": stats["pages_ok"],
                "pages_failed": stats["pages_failed"],
                "start_urls_crawled": stats["start_urls"],
                "blocked_by_bot_protection": stats["blocked"],
                "raw_html_pages": html_pages,
                "objects_written": len(object_keys),
                "bucket": storage.bucket,
                "object_keys": MetadataValue.json(object_keys[:50]),
                "errors": MetadataValue.json(stats["errors"]),
            },
            check_results=[
                AssetCheckResult(
                    check_name="has_records",
                    passed=stats["records"] > 0,
                    severity=AssetCheckSeverity.WARN,
                    metadata={"records": stats["records"]},
                )
            ],
        )

    return _crawl_asset


def build_crawl_assets() -> list[AssetsDefinition]:
    settings = get_settings()
    return [build_crawl_asset(site) for site in C.get_enabled_websites(settings.enabled_websites)]


def build_crawl_batches_spec(crawl_assets: list[AssetsDefinition]) -> AssetSpec:
    """`bronze.crawl_batches` is written as a side effect of the crawl assets.
    Declared as an external asset so the dbt source has a node in the lineage."""
    return AssetSpec(
        key=AssetKey([C.SCHEMA_BRONZE, C.BRONZE_TABLE_CRAWL_BATCHES]),
        deps=[a.key for a in crawl_assets],
        group_name=C.DAGSTER_GROUP_BRONZE,
        kinds={"postgres"},
        description="Crawl batch audit table (written by the crawl assets).",
    )


# =============================================================================
# 2. Object storage -> Postgres bronze.raw_listings
# =============================================================================
def build_raw_listings_asset(crawl_assets: list[AssetsDefinition]) -> AssetsDefinition:
    @asset(
        key=RAW_LISTINGS_KEY,
        deps=[a.key for a in crawl_assets],
        group_name=C.DAGSTER_GROUP_BRONZE,
        kinds={"postgres"},
        description="Load every not-yet-loaded JSONL file from object storage into "
        "bronze.raw_listings (JSONB). Idempotent via bronze.ingestion_manifest.",
        tags={"layer": C.LAYER_BRONZE},
        check_specs=[AssetCheckSpec("no_failed_files", asset=RAW_LISTINGS_KEY)],
    )
    def raw_listings(
        context: AssetExecutionContext,
        object_storage: ObjectStorageResource,
        postgres: PostgresResource,
    ) -> MaterializeResult:
        storage = object_storage.get_client()
        pg = postgres.get_client()
        storage.ensure_bucket()
        pg.ensure_bronze_schema()

        loaded = pg.loaded_object_keys()
        pending = sorted(k for k in storage.list_keys(C.OBJECT_PREFIX_LISTINGS + "/", ".jsonl.gz")
                         if k not in loaded)
        context.log.info(f"{len(pending)} new object(s) to load into bronze.raw_listings")

        totals = {"files": 0, "rows": 0, "inserted": 0, "updated": 0}
        failed: list[str] = []
        for obj_key in pending:
            match = _KEY_PARTS.search(obj_key)
            if not match:
                context.log.warning(f"Skipping unexpected key {obj_key}")
                continue
            source_name, ingestion_date_str, batch_id = match.groups()
            ingestion_date = date.fromisoformat(ingestion_date_str)
            try:
                records = storage.read_jsonl_gz(obj_key)
                result = pg.load_raw_object(obj_key, source_name, batch_id, ingestion_date, records)
            except Exception as exc:  # noqa: BLE001 - record & continue with other files
                context.log.error(f"Failed to load {obj_key}: {exc}")
                pg.mark_manifest_failed(obj_key, source_name, batch_id, ingestion_date, str(exc))
                failed.append(obj_key)
                continue
            totals["files"] += 1
            for k in ("rows", "inserted", "updated"):
                totals[k] += result[k]

        return MaterializeResult(
            metadata={**totals, "failed_files": MetadataValue.json(failed)},
            check_results=[
                AssetCheckResult(check_name="no_failed_files", passed=not failed,
                                 severity=AssetCheckSeverity.ERROR,
                                 metadata={"failed": len(failed)})
            ],
        )

    return raw_listings
