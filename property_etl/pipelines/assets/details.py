"""BRONZE layer: listing DETAIL pages.

1. `bronze/<site>_detail_files`  (one asset per website with a `detail_parser`)
   picks listings from bronze.raw_listings (new -> changed -> stale), fetches each
   detail page and lands raw HTML + parsed JSONL (gzip) in object storage.
2. `bronze/raw_listing_details`
   object storage -> Postgres `bronze.raw_listing_details` (JSONB, exactly-once via
   bronze.ingestion_manifest). Matches dbt source('bronze', 'raw_listing_details').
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
    MaterializeResult,
    MetadataValue,
    asset,
)

from property_etl.config import constant as C
from property_etl.config.models import SiteConfig
from property_etl.config.settings import get_settings
from property_etl.crawlers.details import DetailCrawler, DetailTarget
from property_etl.pipelines.assets.bronze import RAW_LISTINGS_KEY
from property_etl.pipelines.resources import (
    CrawlerSettingsResource,
    ObjectStorageResource,
    PostgresResource,
)
from property_etl.utils.time import local_today, utc_now

RAW_LISTING_DETAILS_KEY = AssetKey([C.SCHEMA_BRONZE, C.BRONZE_TABLE_RAW_LISTING_DETAILS])
_KEY_PARTS = re.compile(r"source=([^/]+)/ingestion_date=([^/]+)/batch_id=([^/]+)/")
_SAFE_ID = re.compile(r"[^0-9A-Za-z_.-]+")


def detail_asset_key(site: SiteConfig) -> AssetKey:
    return AssetKey([C.LAYER_BRONZE, f"{site.name}_detail_files"])


def build_detail_asset(site: SiteConfig) -> AssetsDefinition:
    key = detail_asset_key(site)

    @asset(
        key=key,
        deps=[RAW_LISTINGS_KEY],
        group_name=C.DAGSTER_GROUP_BRONZE,
        kinds={"python", "s3"},
        description=f"Fetch {site.display_name} listing detail pages (full description, specs, "
        "GPS, nearby places) into on-prem object storage (bronze).",
        tags={"layer": C.LAYER_BRONZE, "source": site.name, "kind": "detail", **site.tags},
        metadata={"base_url": site.base_url, "detail_parser": site.detail_parser},
        check_specs=[AssetCheckSpec("not_blocked", asset=key,
                                    description="Site did not answer with a bot-protection page")],
        pool="crawler",
    )
    def _detail_asset(
        context: AssetExecutionContext,
        object_storage: ObjectStorageResource,
        postgres: PostgresResource,
        crawler_settings: CrawlerSettingsResource,
    ) -> MaterializeResult:
        settings = crawler_settings.get()
        if not settings.detail_crawl_enabled:
            context.log.info("DETAIL_CRAWL_ENABLED=false, skipping")
            return MaterializeResult(metadata={"skipped": True},
                                     check_results=[AssetCheckResult(check_name="not_blocked", passed=True)])
        storage = object_storage.get_client()
        pg = postgres.get_client()
        storage.ensure_bucket()
        pg.ensure_bronze_schema()

        limit = settings.detail_max_per_run or None  # 0 -> no limit
        targets = [
            DetailTarget(listing_id=row[0], listing_url=row[1], listing_record_hash=row[2], reason=row[3])
            for row in pg.detail_targets(site.name, limit, settings.detail_refresh_days)
        ]
        reasons = {r: sum(1 for t in targets if t.reason == r) for r in ("new", "changed", "refresh")}
        context.log.info(f"[{site.name}] {len(targets)} detail page(s) to fetch {reasons}")

        started_at = utc_now()
        ingestion_date = local_today(settings.timezone).isoformat()
        batch_id = f"{started_at:%Y%m%dT%H%M%SZ}_{site.name}_detail_{context.run_id[:8]}"
        pg.start_batch(batch_id, site.name, context.run_id, started_at, batch_type="detail")

        key_kwargs = {"source": site.name, "ingestion_date": ingestion_date, "batch_id": batch_id}
        obj_meta = {"source": site.name, "batch_id": batch_id, "run_id": context.run_id, "kind": "detail"}
        object_keys: list[str] = []
        buffer: list[dict[str, Any]] = []

        def flush(force: bool = False) -> None:
            while buffer and (force or len(buffer) >= C.DETAIL_RECORDS_PER_OBJECT):
                chunk = buffer[: C.DETAIL_RECORDS_PER_OBJECT]
                del buffer[: C.DETAIL_RECORDS_PER_OBJECT]
                obj_key = C.OBJECT_KEY_DETAILS.format(part=len(object_keys) + 1, **key_kwargs)
                storage.put_jsonl_gz(obj_key, chunk, {**obj_meta, "records": str(len(chunk))})
                object_keys.append(obj_key)

        crawler = DetailCrawler(site, settings, context.log, batch_id)
        try:
            for result in crawler.crawl(targets):
                if settings.crawler_save_raw_html and result.fetch.html:
                    storage.put_html_gz(
                        C.OBJECT_KEY_RAW_HTML_DETAIL.format(
                            listing_id=_SAFE_ID.sub("_", result.target.listing_id), **key_kwargs),
                        result.fetch.html,
                        {**obj_meta, "url": result.fetch.final_url[:1024],
                         "scraped_at": result.fetch.fetched_at.isoformat()},
                    )
                buffer.append(result.record)
                flush()
            flush(force=True)
        except Exception as exc:
            pg.finish_batch(batch_id, "failed", {**crawler.stats.as_dict(), "fatal": str(exc)},
                            len(object_keys), utc_now())
            raise

        stats = crawler.stats.as_dict()
        if not targets:
            status = "success"
        elif stats["records"] == 0:
            status = "failed"
        elif stats["pages_failed"] or stats["blocked"]:
            status = "partial"
        else:
            status = "success"
        pg.finish_batch(batch_id, status, stats, len(object_keys), utc_now())

        return MaterializeResult(
            metadata={
                "batch_id": batch_id,
                "status": status,
                "targets": len(targets),
                "targets_by_reason": MetadataValue.json(reasons),
                "records": stats["records"],
                "pages_ok": stats["pages_ok"],
                "pages_failed": stats["pages_failed"],
                "listings_gone": stats["gone"],
                "blocked_by_bot_protection": stats["blocked"],
                "objects_written": len(object_keys),
                "errors": MetadataValue.json(stats["errors"]),
            },
            check_results=[
                AssetCheckResult(check_name="not_blocked", passed=not stats["blocked"],
                                 severity=AssetCheckSeverity.WARN,
                                 metadata={"errors": MetadataValue.json(stats["errors"][:5])})
            ],
        )

    return _detail_asset


def build_detail_assets() -> list[AssetsDefinition]:
    settings = get_settings()
    return [
        build_detail_asset(site)
        for site in C.get_enabled_websites(settings.enabled_websites)
        if site.detail_parser
    ]


def build_raw_listing_details_asset(detail_assets: list[AssetsDefinition]) -> AssetsDefinition:
    @asset(
        key=RAW_LISTING_DETAILS_KEY,
        deps=[a.key for a in detail_assets],
        group_name=C.DAGSTER_GROUP_BRONZE,
        kinds={"postgres"},
        description="Load every not-yet-loaded detail JSONL file from object storage into "
        "bronze.raw_listing_details (JSONB). Idempotent via bronze.ingestion_manifest.",
        tags={"layer": C.LAYER_BRONZE},
        check_specs=[AssetCheckSpec("no_failed_files", asset=RAW_LISTING_DETAILS_KEY)],
    )
    def raw_listing_details(
        context: AssetExecutionContext,
        object_storage: ObjectStorageResource,
        postgres: PostgresResource,
    ) -> MaterializeResult:
        storage = object_storage.get_client()
        pg = postgres.get_client()
        storage.ensure_bucket()
        pg.ensure_bronze_schema()

        loaded = pg.loaded_object_keys()
        pending = sorted(k for k in storage.list_keys(C.OBJECT_PREFIX_DETAILS + "/", ".jsonl.gz")
                         if k not in loaded)
        context.log.info(f"{len(pending)} new detail object(s) to load")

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
                result = pg.load_detail_object(obj_key, source_name, batch_id, ingestion_date, records)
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
                                 severity=AssetCheckSeverity.ERROR, metadata={"failed": len(failed)})
            ],
        )

    return raw_listing_details
