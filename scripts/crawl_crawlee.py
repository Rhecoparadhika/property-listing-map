"""Crawl one listing page per configured source with Crawlee and load bronze.

Example:
    python -m scripts.crawl_crawlee --sites harcourts,remax,cariproperti

The crawler honors each site's robots.txt, uses one request at a time, and stops
when a site returns a known anti-bot challenge. Results go to object storage and
the bronze.raw_listings PostgreSQL table, matching the regular ETL layout.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import re
from datetime import date
from pathlib import Path

from crawlee.configuration import Configuration
from crawlee.crawlers import BeautifulSoupCrawler, BeautifulSoupCrawlingContext
from crawlee._types import ConcurrencySettings

from property_etl.config import constant as C
from property_etl.config.settings import get_settings
from property_etl.crawlers.base import BlockedError, GenericCrawler
from property_etl.crawlers.fetchers import FetchResult
from property_etl.storage import ObjectStorageClient, PostgresClient
from property_etl.utils.time import local_today, utc_now


def _clients():
    settings = get_settings()
    storage = ObjectStorageClient(
        settings.object_storage_endpoint,
        settings.object_storage_access_key,
        settings.object_storage_secret_key,
        settings.object_storage_bucket,
        settings.object_storage_region,
        settings.object_storage_secure,
    )
    postgres = PostgresClient(
        settings.postgres_host,
        settings.postgres_port,
        settings.postgres_user,
        settings.postgres_password,
        settings.postgres_db,
    )
    return settings, storage, postgres


async def crawl_site(site_name: str, max_pages: int, storage, postgres, settings) -> dict:
    site = C.get_website(site_name)
    started = utc_now()
    batch_id = f"{started:%Y%m%dT%H%M%SZ}_{site.name}_crawlee"
    ingestion_date = local_today(settings.timezone)
    storage.ensure_bucket()
    postgres.ensure_bronze_schema()
    postgres.start_batch(batch_id, site.name, "crawlee-cli", started)

    logger = logging.getLogger(f"crawlee.{site.name}")
    logger.setLevel(getattr(logging, settings.log_level.upper(), logging.INFO))
    etl_crawler = GenericCrawler(site, settings, logger, batch_id)
    records: list[dict] = []
    html_pages: list[tuple[str, str]] = []
    stats = {"pages_ok": 0, "pages_failed": 0, "pages_skipped_robots": 0,
             "records": 0, "blocked": False, "errors": []}

    base = site.start_urls[0]
    urls = [etl_crawler.build_page_url(base.url, page)
            for page in range(site.pagination.start, site.pagination.start + max_pages)]
    # A separate storage directory per batch avoids reusing Crawlee's request queue.
    state_dir = C.PROJECT_ROOT / "output" / "crawlee_state" / batch_id
    crawler = BeautifulSoupCrawler(
        configuration=Configuration(storage_dir=str(state_dir), purge_on_start=True),
        respect_robots_txt_file=settings.crawler_respect_robots_txt,
        max_requests_per_crawl=max_pages,
        max_request_retries=0,
        use_session_pool=False,
        concurrency_settings=ConcurrencySettings(
            min_concurrency=1, max_concurrency=1, desired_concurrency=1,
            max_tasks_per_minute=6,
        ),
        configure_logging=False,
    )

    @crawler.router.default_handler
    async def handle(context: BeautifulSoupCrawlingContext) -> None:
        request_url = context.request.url
        response = context.http_response
        html = (await response.read()).decode("utf-8", errors="replace")
        if response.status_code < 200 or response.status_code >= 300:
            stats["pages_failed"] += 1
            stats["errors"].append(f"{request_url}: HTTP {response.status_code}")
            return
        stats["pages_ok"] += 1
        if settings.crawler_save_raw_html:
            html_pages.append((request_url, html))
        fetch = FetchResult(
            url=request_url,
            final_url=request_url,
            status_code=response.status_code,
            html=html,
            fetched_at=utc_now(),
            fetcher="crawlee_beautifulsoup",
            elapsed_seconds=0.0,
        )
        try:
            page = etl_crawler._process_page(fetch, base, len(html_pages) or stats["pages_ok"])
        except BlockedError as exc:
            stats["blocked"] = True
            stats["errors"].append(str(exc))
            logger.warning("%s; stopping without retrying", exc)
            return
        records.extend(page)
        stats["records"] += len(page)

    @crawler.failed_request_handler
    async def handle_failed(context: BeautifulSoupCrawlingContext) -> None:
        stats["pages_failed"] += 1
        stats["errors"].append(
            f"{context.request.url}: Crawlee request failed after retries"
        )

    try:
        await crawler.run(urls)
        keys: list[str] = []
        key_kwargs = {
            "source": site.name,
            "ingestion_date": ingestion_date.isoformat(),
            "batch_id": batch_id,
        }
        metadata = {"source": site.name, "batch_id": batch_id, "run_id": "crawlee-cli"}
        if records:
            object_key = C.OBJECT_KEY_LISTINGS.format(part=1, **key_kwargs)
            storage.put_jsonl_gz(object_key, records, {**metadata, "records": str(len(records))})
            postgres.load_raw_object(object_key, site.name, batch_id, ingestion_date, records)
            keys.append(object_key)
        for index, (url, html) in enumerate(html_pages, start=1):
            html_key = C.OBJECT_KEY_RAW_HTML.format(page=index, **key_kwargs)
            storage.put_html_gz(html_key, html, {**metadata, "url": url[:1024]})
            keys.append(html_key)
        status = "success" if records and not stats["pages_failed"] else (
            "partial" if records else "failed"
        )
        postgres.finish_batch(batch_id, status, stats, len(keys), utc_now())
        return {"site": site.name, "batch_id": batch_id, "status": status,
                "records": len(records), "pages_ok": stats["pages_ok"],
                "pages_failed": stats["pages_failed"], "blocked": stats["blocked"],
                "object_keys": keys, "errors": stats["errors"][:10]}
    except Exception as exc:
        stats["errors"].append(f"{type(exc).__name__}: {exc}")
        postgres.finish_batch(batch_id, "failed", stats, 0, utc_now())
        raise


async def main_async(sites: list[str], max_pages: int) -> None:
    settings, storage, postgres = _clients()
    for site in sites:
        try:
            result = await crawl_site(site, max_pages, storage, postgres, settings)
        except Exception as exc:  # a failing domain must not prevent the other sites
            result = {"site": site, "status": "failed", "error": f"{type(exc).__name__}: {exc}"}
        print(result)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sites", default="harcourts,remax,cariproperti",
                        help="comma-separated source keys from constant.py")
    parser.add_argument("--max-pages", type=int, default=1,
                        help="pages per source; starts at each configured search URL")
    args = parser.parse_args()
    sites = [name.strip().lower() for name in args.sites.split(",") if name.strip()]
    unknown = [name for name in sites if name not in {site.name for site in C.WEBSITES}]
    if unknown:
        parser.error(f"unknown site(s): {', '.join(unknown)}")
    asyncio.run(main_async(sites, max(1, args.max_pages)))


if __name__ == "__main__":
    main()
