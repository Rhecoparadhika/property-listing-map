"""Crawl all listing-result pages for the requested Indonesian property sites.

Examples:
    python -m scripts.crawl_scrapling --sites all
    python -m scripts.crawl_scrapling --sites harcourts,remax --max-pages 20

The full crawl follows result pagination until the site stops returning new
listings. Robots.txt and crawl-delay rules are enabled. No stealth/browser mode
is used to bypass challenges; a blocked site is recorded and skipped.
"""

from __future__ import annotations

import argparse
import logging
import re
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup
from scrapling.spiders import Request, Response, Spider

from property_etl.config import constant as C
from property_etl.config.models import ListingType, StartUrl
from property_etl.config.settings import get_settings
from property_etl.crawlers.base import BlockedError, GenericCrawler
from property_etl.crawlers.fetchers import FetchResult
from property_etl.storage import ObjectStorageClient, PostgresClient
from property_etl.utils.time import local_today, utc_now


REQUESTED_SITES = (
    "knightfrank", "raywhite", "olx", "rumah123", "cariproperti",
    "brighton", "era", "remax", "harcourts",
)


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


def _page_number(url: str, param: str) -> int:
    value = parse_qs(urlparse(url).query).get(param, ["1"])[0]
    try:
        return max(1, int(value))
    except (TypeError, ValueError):
        return 1


def _find_next_page(soup: BeautifulSoup, current_url: str, page_param: str) -> str | None:
    current = _page_number(current_url, page_param)
    candidates: list[tuple[int, str]] = []
    for anchor in soup.select("a[href]"):
        href = (anchor.get("href") or "").strip()
        if not href or href.startswith(("#", "javascript:")):
            continue
        target = urljoin(current_url, href)
        parsed = urlparse(target)
        page_values = parse_qs(parsed.query).get(page_param)
        if not page_values:
            continue
        try:
            number = int(page_values[0])
        except (TypeError, ValueError):
            continue
        if number > current:
            candidates.append((number, target))
    if candidates:
        # The smallest higher page number is the next result page, even when the
        # page also shows a distant final-page link (e.g. page=2500).
        return min(candidates, key=lambda item: item[0])[1]
    return None


def _query_page(url: str, param: str, page: int) -> str:
    parsed = urlparse(url)
    query = parse_qs(parsed.query, keep_blank_values=True)
    query[param] = [str(page)]
    flat = [(key, value) for key, values in query.items() for value in values]
    return urlunparse(parsed._replace(query=urlencode(flat)))


def _root_domain(host: str) -> str:
    return host[4:] if host.startswith("www.") else host


def crawl_site(site_name: str, max_pages: int, storage, postgres, settings) -> dict:
    site = C.get_website(site_name)
    started = utc_now()
    batch_id = f"{started:%Y%m%dT%H%M%SZ}_{site.name}_scrapling"
    ingestion_date = local_today(settings.timezone)
    storage.ensure_bucket()
    postgres.ensure_bronze_schema()
    postgres.start_batch(batch_id, site.name, "scrapling-full-crawl", started)

    log = logging.getLogger(f"scrapling.{site.name}")
    log.setLevel(getattr(logging, settings.log_level.upper(), logging.INFO))
    etl = GenericCrawler(site, settings, log, batch_id)
    seeds = {start.url: start for start in site.start_urls}
    logger = logging.getLogger(f"scrapling.{site.name}.run")
    logger.setLevel(getattr(logging, settings.log_level.upper(), logging.INFO))

    state = {
        "pages_ok": 0,
        "pages_failed": 0,
        "pages_skipped_robots": 0,
        "records": 0,
        "blocked": False,
        "errors": [],
        "objects_written": 0,
    }
    record_buffer: list[dict] = []
    object_keys: list[str] = []
    page_counts: dict[str, int] = {}
    key_kwargs = {
        "source": site.name,
        "ingestion_date": ingestion_date.isoformat(),
        "batch_id": batch_id,
    }
    object_metadata = {"source": site.name, "batch_id": batch_id, "run_id": "scrapling-full-crawl"}

    def flush_records(force: bool = False) -> None:
        while record_buffer and (force or len(record_buffer) >= C.RECORDS_PER_OBJECT):
            chunk = record_buffer[: C.RECORDS_PER_OBJECT]
            del record_buffer[: C.RECORDS_PER_OBJECT]
            object_key = C.OBJECT_KEY_LISTINGS.format(
                part=state["objects_written"] + 1, **key_kwargs
            )
            storage.put_jsonl_gz(
                object_key, chunk, {**object_metadata, "records": str(len(chunk))}
            )
            postgres.load_raw_object(object_key, site.name, batch_id, ingestion_date, chunk)
            object_keys.append(object_key)
            state["objects_written"] += 1

    class ListingSpider(Spider):
        name = f"property_{site.name}"
        start_urls = [start.url for start in site.start_urls]
        allowed_domains = {_root_domain(urlparse(site.base_url).netloc)}
        robots_txt_obey = settings.crawler_respect_robots_txt
        concurrent_requests = 1
        concurrent_requests_per_domain = 1
        download_delay = max(site.request_delay[0], 2.0)
        max_blocked_retries = 0
        logging_level = logging.WARNING

        async def start_requests(self):
            for seed in site.start_urls:
                if state["blocked"]:
                    break
                yield Request(seed.url, callback=self.parse, meta={"start_url": seed.url})

        async def parse(self, response: Response):
            if state["blocked"]:
                return
            url = response.url
            meta = response.request.meta if response.request else {}
            seed_url = meta.get("start_url") or url
            seed_url = str(seed_url)
            start = seeds.get(seed_url)
            if start is None:
                parts = [part for part in urlparse(seed_url).path.split("/") if part]
                listing_type = ListingType.RENT if "sewa" in parts else ListingType.SALE
                property_type = parts[2] if len(parts) > 2 else "property"
                start = StartUrl(seed_url, property_type, listing_type)
            page_number = _page_number(url, site.pagination.param)
            page_counts[seed_url] = page_counts.get(seed_url, 0) + 1
            html = response.body.decode("utf-8", errors="replace")
            state["pages_ok"] += 1

            if settings.crawler_save_raw_html:
                raw_key = C.OBJECT_KEY_RAW_HTML.format(page=state["pages_ok"], **key_kwargs)
                storage.put_html_gz(raw_key, html, {**object_metadata, "url": url[:1024]})
                object_keys.append(raw_key)

            if response.status < 200 or response.status >= 300:
                state["pages_failed"] += 1
                state["errors"].append(f"{url}: HTTP {response.status}")
                return

            fetch = FetchResult(
                url=url,
                final_url=url,
                status_code=response.status,
                html=html,
                fetched_at=utc_now(),
                fetcher="scrapling_spider",
                elapsed_seconds=0.0,
            )
            soup = BeautifulSoup(html, "lxml")
            try:
                page_records = etl._process_page(fetch, start, page_number)
            except BlockedError as exc:
                state["blocked"] = True
                state["errors"].append(str(exc))
                logger.warning("Blocked at %s; stopping this source without bypass", url)
                return

            state["records"] += len(page_records)
            record_buffer.extend(page_records)
            flush_records()
            logger.info("[%s] page=%s records=%s url=%s", site.name, page_number,
                        len(page_records), url)

            # REMAX exposes its city/type result pages as links on the main page.
            # Follow those result pages, but leave property-detail URLs to the
            # regular detail-page ETL so this run stays focused on listings.
            if site.name == "remax" and urlparse(url).path == "/":
                search_pattern = re.compile(r"^/properties/(?:jual|sewa)/[^/]+/[^/]+/?$")
                discovered = set()
                for anchor in soup.select("a[href]"):
                    href = (anchor.get("href") or "").strip()
                    path = urlparse(urljoin(url, href)).path
                    if search_pattern.match(path):
                        target = urljoin(url, href)
                        if target not in discovered:
                            discovered.add(target)
                            yield response.follow(
                                target, callback=self.parse,
                                meta={"start_url": target},
                            )

            if not page_records:
                return
            if max_pages and page_counts[seed_url] >= max_pages:
                return

            next_url = _find_next_page(soup, url, site.pagination.param)
            if not next_url and site.pagination.mode == "query":
                next_url = _query_page(seed_url, site.pagination.param, page_number + 1)
            if next_url and next_url != url:
                yield response.follow(
                    next_url,
                    callback=self.parse,
                    meta={"start_url": seed_url},
                )

        async def on_scraped_item(self, item: dict):
            # Persist each item as it arrives. Returning None prevents Scrapling
            # from holding the entire country-scale result set in memory.
            return None

        async def on_close(self):
            flush_records(force=True)

    try:
        spider = ListingSpider(crawldir=C.PROJECT_ROOT / "output" / "scrapling_state" / batch_id)
        result = spider.start()
        spider_stats = getattr(result, "stats", None)
        if spider_stats is not None:
            robots_denied = getattr(spider_stats, "robots_disallowed_count", 0)
            state["pages_skipped_robots"] = robots_denied
            failed_requests = getattr(spider_stats, "requests_failed", 0)
            if failed_requests:
                state["pages_failed"] += failed_requests
        status = "success" if state["records"] and not state["pages_failed"] else (
            "partial" if state["records"] or state["blocked"] else "failed"
        )
        postgres.finish_batch(batch_id, status, state, state["objects_written"], utc_now())
        return {
            "site": site.name,
            "batch_id": batch_id,
            "status": status,
            "pages_ok": state["pages_ok"],
            "pages_failed": state["pages_failed"],
            "pages_skipped_robots": state["pages_skipped_robots"],
            "records": state["records"],
            "blocked": state["blocked"],
            "object_keys": object_keys[:20],
            "errors": state["errors"][:10],
        }
    except Exception as exc:
        state["errors"].append(f"{type(exc).__name__}: {exc}")
        flush_records(force=True)
        postgres.finish_batch(batch_id, "failed", state, state["objects_written"], utc_now())
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sites", default="all",
        help="comma-separated source keys, or 'all' for every website supplied",
    )
    parser.add_argument(
        "--max-pages", type=int, default=0,
        help="maximum pages per search URL; 0 follows pagination until exhausted",
    )
    args = parser.parse_args()
    if args.sites.strip().lower() == "all":
        sites = list(REQUESTED_SITES)
    else:
        sites = [name.strip().lower() for name in args.sites.split(",") if name.strip()]
    unknown = [name for name in sites if name not in {site.name for site in C.WEBSITES}]
    if unknown:
        parser.error(f"unknown site(s): {', '.join(unknown)}")

    settings, storage, postgres = _clients()
    for site in sites:
        try:
            result = crawl_site(site, max(0, args.max_pages), storage, postgres, settings)
        except KeyboardInterrupt:
            raise
        except Exception as exc:  # continue to the next domain after one failure
            result = {"site": site, "status": "failed",
                      "error": f"{type(exc).__name__}: {exc}"}
        print(result, flush=True)


if __name__ == "__main__":
    main()
