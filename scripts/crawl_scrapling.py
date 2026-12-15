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
import json
import logging
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup
from psycopg2.extras import Json
from scrapling.spiders import Request, Response, Spider

from property_etl.config import constant as C
from property_etl.config.models import ListingType, StartUrl
from property_etl.config.settings import get_settings
from property_etl.crawlers.base import BlockedError
from property_etl.crawlers.fetchers import FetchResult
from property_etl.crawlers.registry import build_crawler
from property_etl.storage import ObjectStorageClient, PostgresClient
from property_etl.utils.time import local_today, utc_now

REQUESTED_SITES = tuple(site.name for site in C.WEBSITES if site.enabled)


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
        # Some sources (currently Brighton) use zero-based result pages.
        return max(0, int(value))
    except (TypeError, ValueError):
        return 1


def _knightfrank_page_number(url: str) -> int:
    query = parse_qs(urlparse(url).query)
    try:
        offset = int(query.get("offset", ["0"])[0])
        limit = max(1, int(query.get("limit", ["48"])[0]))
        return offset // limit + 1
    except (TypeError, ValueError):
        return 1


def _knightfrank_next_page(html: str, current_url: str) -> str | None:
    """Read API pagination metadata; Knight Frank uses offset/limit, not page=N."""
    try:
        payload = json.loads(html)
        next_offset = int(payload.get("Offset", 0)) + int(payload.get("Limit", 0))
        total = int(payload.get("Total", 0))
    except (json.JSONDecodeError, TypeError, ValueError):
        return None
    return _query_page(current_url, "offset", next_offset) if next_offset < total else None


def _era_next_page(html: str, current_url: str) -> str | None:
    """ERA exposes page counts in JSON; keep the method=buy/rent filter.

    Its API's own ``links.next`` omits the method parameter, which would mix
    sale and rent records after page one, so the next URL is rebuilt locally.
    """
    try:
        pagination = json.loads(html)["meta"]["pagination"]
        current = int(pagination["current_page"])
        total_pages = int(pagination["total_pages"])
    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
        return None
    return _query_page(current_url, "page", current + 1) if current < total_pages else None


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


def _resume_progress(postgres, site_name: str, previous_batch_id: str) -> dict[str, dict]:
    """Return the last persisted page per search URL for an interrupted batch."""
    query = f"""
        select payload->>'start_url' as start_url,
               max((payload->>'page_number')::integer) as max_page,
               (array_agg(payload->>'page_url'
                   order by (payload->>'page_number')::integer desc))[1] as page_url
        from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTINGS}
        where source_name = %s and last_batch_id = %s
        group by payload->>'start_url'
    """
    with postgres.connection() as conn, conn.cursor() as cur:
        cur.execute(query, (site_name, previous_batch_id))
        return {
            start_url: {"max_page": max_page, "page_url": page_url}
            for start_url, max_page, page_url in cur.fetchall()
            if start_url and max_page and page_url
        }


def _mark_previous_batch_partial(postgres, batch_id: str) -> None:
    """Close an interrupted audit row before recording its continuation batch."""
    with postgres.connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"""select source_name from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_CRAWL_BATCHES}
                where batch_id = %s and status = 'running'""",
            (batch_id,),
        )
        batch = cur.fetchone()
        if not batch:
            return
        site_name = batch[0]
        cur.execute(
            f"""select records.record_count, coalesce(sum(last_page), 0)
                from (
                    select max((payload->>'page_number')::integer) as last_page
                    from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTINGS}
                    where source_name = %s and last_batch_id = %s
                    group by payload->>'start_url'
                ) progress
                cross join (
                    select count(*) as record_count
                    from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTINGS}
                    where source_name = %s and last_batch_id = %s
                ) records
                group by records.record_count""",
            (site_name, batch_id, site_name, batch_id),
        )
        page_count, records = cur.fetchone()
        # Older database versions may not persist every page for a category with
        # no matching cards; the batch still has its previous known page count.
        cur.execute(
            f"""select count(*) from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_INGESTION_MANIFEST}
                where source_name = %s and batch_id = %s and status = 'loaded'""",
            (site_name, batch_id),
        )
        objects_written = cur.fetchone()[0]
        cur.execute(
            f"""update {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_CRAWL_BATCHES}
                set status = 'partial', pages_ok = %s, pages_failed = 0, records = %s,
                    objects_written = %s, stats = %s, finished_at = now(), updated_at = now()
                where batch_id = %s and status = 'running'""",
            (page_count, records, objects_written,
             Json({"paused": True, "resume_batch_id": batch_id,
                   "pages_ok": page_count, "records": records}), batch_id),
        )


def crawl_site(site_name: str, max_pages: int, storage, postgres, settings,
               resume_batch_id: str | None = None) -> dict:
    site = C.get_website(site_name)
    started = utc_now()
    batch_id = f"{started:%Y%m%dT%H%M%SZ}_{site.name}_scrapling"
    ingestion_date = local_today(settings.timezone)
    storage.ensure_bucket()
    postgres.ensure_bronze_schema()
    postgres.start_batch(batch_id, site.name, "scrapling-full-crawl", started)

    log = logging.getLogger(f"scrapling.{site.name}")
    log.setLevel(getattr(logging, settings.log_level.upper(), logging.INFO))
    etl = build_crawler(site, settings, log, batch_id)
    seeds = {start.url: start for start in site.start_urls}
    resume_progress = (
        _resume_progress(postgres, site.name, resume_batch_id)
        if resume_batch_id else {}
    )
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
                progress = resume_progress.get(seed.url)
                if progress:
                    if site.name == "knightfrank":
                        query = parse_qs(urlparse(progress["page_url"]).query)
                        limit = int(query.get("limit", ["48"])[0])
                        resume_url = _query_page(
                            progress["page_url"], "offset", progress["max_page"] * limit
                        )
                        next_page = progress["max_page"] + 1
                    else:
                        next_page = progress["max_page"] + 1
                        resume_url = _query_page(
                            progress["page_url"], site.pagination.param, next_page
                        )
                    logger.info(
                        "Resuming %s from page %s (last persisted page %s)",
                        seed.url, next_page, progress["max_page"],
                    )
                else:
                    resume_url = seed.url
                yield Request(resume_url, callback=self.parse, headers=site.extra_headers,
                              meta={"start_url": seed.url})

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
            page_number = (
                _knightfrank_page_number(url) if site.name == "knightfrank"
                else _page_number(url, site.pagination.param)
            )
            html = response.body.decode("utf-8", errors="replace")

            if response.status < 200 or response.status >= 300:
                retry = int(meta.get("http_retry", 0))
                if response.status in {429, 500, 502, 503, 504} and retry < 3:
                    retry_url = _query_page(url, "_crawl_retry", retry + 1)
                    logger.warning(
                        "[%s] HTTP %s at page %s; retry %s/3",
                        site.name, response.status, page_number, retry + 1,
                    )
                    yield Request(
                        retry_url, headers=site.extra_headers, callback=self.parse,
                        meta={"start_url": seed_url, "http_retry": retry + 1},
                    )
                    return
                state["pages_failed"] += 1
                state["errors"].append(f"{url}: HTTP {response.status}")
                return

            page_counts[seed_url] = page_counts.get(seed_url, 0) + 1
            state["pages_ok"] += 1

            if settings.crawler_save_raw_html:
                raw_key = C.OBJECT_KEY_RAW_HTML.format(page=state["pages_ok"], **key_kwargs)
                storage.put_html_gz(raw_key, html, {**object_metadata, "url": url[:1024]})
                object_keys.append(raw_key)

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

            if site.name == "knightfrank":
                next_url = _knightfrank_next_page(html, url)
            elif site.name == "era":
                next_url = _era_next_page(html, url)
            else:
                next_url = _find_next_page(soup, url, site.pagination.param)
            if not next_url and site.pagination.mode == "query" and site.name not in {"knightfrank", "era"}:
                next_url = _query_page(seed_url, site.pagination.param, page_number + 1)
            if next_url and next_url != url:
                yield Request(
                    next_url, headers=site.extra_headers,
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
    parser.add_argument(
        "--resume-batch-id", default=None,
        help="continue each source after its last persisted page in this interrupted batch",
    )
    parser.add_argument(
        "--skip-details", action="store_true",
        help="skip the automatic detail-page + dbt job (useful while tuning search selectors)",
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
    if args.resume_batch_id:
        _mark_previous_batch_partial(postgres, args.resume_batch_id)
    for site in sites:
        try:
            result = crawl_site(
                site, max(0, args.max_pages), storage, postgres, settings,
                resume_batch_id=args.resume_batch_id,
            )
        except KeyboardInterrupt:
            raise
        except Exception as exc:  # continue to the next domain after one failure
            result = {"site": site, "status": "failed",
                      "error": f"{type(exc).__name__}: {exc}"}
        print(result, flush=True)

    if not args.skip_details:
        dagster = shutil.which("dagster")
        if not dagster:
            candidate = Path(sys.executable).with_name(
                "dagster.exe" if os.name == "nt" else "dagster"
            )
            dagster = str(candidate) if candidate.exists() else None
        if not dagster:
            raise RuntimeError("dagster executable not found in the active environment")
        env = os.environ.copy()
        env["ENABLED_WEBSITES"] = ",".join(sites)
        env["DETAIL_CRAWL_ENABLED"] = "true"
        env["DETAIL_MAX_PER_RUN"] = "0"
        print(
            {"detail_sites": sites, "detail_max_per_site": "unlimited", "status": "starting"},
            flush=True,
        )
        subprocess.run(
            [dagster, "job", "execute", "-m", "property_etl.definitions",
             "-j", "listing_details_and_transform"],
            cwd=C.PROJECT_ROOT,
            env=env,
            check=True,
        )


if __name__ == "__main__":
    main()
