"""Crawler base class + config-driven GenericCrawler.

A crawler yields `PageResult`s (one per fetched page). Each record is a *raw*
dict (strings as they appear on the site) plus lineage/audit metadata.
Typing & cleaning happen later in the dbt silver layer.
"""

from __future__ import annotations

import random
import re
import time
from dataclasses import dataclass, field, replace
from typing import Any, Iterator
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup

from property_etl.config import constant as C
from property_etl.config.models import SiteConfig, StartUrl
from property_etl.config.settings import Settings
from property_etl.crawlers.fetchers import BaseFetcher, CurlCffiFetcher, FetchResult, build_fetcher
from property_etl.crawlers.parsers import clean_text, extract, jsonld_listings, make_soup
from property_etl.utils.hashing import record_hash, short_hash


class BlockedError(RuntimeError):
    """The site answered with a bot-protection / challenge page instead of listings."""


@dataclass
class PageResult:
    page_number: int
    start_url: StartUrl
    fetch: FetchResult
    records: list[dict[str, Any]]


@dataclass
class CrawlStats:
    pages_ok: int = 0
    pages_failed: int = 0
    pages_skipped_robots: int = 0
    records: int = 0
    duplicates_skipped: int = 0
    start_urls: int = 0
    blocked: bool = False
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "pages_ok": self.pages_ok,
            "pages_failed": self.pages_failed,
            "pages_skipped_robots": self.pages_skipped_robots,
            "records": self.records,
            "duplicates_skipped": self.duplicates_skipped,
            "start_urls": self.start_urls,
            "blocked": self.blocked,
            "errors": self.errors[:20],
        }


class BaseCrawler:
    """Override `parse_listings` / `iter_pages` in site-specific subclasses."""

    def __init__(self, site: SiteConfig, settings: Settings, logger, batch_id: str):
        self.site = site
        self.settings = settings
        self.log = logger
        self.batch_id = batch_id
        self.stats = CrawlStats()
        self._seen_ids: set[str] = set()
        self._robots: RobotFileParser | None = None
        self.max_pages = settings.crawler_max_pages or site.max_pages

    # ------------------------------------------------------------------ main
    def crawl(self) -> Iterator[PageResult]:
        fetcher = build_fetcher(
            self.site.fetcher,
            self.log,
            proxy=self.settings.crawler_proxy,
            headers=self.site.extra_headers,
            headless=self.settings.crawler_headless,
        )
        start_urls = self.get_start_urls()
        self.stats.start_urls = len(start_urls)
        self.log.info(f"[{self.site.name}] {len(start_urls)} start URL(s), max_pages={self.max_pages}")
        with fetcher:
            for n, start_url in enumerate(start_urls, start=1):
                where = f" [{start_url.province}]" if start_url.province else ""
                self.log.info(f"[{self.site.name}] ({n}/{len(start_urls)}){where} crawling {start_url.url}")
                if n > 1:
                    self.polite_sleep()
                try:
                    for page_number, fetch in self.iter_pages(fetcher, start_url):
                        records = self._process_page(fetch, start_url, page_number)
                        yield PageResult(page_number, start_url, fetch, records)
                        if not records:
                            self.log.info(f"[{self.site.name}] no listings on page {page_number}, stop")
                            break
                except BlockedError as exc:
                    # Stop the whole site: hammering a challenge page only makes it worse.
                    self.stats.blocked = True
                    self.stats.pages_failed += 1
                    self.stats.errors.append(str(exc))
                    self.log.error(f"[{self.site.name}] {exc} - stopping this site")
                    return
                except Exception as exc:  # noqa: BLE001 - one start URL must not kill the site
                    self.stats.pages_failed += 1
                    msg = f"{start_url.url}: {type(exc).__name__}: {exc}"
                    self.stats.errors.append(msg)
                    self.log.error(f"[{self.site.name}] {msg}")

    def get_start_urls(self) -> tuple[StartUrl, ...]:
        """National `start_urls`, or one search page per province (Aceh -> Papua)
        when CRAWL_BY_PROVINCE=true and the site defines `province_start_urls`."""
        if not (self.settings.crawl_by_province and self.site.province_start_urls):
            return self.site.start_urls
        urls: list[StartUrl] = []
        for province in C.get_provinces(self.settings.crawl_provinces):
            slug = self.site.province_slugs.get(province.key, province.key)
            if slug is None:  # site has no page for this province
                continue
            for template in self.site.province_start_urls:
                urls.append(replace(template, url=template.url.format(province=slug),
                                    province=province.name))
        return tuple(urls)

    # ------------------------------------------------------------ pagination
    def build_page_url(self, start_url: str, page: int) -> str:
        pag = self.site.pagination
        if pag.mode == "path" and pag.path_template:
            return pag.path_template.format(url=start_url.rstrip("/"), page=page)
        if page == pag.start and pag.mode == "query":
            return start_url
        parsed = urlparse(start_url)
        query = dict(parse_qsl(parsed.query))
        query[pag.param] = str(page)
        return urlunparse(parsed._replace(query=urlencode(query)))

    def iter_pages(self, fetcher: BaseFetcher, start_url: StartUrl) -> Iterator[tuple[int, FetchResult]]:
        """Default: numbered pages (query / path). Yields (page_number, FetchResult)."""
        first = self.site.pagination.start
        for i, page in enumerate(range(first, first + self.max_pages)):
            url = self.build_page_url(start_url.url, page)
            if not self.allowed_by_robots(url):
                self.stats.pages_skipped_robots += 1
                self.log.warning(f"[{self.site.name}] robots.txt disallows {url}, skipping")
                return
            if i > 0:
                self.polite_sleep()
            fetch = fetcher.fetch(url, wait_for_selector=self.site.wait_for_selector)
            if not fetch.ok:
                self.stats.pages_failed += 1
                self.stats.errors.append(f"{url}: HTTP {fetch.status_code}")
                return
            self.stats.pages_ok += 1
            yield page - first + 1, fetch

    def polite_sleep(self) -> None:
        low, high = self.site.request_delay
        time.sleep(random.uniform(low, high))

    # ---------------------------------------------------------------- robots
    def allowed_by_robots(self, url: str) -> bool:
        if not self.settings.crawler_respect_robots_txt:
            return True
        if self._robots is None:
            self._robots = RobotFileParser()
            text = CurlCffiFetcher(self.log).get_text(self.site.base_url.rstrip("/") + "/robots.txt")
            self._robots.parse(text.splitlines() if text else [])
        return self._robots.can_fetch("*", url)

    # --------------------------------------------------------------- parsing
    def parse_listings(self, soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
        """Config-driven parsing using `site.selectors`, JSON-LD as fallback."""
        selectors = self.site.selectors
        records: list[dict[str, Any]] = []
        card_selector = selectors.get("listing_card")
        if card_selector:
            for card in soup.select(card_selector):
                record = {
                    key: extract(card, spec, base_url=self.site.base_url)
                    for key, spec in selectors.items()
                    if key != "listing_card"
                }
                record["_card_text"] = (clean_text(card.get_text(" ", strip=True)) or "")[
                    : C.CARD_TEXT_MAX_CHARS
                ]
                record["_parser"] = "css"
                if record.get("url") or record.get("title"):
                    records.append(record)
        if not records and self.site.use_jsonld_fallback:
            records = jsonld_listings(soup, self.site.base_url)
            if records:
                self.log.info(f"[{self.site.name}] used JSON-LD fallback ({len(records)} items)")
        return records

    def extract_listing_id(self, record: dict[str, Any]) -> str:
        url = record.get("url") or ""
        if self.site.listing_id_regex and url:
            match = re.search(self.site.listing_id_regex, url)
            if match:
                return match.group(1)
        # Fallback: deterministic hash of URL (or title+price when URL missing)
        basis = url.split("?")[0] if url else f"{record.get('title')}|{record.get('price')}"
        return "h_" + short_hash(basis)

    # ------------------------------------------------------------- enrichment
    def _process_page(self, fetch: FetchResult, start_url: StartUrl, page_number: int) -> list[dict]:
        soup = make_soup(fetch.html)
        raw_records = self.parse_listings(soup, fetch.final_url)
        if not raw_records and self.is_challenge_page(fetch.html):
            raise BlockedError(f"bot-protection page at {fetch.final_url}")
        records: list[dict[str, Any]] = []
        for position, raw in enumerate(raw_records, start=1):
            listing_id = self.extract_listing_id(raw)
            if listing_id in self._seen_ids:
                self.stats.duplicates_skipped += 1
                continue
            self._seen_ids.add(listing_id)
            records.append(self.enrich(raw, listing_id, start_url, page_number, position, fetch))
        self.stats.records += len(records)
        self.log.info(
            f"[{self.site.name}] page {page_number} {fetch.final_url} -> {len(records)} listings "
            f"({fetch.fetcher}, {fetch.elapsed_seconds}s)"
        )
        return records

    @staticmethod
    def is_challenge_page(html: str) -> bool:
        head = (html or "")[:20_000].lower()
        return any(marker in head for marker in C.BOT_CHALLENGE_MARKERS)

    def enrich(self, raw: dict[str, Any], listing_id: str, start_url: StartUrl,
               page_number: int, position: int, fetch: FetchResult) -> dict[str, Any]:
        record: dict[str, Any] = {
            C.COL_SOURCE_NAME: self.site.name,
            "listing_id": listing_id,
            **raw,
            "property_type": start_url.property_type,
            "listing_type": start_url.listing_type.value,
            "currency": self.site.currency,
            "country": self.site.country,
            "start_url": start_url.url,
            "province_filter": start_url.province,
            "page_url": fetch.final_url,
            "page_number": page_number,
            "position": position,
            "fetcher": fetch.fetcher,
        }
        record[C.COL_RECORD_HASH] = record_hash(record, C.HASH_EXCLUDED_FIELDS)
        record[C.COL_SCRAPED_AT] = fetch.fetched_at.isoformat()
        record[C.COL_BATCH_ID] = self.batch_id
        return record



class GenericCrawler(BaseCrawler):
    """Pure config-driven crawler: no code needed for a new website."""
