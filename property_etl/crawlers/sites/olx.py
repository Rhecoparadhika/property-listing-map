"""OLX Indonesia: client-side rendered list with a 'Muat lainnya' (load more) button."""

from __future__ import annotations

import re
from typing import Any, Iterator

from bs4 import BeautifulSoup

from property_etl.config.models import StartUrl
from property_etl.crawlers.base import BaseCrawler
from property_etl.crawlers.fetchers import BaseFetcher, FetchResult, PlaywrightFetcher

_SPEC_PATTERNS = {
    "bedrooms": re.compile(r"(\d+)\s*(?:KT|kamar tidur|bed)", re.I),
    "bathrooms": re.compile(r"(\d+)\s*(?:KM|kamar mandi|bath)", re.I),
    "building_area": re.compile(r"(\d+[.,]?\d*)\s*m(?:2|²)", re.I),
}


class OlxCrawler(BaseCrawler):
    def iter_pages(self, fetcher: BaseFetcher, start_url: StartUrl) -> Iterator[tuple[int, FetchResult]]:
        if not isinstance(fetcher, PlaywrightFetcher):
            yield from super().iter_pages(fetcher, start_url)
            return
        if not self.allowed_by_robots(start_url.url):
            self.stats.pages_skipped_robots += 1
            self.log.warning(f"[olx] robots.txt disallows {start_url.url}, skipping")
            return

        fetch = fetcher.fetch(start_url.url, wait_for_selector=self.site.wait_for_selector)
        self.stats.pages_ok += 1
        yield 1, fetch

        button = self.site.pagination.load_more_selector
        for page_number in range(2, self.max_pages + 1):
            locator = fetcher.page.locator(button)
            if locator.count() == 0:
                self.log.info("[olx] no more 'load more' button")
                return
            self.polite_sleep()
            locator.first.scroll_into_view_if_needed()
            locator.first.click()
            fetcher.page.wait_for_load_state("networkidle")
            fetcher.scroll(steps=2)
            self.stats.pages_ok += 1
            # The DOM accumulates cards; already-seen ids are de-duplicated in
            # BaseCrawler._process_page so each "page" only yields new cards.
            yield page_number, fetcher.snapshot(start_url.url)

    def parse_listings(self, soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
        records = super().parse_listings(soup, page_url)
        for record in records:
            specs = record.get("specs") or ""
            for key, pattern in _SPEC_PATTERNS.items():
                if not record.get(key):
                    match = pattern.search(specs)
                    record[key] = match.group(1) if match else None
        return records
