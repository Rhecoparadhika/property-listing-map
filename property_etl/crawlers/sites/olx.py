"""OLX Indonesia's public AMP category pages (static HTML, numbered pages)."""

from __future__ import annotations

import re
from typing import Any, Iterator

from bs4 import BeautifulSoup

from property_etl.config.models import StartUrl
from property_etl.crawlers.base import BaseCrawler
from property_etl.crawlers.fetchers import BaseFetcher, FetchResult
from property_etl.crawlers.parsers import clean_text

_SPEC_PATTERNS = {
    "bedrooms": re.compile(r"(\d+)\s*(?:KT|kamar tidur|bed)", re.I),
    "bathrooms": re.compile(r"(\d+)\s*(?:KM|kamar mandi|bath)", re.I),
    "building_area": re.compile(r"(\d+[.,]?\d*)\s*m(?:2|²)", re.I),
}


class OlxCrawler(BaseCrawler):
    def iter_pages(self, fetcher: BaseFetcher, start_url: StartUrl) -> Iterator[tuple[int, FetchResult]]:
        # AMP category pages are accessible as regular public HTML and avoid the
        # JavaScript shell returned by OLX's main listing route. Pagination is
        # handled by BaseCrawler's query-param logic.
        yield from super().iter_pages(fetcher, start_url)

    def parse_listings(self, soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
        records = []
        for card in soup.select("a.inner-container[href*='/item/']"):
            url = card.get("href")
            if url:
                from urllib.parse import urljoin
                url = urljoin("https://www.olx.co.id", url)
            specs = clean_text((card.select_one(".main-info") or card).get_text(" ", strip=True)) or ""
            record = {
                "title": clean_text((card.select_one(".item-title") or card).get_text(" ", strip=True)),
                "price": clean_text((card.select_one(".item-price") or card).get_text(" ", strip=True)),
                "location": clean_text((card.select_one(".item-location") or card).get_text(" ", strip=True)),
                "posted_at": clean_text((card.select_one(".item-date") or card).get_text(" ", strip=True)),
                "specs": specs,
                "url": url,
                "image_url": (card.select_one("amp-img[src]") or {}).get("src"),
                "_parser": "olx_amp",
                "_card_text": clean_text(card.get_text(" ", strip=True)) or "",
            }
            for key, pattern in _SPEC_PATTERNS.items():
                match = pattern.search(specs)
                record[key] = match.group(1) if match else None
            records.append(record)
        if records:
            return records
        # OLX sometimes redirects AMP requests to its regular card markup.
        for card in soup.select('[data-aut-id="itemBox"]'):
            link = card.select_one("a[href*='/item/']")
            if not link:
                continue
            from urllib.parse import urljoin

            def card_text(selector: str) -> str | None:
                return clean_text((card.select_one(selector) or card).get_text(" ", strip=True))

            records.append({
                "title": card_text('[data-aut-id="itemTitle"]'),
                "price": card_text('[data-aut-id="itemPrice"]'),
                "location": card_text('[data-aut-id="item-location"]'),
                "url": urljoin("https://www.olx.co.id", link.get("href")),
                "image_url": (card.select_one("img[src], img[data-src]") or {}).get("src")
                or (card.select_one("img[data-src]") or {}).get("data-src"),
                "_parser": "olx_regular",
                "_card_text": clean_text(card.get_text(" ", strip=True)) or "",
            })
        return records

    def enrich(self, raw, listing_id, start_url, page_number, position, fetch):
        record = super().enrich(raw, listing_id, start_url, page_number, position, fetch)
        lower = f"{start_url.url} {raw.get('_card_text', '')}".lower()
        if "disewakan" in lower or "sewa" in lower:
            record["listing_type"] = "rent"
        if "tanah" in lower or "kavling" in lower:
            record["property_type"] = "land"
        elif "apart" in lower or "kondo" in lower:
            record["property_type"] = "apartment"
        elif "ruko" in lower:
            record["property_type"] = "shophouse"
        elif "gudang" in lower or "kantor" in lower or "komersil" in lower:
            record["property_type"] = "commercial"
        elif "rumah" in lower or "house" in lower:
            record["property_type"] = "house"
        return record
