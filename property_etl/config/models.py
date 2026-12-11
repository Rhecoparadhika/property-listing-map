"""Typed configuration models used by `constant.py`."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class FetcherType(str, Enum):
    """How a page is downloaded."""

    CURL_CFFI = "curl_cffi"  # fast, impersonates a real browser TLS fingerprint
    PLAYWRIGHT = "playwright"  # full headless browser for JS-rendered sites


class ListingType(str, Enum):
    SALE = "sale"
    RENT = "rent"


@dataclass(frozen=True)
class StartUrl:
    """A category/search page to start crawling from."""

    url: str
    property_type: str  # house | apartment | land | shophouse | ...
    listing_type: ListingType = ListingType.SALE
    # Province name when the URL is a province-filtered search (filled automatically
    # from SiteConfig.province_start_urls); stored as `province_filter` in bronze.
    province: str | None = None


@dataclass(frozen=True)
class Province:
    """An Indonesian province. `key` is the default URL slug (e.g. "jawa-barat")."""

    key: str
    name: str


@dataclass(frozen=True)
class PaginationConfig:
    """How to move to the next page.

    mode:
      - "query":     append ?<param>=<n> to the start URL
      - "path":      format `path_template` with {url} and {page}
      - "load_more": click `load_more_selector` N times (Playwright only)
    """

    mode: str = "query"
    param: str = "page"
    start: int = 1
    path_template: str | None = None
    load_more_selector: str | None = None


@dataclass(frozen=True)
class SiteConfig:
    """Everything needed to crawl one property marketplace.

    `selectors` keys:
      - `listing_card` (required for HTML parsing): CSS selector of one card
      - any other key becomes a field in the bronze payload.
        Syntax: "<css selector>" -> element text
                "<css selector>@<attr>" -> attribute value
                "@<attr>" -> attribute on the card itself
        A comma list ("a, b") returns the FIRST match in document order
        (not the first selector that matches) - beware of parent/child pairs.
    Standard field names consumed by the silver layer:
      title, price, location, url, image_url, bedrooms, bathrooms,
      land_area, building_area, agent_name, posted_at, description
    """

    name: str  # unique key, lowercase, used in asset names / object paths
    display_name: str
    base_url: str
    start_urls: tuple[StartUrl, ...]
    selectors: dict[str, str]
    # Optional province-level search pages. `url` contains "{province}", which is
    # replaced by the province slug for every province in constant.PROVINCES.
    # Used instead of `start_urls` when CRAWL_BY_PROVINCE=true.
    province_start_urls: tuple[StartUrl, ...] = ()
    # Per-site slug overrides: {province key: site slug}; None = site has no page
    province_slugs: dict[str, str | None] = field(default_factory=dict)
    fetcher: FetcherType = FetcherType.CURL_CFFI
    pagination: PaginationConfig = field(default_factory=PaginationConfig)
    max_pages: int = 3
    enabled: bool = True
    country: str = "ID"
    currency: str = "IDR"
    # Regex with ONE capture group to extract the native listing id from its URL
    listing_id_regex: str | None = None
    # Playwright: wait for this selector before reading the DOM
    wait_for_selector: str | None = None
    # Use JSON-LD (<script type="application/ld+json">) as a fallback parser
    use_jsonld_fallback: bool = True
    # Python path of a custom crawler class; None = GenericCrawler
    crawler_class: str | None = None
    # Python path of the listing DETAIL page parser (property_etl.crawlers.details);
    # None = no detail crawl for this site
    detail_parser: str | None = None
    # Seconds between requests (min, max) - random jitter, be polite
    request_delay: tuple[float, float] = (2.0, 5.0)
    extra_headers: dict[str, str] = field(default_factory=dict)
    tags: dict[str, str] = field(default_factory=dict)
