"""Listing DETAIL pages: one request per listing.

The search-result cards only carry a short teaser. The detail page has the full
description, the complete specification table (certificate, electricity, floors,
carport, maid room, road width, ...), GPS coordinates, nearby places and dates.

Every parser returns the same raw shape (strings as shown on the site; typing and
cleaning happen in dbt silver):

    title, description, price_text, old_price, address, province, city, district,
    latitude, longitude, date_posted, date_modified,
    attributes  {snake_case_key: "value"}   site specification table
    facilities  ["Kolam Renang", ...]
    poi         [{"category", "name", "distance_km"}]   nearby places
    flags       {"is_npl": true, ...}                   site flags
"""

from __future__ import annotations

import importlib
import json
import random
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterator
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup

from property_etl.config import constant as C
from property_etl.config.models import SiteConfig
from property_etl.config.settings import Settings
from property_etl.crawlers.base import BaseCrawler, BlockedError
from property_etl.crawlers.fetchers import CurlCffiFetcher, FetchResult, build_fetcher
from property_etl.crawlers.parsers import clean_text, iter_jsonld, make_soup
from property_etl.utils.hashing import record_hash

_CAMEL = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_DECODER = json.JSONDecoder()


def snake(key: str) -> str:
    """'maidBedrooms' -> 'maid_bedrooms', 'Luas Tanah' -> 'luas_tanah'."""
    key = _CAMEL.sub("_", key.strip())
    return re.sub(r"[^0-9a-zA-Z]+", "_", key).strip("_").lower()


def to_text(value: Any) -> str | None:
    """Normalise a JSON value to the raw string stored in bronze."""
    if value is None:
        return None
    if isinstance(value, dict):
        for k in ("formattedValue", "value", "name", "label"):
            if value.get(k) not in (None, ""):
                return to_text(value[k])
        return None
    if isinstance(value, list):
        parts = [to_text(v) for v in value]
        return ", ".join(p for p in parts if p) or None
    if isinstance(value, bool):
        return "true" if value else "false"
    text = clean_text(str(value))
    return text or None


def json_after(text: str, key: str, start: int = 0) -> Any:
    """Decode the JSON value that follows `"key":` (first occurrence after `start`)."""
    marker = f'"{key}":'
    idx = text.find(marker, start)
    if idx < 0:
        return None
    try:
        value, _ = _DECODER.raw_decode(text, idx + len(marker))
        return value
    except ValueError:
        return None


def epoch_to_iso(value: Any) -> str | None:
    try:
        ts = int(value)
    except (TypeError, ValueError):
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat() if ts > 0 else None


def empty_detail() -> dict[str, Any]:
    return {
        "title": None, "description": None, "price_text": None, "old_price": None,
        "address": None, "province": None, "city": None, "district": None,
        "latitude": None, "longitude": None, "date_posted": None, "date_modified": None,
        "attributes": {}, "facilities": [], "poi": [], "flags": {},
    }


# =============================================================================
# Parsers
# =============================================================================
class BaseDetailParser:
    """Generic: JSON-LD (RealEstateListing / Product / Residence) + <dl>/<table>
    label-value pairs + meta description. Site parsers add their own sources."""

    name = "generic_detail"

    def parse(self, html: str, url: str) -> dict[str, Any]:
        soup = make_soup(html)
        detail = empty_detail()
        self.from_jsonld(soup, detail)
        self.from_label_value_pairs(soup, detail)
        if not detail["title"]:
            h1 = soup.select_one("h1")
            detail["title"] = clean_text(h1.get_text(" ", strip=True)) if h1 else None
        if not detail["description"]:
            meta = soup.select_one('meta[name="description"], meta[property="og:description"]')
            detail["description"] = clean_text(meta.get("content")) if meta else None
        return detail

    def has_content(self, detail: dict[str, Any]) -> bool:
        return bool(detail.get("description") or detail.get("attributes"))

    # ------------------------------------------------------------ JSON-LD
    @staticmethod
    def _jsonld_nodes(soup: BeautifulSoup) -> Iterator[dict[str, Any]]:
        stack = list(iter_jsonld(soup))
        while stack:
            node = stack.pop(0)
            if isinstance(node, list):
                stack.extend(node)
            elif isinstance(node, dict):
                yield node
                stack.extend(v for k, v in node.items() if k in ("@graph", "mainEntity", "itemOffered"))

    def from_jsonld(self, soup: BeautifulSoup, detail: dict[str, Any]) -> None:
        for node in self._jsonld_nodes(soup):
            types = node.get("@type")
            types = {types} if isinstance(types, str) else set(types or [])
            if not types & {"RealEstateListing", "SingleFamilyResidence", "House", "Apartment",
                            "Residence", "Accommodation", "Product", "Offer"}:
                continue
            geo = node.get("geo") or {}
            if geo.get("latitude") is not None and detail["latitude"] is None:
                detail["latitude"], detail["longitude"] = geo.get("latitude"), geo.get("longitude")
            address = node.get("address") or {}
            if isinstance(address, dict):
                detail["address"] = detail["address"] or to_text(address.get("streetAddress")) \
                    or to_text(address.get("addressLocality"))
                detail["province"] = detail["province"] or to_text(address.get("addressRegion"))
            detail["date_posted"] = detail["date_posted"] or to_text(node.get("datePosted"))
            detail["date_modified"] = detail["date_modified"] or to_text(node.get("dateModified"))
            if not detail["description"] or len(to_text(node.get("description")) or "") > len(
                detail["description"] or ""
            ):
                detail["description"] = to_text(node.get("description")) or detail["description"]
            if "Product" in types or "SingleFamilyResidence" in types:
                detail["title"] = detail["title"] or to_text(node.get("name"))
            for feature in node.get("amenityFeature") or []:
                name = to_text(feature.get("name")) if isinstance(feature, dict) else to_text(feature)
                if name and name not in detail["facilities"]:
                    detail["facilities"].append(name)
            offers = node.get("offers")
            if isinstance(offers, dict) and offers.get("price") and not detail["price_text"]:
                detail["price_text"] = to_text(offers.get("price"))

    # -------------------------------------------------- label / value pairs
    @staticmethod
    def from_label_value_pairs(soup: BeautifulSoup, detail: dict[str, Any]) -> None:
        attrs = detail["attributes"]
        for dt in soup.select("dl dt"):
            dd = dt.find_next_sibling("dd")
            if dd:
                attrs.setdefault(snake(dt.get_text(" ", strip=True)), to_text(dd.get_text(" ", strip=True)))
        for row in soup.select("table tr"):
            cells = row.find_all(["th", "td"])
            if len(cells) == 2:
                attrs.setdefault(snake(cells[0].get_text(" ", strip=True)),
                                 to_text(cells[1].get_text(" ", strip=True)))
        for key in [k for k, v in attrs.items() if not k or v is None]:
            attrs.pop(key)


class Rumah123DetailParser(BaseDetailParser):
    """rumah123.com: Next.js app-router page. Data lives in the RSC stream
    (`self.__next_f.push([1, "..."])`): `specification` list, attribute objects
    `{"key": {"formattedValue": ...}}`, description, facilities, nearby places."""

    name = "rumah123_detail"
    _RSC_CHUNK = re.compile(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)</script>', re.S)
    _ATTR_PAIR = re.compile(
        r'"([a-zA-Z]+)":\{(?:"value":(?:"[^"]*"|[-0-9.]+|null|true|false),)?"formattedValue":"([^"]*)"'
    )
    _SKIP_ATTRS = {"price", "installment", "percentage", "size_unit", "nib", "organization_nib",
                   "origin_id", "unit_srp_title"}

    def rsc_text(self, html: str) -> str:
        parts = []
        for chunk in self._RSC_CHUNK.findall(html):
            try:
                parts.append(json.loads(f'"{chunk}"'))
            except ValueError:
                continue
        return "".join(parts)

    def parse(self, html: str, url: str) -> dict[str, Any]:
        detail = super().parse(html, url)
        rsc = self.rsc_text(html)
        if not rsc:
            return detail
        attrs = detail["attributes"]
        for item in json_after(rsc, "specification") or []:
            if isinstance(item, dict) and item.get("key"):
                attrs[snake(item["key"])] = to_text(item.get("value"))
        for key, value in self._ATTR_PAIR.findall(rsc):
            k = snake(key)
            if k not in self._SKIP_ATTRS and value:
                attrs.setdefault(k, clean_text(value))
        # full description (JSON-LD may only carry the teaser)
        match = re.search(r'"description":"((?:[^"\\]|\\.)*)","shortDescription"', rsc)
        if match:
            text = clean_text(json.loads(f'"{match.group(1)}"'))
            if text and len(text) >= len(detail["description"] or ""):
                detail["description"] = text
        # facilities grouped by section
        for group in json_after(rsc, "listingFacilityByGroup") or []:
            for item in (group or {}).get("value") or []:
                if isinstance(item, dict) and item.get("label") and not item.get("isDisabled"):
                    detail["facilities"].append(item["label"])
        # nearby places: {"transportasi": [...], "perbelanjaan": [...], "sekolah": [...]}
        poi = json_after(rsc, "poi", rsc.find('"poi":{"transportasi"')) if '"poi":{"transportasi"' in rsc else None
        for category, items in (poi or {}).items():
            for item in items or []:
                if isinstance(item, dict):
                    detail["poi"].append({
                        "category": category,
                        "name": to_text(item.get("name") or item.get("title")),
                        "distance_km": _distance_km(item.get("distance"), item.get("distanceUnit")
                                                    or item.get("unit")),
                    })
        npl = re.search(r'"isNpl":(true|false)', rsc)
        if npl:
            detail["flags"]["is_npl"] = npl.group(1) == "true"
        drop = json_after(rsc, "priceDrop")
        if isinstance(drop, dict) and drop.get("oldPrice"):
            detail["old_price"] = to_text(drop.get("oldPrice"))
        return detail


class NinetyNineDetailParser(BaseDetailParser):
    """99.co: Next.js pages router -> everything in `__NEXT_DATA__`
    (props.pageProps.data)."""

    name = "ninety_nine_detail"
    _FLAGS = ("is_npl", "is_auction", "is_negotiable", "is_owner", "is_direct_owner", "is_subsidi",
              "is_siap_huni", "is_project", "is_verified", "is_over_credit", "is_syariah",
              "is_r123_cross_post", "r123_cross_post_origin_id")

    def parse(self, html: str, url: str) -> dict[str, Any]:
        detail = super().parse(html, url)
        node = make_soup(html).select_one("script#__NEXT_DATA__")
        try:
            data = json.loads(node.text)["props"]["pageProps"]["data"] if node else None
        except (ValueError, KeyError, TypeError):
            data = None
        if not isinstance(data, dict):
            return detail

        detail["title"] = to_text(data.get("title")) or detail["title"]
        detail["description"] = to_text(data.get("description")) or detail["description"]
        detail["address"] = to_text(data.get("full_address")) or detail["address"]
        location = data.get("location") or {}
        for level in ("province", "city", "district"):
            detail[level] = to_text((location.get(level) or {}).get("name")) or detail[level]
        pin = data.get("location_pin") or {}
        if pin.get("lat"):
            detail["latitude"], detail["longitude"] = pin.get("lat"), pin.get("long")
        stamps = data.get("timestamps") or {}
        detail["date_posted"] = epoch_to_iso(stamps.get("published") or stamps.get("created"))
        detail["date_modified"] = epoch_to_iso(stamps.get("updated"))
        price = data.get("price")
        if isinstance(price, dict):
            detail["price_text"] = to_text(price.get("value") or price.get("tag"))

        for key, value in (data.get("attributes") or {}).items():
            if key.endswith("facilities") or key == "rules":
                # {"1": false, "7": true}: facility IDs only, the names are not on the page.
                # Keep the checked IDs raw (mappable later); names are not invented.
                if isinstance(value, dict):
                    checked = [k for k, v in value.items() if v is True]
                    if checked:
                        detail["attributes"][f"{snake(key)}_ids"] = ",".join(checked)
                elif isinstance(value, list):
                    detail["facilities"].extend(t for t in (to_text(v) for v in value) if t)
                continue
            text = to_text(value)
            if text not in (None, "", "-", "0"):
                detail["attributes"][snake(key)] = text

        for group in data.get("property_point_of_interest") or []:
            for item in (group or {}).get("poi") or []:
                detail["poi"].append({
                    "category": to_text(group.get("value")),
                    "name": to_text(item.get("name")),
                    "distance_km": _distance_km(item.get("distance"), item.get("distance_unit")),
                })
        flags = data.get("flags") or {}
        detail["flags"] = {k: flags[k] for k in self._FLAGS if flags.get(k) not in (None, "")}
        return detail


class LamudiDetailParser(BaseDetailParser):
    """lamudi.co.id (verified 2026-11-24): `<ds-specifications-item label= value=>`
    spec table, location highlight tags, JSON-LD (description, amenityFeature,
    datePosted) and a `#nearby-map-pois` JSON list of nearby places with
    coordinates (distance computed to the map centre = the listing)."""

    name = "lamudi_detail"

    def parse(self, html: str, url: str) -> dict[str, Any]:
        detail = super().parse(html, url)
        soup = make_soup(html)
        attrs = detail["attributes"]
        for item in soup.select("ds-specifications-item[label]"):
            value = to_text(item.get("value"))
            if value:
                attrs.setdefault(snake(item["label"]), value)
        highlights = [clean_text(tag.get_text(" ", strip=True))
                      for tag in soup.select('[data-test^="location-highlight-"]')]
        if highlights:
            attrs["location_highlights"] = ", ".join(h for h in highlights if h)

        canvas = soup.select_one("[data-center-lat][data-center-lng]")
        center = None
        if canvas:
            try:
                center = (float(canvas["data-center-lat"]), float(canvas["data-center-lng"]))
            except ValueError:
                center = None
        if center and detail["latitude"] is None:
            detail["latitude"], detail["longitude"] = center
        script = soup.select_one("script#nearby-map-pois")
        try:
            pois = json.loads(script.string or "[]") if script else []
        except ValueError:
            pois = []
        for poi in pois:
            if not isinstance(poi, dict) or poi.get("isProject") or not poi.get("name"):
                continue
            distance = None
            if center and poi.get("latitude") is not None:
                distance = round(haversine_km(center, (poi["latitude"], poi["longitude"])), 3)
            detail["poi"].append({
                "category": to_text(poi.get("type") or poi.get("category")),
                "name": to_text(poi.get("name")),
                "distance_km": distance,
            })
        return detail


class RayWhiteDetailParser(BaseDetailParser):
    """Ray White Indonesia's visible description, price and specification table."""

    name = "raywhite_detail"

    def parse(self, html: str, url: str) -> dict[str, Any]:
        detail = super().parse(html, url)
        soup = make_soup(html)

        heading = soup.select_one("h2")
        if heading:
            detail["title"] = clean_text(heading.get_text(" ", strip=True)) or detail["title"]
        description = soup.select_one("h2 + p.lead")
        if description:
            detail["description"] = clean_text(description.get_text("\n", strip=True))

        # Scope this to the Specification table. The KPR simulation below it is
        # another table and must never be interpreted as property attributes.
        attributes: dict[str, str] = {}
        for row in soup.select("table.table-borderless tr"):
            cells = row.find_all(["th", "td"])
            if len(cells) < 2:
                continue
            label = clean_text(cells[-2].get_text(" ", strip=True))
            value = clean_text(cells[-1].get_text(" ", strip=True).lstrip(": "))
            if label and value:
                attributes[snake(label)] = re.sub(r"\bm\s+2\b", "m2", value)
        if attributes:
            detail["attributes"] = attributes

        for node in soup.select("#price, #prices, p + h3"):
            if node.name == "h3":
                label = node.find_previous_sibling("p")
                if not label or clean_text(label.get_text(" ", strip=True)).lower() != "harga properti":
                    continue
            price = clean_text(node.get_text(" ", strip=True))
            if price:
                detail["price_text"] = price
                break
        return detail


def haversine_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    import math

    lat1, lon1, lat2, lon2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(h))


def _distance_km(value: Any, unit: Any) -> float | None:
    try:
        distance = float(value)
    except (TypeError, ValueError):
        return None
    if str(unit or "km").lower().startswith("m") and not str(unit).lower().startswith("mi"):
        distance /= 1000  # metres
    return round(distance, 3)


def load_detail_parser(site: SiteConfig) -> BaseDetailParser:
    if not site.detail_parser:
        raise ValueError(f"Website '{site.name}' has no detail_parser")
    module_path, _, class_name = site.detail_parser.rpartition(".")
    cls = getattr(importlib.import_module(module_path), class_name)
    if not issubclass(cls, BaseDetailParser):
        raise TypeError(f"{site.detail_parser} must subclass BaseDetailParser")
    return cls()


# =============================================================================
# Crawler
# =============================================================================
@dataclass(frozen=True)
class DetailTarget:
    listing_id: str
    listing_url: str
    listing_record_hash: str | None = None
    reason: str = "new"  # new | changed | refresh


@dataclass
class DetailResult:
    target: DetailTarget
    fetch: FetchResult
    record: dict[str, Any]


@dataclass
class DetailStats:
    pages_ok: int = 0
    pages_failed: int = 0
    gone: int = 0
    skipped_robots: int = 0
    records: int = 0
    blocked: bool = False
    targets: int = 0
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "kind": "detail", "targets": self.targets, "pages_ok": self.pages_ok,
            "pages_failed": self.pages_failed, "gone": self.gone,
            "pages_skipped_robots": self.skipped_robots, "records": self.records,
            "blocked": self.blocked, "errors": self.errors[:20],
        }


class DetailCrawler:
    """Fetch + parse one detail page per target, politely (site delay, robots.txt)."""

    def __init__(self, site: SiteConfig, settings: Settings, logger, batch_id: str,
                 parser: BaseDetailParser | None = None):
        self.site = site
        self.settings = settings
        self.log = logger
        self.batch_id = batch_id
        self.parser = parser or load_detail_parser(site)
        self.stats = DetailStats()
        self._robots: dict[str, RobotFileParser] = {}

    def allowed_by_robots(self, url: str) -> bool:
        if not self.settings.crawler_respect_robots_txt:
            return True
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            return False
        origin = f"{parsed.scheme}://{parsed.netloc}"
        if origin not in self._robots:
            robots = RobotFileParser()
            robots.set_url(origin + "/robots.txt")
            text = CurlCffiFetcher(self.log).get_text(origin + "/robots.txt")
            robots.parse(text.splitlines() if text else [])
            self._robots[origin] = robots
        return self._robots[origin].can_fetch(C.CRAWLER_USER_AGENT_NAME, url)

    def crawl(self, targets: list[DetailTarget]) -> Iterator[DetailResult]:
        self.stats.targets = len(targets)
        target_hosts = {urlparse(t.listing_url).netloc for t in targets}
        base_host = urlparse(self.site.base_url).netloc
        # Some search sources are APIs while their detail URLs are normal public
        # web pages (Knight Frank). Do not send API-only Accept/auth headers there.
        headers = self.site.extra_headers if target_hosts <= {base_host} else {}
        fetcher = build_fetcher(self.site.fetcher, self.log, proxy=self.settings.crawler_proxy,
                                headers=headers, headless=self.settings.crawler_headless)
        with fetcher:
            for n, target in enumerate(targets, start=1):
                if not self.allowed_by_robots(target.listing_url):
                    self.stats.skipped_robots += 1
                    continue
                if n > 1:
                    low, high = self.site.request_delay
                    time.sleep(random.uniform(low, high))
                try:
                    fetch = fetcher.fetch(target.listing_url)
                    result = self._handle(target, fetch)
                except BlockedError as exc:
                    self.stats.blocked = True
                    self.stats.pages_failed += 1
                    self.stats.errors.append(str(exc))
                    self.log.error(f"[{self.site.name}] {exc} - stopping detail crawl")
                    return
                except Exception as exc:  # noqa: BLE001 - one listing must not kill the batch
                    self.stats.pages_failed += 1
                    self.stats.errors.append(f"{target.listing_url}: {type(exc).__name__}: {exc}")
                    self.log.warning(f"[{self.site.name}] detail failed {target.listing_url}: {exc}")
                    continue
                if result:
                    if n % 25 == 0 or n == len(targets):
                        self.log.info(f"[{self.site.name}] details {n}/{len(targets)}")
                    yield result

    def _handle(self, target: DetailTarget, fetch: FetchResult) -> DetailResult | None:
        if fetch.status_code in (404, 410):
            # Listing taken down -> keep a record so silver can flag it as removed
            self.stats.gone += 1
            detail = empty_detail()
        elif not fetch.ok:
            self.stats.pages_failed += 1
            self.stats.errors.append(f"{target.listing_url}: HTTP {fetch.status_code}")
            return None
        else:
            detail = self.parser.parse(fetch.html, fetch.final_url)
            if not self.parser.has_content(detail):
                if BaseCrawler.is_challenge_page(fetch.html):
                    raise BlockedError(f"bot-protection page at {fetch.final_url}")
                self.stats.pages_failed += 1
                self.stats.errors.append(f"{target.listing_url}: no detail content parsed")
                return None
            self.stats.pages_ok += 1
        record = self.enrich(detail, target, fetch)
        self.stats.records += 1
        return DetailResult(target, fetch, record)

    def enrich(self, detail: dict[str, Any], target: DetailTarget, fetch: FetchResult) -> dict[str, Any]:
        record: dict[str, Any] = {
            C.COL_SOURCE_NAME: self.site.name,
            "listing_id": target.listing_id,
            "listing_url": target.listing_url,
            **detail,
            "parser": self.parser.name,
            "detail_url": fetch.final_url,
            "http_status": fetch.status_code,
            "fetcher": fetch.fetcher,
            "listing_record_hash": target.listing_record_hash,
            "crawl_reason": target.reason,
        }
        record[C.COL_RECORD_HASH] = record_hash(record, C.HASH_EXCLUDED_FIELDS | {"crawl_reason"})
        record[C.COL_SCRAPED_AT] = fetch.fetched_at.isoformat()
        record[C.COL_BATCH_ID] = self.batch_id
        return record
