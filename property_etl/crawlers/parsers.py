"""HTML parsing helpers (BeautifulSoup) shared by all crawlers."""

from __future__ import annotations

import json
import re
from typing import Any, Iterator
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag

_WS = re.compile(r"\s+")


def make_soup(html: str) -> BeautifulSoup:
    try:
        return BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001 - lxml missing -> stdlib parser
        return BeautifulSoup(html, "html.parser")


def clean_text(value: str | None) -> str | None:
    if value is None:
        return None
    value = _WS.sub(" ", value).strip()
    return value or None


def split_selector(spec: str) -> tuple[str, str | None]:
    """'a.link@href' -> ('a.link', 'href'); 'h2' -> ('h2', None); '@data-id' -> ('', 'data-id')."""
    if "@" in spec:
        css, attr = spec.rsplit("@", 1)
        return css.strip(), attr.strip()
    return spec.strip(), None


def extract(node: Tag, spec: str, base_url: str | None = None) -> str | None:
    """Extract a value from `node` using the 'css@attr' mini-syntax."""
    css, attr = split_selector(spec)
    target = node if not css else node.select_one(css)
    if target is None:
        return None
    if attr is None:
        return clean_text(target.get_text(" ", strip=True))
    value = target.get(attr)
    if value is None and attr == "src":  # lazy-loaded images
        value = target.get("data-src") or target.get("data-lazy-src") or target.get("srcset")
    if isinstance(value, list):
        value = " ".join(value)
    value = clean_text(value)
    if value and base_url and attr in {"href", "src", "data-src"}:
        value = urljoin(base_url, value.split(" ")[0])
    return value


def iter_jsonld(soup: BeautifulSoup) -> Iterator[dict[str, Any]]:
    """Yield every JSON-LD object on the page (flattening lists and @graph)."""
    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw = script.string or script.get_text()
        if not raw:
            continue
        try:
            data = json.loads(raw.strip())
        except json.JSONDecodeError:
            continue
        stack = data if isinstance(data, list) else [data]
        for obj in stack:
            if isinstance(obj, dict):
                if "@graph" in obj and isinstance(obj["@graph"], list):
                    yield from (o for o in obj["@graph"] if isinstance(o, dict))
                else:
                    yield obj


_LISTING_TYPES = {
    "Product", "Offer", "House", "Apartment", "Residence", "SingleFamilyResidence",
    "RealEstateListing", "Accommodation", "Place",
}


def _as_list(value: Any) -> list:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _address_text(address: Any) -> str | None:
    if isinstance(address, str):
        return clean_text(address)
    if isinstance(address, dict):
        parts = [address.get(k) for k in ("streetAddress", "addressLocality", "addressRegion")]
        return clean_text(", ".join(str(p) for p in parts if p)) or None
    return None


def jsonld_listings(soup: BeautifulSoup, base_url: str) -> list[dict[str, Any]]:
    """Best-effort listing extraction from schema.org JSON-LD."""
    items: list[dict[str, Any]] = []
    for obj in iter_jsonld(soup):
        candidates: list[dict] = []
        if obj.get("@type") == "ItemList":
            for element in _as_list(obj.get("itemListElement")):
                if isinstance(element, dict):
                    candidates.append(element.get("item", element))
        elif set(_as_list(obj.get("@type"))) & _LISTING_TYPES:
            candidates.append(obj)

        for item in candidates:
            if not isinstance(item, dict):
                continue
            offers = _as_list(item.get("offers"))
            offer = offers[0] if offers and isinstance(offers[0], dict) else {}
            url = item.get("url") or offer.get("url")
            if not url:
                continue
            image = _as_list(item.get("image"))
            items.append(
                {
                    "title": clean_text(item.get("name")),
                    "price": clean_text(str(offer.get("price"))) if offer.get("price") else None,
                    "price_currency": offer.get("priceCurrency"),
                    "location": _address_text(item.get("address") or offer.get("availableAtOrFrom")),
                    "url": urljoin(base_url, url),
                    "image_url": image[0] if image and isinstance(image[0], str) else None,
                    "bedrooms": item.get("numberOfRooms") or item.get("numberOfBedrooms"),
                    "bathrooms": item.get("numberOfBathroomsTotal"),
                    "building_area": (item.get("floorSize") or {}).get("value")
                    if isinstance(item.get("floorSize"), dict) else item.get("floorSize"),
                    "description": clean_text(item.get("description")),
                    "_parser": "jsonld",
                }
            )
    return items
