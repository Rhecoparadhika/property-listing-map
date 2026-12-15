"""ERA Indonesia's public search API and Next.js property-detail pages."""

from __future__ import annotations

import json
from typing import Any

from bs4 import BeautifulSoup

from property_etl.crawlers.base import GenericCrawler
from property_etl.crawlers.details import (
    BaseDetailParser,
    Rumah123DetailParser,
    json_after,
    snake,
    to_text,
)
from property_etl.crawlers.parsers import clean_text


def _compact_json(value: Any) -> str | None:
    if value in (None, "", [], {}):
        return None
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


class EraCrawler(GenericCrawler):
    """Convert ``/api/search/properties`` JSON into normal bronze records."""

    def parse_listings(self, soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
        try:
            payload = json.loads(soup.get_text())
        except (json.JSONDecodeError, TypeError):
            return []

        records: list[dict[str, Any]] = []
        for item in payload.get("data") or []:
            if not isinstance(item, dict):
                continue
            listing_id = item.get("uuid") or item.get("listing_code")
            if not listing_id:
                continue
            coordinates = item.get("coordinates") or {}
            method = str(item.get("method") or "").upper()
            location = item.get("location") or ", ".join(
                str(item.get(key)) for key in ("sub_location", "city", "province") if item.get(key)
            )
            specs = {
                key: item.get(key)
                for key in (
                    "status", "type", "bedroom", "bathroom", "maidroom", "floor",
                    "electric", "garage", "car_port", "maid_bedroom", "maid_bathroom",
                    "imb", "certificate_type", "property_direction", "furnishing",
                    "rent_period", "date_created", "date_listing", "date_updated",
                    "date_expired", "view_count",
                )
                if item.get(key) not in (None, "")
            }
            images = item.get("images") or []
            image_url = item.get("thumbnail") or item.get("image") or (images[0] if images else None)
            title = item.get("tagline") or item.get("description") or item.get("address")
            records.append({
                "title": clean_text(str(title)) if title else None,
                "description": clean_text(str(item.get("description"))) if item.get("description") else None,
                "price": item.get("price"),
                "location": clean_text(str(location)) if location else None,
                "address": item.get("address"),
                "province": item.get("province"),
                "city": item.get("city") or item.get("kota"),
                "district": item.get("sub_location"),
                "bedrooms": item.get("bedroom"),
                "bathrooms": item.get("bathroom"),
                "land_area": item.get("land_area"),
                "building_area": item.get("building_area"),
                "carports": item.get("car_port"),
                "property_type": str(item.get("type") or "property").lower(),
                "listing_type": "rent" if method == "RENT" else "sale",
                "latitude": coordinates.get("lat"),
                "longitude": coordinates.get("lng"),
                "specs": _compact_json(specs),
                "url": f"https://eraindonesia.com/properties/{listing_id}",
                "image_url": image_url,
                "source_listing_number": str(item.get("listing_code") or listing_id),
                "_listing_id": str(listing_id),
                "_parser": "era_public_search_api",
                "_card_text": clean_text(" ".join(str(item.get(key) or "") for key in (
                    "tagline", "description", "address", "location"
                ))) or "",
            })
        return records

    def extract_listing_id(self, record: dict[str, Any]) -> str:
        return str(record.get("_listing_id") or super().extract_listing_id(record))

    def enrich(self, raw, listing_id, start_url, page_number, position, fetch):
        record = super().enrich(raw, listing_id, start_url, page_number, position, fetch)
        for key in ("listing_type", "property_type"):
            if raw.get(key):
                record[key] = raw[key]
        return record


class EraDetailParser(BaseDetailParser):
    """Parse ERA's server-rendered Next.js ``/properties/{id}`` payload."""

    name = "era_detail"

    def parse(self, html: str, url: str) -> dict[str, Any]:
        detail = super().parse(html, url)
        # ERA streams the complete listing dict in a Next.js RSC envelope.
        # Reading it avoids brittle Tailwind selectors.
        rsc = Rumah123DetailParser().rsc_text(html)
        listing = json_after(rsc, "listing") if rsc else None
        if not isinstance(listing, dict):
            return detail

        detail["title"] = to_text(listing.get("tagline") or listing.get("notes")) or detail["title"]
        detail["description"] = to_text(listing.get("description")) or detail["description"]
        detail["price_text"] = to_text(listing.get("price")) or detail["price_text"]
        detail["address"] = (
            to_text(listing.get("full_address") or listing.get("address")) or detail["address"]
        )
        detail["province"] = to_text(listing.get("province")) or detail["province"]
        detail["city"] = (
            to_text(listing.get("city") or listing.get("kota") or listing.get("location"))
            or detail["city"]
        )
        detail["district"] = to_text(listing.get("sub_location")) or detail["district"]
        coordinates = listing.get("coordinates") or {}
        if coordinates.get("lat") not in (None, "", 0, "0"):
            detail["latitude"] = coordinates.get("lat")
            detail["longitude"] = coordinates.get("lng")
        detail["date_posted"] = to_text(listing.get("published_date") or listing.get("date_listing"))
        detail["date_modified"] = to_text(listing.get("date_updated"))

        attributes = detail["attributes"]
        for key in (
            "listing_code", "uuid", "method", "status", "type", "land_area",
            "building_area", "bedroom", "bathroom", "floor", "electric",
            "garage", "car_port", "maid_bedroom", "maid_bathroom", "certificate",
            "certificate_type", "conditions", "furnishing", "property_condition",
            "imb", "rent_period", "view_count", "expired_date",
        ):
            value = to_text(listing.get(key))
            if value not in (None, ""):
                attributes[snake(key)] = value
        return detail
