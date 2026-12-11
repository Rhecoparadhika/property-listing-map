"""Parsers for ERA Indonesia's public listing and detail pages."""

from __future__ import annotations

import re
from typing import Any

from bs4 import BeautifulSoup

from property_etl.crawlers.base import GenericCrawler
from property_etl.crawlers.details import BaseDetailParser
from property_etl.crawlers.parsers import clean_text, extract


class EraCrawler(GenericCrawler):
    def parse_listings(self, soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
        records = []
        for card in soup.select("div.property-box"):
            link = card.select_one('a[href*="/properti/"]')
            if not link:
                continue
            tag = card.select_one(".property-tag")
            type_and_province = extract(card, ".spn1") or ""
            sale_or_rent = clean_text(tag.get_text(" ", strip=True)) if tag else ""
            specs = extract(card, ".spn4") or ""
            price = extract(card, ".spn3")
            image_box = card.select_one(".property-img")
            image_url = None
            if image_box:
                image_url = image_box.get("data-bg") or ""
                match = re.search(r"url\(['\"]?(.*?)['\"]?\)", image_url)
                image_url = match.group(1) if match else image_url
            record = {
                "title": type_and_province,
                "price": price,
                "location": extract(card, ".spn2"),
                "specs": specs,
                "land_area": self._spec_area(specs, "LT"),
                "building_area": self._spec_area(specs, "LB"),
                "property_type": type_and_province.split(" - ", 1)[0].strip().lower() or "property",
                "listing_type": "rent" if "SEWA" in sale_or_rent.upper() else "sale",
                "url": link.get("href"),
                "image_url": image_url,
                "_parser": "era_property_box",
                "_card_text": clean_text(card.get_text(" ", strip=True)) or "",
            }
            records.append(record)
        return records

    @staticmethod
    def _spec_area(text: str, key: str) -> str | None:
        match = re.search(rf"{key}\)\s*([\d.,]+)\s*m", text, re.I)
        return match.group(1) if match else None

    def enrich(self, raw, listing_id, start_url, page_number, position, fetch):
        record = super().enrich(raw, listing_id, start_url, page_number, position, fetch)
        if raw.get("listing_type"):
            record["listing_type"] = raw["listing_type"]
        if raw.get("property_type"):
            record["property_type"] = raw["property_type"]
        return record


class EraDetailParser(BaseDetailParser):
    """ERA property detail template: visible title/address + property-details table."""

    name = "era_detail"

    def parse(self, html: str, url: str) -> dict[str, Any]:
        detail = super().parse(html, url)
        soup = BeautifulSoup(html, "lxml")
        card = soup.select_one(".property-card")
        if card:
            detail["title"] = extract(card, ".p-location") or extract(card, ".p-address") or detail["title"]
            detail["address"] = extract(card, ".p-address") or detail["address"]
            detail["price_text"] = extract(card, ".p-price") or detail["price_text"]
            location = extract(card, ".p-location") or ""
            if " - " in location:
                detail["province"] = location.rsplit(" - ", 1)[-1].strip().title()
            address_parts = [part.strip() for part in (detail["address"] or "").split(",") if part.strip()]
            if address_parts:
                detail["city"] = address_parts[-1].title()
        description_label = soup.find(class_="c--title1", string=re.compile("deskripsi", re.I))
        if description_label:
            paragraph = description_label.find_next("p")
            detail["description"] = clean_text(paragraph.get_text(" ", strip=True)) if paragraph else None
        return detail
