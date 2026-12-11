"""Knight Frank's public search API, used by its own property search page."""

from __future__ import annotations

import json
from typing import Any

from bs4 import BeautifulSoup

from property_etl.crawlers.base import GenericCrawler
from property_etl.crawlers.parsers import clean_text


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (list, dict)):
        return clean_text(json.dumps(value, ensure_ascii=False))
    return clean_text(str(value))


def _area(properties: dict[str, Any]) -> tuple[str | None, str | None]:
    measurements = properties.get("PropertyMeasurements") or {}
    land_min = measurements.get("OriginalLandAreaMinimum") or measurements.get("LandAreaMinimum")
    land_max = measurements.get("OriginalLandAreaMaximum") or measurements.get("LandAreaMaximum")
    land_unit = measurements.get("OriginalLandAreaMeasurementUnit") or measurements.get("LandAreaMeasurementUnit") or {}
    if isinstance(land_unit, dict) and "acre" in str(land_unit.get("Name", "")).lower():
        land_min = float(land_min) * 4046.8564224 if land_min is not None else None
        land_max = float(land_max) * 4046.8564224 if land_max is not None else None
    land = _range_text(land_min, land_max) or properties.get("Acreage")
    floor_min = properties.get("OriginalFloorAreaMin") or properties.get("FloorAreaMin")
    floor_max = properties.get("OriginalFloorAreaMax") or properties.get("FloorAreaMax")
    building = _range_text(floor_min, floor_max) or properties.get("OverallSize")
    measurement_rows = measurements if isinstance(measurements, list) else [measurements]
    for entry in measurement_rows:
        if not isinstance(entry, dict):
            continue
        label = " ".join(str(entry.get(k, "")) for k in ("Name", "Type", "MeasurementType")).lower()
        value = entry.get("Value") or entry.get("Area") or entry.get("Size")
        if value is None:
            continue
        if any(word in label for word in ("land", "acre", "plot")):
            land = land or value
        elif any(word in label for word in ("floor", "building", "internal", "gross")):
            building = building or value
    return _text(land), _text(building)


def _range_text(minimum: Any, maximum: Any) -> str | None:
    if minimum in (None, "", 0, 0.0):
        return None
    low = float(minimum)
    high = float(maximum) if maximum not in (None, "", 0, 0.0) else low
    return str(int(low) if low.is_integer() else low) if low == high else f"{low:g} - {high:g}"


class KnightFrankCrawler(GenericCrawler):
    """Convert API result JSON into the same stable record shape as HTML sources."""

    def parse_listings(self, soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
        try:
            payload = json.loads(soup.get_text())
        except (json.JSONDecodeError, TypeError):
            return []

        records = []
        for item in payload.get("Properties", []):
            if not isinstance(item, dict):
                continue
            price = item.get("Price") or {}
            images = item.get("ImgUrls") or []
            areas = item.get("FloorAreas") or []
            land_area, building_area = _area(item)
            location = item.get("LocationDescription") or item.get("Address")
            if not location:
                location = ", ".join(
                    str(item.get(k)) for k in ("Suburb", "City", "State", "Country") if item.get(k)
                )
            title = item.get("CustomPropertyTitle") or item.get("Title") or item.get("Address") or item.get("Slug")
            division = str(item.get("Division") or "Residential").lower()
            transaction = "for-sale" if item.get("TransactionType") == "Sales" else "to-rent"
            slug = item.get("Slug") or item.get("Number") or item.get("Id")
            listing_url = (
                f"https://www.knightfrank.co.id/properties/{division}/{transaction}/indonesia/{slug}"
            )
            property_types = item.get("PropertyTypes") or []
            property_type = ", ".join(
                str(v.get("Name") or v.get("Label") or v.get("Value")) if isinstance(v, dict) else str(v)
                for v in property_types
            ) or division
            specs = {
                "source_number": item.get("Number"),
                "property_reference": item.get("Id"),
                "original_price": price,
                "transaction_type": item.get("TransactionType"),
                "division": item.get("Division"),
                "floor_areas": areas,
                "acreage": item.get("Acreage"),
                "property_measurements": item.get("PropertyMeasurements"),
                "features": item.get("Features"),
                "property_types": property_types,
                "material_information": item.get("MaterialInformation"),
                "year_built": item.get("YearBuilt"),
                "furnishing": item.get("FurnishingType"),
            }
            records.append({
                "title": clean_text(str(title)) if title else None,
                "price": price.get("ConvPriceMinFormatted") or price.get("PriceMinFormatted")
                or price.get("ConvPriceMaxFormatted") or price.get("PriceMaxFormatted"),
                "price_currency": price.get("ConvCurrencyCode") or price.get("CurrencyCode"),
                "location": clean_text(str(location)) if location else None,
                "bedrooms": item.get("BedroomsMinimum"),
                "bathrooms": item.get("BathroomsMinimum"),
                "land_area": land_area,
                "building_area": building_area,
                "carports": item.get("CarParkingSpacesMinimum"),
                "specs": _text(specs),
                "facilities": _text(item.get("Features")),
                "project_name": clean_text(str(item.get("Name") or item.get("ParentDevelopmentReference") or "")) or None,
                "url": listing_url,
                "image_url": images[0] if images else None,
                "description": item.get("DetailedDescription") or item.get("ShortDescription"),
                "source_listing_number": item.get("Number"),
                "latitude": item.get("Latitude"),
                "longitude": item.get("Longitude"),
                "_listing_id": str(item.get("Number") or item.get("Id") or slug),
                "_parser": "knightfrank_public_search_api",
                "_card_text": clean_text(" ".join(str(item.get(k) or "") for k in (
                    "Title", "Address", "ShortDescription", "DetailedDescription"
                ))) or "",
            })
        return records

    def extract_listing_id(self, record: dict[str, Any]) -> str:
        return str(record.get("_listing_id") or super().extract_listing_id(record))
