"""Export joined listing and detail records as split, cleaned CSV files."""

from __future__ import annotations

import csv
import json
import re
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

from property_etl.config import constant as C
from property_etl.config.settings import get_settings
from property_etl.storage.postgres import PostgresClient

CHUNK_SIZE = 5_000
CONTACT_KEY = re.compile(r"phone|email|contact|whatsapp", re.IGNORECASE)
PRICE_PLACEHOLDERS = {"", "premier", "price on request", "call for price", "hubungi agen"}
LAND_KEYS = {
    "land_area", "land_size", "landarea", "landsurface", "luas_tanah", "luas_lahan",
    "lot_size", "lot_area", "plot_size", "site_area", "acreage",
}
BUILDING_KEYS = {
    "building_area", "building_size", "buildingarea", "builtup_area", "built_up_area",
    "floor_area", "floorspace", "luas_bangunan", "luas_lantai", "internal_area",
    "gross_area", "total_area",
}
FIELDNAMES = [
    "source_name", "listing_id", "listing_url", "title", "price", "price_source",
    "listing_price", "detail_price", "description_price", "price_currency", "price_type",
    "listing_type", "property_type", "address", "address_source", "listing_address",
    "listing_location", "detail_address", "province", "city", "district", "land_area",
    "land_area_source", "building_area", "building_area_source", "bedrooms", "bathrooms",
    "latitude", "longitude", "description", "detail_available", "attributes_json",
    "facilities_json", "poi_json", "flags_json", "image_url", "scraped_at",
]


def present(value: Any) -> bool:
    if value is None or value == "" or value == [] or value == {}:
        return False
    if isinstance(value, str) and value.strip().lower() in {"none", "null", "n/a", "-"}:
        return False
    if isinstance(value, (int, float)) and value == 0:
        return False
    return True


def valid_area(value: Any) -> bool:
    if not present(value):
        return False
    value_text = text(value)
    if not value_text or not re.search(r"\d", value_text):
        return False
    numbers = re.findall(r"\d+(?:[.,]\d+)?", value_text)
    return any(float(number.replace(",", ".")) > 0 for number in numbers)


def text(value: Any) -> str | None:
    if isinstance(value, dict):
        for key in ("formattedValue", "formatted_value", "value", "name", "label"):
            if present(value.get(key)):
                return text(value[key])
        return None
    if isinstance(value, list):
        values = [text(item) for item in value]
        return ", ".join(item for item in values if item) or None
    if value is None:
        return None
    result = str(value).replace("\u00a0", " ").strip()
    return result or None


def parse_json(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value
    return value


def clean_location(value: Any) -> str | None:
    result = text(value)
    if not result:
        return None
    result = re.sub(r"\s+lg\s*\.\.\.\s*$", "", result, flags=re.IGNORECASE)
    parts = [part.strip() for part in result.split(",")
             if part.strip() and part.strip() not in {"-", "—", "N/A"}]
    compact: list[str] = []
    for part in parts:
        if not compact or compact[-1].casefold() != part.casefold():
            compact.append(part)
    return ", ".join(compact) or None


def property_area(card: dict[str, Any], detail: dict[str, Any], kind: str) -> tuple[str | None, str | None]:
    keys = LAND_KEYS if kind == "land" else BUILDING_KEYS
    direct = f"{kind}_area"
    for record, label in ((card, "listing."), (detail, "detail.")):
        for key in (direct, f"{kind}_size", "builtup_area" if kind == "building" else ""):
            if key and valid_area(record.get(key)):
                return text(record[key]), label + key

    for parent_name, parent in (("detail.attributes", detail.get("attributes")),
                                ("listing.specs", parse_json(card.get("specs")))):
        if not isinstance(parent, dict):
            continue
        for key, value in parent.items():
            normalized = re.sub(r"[^a-z0-9]+", "_", str(key).lower()).strip("_")
            if normalized in keys and valid_area(value):
                return text(value), f"{parent_name}.{key}"

    description = " ".join(str(detail.get(key) or "") for key in ("description",))
    description += " " + " ".join(str(card.get(key) or "") for key in ("description", "title"))
    if kind == "land":
        labels = r"(?:luas\s*tanah|land\s*(?:area|size))"
        harcourts_title = re.search(
            r"\b([\d.,]+)\s*(?:m(?:eter)?\s*(?:persegi|2|²)|sqm)\s*(?:tanah|kavling|land)",
            description, re.IGNORECASE,
        )
        if harcourts_title:
            return harcourts_title.group(1) + " m²", "description/title"
    else:
        labels = r"(?:luas\s*bangunan|building\s*(?:area|size)|built[\s_-]*up\s*area|\bLB\b)"
    match = re.search(
        labels + r"\s*[:=.]?\s*(\d[\d.,]*(?:\s*[x×]\s*\d[\d.,]*)?)\s*(m(?:2|²|eter\s*persegi)?|sqm)?",
        description, re.IGNORECASE,
    )
    if match and valid_area(match.group(1)):
        suffix = " m²" if match.group(2) else ""
        return match.group(1) + suffix, "description/title"
    if kind == "land":
        # LT can mean either luas tanah or lantai, so accept it only with an area unit.
        match = re.search(r"\bLT\b\s*[:=.]?\s*(\d[\d.,]*)\s*(m(?:2|²)|sqm)", description, re.IGNORECASE)
        if match and valid_area(match.group(1)):
            return match.group(1) + " m²", "description/title"
    else:
        property_text = " ".join(str(card.get(key) or "") for key in ("title", "property_type"))
        if re.search(r"apart(?:ment|emen)", property_text, re.IGNORECASE):
            match = re.search(r"\bluas\b\s*[:=]?\s*(\d[\d.,]*)\s*(m(?:2|²)|sqm)", description, re.IGNORECASE)
            if match and valid_area(match.group(1)):
                return match.group(1) + " m²", "description/title"
    return None, None


def price_from_description(detail: dict[str, Any]) -> str | None:
    description = str(detail.get("description") or "")
    matches = re.findall(
        r"(?:harga(?:\s*(?:jual|sewa))?|dijual|disewakan|jual|sewa|price)\s*[:\-]?\s*"
        r"((?:rp\s*)?[\d][\d.,]*(?:\s*(?:miliar|milyar|juta|jt|million|m|ribu|rb|k))?"
        r"(?:\s*/\s*(?:tahun|bulan|thn|bln))?)",
        description, re.IGNORECASE,
    )
    values: list[str] = []
    for match in matches:
        value = re.sub(r"\s+", " ", match).strip()
        if value and value.casefold() not in {item.casefold() for item in values}:
            values.append(value)
    return "; ".join(values) or None


def clean_record(source: str, listing_id: str, card: dict[str, Any], detail: dict[str, Any] | None) -> dict[str, Any]:
    detail = detail or {}
    listing_price = text(card.get("price"))
    detail_price = text(detail.get("price_text"))
    if listing_price and listing_price.casefold() not in PRICE_PLACEHOLDERS:
        price, price_source = listing_price, "listing.price"
    elif detail_price and detail_price.casefold() not in PRICE_PLACEHOLDERS:
        price, price_source = detail_price, "detail.price_text"
    else:
        desc_price = price_from_description(detail)
        price, price_source = desc_price, ("detail.description" if desc_price else None)

    listing_address = clean_location(card.get("address"))
    listing_location = clean_location(card.get("location"))
    detail_address = clean_location(detail.get("address"))
    if listing_address:
        address, address_source = listing_address, "listing.address"
    elif detail_address:
        address, address_source = detail_address, ("detail.address" if detail_address else None)
    elif listing_location:
        address, address_source = listing_location, "listing.location"
    else:
        address, address_source = None, None
    if not address:
        detail_title_for_location = text(detail.get("title")) or ""
        title_location = re.search(r"\bfor\s+(?:sale|rent)\s+in\s+(.+)$", detail_title_for_location, re.IGNORECASE)
        if title_location:
            address = clean_location(title_location.group(1))
            address_source = "detail.title_location"

    land_area, land_source = property_area(card, detail, "land")
    building_area, building_source = property_area(card, detail, "building")
    listing_title = text(card.get("title"))
    detail_title = text(detail.get("title"))
    title = listing_title or detail_title
    if listing_title and listing_title.casefold() in {"real estate", "property", "listing"} and detail_title:
        title = detail_title

    description = text(detail.get("description")) or text(card.get("description"))
    attributes = detail.get("attributes") if isinstance(detail.get("attributes"), dict) else {}
    return {
        "source_name": source,
        "listing_id": listing_id,
        "listing_url": card.get("url") or card.get("listing_url") or detail.get("detail_url"),
        "title": title,
        "price": price,
        "price_source": price_source,
        "listing_price": listing_price,
        "detail_price": detail_price,
        "description_price": price_from_description(detail),
        "price_currency": card.get("price_currency"),
        "price_type": card.get("price_type") or attributes.get("price_type"),
        "listing_type": card.get("listing_type"),
        "property_type": card.get("property_type"),
        "address": address,
        "address_source": address_source,
        "listing_address": listing_address,
        "listing_location": listing_location,
        "detail_address": detail_address,
        "province": detail.get("province") or card.get("province"),
        "city": detail.get("city") or card.get("city"),
        "district": detail.get("district") or card.get("district"),
        "land_area": land_area,
        "land_area_source": land_source,
        "building_area": building_area,
        "building_area_source": building_source,
        "bedrooms": card.get("bedrooms") or attributes.get("bedrooms") or attributes.get("bedroom"),
        "bathrooms": card.get("bathrooms") or attributes.get("bathrooms") or attributes.get("bathroom"),
        "latitude": detail.get("latitude") or card.get("latitude"),
        "longitude": detail.get("longitude") or card.get("longitude"),
        "description": description,
        "detail_available": bool(detail),
        "attributes_json": json.dumps(attributes, ensure_ascii=False, separators=(",", ":")),
        "facilities_json": json.dumps(detail.get("facilities") or [], ensure_ascii=False, separators=(",", ":")),
        "poi_json": json.dumps(detail.get("poi") or [], ensure_ascii=False, separators=(",", ":")),
        "flags_json": json.dumps(detail.get("flags") or {}, ensure_ascii=False, separators=(",", ":")),
        "image_url": card.get("image_url"),
        "scraped_at": detail.get("scraped_at") or card.get("scraped_at"),
    }


def main() -> None:
    settings = get_settings()
    pg = PostgresClient(settings.postgres_host, settings.postgres_port,
                        settings.postgres_user, settings.postgres_password, settings.postgres_db)
    with pg.connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"""with cards as (
                    select distinct on (source_name, listing_id)
                           source_name, listing_id, payload, last_seen_at
                    from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTINGS}
                    order by source_name, listing_id, last_seen_at desc
                ), details as (
                    select distinct on (source_name, listing_id)
                           source_name, listing_id, payload
                    from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTING_DETAILS}
                    order by source_name, listing_id, last_seen_at desc
                )
                select coalesce(c.source_name, d.source_name),
                       coalesce(c.listing_id, d.listing_id), coalesce(c.payload, '{{}}'::jsonb),
                       d.payload, c.last_seen_at
                from cards c full outer join details d using (source_name, listing_id)
                order by 1, 2"""
        )
        rows = cur.fetchall()

    by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for source, listing_id, card, detail, scraped_at in rows:
        record = clean_record(source, listing_id, card or {}, detail if isinstance(detail, dict) else None)
        record["scraped_at"] = (record.get("scraped_at") or (scraped_at.isoformat() if scraped_at else None))
        for key, value in list(record.items()):
            if CONTACT_KEY.search(key):
                record.pop(key)
        by_source[source].append(record)

    date_stamp = datetime.now().strftime("%Y%m%d")
    output_dir = C.PROJECT_ROOT / "data" / f"cleaned_property_listings_csv_{date_stamp}"
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest: dict[str, Any] = {
        "dataset": "cleaned_property_listings_and_details",
        "format": "CSV UTF-8",
        "split_rows": CHUNK_SIZE,
        "created_at": datetime.now().astimezone().isoformat(),
        "total_records": len(rows),
        "files_by_site": {},
        "field_notes": {
            "price": "Preferred listing price, then detail page price, then an explicitly labelled price in the detail description.",
            "land_area": "Mapped from listing fields, detail attributes, then labelled land area text.",
            "building_area": "Mapped from listing fields, detail attributes, then labelled building area text.",
            "address": "Preferred listing address, then listing location, then detail address. Source columns are retained.",
            "detail_available": "False means listing data exists but its detail page was not collected successfully.",
        },
    }

    for source, records in sorted(by_source.items()):
        records.sort(key=lambda row: str(row.get("listing_id", "")))
        files = []
        for offset in range(0, len(records), CHUNK_SIZE):
            part = offset // CHUNK_SIZE + 1
            path = output_dir / f"{source}_part_{part:04d}.csv"
            with path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=FIELDNAMES, extrasaction="ignore", lineterminator="\n")
                writer.writeheader()
                writer.writerows(records[offset:offset + CHUNK_SIZE])
            files.append({"file": path.name, "rows": min(CHUNK_SIZE, len(records) - offset)})
        manifest["files_by_site"][source] = {
            "records": len(records),
            "canonical_field_coverage": {
                field: sum(1 for row in records if present(row.get(field)))
                for field in ("price", "land_area", "building_area", "address")
            },
            "detail_available": sum(1 for row in records if row["detail_available"]),
            "files": files,
        }

    manifest["total_files"] = sum(len(site["files"]) for site in manifest["files_by_site"].values())
    manifest_path = output_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"output_dir": str(output_dir), "total_records": len(rows),
                      "total_files": manifest["total_files"],
                      "files_by_site": manifest["files_by_site"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
