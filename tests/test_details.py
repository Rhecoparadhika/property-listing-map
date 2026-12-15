"""Offline tests for the listing detail-page parsers (fixtures mimic the live markup)."""

import json
import logging

from property_etl.config import constant as C
from property_etl.config.settings import Settings
from property_etl.crawlers.details import (
    BaseDetailParser,
    DetailCrawler,
    DetailTarget,
    LamudiDetailParser,
    NinetyNineDetailParser,
    RayWhiteDetailParser,
    Rumah123DetailParser,
    haversine_km,
    load_detail_parser,
    snake,
)
from property_etl.crawlers.fetchers import FetchResult
from property_etl.crawlers.sites.era import EraDetailParser
from property_etl.utils.time import utc_now

LOG = logging.getLogger("test")


def _rsc(payload: str) -> str:
    """Wrap text the way Next.js app router streams it into the page."""
    return f'<script>self.__next_f.push([1,{json.dumps(payload)}])</script>'


R123_HTML = (
    "<html><head>"
    '<script type="application/ld+json">' + json.dumps({"@context": "https://schema.org", "@graph": [{
        "@type": ["WebPage", "RealEstateListing"], "datePosted": "2026-04-28",
        "dateModified": "2026-10-31T17:18:00.000Z", "description": "teaser",
        "mainEntity": {"@type": ["SingleFamilyResidence", "Product"], "name": "Rumah 2 Lantai",
                       "geo": {"@type": "GeoCoordinates", "latitude": -1.28, "longitude": 116.83},
                       "address": {"addressLocality": "Balikpapan Selatan, Balikpapan",
                                   "addressRegion": "Kalimantan Timur"}}}]}) + "</script>"
    "</head><body>"
    + _rsc('"specification":[{"key":"certification","value":"SHM"},{"key":"electricity","value":"2.200 Watt"},'
           '{"key":"maidBedrooms","value":"1"}],"roadWidth":{"formattedValue":"3 Mobil"},'
           '"waterSource":{"formattedValue":"PAM atau PDAM"},'
           '"description":"Rumah 2 lantai dekat tol, full furnished.","shortDescription":"Rumah",'
           '"listingFacilityByGroup":[{"titleSection":"Fasilitas","value":[{"key":"kolam","label":"Kolam Renang","isDisabled":false}]}],'
           '"isNpl":true,"priceDrop":{"oldPrice":551000000}')
    + "</body></html>"
)

NINETY_NINE_HTML = "<html><body><script id=\"__NEXT_DATA__\" type=\"application/json\">" + json.dumps({
    "props": {"pageProps": {"data": {
        "title": "Perumahan Terawat", "description": "Strategis, dekat ring road.",
        "full_address": "Jl. Perkutut, Medan Helvetia, Kota Medan",
        "location": {"province": {"name": "Sumatera Utara"}, "city": {"name": "Medan"},
                     "district": {"name": "Medan Helvetia"}},
        "location_pin": {"lat": 3.6047, "long": 98.6455},
        "timestamps": {"published": 1793839586, "updated": 1794053879},
        "attributes": {"certificate": "Hak Milik", "floors": 2, "interior": {"id": "1", "value": "Full Furnished"},
                       "market_type": "secondary", "carports": 0, "house_facilities": {"1": False, "7": True}},
        "property_point_of_interest": [{"value": "Stasiun", "poi": [
            {"name": "Stasiun Medan", "distance": 4537.7, "distance_unit": "m"}]}],
        "flags": {"is_npl": False, "is_negotiable": True, "r123_cross_post_origin_id": "hos39661052"},
    }}}}) + "</script></body></html>"

LAMUDI_HTML = (
    '<html><body><ds-specifications-item label="Lantai" value="2"></ds-specifications-item>'
    '<ds-specifications-item label="Sertifikat" value="SHM"></ds-specifications-item>'
    '<div data-test="location-highlights"><ds-tag data-test="location-highlight-education">Dekat sekolah</ds-tag></div>'
    '<div class="nearby-map__map-canvas" data-center-lat="-7.7759" data-center-lng="110.3267"></div>'
    '<script id="nearby-map-pois" type="application/json">[{"name":"SMP Gamping","type":"school",'
    '"latitude":-7.7671,"longitude":110.3317},{"name":"","type":"apartment","isProject":false}]</script>'
    "</body></html>"
)

RAYWHITE_HTML = """
<html><body>
<h2>Rumah for Sale in Surabaya, Jawa Timur</h2>
<p class="lead">Detail lengkap rumah aset lelang di Tenggilis Barat.</p>
<h3>Specification</h3>
<table class="table table-borderless">
  <tr><td>Live ID</td><td>: L44129058</td></tr>
  <tr><td>Listing ID</td><td>: 569900</td></tr>
  <tr><td>Building Size</td><td>: 601 m2</td></tr>
  <tr><td>Land Size</td><td>: 601 m2</td></tr>
  <tr><td>Certificate</td><td>: SHM/Freehold</td></tr>
  <tr><td>Bedroom</td><td>: 2</td></tr>
  <tr><td>Bathroom</td><td>: 1</td></tr>
</table>
<p>Harga Properti</p><h3>IDR 4.083.000.000</h3>
<table><tr><td>Bank</td><td>Rp 3.266.400.000</td><td>Cicilan</td></tr></table>
</body></html>
"""

ERA_HTML = "<html><head><meta name=description content='teaser'></head><body>" + _rsc(
    '"listing":{"uuid":"M023730","listing_code":"M023730","method":"SALE",'
    '"status":"ACTIVE","type":"RUMAH","price":"IDR 5.500.000.000",'
    '"tagline":"Rumah Bagus di Duren Sawit","description":"rumah bagus di duren sawit",'
    '"province":"DKI JAKARTA","kota":"JAKARTA TIMUR","sub_location":"DUREN SAWIT",'
    '"full_address":"Jl. Narada No. 15, Duren Sawit, Jakarta Timur",'
    '"land_area":"190 M2","building_area":"350 M2","bedroom":"5",'
    '"bathroom":"5","electric":"6.600","car_port":3,"certificate":"HAK MILIK",'
    '"published_date":"01-06-2025","coordinates":{"lat":-6.23,"lng":106.92}}'
) + "</body></html>"


def test_snake_case_keys():
    assert snake("maidBedrooms") == "maid_bedrooms"
    assert snake("Luas Tanah") == "luas_tanah"


def test_rumah123_detail_parser():
    d = Rumah123DetailParser().parse(R123_HTML, "https://www.rumah123.com/properti/x-hos1/")
    assert d["attributes"]["certification"] == "SHM"
    assert d["attributes"]["electricity"] == "2.200 Watt"
    assert d["attributes"]["road_width"] == "3 Mobil"
    assert d["attributes"]["water_source"] == "PAM atau PDAM"
    assert d["description"] == "Rumah 2 lantai dekat tol, full furnished."  # full text beats JSON-LD teaser
    assert (d["latitude"], d["longitude"]) == (-1.28, 116.83)
    assert d["date_posted"] == "2026-04-28"
    assert d["facilities"] == ["Kolam Renang"]
    assert d["flags"]["is_npl"] is True
    assert d["old_price"] == "551000000"


def test_ninety_nine_detail_parser():
    d = NinetyNineDetailParser().parse(NINETY_NINE_HTML, "https://www.99.co/id/properti/x-1015471899")
    assert d["attributes"]["certificate"] == "Hak Milik"
    assert d["attributes"]["interior"] == "Full Furnished"
    assert "carports" not in d["attributes"]  # 0 = not filled in
    assert d["attributes"]["house_facilities_ids"] == "7"  # names are not on the page
    assert d["city"] == "Medan" and d["latitude"] == 3.6047
    assert d["date_posted"].startswith("2026-11-")
    assert d["poi"] == [{"category": "Stasiun", "name": "Stasiun Medan", "distance_km": 4.538}]
    assert d["flags"]["r123_cross_post_origin_id"] == "hos39661052"


def test_lamudi_detail_parser_computes_poi_distance():
    d = LamudiDetailParser().parse(LAMUDI_HTML, "https://www.lamudi.co.id/properti/x")
    assert d["attributes"]["lantai"] == "2" and d["attributes"]["sertifikat"] == "SHM"
    assert d["attributes"]["location_highlights"] == "Dekat sekolah"
    assert d["latitude"] == -7.7759
    assert len(d["poi"]) == 1 and d["poi"][0]["category"] == "school"
    assert 1.0 < d["poi"][0]["distance_km"] < 1.3
    assert round(haversine_km((0, 0), (0, 1)), 1) == 111.2


def test_raywhite_detail_parser_scopes_specs_and_price():
    d = RayWhiteDetailParser().parse(RAYWHITE_HTML, "https://www.raywhite.co.id/properti/569900/x")
    assert d["price_text"] == "IDR 4.083.000.000"
    assert d["description"].startswith("Detail lengkap")
    assert d["attributes"]["listing_id"] == "569900"
    assert d["attributes"]["certificate"] == "SHM/Freehold"
    assert "bank" not in d["attributes"]


def test_era_detail_parser_reads_nextjs_listing_payload():
    d = EraDetailParser().parse(ERA_HTML, "https://eraindonesia.com/properties/M023730")
    assert d["title"] == "Rumah Bagus di Duren Sawit"
    assert d["price_text"] == "IDR 5.500.000.000"
    assert d["address"].startswith("Jl. Narada")
    assert d["attributes"]["listing_code"] == "M023730"
    assert d["attributes"]["land_area"] == "190 M2"
    assert d["attributes"]["certificate"] == "HAK MILIK"
    assert (d["latitude"], d["longitude"]) == (-6.23, 106.92)


def test_detail_parsers_configured_per_site():
    for site in C.WEBSITES:
        if site.enabled:
            assert isinstance(load_detail_parser(site), BaseDetailParser)


def test_detail_crawler_marks_removed_listing_and_hashes_content():
    site = C.get_website("ninety_nine")
    crawler = DetailCrawler(site, Settings(_env_file=None), LOG, "batch_x")
    target = DetailTarget("1015471899", "https://www.99.co/id/properti/x-1015471899", "cardhash", "new")
    gone = FetchResult(url=target.listing_url, final_url=target.listing_url, status_code=404, html="",
                       fetched_at=utc_now(), fetcher="curl_cffi", elapsed_seconds=0.1)
    result = crawler._handle(target, gone)
    assert result.record["http_status"] == 404 and crawler.stats.gone == 1
    ok = FetchResult(url=target.listing_url, final_url=target.listing_url, status_code=200,
                     html=NINETY_NINE_HTML, fetched_at=utc_now(), fetcher="curl_cffi", elapsed_seconds=0.1)
    first = crawler._handle(target, ok).record
    again = crawler._handle(DetailTarget(target.listing_id, target.listing_url, "other", "refresh"), ok).record
    assert first["record_hash"] == again["record_hash"]  # same content -> same version
    assert first["listing_record_hash"] == "cardhash"
