import json
import logging

from property_etl.config import constant as C
from property_etl.config.settings import Settings
from property_etl.crawlers import build_crawler
from property_etl.crawlers.parsers import make_soup
from property_etl.crawlers.sites.era import EraCrawler
from property_etl.crawlers.sites.olx import OlxCrawler
from tests.test_parsers import CARD_HTML

LOG = logging.getLogger("test")


def _crawler(name: str):
    return build_crawler(C.get_website(name), Settings(), LOG, batch_id="test_batch")


def test_website_names_unique_and_enabled_list():
    names = [s.name for s in C.WEBSITES]
    assert len(names) == len(set(names))
    assert "example_marketplace" not in [s.name for s in C.get_enabled_websites()]
    assert [s.name for s in C.get_enabled_websites(["olx"])] == ["olx"]


def test_registry_resolves_custom_and_generic_classes():
    assert isinstance(_crawler("olx"), OlxCrawler)
    assert isinstance(_crawler("era"), EraCrawler)
    assert type(_crawler("rumah123")).__name__ == "GenericCrawler"


def test_build_page_url_query_pagination():
    crawler = _crawler("rumah123")
    assert crawler.build_page_url("https://www.rumah123.com/jual/rumah/", 1) == "https://www.rumah123.com/jual/rumah/"
    assert crawler.build_page_url("https://www.rumah123.com/jual/rumah/", 3) == "https://www.rumah123.com/jual/rumah/?page=3"


def test_olx_parse_and_listing_id():
    crawler = _crawler("olx")
    records = crawler.parse_listings(make_soup(CARD_HTML), "https://www.olx.co.id/jual-rumah_c5158")
    assert len(records) == 1
    assert crawler.extract_listing_id(records[0]) == "912345678"
    assert records[0]["price"] == "Rp 1,5 Miliar"
    assert records[0]["_card_text"]


def test_era_public_api_builds_live_detail_target():
    payload = {
        "data": [{
            "uuid": "M023730", "listing_code": "M023730", "method": "SALE",
            "status": "ACTIVE", "type": "RUMAH", "tagline": "Rumah Bagus di Duren Sawit",
            "description": "rumah bagus di duren sawit", "price": "IDR 5.500.000.000",
            "province": "DKI JAKARTA", "city": "JAKARTA TIMUR",
            "sub_location": "DUREN SAWIT", "location": "Duren Sawit - Jakarta Timur",
            "land_area": "190 M2", "building_area": "350 M2", "bedroom": "5",
            "bathroom": "5", "car_port": 3, "coordinates": {"lat": 0, "lng": 0},
            "thumbnail": "https://adminera.eraindonesia.com/a.jpg",
        }],
        "meta": {"pagination": {"current_page": 1, "total_pages": 2}},
    }
    crawler = _crawler("era")
    records = crawler.parse_listings(make_soup(json.dumps(payload)), "https://example/api")
    assert len(records) == 1
    assert crawler.extract_listing_id(records[0]) == "M023730"
    assert records[0]["url"] == "https://eraindonesia.com/properties/M023730"
    assert records[0]["price"] == "IDR 5.500.000.000"
    assert records[0]["land_area"] == "190 M2"


def _settings(**kw) -> Settings:
    return Settings(_env_file=None, **kw)


def test_province_start_urls_cover_all_provinces_with_slug_overrides():
    crawler = build_crawler(C.get_website("rumah123"), _settings(crawl_by_province=True), LOG, "b")
    urls = crawler.get_start_urls()
    site = C.get_website("rumah123")
    skipped = sum(1 for slug in site.province_slugs.values() if slug is None)
    assert len(urls) == (len(C.PROVINCES) - skipped) * len(site.province_start_urls)
    assert urls[0].province == "Aceh" and urls[0].url == "https://www.rumah123.com/jual/aceh/rumah/"
    assert "https://www.rumah123.com/jual/kepulauan-bangka-belitung/rumah/" in {u.url for u in urls}
    assert urls[-1].province == "Papua Selatan"


def test_province_filter_and_national_mode():
    site = C.get_website("ninety_nine")
    crawler = build_crawler(site, _settings(crawl_provinces="dki-jakarta,papua"), LOG, "b")
    assert [u.url for u in crawler.get_start_urls()][:2] == [
        "https://www.99.co/id/jual/rumah/jakarta",
        "https://www.99.co/id/sewa/apartemen/jakarta",
    ]
    national = build_crawler(site, _settings(crawl_by_province=False), LOG, "b")
    assert national.get_start_urls() == site.start_urls


def test_challenge_page_detection():
    from property_etl.crawlers.base import BaseCrawler

    assert BaseCrawler.is_challenge_page("<html><head><title>Security verification</title>")
    assert BaseCrawler.is_challenge_page("<meta http-equiv=refresh content=\"5; URL='/x?bm-verify=AAQ'\">")
    assert not BaseCrawler.is_challenge_page(CARD_HTML)
