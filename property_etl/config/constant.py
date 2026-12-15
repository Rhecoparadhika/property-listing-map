"""Central, non-secret configuration of the pipeline.

To ADD a website: append a `SiteConfig(...)` to `WEBSITES` below. A Dagster
asset `bronze/<name>_listing_files` is created for it automatically.
To REMOVE / pause one: set `enabled=False` (or delete the entry), or limit
the run with `ENABLED_WEBSITES=...` in `.env`.

NOTE: marketplace HTML changes often. Selectors here are a starting point;
verify them in the browser dev tools and adjust. The generic crawler also
stores each card's full text (`_card_text`) and falls back to JSON-LD, so the
silver layer can still parse prices/specs when a single selector breaks.
"""

from __future__ import annotations

from pathlib import Path

from property_etl.config.models import (
    FetcherType,
    ListingType,
    PaginationConfig,
    Province,
    SiteConfig,
    StartUrl,
)

# =============================================================================
# Paths
# =============================================================================
PROJECT_ROOT: Path = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR: Path = PROJECT_ROOT / "dbt_project"
DBT_PROFILES_DIR: Path = DBT_PROJECT_DIR
BRONZE_DDL_FILE: Path = PROJECT_ROOT / "property_etl" / "storage" / "sql" / "bronze_ddl.sql"

# =============================================================================
# Medallion architecture
# =============================================================================
# Bronze : raw, immutable data as crawled
#          - object storage (MinIO): raw HTML + raw JSONL per batch
#          - postgres `bronze` schema: raw JSONB payload mirror for dbt
# Silver : cleaned, typed, de-duplicated, conformed (dbt)
# Gold   : business-level dims / facts / aggregates (dbt)
LAYER_BRONZE = "bronze"
LAYER_SILVER = "silver"
LAYER_GOLD = "gold"

SCHEMA_BRONZE = "bronze"
SCHEMA_SILVER = "silver"
SCHEMA_GOLD = "gold"

BRONZE_TABLE_RAW_LISTINGS = "raw_listings"
BRONZE_TABLE_INGESTION_MANIFEST = "ingestion_manifest"
BRONZE_TABLE_CRAWL_BATCHES = "crawl_batches"
BRONZE_TABLE_RAW_LISTING_DETAILS = "raw_listing_details"

# Object storage layout (Hive-style partitions -> easy to query later with
# DuckDB/Trino/Spark):
#   bronze/listings/source=<site>/ingestion_date=YYYY-MM-DD/batch_id=<id>/part-00001.jsonl.gz
#   bronze/raw_html/source=<site>/ingestion_date=YYYY-MM-DD/batch_id=<id>/page-00001.html.gz
OBJECT_PREFIX_LISTINGS = f"{LAYER_BRONZE}/listings"
OBJECT_PREFIX_RAW_HTML = f"{LAYER_BRONZE}/raw_html"
OBJECT_KEY_LISTINGS = (
    OBJECT_PREFIX_LISTINGS
    + "/source={source}/ingestion_date={ingestion_date}/batch_id={batch_id}/part-{part:05d}.jsonl.gz"
)
OBJECT_KEY_RAW_HTML = (
    OBJECT_PREFIX_RAW_HTML
    + "/source={source}/ingestion_date={ingestion_date}/batch_id={batch_id}/page-{page:05d}.html.gz"
)
RECORDS_PER_OBJECT = 500

# Listing DETAIL pages (one page per listing, full description + specs):
#   bronze/listing_details/source=<site>/ingestion_date=YYYY-MM-DD/batch_id=<id>/part-00001.jsonl.gz
#   bronze/raw_html_detail/source=<site>/ingestion_date=YYYY-MM-DD/batch_id=<id>/<listing_id>.html.gz
OBJECT_PREFIX_DETAILS = f"{LAYER_BRONZE}/listing_details"
OBJECT_PREFIX_RAW_HTML_DETAIL = f"{LAYER_BRONZE}/raw_html_detail"
OBJECT_KEY_DETAILS = (
    OBJECT_PREFIX_DETAILS
    + "/source={source}/ingestion_date={ingestion_date}/batch_id={batch_id}/part-{part:05d}.jsonl.gz"
)
OBJECT_KEY_RAW_HTML_DETAIL = (
    OBJECT_PREFIX_RAW_HTML_DETAIL
    + "/source={source}/ingestion_date={ingestion_date}/batch_id={batch_id}/{listing_id}.html.gz"
)
DETAIL_RECORDS_PER_OBJECT = 200

# =============================================================================
# Audit / metadata columns (present in every layer)
# =============================================================================
COL_BATCH_ID = "batch_id"  # one crawl batch (= dagster run id + site)
COL_SOURCE_NAME = "source_name"
COL_SCRAPED_AT = "scraped_at"  # when the page was fetched
COL_INGESTION_DATE = "ingestion_date"  # partition date (local timezone)
COL_INSERTED_AT = "inserted_at"  # first time the row was written to a table
COL_UPDATED_AT = "updated_at"  # last time the row changed
COL_RECORD_HASH = "record_hash"  # hash of business fields -> change detection
COL_OBJECT_KEY = "object_key"  # lineage: object storage file of origin

# Fields excluded when computing `record_hash` (they change on every crawl)
# (start_url / province_filter: the same listing can show up under several searches)
HASH_EXCLUDED_FIELDS = frozenset(
    {"scraped_at", "batch_id", "page_url", "page_number", "position", "_card_text",
     "start_url", "province_filter",
     # detail pages
     "listing_record_hash", "detail_url", "http_status", "fetcher"}
)

# =============================================================================
# HTTP / crawler defaults
# =============================================================================
CURL_IMPERSONATE = "chrome"  # curl_cffi browser fingerprint
REQUEST_TIMEOUT_SECONDS = 30
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 5.0
RETRY_STATUS_CODES = frozenset({403, 408, 425, 429, 500, 502, 503, 504})
PLAYWRIGHT_NAV_TIMEOUT_MS = 45_000
PLAYWRIGHT_SCROLL_STEPS = 6
CARD_TEXT_MAX_CHARS = 2_000
CRAWLER_USER_AGENT_NAME = "PropertyETLBot"  # used for robots.txt matching

# Bot-protection / challenge pages. If a page has no listings AND contains one of
# these (lower-case) markers, the site is treated as blocking us: the crawl of that
# site stops and the batch is marked failed/partial. We never try to get around it.
BOT_CHALLENGE_MARKERS: tuple[str, ...] = (
    "<title>security verification",
    "<title>just a moment",
    "<title>attention required",
    "bm-verify=",
    "captcha-delivery.com",
    "crowdsec challenge",
    "security check",
    "/cdn-cgi/challenge-platform/h/",
)

DEFAULT_HEADERS: dict[str, str] = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8,en;q=0.7",
}

# =============================================================================
# Regions: all 38 Indonesian provinces, Aceh -> Papua
# =============================================================================
# `key` is the default URL slug; sites that use a different slug override it in
# SiteConfig.province_slugs. Limit a run with CRAWL_PROVINCES=aceh,bali in .env,
# or crawl the national pages only with CRAWL_BY_PROVINCE=false.
PROVINCES: tuple[Province, ...] = (
    Province("aceh", "Aceh"),
    Province("sumatera-utara", "Sumatera Utara"),
    Province("sumatera-barat", "Sumatera Barat"),
    Province("riau", "Riau"),
    Province("kepulauan-riau", "Kepulauan Riau"),
    Province("jambi", "Jambi"),
    Province("sumatera-selatan", "Sumatera Selatan"),
    Province("bangka-belitung", "Kepulauan Bangka Belitung"),
    Province("bengkulu", "Bengkulu"),
    Province("lampung", "Lampung"),
    Province("dki-jakarta", "DKI Jakarta"),
    Province("jawa-barat", "Jawa Barat"),
    Province("banten", "Banten"),
    Province("jawa-tengah", "Jawa Tengah"),
    Province("di-yogyakarta", "DI Yogyakarta"),
    Province("jawa-timur", "Jawa Timur"),
    Province("bali", "Bali"),
    Province("nusa-tenggara-barat", "Nusa Tenggara Barat"),
    Province("nusa-tenggara-timur", "Nusa Tenggara Timur"),
    Province("kalimantan-barat", "Kalimantan Barat"),
    Province("kalimantan-tengah", "Kalimantan Tengah"),
    Province("kalimantan-selatan", "Kalimantan Selatan"),
    Province("kalimantan-timur", "Kalimantan Timur"),
    Province("kalimantan-utara", "Kalimantan Utara"),
    Province("sulawesi-utara", "Sulawesi Utara"),
    Province("gorontalo", "Gorontalo"),
    Province("sulawesi-tengah", "Sulawesi Tengah"),
    Province("sulawesi-barat", "Sulawesi Barat"),
    Province("sulawesi-selatan", "Sulawesi Selatan"),
    Province("sulawesi-tenggara", "Sulawesi Tenggara"),
    Province("maluku", "Maluku"),
    Province("maluku-utara", "Maluku Utara"),
    Province("papua", "Papua"),
    Province("papua-barat", "Papua Barat"),
    Province("papua-barat-daya", "Papua Barat Daya"),
    Province("papua-tengah", "Papua Tengah"),
    Province("papua-pegunungan", "Papua Pegunungan"),
    Province("papua-selatan", "Papua Selatan"),
)

# =============================================================================
# CSV export (local copies of the silver / gold tables)
# =============================================================================
# Written to <EXPORT_DIR>/<YYYY-MM-DD>/<schema>.<table>.csv and <EXPORT_DIR>/latest/
# after every dbt build. UTF-8 with BOM so Excel shows "m²" etc. correctly.
# Backup of every layer: <EXPORT_DIR>/<date>/<schema>/<table>.csv
EXPORT_TABLES: tuple[str, ...] = (
    # bronze (raw JSONB payload kept as a JSON text column)
    "bronze.crawl_batches",
    "bronze.raw_listings",
    "bronze.raw_listing_details",
    # silver
    "silver.slv_listings_analytics",  # one analysis-ready file (logical column order)
    "silver.slv_listings",
    "silver.slv_all_listings_export",  # all listings in the user-facing normalized schema
    "silver.slv_listing_details",
    "silver.slv_listing_poi",
    # gold
    "gold.fct_listings",
    "gold.dim_location",
    "gold.dim_source",
    "gold.agg_price_by_location",
    "gold.agg_daily_source_stats",
    "gold.qa_listings_review",
)
EXPORT_CSV_DELIMITER = ","
EXPORT_LATEST_DIRNAME = "latest"

# =============================================================================
# Dagster
# =============================================================================
DAGSTER_GROUP_BRONZE = LAYER_BRONZE
DAGSTER_GROUP_SILVER = LAYER_SILVER
DAGSTER_GROUP_GOLD = LAYER_GOLD
DAGSTER_GROUP_EXPORT = "export"
DAGSTER_ASSET_RETRIES = 2
DAGSTER_ASSET_RETRY_DELAY_SECONDS = 60

# =============================================================================
# Websites (property marketplaces)
# =============================================================================
WEBSITES: list[SiteConfig] = [
    # ---------------------------------------------------------------- OLX ----
    SiteConfig(
        name="olx",
        display_name="OLX Indonesia",
        base_url="https://www.olx.co.id",
        start_urls=(
            StartUrl("https://www.olx.co.id/amp/dijual-rumah-apartemen_c5158/", "house", ListingType.SALE),
            StartUrl("https://www.olx.co.id/amp/disewakan-rumah-apartemen_c5160/", "house", ListingType.RENT),
            StartUrl("https://www.olx.co.id/amp/tanah_c4827/", "land", ListingType.SALE),
            StartUrl("https://www.olx.co.id/amp/dijual-bangunan-komersil_c5154/", "commercial", ListingType.SALE),
            StartUrl("https://www.olx.co.id/amp/disewakan-bangunan-komersil_c5156/", "commercial", ListingType.RENT),
        ),
        enabled=True,
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        listing_id_regex=r"-iid-(\d+)",
        detail_parser="property_etl.crawlers.details.BaseDetailParser",
        crawler_class="property_etl.crawlers.sites.olx.OlxCrawler",
        selectors={},
    ),
    # ----------------------------------------------------------- Rumah123 ----
    SiteConfig(
        name="rumah123",
        display_name="Rumah123",
        base_url="https://www.rumah123.com",
        start_urls=(
            StartUrl("https://www.rumah123.com/jual/rumah/", "house", ListingType.SALE),
            StartUrl("https://www.rumah123.com/jual/apartemen/", "apartment", ListingType.SALE),
            StartUrl("https://www.rumah123.com/jual/ruko/", "shophouse", ListingType.SALE),
            StartUrl("https://www.rumah123.com/jual/tanah/", "land", ListingType.SALE),
            StartUrl("https://www.rumah123.com/jual/gudang/", "warehouse", ListingType.SALE),
            StartUrl("https://www.rumah123.com/sewa/rumah/", "house", ListingType.RENT),
            StartUrl("https://www.rumah123.com/sewa/apartemen/", "apartment", ListingType.RENT),
            StartUrl("https://www.rumah123.com/sewa/ruko/", "shophouse", ListingType.RENT),
            StartUrl("https://www.rumah123.com/sewa/gudang/", "warehouse", ListingType.RENT),
        ),
        # Per province (Aceh -> Papua), used when CRAWL_BY_PROVINCE=true.
        # Slugs verified against the live site 2026-11-24 (h1 "Rumah Dijual di <province>").
        province_start_urls=(
            StartUrl("https://www.rumah123.com/jual/{province}/rumah/", "house", ListingType.SALE),
            StartUrl("https://www.rumah123.com/jual/{province}/apartemen/", "apartment", ListingType.SALE),
            StartUrl("https://www.rumah123.com/sewa/{province}/rumah/", "house", ListingType.RENT),
        ),
        province_slugs={
            "bangka-belitung": "kepulauan-bangka-belitung",
            "di-yogyakarta": "daerah-istimewa-yogyakarta",  # "yogyakarta" = the city only
            # Provinces created in 2022 have no page (404); their listings are still
            # filed under "papua" / "papua-barat" on the site.
            "papua-barat-daya": None,
            "papua-tengah": None,
            "papua-pegunungan": None,
        },
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=3,
        # e.g. /properti/tangerang-gading-serpong/<slug>-hos41063101/ ; new projects: .../nps8615/
        listing_id_regex=r"([a-z]{3}\d{3,})/?(?:[?#]|$)",
        # Detail page: specification list + attributes in the Next.js RSC stream, JSON-LD geo
        detail_parser="property_etl.crawlers.details.Rumah123DetailParser",
        # Verified against live HTML 2026-11: regular cards = article.propertyCardRoot,
        # new-development promo cards = div; both carry data-test-id="srp-listing-card-<n>".
        selectors={
            "listing_card": '[data-test-id^="srp-listing-card"]',
            "title": '[data-test-id="srp-card-listing-title"], h2',
            "price": '[data-test-id="srp-card-listing-price-main"], .text-primary.font-bold',
            "location": '[data-test-id="srp-card-listing-location"], .text-greyText.text-sm',
            "specs": ".propertyCardAttributesList",  # "4 2 LT : 82 m² LB : 68 m²"
            "bedrooms": ".propertyCardAttributesList > span:nth-of-type(1)",
            "bathrooms": '[data-test-id="property-card-bathrooms"]',
            # icon row: bedroom, bathroom, carport ("1" or "2 + 2" = carport + garage)
            "carports": r'.propertyCardAttributesList > span:has(use[xlink\:href*="carports"])',
            "description": '[data-test-id="srp-card-listing-description"]',
            "agent_name": '[data-test-id="srp-card-agent-name"]',
            "posted_at": '[data-test-id="srp-card-last-update"]',
            "url": 'a[href*="/properti/"]@href',
            "image_url": "img@src",
        },
    ),
    # ------------------------------------------------------------- Lamudi ----
    SiteConfig(
        name="lamudi",
        display_name="Lamudi Indonesia",
        base_url="https://www.lamudi.co.id",
        start_urls=(
            StartUrl("https://www.lamudi.co.id/jual/rumah/", "house", ListingType.SALE),
            StartUrl("https://www.lamudi.co.id/jual/apartemen/", "apartment", ListingType.SALE),
        ),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=3,
        listing_id_regex=r"/properti/([0-9a-z-]+)",
        detail_parser="property_etl.crawlers.details.LamudiDetailParser",  # not verified (bot check)
        # No province_start_urls: the province URL format could not be verified because
        # Lamudi answered with a "Security verification" page (2026-11-24). The national
        # pages still contain listings from all provinces (location ends with province).
        # Verified against live HTML 2026-11 (div.snippet = one listing)
        selectors={
            "listing_card": "div.snippet",
            "title": ".snippet__content__title",
            "price": ".snippet__content__price",
            "location": ".snippet__content__location",  # "..., Kemayoran, Jakarta Pusat, <province>"
            "specs": ".snippet__content__properties",
            "bedrooms": ".property.bedrooms",
            "bathrooms": ".property.bathrooms",
            "building_area": ".property.area",
            "carports": ".property.car_park",  # "Garasi" (presence only, no count)
            "description": ".snippet__content__description",
            "agent_name": ".snippet__content__agency__name",
            "url": "a[href*='/properti/']@href",
            "image_url": "img@src",
        },
    ),
    # --------------------------------------------------------------- 99.co ---
    SiteConfig(
        name="ninety_nine",
        display_name="99.co Indonesia",
        base_url="https://www.99.co",
        start_urls=(
            StartUrl("https://www.99.co/id/jual/rumah", "house", ListingType.SALE),
            StartUrl("https://www.99.co/id/sewa/apartemen", "apartment", ListingType.RENT),
        ),
        # Per province, slugs verified against the live site 2026-11-24
        province_start_urls=(
            StartUrl("https://www.99.co/id/jual/rumah/{province}", "house", ListingType.SALE),
            StartUrl("https://www.99.co/id/sewa/apartemen/{province}", "apartment", ListingType.RENT),
        ),
        province_slugs={
            "bangka-belitung": "kepulauan-bangka-belitung",
            "dki-jakarta": "jakarta",
            "di-yogyakarta": "yogyakarta",  # covers Sleman/Bantul too
            # 404 on 99.co; listings are filed under "papua" / "papua-barat"
            "papua-barat-daya": None,
            "papua-tengah": None,
            "papua-pegunungan": None,
            "papua-selatan": None,
        },
        # Headless Chromium gets HTTP 403 here; curl_cffi's TLS fingerprint is served normally.
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="hlmn", start=1),
        max_pages=3,
        # e.g. /id/properti/rumah-dijual-355jt-cileunyi-cp-1014323793
        listing_id_regex=r"-(\d{6,})(?:[/?#]|$)",
        # Detail page: everything in __NEXT_DATA__ (attributes, GPS, nearby places, flags)
        detail_parser="property_etl.crawlers.details.NinetyNineDetailParser",
        # Verified against live HTML 2026-11 (div.cardSecondary = one listing)
        selectors={
            "listing_card": "div.cardSecondary",
            "title": "h2",
            # NOT ".price": it also contains "Cicilan mulai Rp x juta/bulan"
            "price": ".price__tag strong",
            "location": "address",
            "specs": ".listingCardAttributes",  # "2 1 LT 60 m² LB 30 m²"
            "bedrooms": ".listingCardAttributes > div > div:nth-of-type(1)",
            "bathrooms": ".listingCardAttributes > div > div:nth-of-type(2)",
            "description": ".cardSecondary__info-detail > p",
            "agent_name": ".agent-detail_name p",
            "posted_at": ".updated-date time",
            "url": "a[href*='/properti/']@href",
            "image_url": "img@src",
        },
    ),
    # ------------------------------------------------------------ Harcourts ---
    SiteConfig(
        name="harcourts",
        display_name="Harcourts Indonesia",
        base_url="https://www.harcourts.co.id",
        start_urls=(
            StartUrl("https://www.harcourts.co.id/listing?status=Dijual", "property", ListingType.SALE),
            StartUrl("https://www.harcourts.co.id/listing?status=Disewa", "property", ListingType.RENT),
        ),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        listing_id_regex=r"/Property/([^/?#]+)",
        detail_parser="property_etl.crawlers.details.BaseDetailParser",
        selectors={
            "listing_card": ".property-card.shared-property-card",
            "title": ".shared-property-card__title",
            "price": ".shared-property-card__price",
            "location": ".property-location-text",
            "url": "a[href*='/Property/']@href",
            "image_url": "img@src",
        },
    ),
    # --------------------------------------------------------------- REMAX ---
    SiteConfig(
        name="remax",
        display_name="REMAX Indonesia",
        base_url="https://remax.co.id",
        start_urls=(StartUrl("https://remax.co.id/", "property", ListingType.SALE),),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        listing_id_regex=r"-(\d+[A-Z]?\d*)/?(?:[?#]|$)",
        detail_parser="property_etl.crawlers.details.BaseDetailParser",
        selectors={
            "listing_card": "div.ant-card:has(a[href*='/properties/'])",
            "title": "h5",
            "price": ".ant-typography-danger",
            "location": ".listing-city-mobile",
            "specs": ".ant-row-space-between",
            "url": "a[href*='/properties/']@href",
            "image_url": "img@src",
        },
    ),
    # -------------------------------------------------------- CariProperti ---
    SiteConfig(
        name="cariproperti",
        display_name="CariProperti",
        base_url="https://cariproperti.com",
        start_urls=(StartUrl("https://cariproperti.com/bandung", "house", ListingType.SALE),),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        detail_parser="property_etl.crawlers.details.BaseDetailParser",
        selectors={
            "listing_card": "[class*='property-card'], [class*='PropertyCard'], article",
            "title": "h2, h3",
            "price": "[class*='price'], [class*='Price']",
            "location": "[class*='location'], [class*='Location']",
            "url": "a@href",
            "image_url": "img@src",
        },
    ),
    # -------------------------------------------------------------- Brighton ---
    SiteConfig(
        name="brighton",
        display_name="Brighton Indonesia",
        base_url="https://www.brighton.co.id",
        start_urls=(
            StartUrl("https://www.brighton.co.id/dijual?query=&page=0", "property", ListingType.SALE),
            StartUrl("https://www.brighton.co.id/disewa?query=&page=0", "property", ListingType.RENT),
        ),
        fetcher=FetcherType.CURL_CFFI,
        # Brighton's Next.js search is zero based (page=0 is the first page).
        pagination=PaginationConfig(mode="query", param="page", start=0),
        max_pages=1,
        listing_id_regex=r"/cari-properti/view/([^/?#]+)",
        detail_parser="property_etl.crawlers.details.BaseDetailParser",
        selectors={
            "listing_card": "div.rounded-2xl.shadow-lg.h-full:has(a[href*='/cari-properti/view/'])",
            "title": "a[href*='/cari-properti/view/']",
            "price": "[class*='text-']",
            "url": "a[href*='/cari-properti/view/']@href",
            "image_url": "img@src",
        },
    ),
    # ---------------------------------------------------------------- ERA ---
    SiteConfig(
        name="era",
        display_name="ERA Indonesia",
        # Public API used by eraindonesia.com/properties itself.  The retired
        # properti.eraindonesia.com page returned no usable detail targets.
        base_url="https://adminera.eraindonesia.com",
        start_urls=(
            StartUrl("https://adminera.eraindonesia.com/api/search/properties?method=buy&page=1", "property", ListingType.SALE),
            StartUrl("https://adminera.eraindonesia.com/api/search/properties?method=rent&page=1", "property", ListingType.RENT),
        ),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        listing_id_regex=r"/properties/([A-Z]\d+)(?:/|[?#]|$)",
        detail_parser="property_etl.crawlers.sites.era.EraDetailParser",
        crawler_class="property_etl.crawlers.sites.era.EraCrawler",
        extra_headers={"Accept": "application/json"},
        selectors={},
    ),
    # ---------------------------------------------------------- Ray White ---
    SiteConfig(
        name="raywhite",
        display_name="Ray White Indonesia",
        base_url="https://www.raywhite.co.id",
        start_urls=(
            StartUrl("https://www.raywhite.co.id/jual?page=1", "property", ListingType.SALE),
            StartUrl("https://www.raywhite.co.id/sewa?page=1", "property", ListingType.RENT),
        ),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        listing_id_regex=r"/properti/(\d+)(?:/|[?#]|$)",
        detail_parser="property_etl.crawlers.details.RayWhiteDetailParser",
        selectors={
            "listing_card": "div.card.position-relative",
            "title": "a[href*='/properti/']",
            "price": "[class*='price'], [class*='Price']",
            "location": "[class*='location'], [class*='Location']",
            "url": "a[href*='/properti/']@href",
            "image_url": "img@src",
        },
    ),
    # ------------------------------------------------------- Knight Frank ---
    SiteConfig(
        name="knightfrank",
        display_name="Knight Frank Indonesia",
        base_url="https://api-v2.web.prd-knightfrank.com",
        start_urls=(
            StartUrl("https://api-v2.web.prd-knightfrank.com/properties/search?cachetoken=www.knightfrank.co.id%7Cid&slug=indonesia&distance=0&propertyTypes=semua-tipe&filterCurrency=IDR&order=desdate&resultType=Full&floorDistributionMax=1000&landAreaDistributionMax=250&select=Full&currency=IDR&availability=any&division=Residential&type=Sales&floorAreaMeasurementUnit=sqm&landAreaMeasurementUnit=acres&limit=48&offset=0", "residential", ListingType.SALE),
            StartUrl("https://api-v2.web.prd-knightfrank.com/properties/search?cachetoken=www.knightfrank.co.id%7Cid&slug=indonesia&distance=0&propertyTypes=semua-tipe&filterCurrency=IDR&order=desdate&resultType=Full&floorDistributionMax=1000&landAreaDistributionMax=250&select=Full&currency=IDR&availability=any&division=Residential&type=Lettings&floorAreaMeasurementUnit=sqm&landAreaMeasurementUnit=acres&limit=48&offset=0", "residential", ListingType.RENT),
            StartUrl("https://api-v2.web.prd-knightfrank.com/properties/search?cachetoken=www.knightfrank.co.id%7Cid&slug=indonesia&distance=0&propertyTypes=semua-tipe&filterCurrency=IDR&order=desdate&resultType=Full&floorDistributionMax=1000&landAreaDistributionMax=250&select=Full&currency=IDR&availability=any&division=Commercial&type=Sales&floorAreaMeasurementUnit=sqm&landAreaMeasurementUnit=acres&limit=48&offset=0", "commercial", ListingType.SALE),
            StartUrl("https://api-v2.web.prd-knightfrank.com/properties/search?cachetoken=www.knightfrank.co.id%7Cid&slug=indonesia&distance=0&propertyTypes=semua-tipe&filterCurrency=IDR&order=desdate&resultType=Full&floorDistributionMax=1000&landAreaDistributionMax=250&select=Full&currency=IDR&availability=any&division=Commercial&type=Lettings&floorAreaMeasurementUnit=sqm&landAreaMeasurementUnit=acres&limit=48&offset=0", "commercial", ListingType.RENT),
        ),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        listing_id_regex=r"(.+)",
        detail_parser="property_etl.crawlers.details.BaseDetailParser",
        crawler_class="property_etl.crawlers.sites.knightfrank.KnightFrankCrawler",
        extra_headers={
            "x-kf-appname": "KnightFrank.OneCms.Search",
            "x-kf-host": "www.knightfrank.co.id",
            "Accept": "application/json",
            "Accept-Language": "id",
            "Origin": "https://www.knightfrank.co.id",
            "Referer": "https://www.knightfrank.co.id/properties/",
        },
        selectors={},
    ),
    # ----------------------------------------------- TEMPLATE (disabled) -----
    # Copy this block to add a new marketplace. With crawler_class=None the
    # GenericCrawler is used (selectors + JSON-LD fallback) - no code needed.
    SiteConfig(
        name="example_marketplace",
        display_name="Example Marketplace (template)",
        base_url="https://www.example.com",
        start_urls=(StartUrl("https://www.example.com/dijual/rumah", "house"),),
        fetcher=FetcherType.CURL_CFFI,
        pagination=PaginationConfig(mode="query", param="page", start=1),
        max_pages=1,
        enabled=False,
        selectors={
            "listing_card": "div.listing-card",
            "title": "h2",
            "price": ".price",
            "location": ".location",
            "specs": ".specs",
            "url": "a@href",
            "image_url": "img@src",
        },
    ),
]


def get_website(name: str) -> SiteConfig:
    for site in WEBSITES:
        if site.name == name:
            return site
    raise KeyError(f"Unknown website '{name}'. Available: {[s.name for s in WEBSITES]}")


def get_provinces(keys: list[str] | None = None) -> list[Province]:
    """Provinces to crawl. `keys` (from CRAWL_PROVINCES env) limits the list."""
    if not keys:
        return list(PROVINCES)
    by_key = {p.key: p for p in PROVINCES}
    unknown = [k for k in keys if k not in by_key]
    if unknown:
        raise KeyError(f"Unknown province(s) {unknown}. Available: {list(by_key)}")
    return [by_key[k] for k in keys]


def get_enabled_websites(override: list[str] | None = None) -> list[SiteConfig]:
    """Websites to crawl. `override` (from ENABLED_WEBSITES env) wins over flags."""
    if override:
        return [get_website(name) for name in override]
    return [site for site in WEBSITES if site.enabled]


def _validate_websites() -> None:
    names = [s.name for s in WEBSITES]
    duplicates = {n for n in names if names.count(n) > 1}
    if duplicates:
        raise ValueError(f"Duplicate website names in constant.py: {duplicates}")
    for site in WEBSITES:
        if not site.name.isidentifier() or site.name != site.name.lower():
            raise ValueError(f"Website name '{site.name}' must be a lowercase identifier")
        for start in site.province_start_urls:
            if "{province}" not in start.url:
                raise ValueError(f"Website '{site.name}': province_start_urls need '{{province}}'")
        unknown = set(site.province_slugs) - {p.key for p in PROVINCES}
        if unknown:
            raise ValueError(f"Website '{site.name}': unknown province_slugs keys {unknown}")
        if "listing_card" not in site.selectors and not site.use_jsonld_fallback:
            raise ValueError(f"Website '{site.name}' needs selectors['listing_card'] or JSON-LD")


_validate_websites()
