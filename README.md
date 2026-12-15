# Property Marketplace ETL — Dagster + dbt + Medallion Architecture

Crawls Indonesian property marketplaces (Rumah123, Lamudi, 99.co, OLX, … any site you
add in `constant.py`). Raw data lands in **on-prem S3-compatible object storage** (the bronze
data lake, a local alternative to Google Cloud Storage), is mirrored into **PostgreSQL**, and is
modelled by **dbt** into silver and gold. **Dagster** orchestrates everything as assets.

```
 SOURCES             BRONZE (raw, immutable)                     SILVER (clean)          GOLD (business)        EXPORT
 rumah123 ─┐ search  <site>_listing_files ─► raw_listings ──┐    stg_raw_listings         fct_listings           exports/<date>/
 99.co    ─┤ pages   (object storage)        (Postgres)     ├──► slv_listings  ───────►  dim_location / source   bronze/ silver/
 lamudi   ─┤                                                │    snp_listing_price        agg_price_by_location   gold/*.csv
 olx (off)─┘ detail  <site>_detail_files ─► raw_listing_   ─┘    slv_listing_details      agg_daily_source_stats
             pages   (object storage)        details             slv_listing_poi          qa_listings_review
```
Full flow, components and design decisions: **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)**.

| Layer  | Where | What |
|--------|-------|------|
| Bronze | Object storage `bronze/listings/…`, `bronze/raw_html/…` (search pages) and `bronze/listing_details/…`, `bronze/raw_html_detail/…` (detail pages), Hive partitions `source=/ingestion_date=/batch_id=` | Immutable raw crawl output, exactly as fetched |
| Bronze | Postgres `bronze.raw_listings`, `bronze.raw_listing_details`, `bronze.ingestion_manifest`, `bronze.crawl_batches` | Raw JSONB payloads, one row per *content version*; load manifest; crawl audit |
| Silver | Postgres `silver.*` (dbt) | Typed, cleaned listings (card + detail page merged), detail specs, nearby places, quality flags, SCD2 price snapshot |
| Gold   | Postgres `gold.*` (dbt) | Fact + dimensions, price vs. city median, cross-site duplicates, review queue, market aggregates, crawl KPIs |
| Export | Local CSV `exports/<date>/<layer>/` and `exports/latest/<layer>/` | Backup of bronze, silver and gold tables after every dbt build |

### Audit / metadata columns (every layer)
| Column | Meaning |
|---|---|
| `inserted_at` | First time the row was written to that table (preserved by incremental silver) |
| `updated_at` | Last time the row changed / was re-processed |
| `batch_id`, `last_batch_id` | Crawl batch that first / last saw the record (`<utc>_<site>_<run_id>`) |
| `scraped_at`, `first_seen_at`, `last_seen_at` | Crawl timestamps → `is_active`, `days_on_market` in gold |
| `ingestion_date` | Partition date (local timezone) |
| `record_hash` | SHA-256 of business fields → change detection, version de-dup |
| `object_key` | Lineage back to the object-storage file |
| `dbt_loaded_at`, `dbt_invocation_id` | dbt run that built the row |

---

## Project layout

```
.
├── .env.example                 # secrets / environment (copy to .env)
├── docker-compose.yml           # PostgreSQL 16 + SeaweedFS (S3 API)
├── pyproject.toml / requirements.txt
├── dagster_home/dagster.yaml    # Dagster instance: Postgres storage, concurrency pools
├── infra/postgres/init/         # creates the `dagster` metadata DB
├── property_etl/
│   ├── config/
│   │   ├── constant.py          # ★ websites, selectors, layer names, crawler defaults
│   │   ├── models.py            # SiteConfig / StartUrl / PaginationConfig dataclasses
│   │   └── settings.py          # .env loader (pydantic-settings)
│   ├── crawlers/
│   │   ├── fetchers.py          # CurlCffiFetcher / PlaywrightFetcher (retry, backoff)
│   │   ├── parsers.py           # BeautifulSoup helpers, "css@attr" syntax, JSON-LD fallback
│   │   ├── base.py              # BaseCrawler + GenericCrawler (config-driven), robots.txt
│   │   ├── registry.py          # SiteConfig → crawler class
│   │   ├── details.py           # detail-page parsers (Rumah123 / 99.co / Lamudi) + DetailCrawler
│   │   └── sites/olx.py         # example custom crawler ("load more" button)
│   ├── storage/
│   │   ├── object_storage.py    # boto3 S3 client (SeaweedFS / MinIO / Ceph / Garage)
│   │   ├── postgres.py          # bronze DDL, batch audit, exactly-once raw loads
│   │   ├── csv_export.py        # COPY tables -> CSV per layer (UTF-8 BOM, Excel friendly)
│   │   └── sql/bronze_ddl.sql
│   ├── pipelines/
│   │   ├── assets/bronze.py     # crawl asset factory + raw_listings loader
│   │   ├── assets/details.py    # detail-page asset factory + raw_listing_details loader
│   │   ├── assets/dbt_assets.py # dbt models → Dagster assets grouped by layer
│   │   ├── assets/export.py     # bronze/silver/gold → local CSV backup (export/listings_csv)
│   │   ├── resources.py, jobs.py, schedules.py
│   └── definitions.py           # Dagster entry point
├── dbt_project/
│   ├── models/bronze/_bronze__sources.yml
│   ├── models/silver/           # stg_* views, slv_listings, slv_listing_details (incremental), slv_listing_poi
│   ├── models/gold/             # fct_listings, dims, aggregates, qa_listings_review
│   ├── snapshots/               # snp_listing_price (SCD2)
│   ├── seeds/                   # city → province mapping
│   └── macros/                  # IDR price / area / room parsers, feature extraction, schema naming
├── scripts/crawl.py             # run one crawler locally (selector debugging)
├── scripts/init_storage.py      # create bucket + schemas
├── scripts/export_csv.py        # backup tables to CSV without Dagster
├── scripts/reparse_details.py   # re-parse stored detail HTML after a parser fix (no requests)
├── scripts/start_dagster.ps1     # keeps Docker + Dagster (UI + daemon) running
├── scripts/register_weekly_task.ps1 # registers it as a Windows logon task
├── docs/ARCHITECTURE.md         # architecture flow
└── tests/
```

---

## Quick start (Windows PowerShell; Linux/macOS analogous)

Requires **Python 3.10–3.13** (3.12 recommended; dagster/dbt don't support 3.14+ yet) and Docker.

```powershell
# 1. config
Copy-Item .env.example .env          # then edit passwords / keys

# 2. infrastructure: Postgres :5432, S3 API :8333, file browser http://localhost:8888/buckets/
docker compose --env-file .env up -d

# 3. python env
uv venv --python 3.12 .venv          # or: py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
uv pip install -e ".[dev]"           # or: pip install -e ".[dev]"
playwright install chromium          # only needed for Playwright-based sites

# 4. bucket + bronze/silver/gold schemas (also done automatically by the pipeline)
python -m scripts.init_storage

# 5. dbt manifest (dagster dev does this automatically)
cd dbt_project; dbt parse --profiles-dir .; cd ..

# 6. Dagster UI -> http://localhost:3000
$env:DAGSTER_HOME = "$PWD\dagster_home"   # must be absolute
dagster dev
```

In the UI, materialize all assets or launch the **`full_medallion_pipeline`** job.

### Weekly schedule (always on)
`weekly_full_medallion_pipeline` runs the full pipeline every **Monday 02:00 Asia/Jakarta**
(`PIPELINE_CRON=0 2 * * 1`) and is **ON** by default. A schedule only fires while the Dagster
daemon runs, so a Windows logon task keeps it running:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\register_weekly_task.ps1   # once
```

The task `PropertyETL Dagster` runs [scripts/start_dagster.ps1](scripts/start_dagster.ps1) at every
logon: it starts Docker Desktop and the containers, waits for Postgres, then keeps
`dagster dev` (UI at http://127.0.0.1:3000 + daemon) running and restarts it if it exits.
If the PC was off on Monday 02:00, the daemon launches the missed run as soon as it is
back (only the latest missed one). Logs: `logs/start_dagster.log`, `logs/dagster-<time>.log`.
Do not start a second `dagster dev` while the task runs: two daemons would launch every
scheduled run twice. Remove it with
`Unregister-ScheduledTask -TaskName 'PropertyETL Dagster' -Confirm:$false`.

Headless run (no UI):
```powershell
dagster job execute -m property_etl.definitions -j full_medallion_pipeline
```

### One-off scrape with Scrapling
Use the Scrapling spider for a direct crawl into the same bronze storage as the scheduled ETL.
It honors each domain's `robots.txt`, runs one request at a time, and stops when a bot challenge
is returned:

```powershell
python -m scripts.crawl_scrapling --sites all --max-pages 0
```

The batch writes compressed JSONL and raw HTML to object storage and loads listing records into
`bronze.raw_listings`. `all` dynamically includes every enabled source: Knight Frank, Ray White,
OLX, Rumah123, Lamudi, 99.co, CariProperti, Brighton, ERA, REMAX, and Harcourts;
`--max-pages 0` follows pagination until no listings remain.
A site returning a bot challenge is marked blocked and no bypass mode is attempted. `--sites`
also accepts comma-separated keys from
`property_etl/config/constant.py`.

After the result pages finish, the command automatically runs
`listing_details_and_transform` with `DETAIL_MAX_PER_RUN=0` for the selected sources. It opens
every new/changed/stale property URL, stores the raw detail HTML and parsed description/specs,
loads detail rows to bronze, and rebuilds Silver/Gold/CSV. Use `--skip-details` only when tuning
search-page selectors.

After a crawl, export the raw listing table to an Excel-friendly CSV:

```powershell
python -m scripts.export_csv bronze.raw_listings --out exports/scrapling
```

The export writes a dated copy and refreshes `exports/scrapling/latest/bronze/raw_listings.csv`.

For the full Scrapling run, `scripts/export_after_crawl.ps1` waits until the crawler exits, then
`scripts/export_push_site_csvs.py` writes one or more CSV parts per source under
`data/<export-batch>/<site>/` in the `property-listing-map` GitHub repo. Each website is committed
and pushed separately. Public CSVs include listing and detail fields while omitting agent contact
details and raw card text. This requires the local `.tmp_publish/property-listing-map` clone
to remain available and authenticated for `git push`.

The per-website batches read from `silver.slv_all_listings_export`, which keeps sale and rent
ads plus records still needing QA. It includes raw and numeric prices, full detail description,
the raw specification JSON, normalized certificate/address, detail HTTP status and crawl time.
Use
`silver.slv_listings_analytics` / `gold.fct_listings` for the stricter deduplicated market view.

To continue an interrupted crawl from its last persisted listing page, pass its batch ID from
`bronze.crawl_batches`:

```powershell
python -m scripts.crawl_scrapling --sites all --max-pages 0 --resume-batch-id <interrupted-batch-id>
```

The crawler resumes each search URL after its last saved page; sources without saved progress
start at page 1. Listing versions already stored in bronze are upserted by source, ID, and content hash.

### Jobs
| Job | Assets |
|---|---|
| `full_medallion_pipeline` | search pages + detail pages → bronze → silver → gold → CSV |
| `bronze_crawl_and_load` | crawl search + detail pages, load bronze tables |
| `listing_details_and_transform` | detail pages of known listings (`DETAIL_MAX_PER_RUN` at a time) → silver → gold → CSV; repeat to backfill |
| `dbt_silver_gold` | rebuild silver & gold from existing bronze, then CSV |
| `reload_bronze_from_object_storage` | load files that are in object storage but not yet in Postgres, then dbt |
| `export_csv` | backup the current bronze/silver/gold tables to CSV only |

### All provinces (Aceh → Papua)
With `CRAWL_BY_PROVINCE=true` (default) every site that defines `province_start_urls`
is crawled once per province (38 provinces in `constant.PROVINCES`) instead of the national
search pages. Each record keeps the province of its search page (`province_filter`), which
silver uses when the location text has no province.

* `CRAWL_PROVINCES=aceh,bali,papua` crawls only those provinces (keys from `constant.PROVINCES`).
* `CRAWLER_MAX_PAGES` applies **per province search page**: Rumah123 = 38 provinces × 3
  searches × pages, so a full run with 3 pages is ~340 requests (~25 min with polite delays).
* `CRAWL_BY_PROVINCE=false` goes back to the national pages only.
* A site with a different URL slug overrides it in `province_slugs` (e.g. 99.co uses `jakarta`).

### Listing detail pages
The search-result card only has a teaser. For every listing with a native id the
`bronze/<site>_detail_files` asset fetches its detail page for every enabled source (one request per listing, same
polite delay and robots.txt rules) and stores raw HTML + parsed JSON in bronze:
full description, the site's specification table, GPS, nearby places with distances,
dates and site flags. Parsers: [property_etl/crawlers/details.py](property_etl/crawlers/details.py).

* Order per run: never fetched → card changed → older than `DETAIL_REFRESH_DAYS` (30).
* `DETAIL_MAX_PER_RUN` defaults to `0` (all pending targets). Set a positive number to cap each site for a short incremental run.
  A full backfill of ~6k listings takes several hours: run `listing_details_and_transform`
  repeatedly or let the weekly schedule catch up.
* A 404/410 answer is stored too → `is_removed` in silver/gold.
* Parser fixed later? `python -m scripts.reparse_details <site>` re-parses the stored HTML
  without new requests, then any job that includes `bronze/raw_listing_details` loads it.

### Features (card text + detail page)
`silver.slv_listings` / `gold.fct_listings` also extract, from title + description + card
text ([dbt_project/macros/listing_features.sql](dbt_project/macros/listing_features.sql)):
`electricity_va`, `certificate` (SHM/HGB/Strata/AJB/PPJB/Girik/Hak Pakai), `has_building_permit`,
`floors` (houses), `unit_floor` (apartments), `carport_count` / `has_carport` (Rumah123 card
icon or text), `furnishing`, `facing`, `water_source`, `property_condition`, `is_auction`,
`kpr_available`, `is_negotiable`, `has_pool`, `is_gated_community`, `listing_updated_at`.
Detail-page values (structured) win over values parsed from text. Also: `garage_count`,
`maid_bedrooms`, `road_width_cars` / `road_width_m`, `building_year`, `building_condition`,
`latitude` / `longitude`, `full_address`, `date_posted`, `near_toll` / `near_school` /
`near_campus` / `near_hospital` / `near_shopping` / `near_public_transport` / `near_airport`
(mentioned in the ad, or a place of that kind within 2 km), `nearest_*_km`.
NULL always means "not mentioned / unknown". Listings without a crawled detail page rely
on the card teaser, so their fill rates are lower.

### Data quality & duplicates
* `slv_listings.quality_flags` (row checks): `test_listing`, `missing_price`, `price_out_of_range`,
  `sale_price_too_low` (auctions excluded), `rent_price_too_high`, `implausible_area`,
  `building_much_larger_than_land`, `missing_location`, `no_listing_url`, `removed_from_site`.
* `gold.fct_listings` adds `price_m2_outlier` (price per m2 < 0.2× or > 5× the median of the same
  city & property type, ≥ 5 listings) and `cross_site_duplicate` (99.co marks ads cross-posted
  from Rumah123 → `duplicate_of_listing_sk`).
* `needs_review` rows are listed in `gold.qa_listings_review` and excluded from
  `gold.agg_price_by_location` (duplicates too).

After changing a parsing macro, re-parse all listings without losing `inserted_at`:
`cd dbt_project; dbt build --profiles-dir . -s slv_listings+ --vars "{reprocess_all: true}"`
(`--full-refresh` would reset `inserted_at`).

### Clean analytics CSV
`exports/latest/silver/slv_listings_analytics.csv` (view `silver.slv_listings_analytics`) is the
file to analyse: for-sale only, no quality-flagged rows, no price-per-m2 outliers, one row per
unique ad (duplicates across sites and re-posts merged; `duplicate_ads` = ads merged). Everything
that was removed is still in `silver.slv_listings`. Outlier thresholds: dbt vars
`price_m2_outlier_low/high/min_listings`.

### CSV backup
After every dbt build the `export/listings_csv` asset backs up `constant.EXPORT_TABLES`
(bronze, silver and gold) to `exports/<YYYY-MM-DD>/<layer>/<table>.csv` and
`exports/latest/<layer>/`. Bronze JSONB payloads are written as JSON text. Tables that do
not exist yet are skipped. Manually: `python -m scripts.export_csv`
(or `... gold.fct_listings --out D:\exports`). Settings: `EXPORT_CSV_ENABLED`, `EXPORT_DIR`.

---

## Adding / removing a website

1. Open the site's search page, inspect one listing card in dev tools.
2. Add a `SiteConfig` to `WEBSITES` in [property_etl/config/constant.py](property_etl/config/constant.py)
   (copy the disabled `example_marketplace` template):
   ```python
   SiteConfig(
       name="pinhome",                       # lowercase identifier → asset bronze/pinhome_listing_files
       display_name="Pinhome",
       base_url="https://www.pinhome.id",
       start_urls=(StartUrl("https://www.pinhome.id/dijual/rumah", "house", ListingType.SALE),),
       fetcher=FetcherType.CURL_CFFI,        # or PLAYWRIGHT for JS-rendered pages
       pagination=PaginationConfig(mode="query", param="page"),
       listing_id_regex=r"/(\d+)/?$",        # optional; otherwise sha of URL
       selectors={
           "listing_card": "div.card",       # one element per listing
           "title": "h2", "price": ".price", "location": ".address",
           "specs": ".attributes",           # free text "3 KT 2 KM LT 120 m² LB 90 m²"
           "url": "a@href", "image_url": "img@src",   # "css@attr" → attribute
       },
   ),
   ```
3. Test it without Dagster: `python -m scripts.crawl pinhome --max-pages 1 --save-html`
   → check `output/pinhome/<batch>/listings.jsonl`.
4. Restart `dagster dev`: the new crawl asset appears automatically and feeds the same
   bronze → silver → gold models. No dbt changes needed for the standard field names
   (`title, price, location, specs, bedrooms, bathrooms, land_area, building_area,
   agent_name, posted_at, description, url, image_url`).

Need custom logic (an API, infinite scroll, a login-free JSON endpoint)? Subclass `BaseCrawler`
(see [property_etl/crawlers/sites/olx.py](property_etl/crawlers/sites/olx.py)) and set
`crawler_class="property_etl.crawlers.sites.<module>.<Class>"`.

To **remove/pause** a site set `enabled=False`, or temporarily run a subset with
`ENABLED_WEBSITES=rumah123,lamudi` in `.env`.

> **Precedence:** Dagster applies the values in `.env` on top of your shell environment, so
> a value set in `.env` wins inside Dagster runs, even an empty `CRAWLER_MAX_PAGES=`. Leave
> optional settings commented out in `.env` (`# CRAWLER_MAX_PAGES=`) if you want to pass
> them from the shell, e.g. `$env:CRAWLER_MAX_PAGES=1`.

## Configuration summary
| Where | What |
|---|---|
| `.env` | DB / object-storage credentials, `ENABLED_WEBSITES`, `CRAWLER_MAX_PAGES`, `CRAWL_BY_PROVINCE`, `CRAWL_PROVINCES`, `EXPORT_CSV_ENABLED`, `EXPORT_DIR`, robots.txt, proxy, headless, `PIPELINE_CRON`, dbt target |
| `config/constant.py` | websites + selectors + province URLs, `PROVINCES`, `EXPORT_TABLES`, bot-challenge markers, medallion schema/table names, object key layout, audit column names, retries, timeouts, delays, Dagster groups/retries |
| `dbt_project/dbt_project.yml` `vars` | timezone, staleness window (`is_active`), valid price/area/room bounds |
| `dagster_home/dagster.yaml` | Dagster storage, max concurrent runs, `crawler` pool size |

---

## Status of the sites (verified 2026-11-24)

| Site | Fetcher | Status |
|---|---|---|
| Rumah123 | curl_cffi | ✅ ~20-24 listings/page, all fields; pagination `?page=`; all 38 provinces. Detail page: spec table, GPS (often district-level), facilities |
| Lamudi | curl_cffi | ⚠️ national pages only; it sometimes answers with a "Security verification" page (the crawler then stops for that run), so province URLs are not verified. Detail page verified: specs, GPS, nearby places with coordinates |
| 99.co | curl_cffi | ✅ 20 listings/page (`?hlmn=`); all 38 provinces; headless Chromium gets HTTP 403. Detail page: attributes, GPS, nearby places, cross-post id of the Rumah123 ad |
| OLX | playwright | ⚠️ **disabled by default** — olx.co.id currently answers automated clients with a bot-challenge page. The crawler (load-more pagination) is in place; enable it only with permission / a sanctioned access path and re-check the selectors |

When a site answers with a bot-protection page (markers in `constant.BOT_CHALLENGE_MARKERS`),
the crawler stops that site for the run and the batch gets `"blocked": true` in
`bronze.crawl_batches.stats`. It does not try to get around the protection; wait, crawl
less, or ask the site for access.

Marketplace HTML changes often. When a selector breaks, the `has_records` asset check in
Dagster turns yellow, `bronze.crawl_batches.status` becomes `failed`, and the raw HTML in
object storage lets you fix the selector and re-parse.

## Responsible crawling
* `robots.txt` is honoured by default (`CRAWLER_RESPECT_ROBOTS_TXT=true`).
* Random delay between requests per site (`request_delay`), retries with exponential
  backoff, max 2 crawl assets in parallel (`crawler` pool).
* Check each website's Terms of Service before crawling, keep volumes low, and don't
  republish personal data (agent names/phones) scraped from listings.

## Tests
```powershell
pytest                    # parser / crawler unit tests (offline)
cd dbt_project; dbt build --profiles-dir .   # dbt models + data tests
```
