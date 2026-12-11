# Architecture

Batch ELT pipeline that crawls Indonesian property marketplaces and models the data with a
**medallion architecture** (bronze → silver → gold). Everything runs on one machine:
Docker (PostgreSQL + S3-compatible object storage) and a Python 3.12 virtualenv
(Dagster, dbt, crawlers).

## 1. Big picture

```mermaid
flowchart LR
    subgraph SRC["Sources (public web pages)"]
        R123[Rumah123]
        N99[99.co]
        LAM[Lamudi]
        OLX["OLX (disabled:<br/>bot protection)"]
    end

    subgraph ORCH["Dagster (orchestration, schedule, retries, asset checks)"]
        direction LR
        subgraph BRZ["BRONZE: raw, immutable"]
            direction TB
            S3[("Object storage (SeaweedFS, S3 API)<br/>raw HTML + JSONL.gz<br/>Hive partitions")]
            PGB[("Postgres bronze.*<br/>JSONB, one row per content version<br/>+ ingestion_manifest + crawl_batches")]
            S3 -->|exactly-once load| PGB
        end
        subgraph SLV["SILVER: clean, typed (dbt)"]
            STG[stg_* views] --> SL[slv_listings<br/>slv_listing_details<br/>slv_listing_poi<br/>snp_listing_price SCD2]
        end
        subgraph GLD["GOLD: business (dbt)"]
            G[fct_listings · dim_location · dim_source<br/>agg_price_by_location · agg_daily_source_stats<br/>fct_listing_price_history · qa_listings_review]
        end
        CSV[["CSV backup<br/>exports/date/layer/table.csv"]]
        PGB --> STG
        SL --> G
        G --> CSV
        PGB --> CSV
        SL --> CSV
    end

    R123 & N99 & LAM -->|"curl_cffi / Playwright<br/>BeautifulSoup"| S3
    OLX -.->|off| S3
```

| Layer | Storage | Written by | Content | Mutability |
|---|---|---|---|---|
| Bronze (lake) | Object storage `bronze/listings/`, `bronze/raw_html/`, `bronze/listing_details/`, `bronze/raw_html_detail/` | Dagster crawl assets | Exactly what was fetched and parsed: raw HTML + one JSON object per listing | Append-only |
| Bronze (table) | Postgres `bronze.raw_listings`, `bronze.raw_listing_details`, `bronze.crawl_batches`, `bronze.ingestion_manifest` | Dagster loader assets | Raw JSONB payload, one row per (source, listing, content version) | Append + `last_seen_at` bump |
| Silver | Postgres `silver.*` | dbt | One row per listing: typed, de-duplicated, card + detail page merged, features, quality flags | Incremental upsert |
| Gold | Postgres `gold.*` | dbt | Facts, dimensions, market aggregates, review queue, crawl KPIs | Rebuilt each run |
| Export | Local disk `exports/` | Dagster export asset | CSV backup of bronze, silver and gold | Overwritten per day |

## 2. Dagster asset graph (one run of `full_medallion_pipeline`)

```mermaid
flowchart TB
    subgraph bronze
        LF["rumah123 / ninety_nine / lamudi<br/>_listing_files<br/>(search pages per province)"]
        RL[raw_listings]
        DF["rumah123 / ninety_nine / lamudi<br/>_detail_files<br/>(one page per listing)"]
        RD[raw_listing_details]
        CB[crawl_batches]
        LF --> RL --> DF --> RD
        LF & DF --> CB
    end
    subgraph silver
        STGL[stg_raw_listings]
        STGD[stg_raw_listing_details]
        SLD[slv_listing_details]
        POI[slv_listing_poi]
        SL[slv_listings]
        SNP[snp_listing_price]
        SEED[city_province_mapping]
        STGD --> SLD & POI
        STGL & SLD & POI --> SL --> SNP
    end
    subgraph gold
        FCT[fct_listings] --> QA[qa_listings_review]
        DL[dim_location]
        DS[dim_source]
        AGG[agg_price_by_location]
        DAY[agg_daily_source_stats]
        HIST[fct_listing_price_history]
        SL --> FCT & DL & DS & DAY
        SEED --> DL
        FCT & DL --> AGG
        SNP --> HIST
        CB --> DS & DAY
    end
    subgraph export
        EXP[listings_csv]
    end
    RL --> STGL
    RD --> STGD
    FCT & QA & AGG & DL & DS & DAY & SL & SLD & POI & RL & RD & CB --> EXP
```

* **Crawl assets** are generated from `constant.WEBSITES` (one per enabled site); they share
  the `crawler` pool (max 2 in parallel) and have a `RetryPolicy`.
* **Detail assets** depend on `bronze/raw_listings` because they pick their targets from it.
* **dbt models** become Dagster assets through `dagster-dbt`; dbt tests become asset checks.
* **Asset checks**: `has_records` (crawl produced listings), `not_blocked` (no bot page),
  `no_failed_files` (loader), plus every dbt test.

### Jobs and schedule

| Job | What runs |
|---|---|
| `full_medallion_pipeline` | everything above; schedule `weekly_full_medallion_pipeline` (Monday 02:00 WIB, ON; daemon kept alive by the Windows logon task `PropertyETL Dagster`) |
| `bronze_crawl_and_load` | bronze group only |
| `listing_details_and_transform` | detail pages of known listings → silver → gold → CSV (backfill in chunks) |
| `dbt_silver_gold` | silver + gold + CSV from existing bronze |
| `reload_bronze_from_object_storage` | load files that are in object storage but not in Postgres, then dbt |
| `export_csv` | CSV backup only |

## 3. Crawling

```mermaid
sequenceDiagram
    autonumber
    participant D as Dagster crawl asset
    participant C as Crawler (curl_cffi / Playwright)
    participant W as Website
    participant S as Object storage
    participant P as Postgres bronze
    D->>P: start_batch (crawl_batches: running)
    loop each province × search page (CRAWLER_MAX_PAGES)
        C->>W: robots.txt allowed? then GET (retry + backoff, polite random delay)
        W-->>C: HTML
        alt bot-check page and no listings
            C-->>D: BlockedError → stop this site
        else listings
            C->>C: parse cards (CSS selectors, JSON-LD fallback), listing_id, record_hash
            D->>S: raw HTML page (gzip)
        end
    end
    D->>S: JSONL.gz chunks (500 records)
    D->>P: finish_batch (success / partial / failed + stats)
```

* **Search pages**: `start_urls` (national) or `province_start_urls` × 38 provinces
  (`CRAWL_BY_PROVINCE`). Selectors live in config (`"css@attr"` syntax), so a new site needs no code.
* **Detail pages**: targets = listings from `bronze.raw_listings` ordered
  *new → card changed → older than `DETAIL_REFRESH_DAYS`*, capped by `DETAIL_MAX_PER_RUN`.
  Site parsers read each site's embedded data (Rumah123 Next.js RSC stream, 99.co
  `__NEXT_DATA__`, Lamudi spec tags + POI JSON) and JSON-LD. 404/410 is stored as
  "removed".
* **Responsible crawling**: robots.txt, random delays, max 2 sites in parallel, bot-protection
  pages are detected and the site is skipped for that run (never bypassed).
* **Re-parse without re-crawling**: raw HTML is kept, so `scripts/reparse_details.py` can
  rebuild the JSON after a parser fix.

## 4. Loading bronze exactly once

```mermaid
flowchart LR
    K[list object keys<br/>bronze/listings/ or bronze/listing_details/] --> M{key in<br/>ingestion_manifest<br/>status = loaded?}
    M -- yes --> SKIP[skip]
    M -- no --> TX["ONE transaction:<br/>upsert rows ON CONFLICT (source, listing_id, record_hash)<br/>→ new version inserted, or last_seen_at bumped<br/>+ manifest row = loaded"]
    TX -- error --> F[manifest = failed<br/>asset check fails]
```

* `record_hash` = SHA-256 of the business fields (volatile fields such as page number,
  search URL or scrape time are excluded) → an unchanged listing does not create a new row.
* Re-running a job never duplicates data; files can be re-loaded from object storage at any time.

## 5. Silver and gold logic

```mermaid
flowchart TB
    subgraph card["From search-result card (all listings)"]
        A1[price text → price_idr, rent period]
        A2[KT / KM / LT / LB, location → district / city / province]
        A3[teaser text → regex features]
    end
    subgraph detail["From detail page (listings crawled so far)"]
        B1[spec table → certificate, electricity, floors,<br/>carport, garage, maid rooms, road width,<br/>facing, furnishing, water, building year]
        B2[GPS, address, date posted / modified]
        B3[nearby places → slv_listing_poi<br/>nearest school / hospital / shopping / transport km]
        B4[flags → auction, negotiable, cross-post id]
    end
    card & detail --> M["slv_listings<br/>coalesce(detail value, text value)<br/>near_* = mentioned in ad OR place within 2 km<br/>quality_flags (row checks)"]
    M --> F["fct_listings<br/>+ price_per_m2 vs city median → price_m2_outlier<br/>+ cross_site_duplicate (99.co ↔ Rumah123)<br/>+ needs_review, is_active, days_on_market"]
    F --> Q[qa_listings_review]
    F --> AG["agg_price_by_location<br/>(active, valid, not flagged, no duplicates)"]
```

* **Incremental silver**: `slv_listings` and `slv_listing_details` only re-process listings
  whose bronze rows changed (card **or** detail page) and keep the original `inserted_at`.
  `--vars '{reprocess_all: true}'` re-parses everything after a macro change without resetting it.
* **History**: `snp_listing_price` (dbt snapshot, SCD2) → `fct_listing_price_history`.
* **NULL semantics**: a feature column is NULL when the ad does not say it, never "has none".

## 6. Audit columns

| Column | Where | Meaning |
|---|---|---|
| `inserted_at` / `updated_at` | every table | first written / last changed |
| `batch_id`, `last_batch_id` | bronze, silver | crawl batch that first / last saw the version |
| `scraped_at`, `first_seen_at`, `last_seen_at` | bronze, silver | crawl timestamps |
| `ingestion_date` | bronze | partition date (Asia/Jakarta) |
| `record_hash` | bronze, silver | content version |
| `object_key` | bronze, silver | lineage to the raw file in object storage |
| `dbt_loaded_at`, `dbt_invocation_id` | silver, gold | dbt run that built the row |
| `crawl_batches.status / stats` | bronze | per site and run: pages, records, errors, blocked |

## 7. Configuration

| Where | What |
|---|---|
| `.env` | credentials, `ENABLED_WEBSITES`, `CRAWLER_MAX_PAGES`, `CRAWL_BY_PROVINCE`, `CRAWL_PROVINCES`, `DETAIL_*`, `EXPORT_*`, `PIPELINE_CRON`. Dagster applies `.env` over the shell environment |
| `property_etl/config/constant.py` | websites, selectors, province URLs, detail parsers, 38 provinces, object key layout, export tables, bot markers |
| `dbt_project/dbt_project.yml` vars | timezone, staleness window, valid price/area/room bounds |
| `dagster_home/dagster.yaml` | Dagster storage in Postgres, run concurrency, `crawler` pool size |

## 8. Runtime components

| Component | Technology | Port |
|---|---|---|
| Orchestrator + UI | Dagster (`dagster dev`) | 3000 |
| Warehouse + Dagster metadata | PostgreSQL 16 (Docker) | 5432 |
| Data lake (bronze files) | SeaweedFS S3 API (Docker); MinIO / Ceph / Garage also work | 8333 (S3), 8888 (file browser) |
| Transformations | dbt-postgres | – |
| Crawling | curl_cffi, Playwright, BeautifulSoup | – |
