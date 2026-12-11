-- =============================================================================
-- BRONZE layer (PostgreSQL mirror of the raw files in object storage)
-- Idempotent: safe to run on every pipeline start.
-- =============================================================================
create schema if not exists bronze;
create schema if not exists silver;
create schema if not exists gold;

-- One row per crawl batch (site x dagster run) -------------------------------
create table if not exists bronze.crawl_batches (
    batch_id            text primary key,
    source_name         text        not null,
    run_id              text,
    status              text        not null,          -- running | success | partial | failed
    pages_ok            integer     not null default 0,
    pages_failed        integer     not null default 0,
    records             integer     not null default 0,
    objects_written     integer     not null default 0,
    stats               jsonb,
    started_at          timestamptz not null,
    finished_at         timestamptz,
    inserted_at         timestamptz not null default now(),
    updated_at          timestamptz not null default now()
);

-- Which object-storage files have been loaded into bronze.raw_listings -------
create table if not exists bronze.ingestion_manifest (
    object_key          text primary key,
    source_name         text        not null,
    batch_id            text        not null,
    ingestion_date      date        not null,
    record_count        integer     not null default 0,
    status              text        not null,          -- loaded | failed
    error_message       text,
    loaded_at           timestamptz,
    inserted_at         timestamptz not null default now(),
    updated_at          timestamptz not null default now()
);

-- Raw listing payloads --------------------------------------------------------
-- One row per (source, listing, content version). Re-crawling an unchanged
-- listing only bumps last_seen_at / updated_at -> history without bloat.
create table if not exists bronze.raw_listings (
    raw_id              bigserial   primary key,
    source_name         text        not null,
    listing_id          text        not null,
    record_hash         text        not null,
    payload             jsonb       not null,
    listing_url         text,
    batch_id            text        not null,          -- batch that first saw this version
    last_batch_id       text        not null,          -- batch that last saw this version
    object_key          text        not null,          -- lineage to object storage
    scraped_at          timestamptz not null,          -- first scrape of this version
    first_seen_at       timestamptz not null,
    last_seen_at        timestamptz not null,
    ingestion_date      date        not null,
    inserted_at         timestamptz not null default now(),
    updated_at          timestamptz not null default now(),
    constraint uq_raw_listings_version unique (source_name, listing_id, record_hash)
);

create index if not exists ix_raw_listings_updated_at on bronze.raw_listings (updated_at);
create index if not exists ix_raw_listings_source_listing on bronze.raw_listings (source_name, listing_id);
create index if not exists ix_raw_listings_ingestion_date on bronze.raw_listings (ingestion_date);
create index if not exists ix_manifest_status on bronze.ingestion_manifest (status);

-- crawl_batches covers both search-page crawls and detail-page crawls
alter table bronze.crawl_batches add column if not exists batch_type text not null default 'listing';

-- Raw listing DETAIL pages ----------------------------------------------------
-- One row per (source, listing, detail content version), same versioning as
-- raw_listings. http_status 404/410 rows mark listings taken down by the site.
create table if not exists bronze.raw_listing_details (
    raw_detail_id       bigserial   primary key,
    source_name         text        not null,
    listing_id          text        not null,
    record_hash         text        not null,
    listing_record_hash text,                          -- card version the detail was fetched for
    payload             jsonb       not null,
    detail_url          text,
    http_status         integer,
    batch_id            text        not null,
    last_batch_id       text        not null,
    object_key          text        not null,
    scraped_at          timestamptz not null,
    first_seen_at       timestamptz not null,
    last_seen_at        timestamptz not null,
    ingestion_date      date        not null,
    inserted_at         timestamptz not null default now(),
    updated_at          timestamptz not null default now(),
    constraint uq_raw_listing_details_version unique (source_name, listing_id, record_hash)
);

create index if not exists ix_raw_listing_details_updated_at on bronze.raw_listing_details (updated_at);
create index if not exists ix_raw_listing_details_source_listing on bronze.raw_listing_details (source_name, listing_id);
