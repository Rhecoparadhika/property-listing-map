"""PostgreSQL access for the bronze layer (DDL, batch audit, raw loads)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime
from typing import Any, Iterator

import psycopg2
from psycopg2.extras import Json, execute_values

from property_etl.config import constant as C

_UPSERT_RAW_SQL = f"""
insert into {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTINGS} (
    source_name, listing_id, record_hash, payload, listing_url,
    batch_id, last_batch_id, object_key, scraped_at,
    first_seen_at, last_seen_at, ingestion_date
) values %s
on conflict (source_name, listing_id, record_hash) do update set
    last_seen_at  = greatest({C.BRONZE_TABLE_RAW_LISTINGS}.last_seen_at, excluded.last_seen_at),
    last_batch_id = excluded.last_batch_id,
    updated_at    = now()
returning (xmax = 0) as inserted
"""


_UPSERT_DETAIL_SQL = f"""
insert into {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTING_DETAILS} (
    source_name, listing_id, record_hash, listing_record_hash, payload, detail_url, http_status,
    batch_id, last_batch_id, object_key, scraped_at, first_seen_at, last_seen_at, ingestion_date
) values %s
on conflict (source_name, listing_id, record_hash) do update set
    last_seen_at        = greatest({C.BRONZE_TABLE_RAW_LISTING_DETAILS}.last_seen_at, excluded.last_seen_at),
    last_batch_id       = excluded.last_batch_id,
    listing_record_hash = excluded.listing_record_hash,
    http_status         = excluded.http_status,
    updated_at          = now()
returning (xmax = 0) as inserted
"""

# Listings whose detail page should be (re)fetched, most useful first:
#   1. never fetched  2. card content changed since the last fetch  3. older than N days
# Listings without a native id (h_<hash>: no detail URL on the card) are skipped.
_DETAIL_TARGETS_SQL = f"""
with cards as (
    select distinct on (listing_id) listing_id, listing_url, record_hash, last_seen_at
    from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTINGS}
    where source_name = %(source)s and listing_id not like 'h\\_%%' and listing_url is not null
    order by listing_id, last_seen_at desc
),
details as (
    select distinct on (listing_id) listing_id, listing_record_hash, last_seen_at as fetched_at
    from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTING_DETAILS}
    where source_name = %(source)s
    order by listing_id, last_seen_at desc
)
select c.listing_id, c.listing_url, c.record_hash,
       case when d.listing_id is null then 'new'
            when d.listing_record_hash is distinct from c.record_hash then 'changed'
            else 'refresh' end as reason
from cards c
left join details d using (listing_id)
where d.listing_id is null
   or d.listing_record_hash is distinct from c.record_hash
   or d.fetched_at < now() - make_interval(days => %(refresh_days)s)
order by case when d.listing_id is null then 0
              when d.listing_record_hash is distinct from c.record_hash then 1 else 2 end,
         c.last_seen_at desc
limit %(limit)s
"""


class PostgresClient:
    def __init__(self, host: str, port: int, user: str, password: str, dbname: str):
        self._conn_kwargs = dict(host=host, port=port, user=user, password=password, dbname=dbname)

    @contextmanager
    def connection(self) -> Iterator[psycopg2.extensions.connection]:
        conn = psycopg2.connect(**self._conn_kwargs, application_name="property_etl")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------------ DDL
    def ensure_bronze_schema(self) -> None:
        ddl = C.BRONZE_DDL_FILE.read_text(encoding="utf-8")
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(ddl)

    # ------------------------------------------------------------- batches
    def start_batch(self, batch_id: str, source_name: str, run_id: str | None,
                    started_at: datetime, batch_type: str = "listing") -> None:
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                insert into {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_CRAWL_BATCHES}
                    (batch_id, source_name, run_id, status, started_at, batch_type)
                values (%s, %s, %s, 'running', %s, %s)
                on conflict (batch_id) do update set
                    status = 'running', started_at = excluded.started_at, updated_at = now()
                """,
                (batch_id, source_name, run_id, started_at, batch_type),
            )

    def finish_batch(self, batch_id: str, status: str, stats: dict[str, Any],
                     objects_written: int, finished_at: datetime) -> None:
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                update {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_CRAWL_BATCHES} set
                    status = %s, pages_ok = %s, pages_failed = %s, records = %s,
                    objects_written = %s, stats = %s, finished_at = %s, updated_at = now()
                where batch_id = %s
                """,
                (status, stats.get("pages_ok", 0), stats.get("pages_failed", 0),
                 stats.get("records", 0), objects_written, Json(stats), finished_at, batch_id),
            )

    # ------------------------------------------------------------ manifest
    def loaded_object_keys(self) -> set[str]:
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"select object_key from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_INGESTION_MANIFEST} "
                "where status = 'loaded'"
            )
            return {row[0] for row in cur.fetchall()}

    def mark_manifest_failed(self, object_key: str, source_name: str, batch_id: str,
                             ingestion_date: date, error: str) -> None:
        with self.connection() as conn, conn.cursor() as cur:
            self._upsert_manifest(cur, object_key, source_name, batch_id, ingestion_date, 0,
                                  "failed", error[:2000])

    @staticmethod
    def _upsert_manifest(cur, object_key, source_name, batch_id, ingestion_date, count,
                         status, error=None) -> None:
        cur.execute(
            f"""
            insert into {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_INGESTION_MANIFEST}
                (object_key, source_name, batch_id, ingestion_date, record_count,
                 status, error_message, loaded_at)
            values (%s, %s, %s, %s, %s, %s, %s, case when %s = 'loaded' then now() end)
            on conflict (object_key) do update set
                record_count = excluded.record_count, status = excluded.status,
                error_message = excluded.error_message, loaded_at = excluded.loaded_at,
                updated_at = now()
            """,
            (object_key, source_name, batch_id, ingestion_date, count, status, error, status),
        )

    # ------------------------------------------------------------ raw load
    def load_raw_object(self, object_key: str, source_name: str, batch_id: str,
                        ingestion_date: date, records: list[dict[str, Any]]) -> dict[str, int]:
        """Upsert one object's records + manifest row in ONE transaction (exactly-once)."""
        unique: dict[tuple[str, str, str], dict[str, Any]] = {}
        for r in records:
            unique[(r[C.COL_SOURCE_NAME], r["listing_id"], r[C.COL_RECORD_HASH])] = r

        rows = [
            (
                r[C.COL_SOURCE_NAME], r["listing_id"], r[C.COL_RECORD_HASH], Json(r), r.get("url"),
                r[C.COL_BATCH_ID], r[C.COL_BATCH_ID], object_key, r[C.COL_SCRAPED_AT],
                r[C.COL_SCRAPED_AT], r[C.COL_SCRAPED_AT], ingestion_date,
            )
            for r in unique.values()
        ]
        inserted = 0
        with self.connection() as conn, conn.cursor() as cur:
            if rows:
                result = execute_values(cur, _UPSERT_RAW_SQL, rows, page_size=500, fetch=True)
                inserted = sum(1 for (is_insert,) in result if is_insert)
            self._upsert_manifest(cur, object_key, source_name, batch_id, ingestion_date,
                                  len(rows), "loaded")
        return {"rows": len(rows), "inserted": inserted, "updated": len(rows) - inserted}

    # ------------------------------------------------------- detail pages
    def detail_targets(self, source_name: str, limit: int | None, refresh_days: int) -> list[tuple]:
        """(listing_id, listing_url, card record_hash, reason) to fetch, best first."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(_DETAIL_TARGETS_SQL, {"source": source_name, "refresh_days": refresh_days,
                                              "limit": limit})
            return cur.fetchall()

    def load_detail_object(self, object_key: str, source_name: str, batch_id: str,
                           ingestion_date: date, records: list[dict[str, Any]]) -> dict[str, int]:
        """Upsert one detail JSONL object + manifest row in ONE transaction (exactly-once)."""
        unique: dict[tuple[str, str, str], dict[str, Any]] = {}
        for r in records:
            unique[(r[C.COL_SOURCE_NAME], r["listing_id"], r[C.COL_RECORD_HASH])] = r
        rows = [
            (
                r[C.COL_SOURCE_NAME], r["listing_id"], r[C.COL_RECORD_HASH], r.get("listing_record_hash"),
                Json(r), r.get("detail_url"), r.get("http_status"),
                r[C.COL_BATCH_ID], r[C.COL_BATCH_ID], object_key, r[C.COL_SCRAPED_AT],
                r[C.COL_SCRAPED_AT], r[C.COL_SCRAPED_AT], ingestion_date,
            )
            for r in unique.values()
        ]
        inserted = 0
        with self.connection() as conn, conn.cursor() as cur:
            if rows:
                result = execute_values(cur, _UPSERT_DETAIL_SQL, rows, page_size=200, fetch=True)
                inserted = sum(1 for (is_insert,) in result if is_insert)
            self._upsert_manifest(cur, object_key, source_name, batch_id, ingestion_date,
                                  len(rows), "loaded")
        return {"rows": len(rows), "inserted": inserted, "updated": len(rows) - inserted}
