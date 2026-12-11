"""Re-parse stored raw detail HTML with the CURRENT parser - no new requests.

Use after fixing a detail parser: the raw HTML in object storage
(bronze/raw_html_detail/...) is parsed again and written as a new JSONL batch
(bronze/listing_details/..., batch_id=<utc>_<site>_detail_reparse). The next
`bronze/raw_listing_details` load stores it as a new version (old rows are kept).

    python -m scripts.reparse_details lamudi
    python -m scripts.reparse_details lamudi --batch 20261123T224827Z_lamudi_detail_ac35afa2
"""

from __future__ import annotations

import argparse
import gzip
import re
from datetime import datetime

from property_etl.config import constant as C
from property_etl.config.settings import get_settings
from property_etl.crawlers.details import DetailCrawler, DetailTarget
from property_etl.crawlers.fetchers import FetchResult
from property_etl.storage.object_storage import ObjectStorageClient
from property_etl.storage.postgres import PostgresClient
from property_etl.utils.logging import get_logger
from property_etl.utils.time import local_today, utc_now

_KEY = re.compile(r"batch_id=([^/]+)/([^/]+)\.html\.gz$")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("site")
    parser.add_argument("--batch", help="only this detail batch_id (default: all)")
    args = parser.parse_args()

    s = get_settings()
    log = get_logger("reparse_details")
    site = C.get_website(args.site)
    storage = ObjectStorageClient(s.object_storage_endpoint, s.object_storage_access_key,
                                  s.object_storage_secret_key, s.object_storage_bucket,
                                  s.object_storage_region)
    pg = PostgresClient(s.postgres_host, s.postgres_port, s.postgres_user, s.postgres_password,
                        s.postgres_db)

    # original fetch context per (batch, listing): url, card hash, status, time
    with pg.connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"""select batch_id, listing_id, payload->>'listing_url', listing_record_hash,
                       http_status, detail_url, scraped_at, payload->>'crawl_reason'
                from {C.SCHEMA_BRONZE}.{C.BRONZE_TABLE_RAW_LISTING_DETAILS}
                where source_name = %s""",
            (site.name,),
        )
        context = {(r[0], re.sub(r"[^0-9A-Za-z_.-]+", "_", r[1])): r for r in cur.fetchall()}

    now = utc_now()
    batch_id = f"{now:%Y%m%dT%H%M%SZ}_{site.name}_detail_reparse"
    crawler = DetailCrawler(site, s, log, batch_id)
    records = []
    prefix = f"{C.OBJECT_PREFIX_RAW_HTML_DETAIL}/source={site.name}/"
    for key in storage.list_keys(prefix, ".html.gz"):
        match = _KEY.search(key)
        if not match or (args.batch and match.group(1) != args.batch):
            continue
        ctx = context.get((match.group(1), match.group(2)))
        if not ctx:
            log.warning(f"no bronze row for {key}, skipped")
            continue
        _, listing_id, listing_url, card_hash, status, detail_url, scraped_at, reason = ctx
        html = gzip.decompress(storage.get_bytes(key)).decode("utf-8")
        fetch = FetchResult(url=listing_url, final_url=detail_url or listing_url, status_code=status or 200,
                            html=html, fetched_at=scraped_at if isinstance(scraped_at, datetime) else now,
                            elapsed_seconds=0.0, fetcher="reparse")
        target = DetailTarget(listing_id, listing_url, card_hash, reason or "reparse")
        detail = crawler.parser.parse(html, fetch.final_url)
        records.append(crawler.enrich(detail, target, fetch))

    if not records:
        print("nothing to re-parse")
        return
    obj_key = C.OBJECT_KEY_DETAILS.format(source=site.name, ingestion_date=local_today(s.timezone).isoformat(),
                                          batch_id=batch_id, part=1)
    storage.put_jsonl_gz(obj_key, records, {"source": site.name, "batch_id": batch_id, "kind": "reparse"})
    print(f"re-parsed {len(records)} detail page(s) -> {obj_key}")
    print("load it with the bronze/raw_listing_details asset (or any job that includes it)")


if __name__ == "__main__":
    main()
