"""Run one crawler WITHOUT Dagster - handy for tuning selectors.

    python -m scripts.crawl rumah123 --max-pages 1
    python -m scripts.crawl olx --max-pages 1 --save-html

Writes to ./output/<site>/ (JSONL + optional HTML). Nothing goes to MinIO/Postgres.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from property_etl.config import constant as C
from property_etl.config.settings import get_settings
from property_etl.crawlers import build_crawler
from property_etl.utils.logging import get_logger
from property_etl.utils.time import utc_now


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("site", choices=[s.name for s in C.WEBSITES])
    parser.add_argument("--max-pages", type=int, default=None)
    parser.add_argument("--save-html", action="store_true")
    parser.add_argument("--no-robots", action="store_true", help="ignore robots.txt (testing only)")
    args = parser.parse_args()

    settings = get_settings().model_copy(
        update={"crawler_max_pages": args.max_pages if args.max_pages is not None else (
                    1_000_000 if args.site == "raywhite" else 1),
                "crawler_respect_robots_txt": not args.no_robots}
    )
    log = get_logger("crawl", settings.log_level)
    site = C.get_website(args.site)
    batch_id = f"{utc_now():%Y%m%dT%H%M%SZ}_{site.name}_local"

    out_dir = C.PROJECT_ROOT / "output" / site.name / batch_id
    out_dir.mkdir(parents=True, exist_ok=True)
    crawler = build_crawler(site, settings, log, batch_id)

    total = 0
    with (out_dir / "listings.jsonl").open("w", encoding="utf-8") as fh:
        for i, page in enumerate(crawler.crawl(), start=1):
            if args.save_html:
                Path(out_dir / f"page-{i:05d}.html").write_text(page.fetch.html, encoding="utf-8")
            for record in page.records:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
            total += len(page.records)

    log.info(f"Done: {total} listings -> {out_dir}")
    log.info(f"Stats: {json.dumps(crawler.stats.as_dict(), indent=2)}")


if __name__ == "__main__":
    main()
