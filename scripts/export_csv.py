"""Backup bronze/silver/gold tables to local CSV without Dagster.

    python -m scripts.export_csv                 # tables from constant.EXPORT_TABLES
    python -m scripts.export_csv gold.fct_listings --out D:/exports
"""

from __future__ import annotations

import argparse
from pathlib import Path

from property_etl.config import constant as C
from property_etl.config.settings import get_settings
from property_etl.storage.csv_export import export_tables
from property_etl.storage.postgres import PostgresClient
from property_etl.utils.time import local_today


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("tables", nargs="*", help="schema.table (default: EXPORT_TABLES)")
    parser.add_argument("--out", type=Path, help="export directory (default: EXPORT_DIR)")
    args = parser.parse_args()

    s = get_settings()
    pg = PostgresClient(s.postgres_host, s.postgres_port, s.postgres_user, s.postgres_password, s.postgres_db)
    files = export_tables(
        pg,
        args.out or s.export_path,
        local_today(s.timezone).isoformat(),
        tuple(args.tables) or C.EXPORT_TABLES,
    )
    for f in files:
        if f.skipped:
            print(f"{f.table:32} skipped: {f.skipped}")
        else:
            print(f"{f.table:32} {f.rows:>8} rows -> {f.path}")


if __name__ == "__main__":
    main()
