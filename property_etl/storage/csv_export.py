"""Backup Postgres tables (bronze / silver / gold) to local CSV files.

Layout (one folder per medallion layer):
    <export_dir>/<YYYY-MM-DD>/<schema>/<table>.csv   dated copy (overwritten within the same day)
    <export_dir>/latest/<schema>/<table>.csv         always the most recent export

Files are UTF-8 with BOM so Excel opens "m²" / accents correctly. JSONB columns
(bronze payloads) are written as JSON text.
"""

from __future__ import annotations

import re
import shutil
from dataclasses import dataclass
from pathlib import Path

from psycopg2 import sql

from property_etl.config import constant as C
from property_etl.storage.postgres import PostgresClient

_TABLE_NAME = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")


@dataclass
class ExportedFile:
    table: str
    path: Path | None
    rows: int
    skipped: str | None = None  # reason when the table does not exist (yet)


def export_tables(
    pg: PostgresClient,
    export_dir: Path,
    export_date: str,
    tables: tuple[str, ...] = C.EXPORT_TABLES,
    delimiter: str = C.EXPORT_CSV_DELIMITER,
) -> list[ExportedFile]:
    exported: list[ExportedFile] = []
    with pg.connection() as conn, conn.cursor() as cur:
        for table in tables:
            if not _TABLE_NAME.match(table):
                raise ValueError(f"Invalid table name in EXPORT_TABLES: {table!r}")
            schema, name = table.split(".")
            cur.execute("select to_regclass(%s) is not null", (table,))
            if not cur.fetchone()[0]:
                exported.append(ExportedFile(table, None, 0, skipped="table does not exist yet"))
                continue

            relation = sql.Identifier(schema, name)
            copy = sql.SQL(
                "copy (select * from {}) to stdout with (format csv, header true, delimiter {})"
            ).format(relation, sql.Literal(delimiter))

            dated_dir = export_dir / export_date / schema
            latest_dir = export_dir / C.EXPORT_LATEST_DIRNAME / schema
            dated_dir.mkdir(parents=True, exist_ok=True)
            latest_dir.mkdir(parents=True, exist_ok=True)
            target = dated_dir / f"{name}.csv"
            tmp = target.with_suffix(".csv.tmp")
            with tmp.open("w", encoding="utf-8-sig", newline="") as fh:
                cur.copy_expert(copy.as_string(conn), fh)
            tmp.replace(target)  # atomic: never leave a half-written CSV behind
            shutil.copyfile(target, latest_dir / target.name)

            cur.execute(sql.SQL("select count(*) from {}").format(relation))
            exported.append(ExportedFile(table, target, cur.fetchone()[0]))
    return exported
