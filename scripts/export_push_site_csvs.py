"""Export the requested sites as separate, contact-free CSV batches and push each site."""

from __future__ import annotations

import argparse
import csv
import logging
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from property_etl.config.settings import get_settings
from property_etl.storage.postgres import PostgresClient


SITE_KEYS = (
    "knightfrank", "raywhite", "olx", "rumah123", "cariproperti",
    "brighton", "era", "remax", "harcourts",
)
ROWS_PER_FILE = 20_000
CSV_FIELDS = (
    "source_name", "listing_id", "record_hash", "listing_type", "property_type",
    "title", "price", "location", "bedrooms", "bathrooms", "land_area",
    "building_area", "carports", "specs", "facilities", "project_name",
    "url", "image_url", "currency", "country", "page_url", "page_number",
    "scraped_at", "first_seen_at", "last_seen_at", "ingestion_date",
)


def _csv_value(value: Any) -> str:
    if value is None:
        return ""
    return str(value)


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args], cwd=repo, check=True, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    output = result.stdout.strip()
    if output:
        logging.info("git %s: %s", " ".join(args), output)
    return output


def _export_site(pg: PostgresClient, repo: Path, export_batch: str, site: str) -> tuple[int, list[Path]]:
    target_dir = repo / "data" / export_batch / site
    target_dir.mkdir(parents=True, exist_ok=True)
    fields = CSV_FIELDS
    if site == "raywhite":
        from property_etl.crawlers.base import raywhite_amount

        fields += ("price_raw", "price_numeric", "live_id", "certificate")
    selected_columns = ", ".join(CSV_FIELDS)
    query = f"""
        select {selected_columns}
        from silver.slv_all_listings_export
        where source_name = %s
        order by listing_id
    """
    files: list[Path] = []
    rows_written = 0
    part_rows = 0
    writer = None
    handle = None

    def open_part(part_number: int):
        nonlocal handle, writer, part_rows
        if handle:
            handle.close()
        path = target_dir / f"{site}-part-{part_number:04d}.csv"
        handle = path.open("w", encoding="utf-8-sig", newline="")
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        files.append(path)
        part_rows = 0

    try:
        with pg.connection() as conn, conn.cursor(name=f"export_{site}") as cur:
            cur.itersize = 2_000
            cur.execute(query, (site,))
            open_part(1)  # Write a header-only CSV too when a source returned no listings.
            while True:
                records = cur.fetchmany(2_000)
                if not records:
                    break
                for values in records:
                    if part_rows >= ROWS_PER_FILE:
                        open_part(len(files) + 1)
                    row = {field: _csv_value(value) for field, value in zip(CSV_FIELDS, values)}
                    if site == "raywhite":
                        row["price_raw"] = row["price"]
                        row["price_numeric"] = raywhite_amount(row["price"])
                        specs = dict(part.split(": ", 1) for part in row["specs"].split(" | ")
                                     if ": " in part)
                        row["live_id"] = specs.get("Live ID", "")
                        row["certificate"] = specs.get("Certificate", "")
                    writer.writerow(row)
                    rows_written += 1
                    part_rows += 1
    finally:
        if handle:
            handle.close()
    return rows_written, files


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo", type=Path,
        default=Path(__file__).resolve().parents[1] / ".tmp_publish" / "property-listing-map",
        help="checked-out GitHub repository to receive the CSV batches",
    )
    args = parser.parse_args()
    repo = args.repo.resolve()
    if not (repo / ".git").exists():
        parser.error(f"--repo is not a Git repository: {repo}")
    remote = _git(repo, "remote", "get-url", "origin")
    if remote.rstrip("/").removesuffix(".git").lower() != \
            "https://github.com/rhecoparadhika/property-listing-map":
        parser.error(f"origin does not match the requested GitHub repo: {remote}")

    settings = get_settings()
    postgres = PostgresClient(
        settings.postgres_host, settings.postgres_port, settings.postgres_user,
        settings.postgres_password, settings.postgres_db,
    )
    export_batch = datetime.now(ZoneInfo(settings.timezone)).strftime("%Y%m%dT%H%M%S")

    # Start from the latest remote main; each site then becomes its own commit/push.
    _git(repo, "pull", "--rebase", "origin", "main")
    for site in SITE_KEYS:
        rows, files = _export_site(postgres, repo, export_batch, site)
        relative_dir = Path("data") / export_batch / site
        logging.info("%s: exported %s listing rows into %s CSV part(s)", site, rows, len(files))
        for path in files:
            if path.stat().st_size >= 90 * 1024 * 1024:
                raise RuntimeError(f"CSV part exceeds safe GitHub file size: {path}")
        _git(repo, "add", "--", relative_dir.as_posix())
        changed = subprocess.run(
            ["git", "diff", "--cached", "--quiet", "--", relative_dir.as_posix()],
            cwd=repo,
        ).returncode
        if changed == 0:
            logging.info("%s: no new file changes; skipping push", site)
            continue
        if changed != 1:
            raise RuntimeError(f"git diff failed for {site} with exit code {changed}")
        _git(repo, "commit", "-m", f"Add {site} property listing CSV batch {export_batch}")
        _git(repo, "push", "origin", "main")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
