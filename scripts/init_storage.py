"""Create the object-storage bucket and the bronze/silver/gold schemas.

    python -m scripts.init_storage
"""

from __future__ import annotations

from property_etl.config.settings import get_settings
from property_etl.storage import ObjectStorageClient, PostgresClient
from property_etl.utils.logging import get_logger


def main() -> None:
    s = get_settings()
    log = get_logger("init_storage", s.log_level)

    storage = ObjectStorageClient(s.object_storage_endpoint, s.object_storage_access_key,
                                  s.object_storage_secret_key, s.object_storage_bucket,
                                  s.object_storage_region, s.object_storage_secure)
    storage.ensure_bucket()
    log.info(f"Bucket ready: {s.object_storage_bucket} @ {s.object_storage_endpoint}")

    PostgresClient(s.postgres_host, s.postgres_port, s.postgres_user, s.postgres_password,
                   s.postgres_db).ensure_bronze_schema()
    log.info(f"Schemas bronze/silver/gold ready in {s.postgres_db}@{s.postgres_host}")


if __name__ == "__main__":
    main()
