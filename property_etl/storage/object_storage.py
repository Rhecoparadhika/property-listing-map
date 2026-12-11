"""On-premise object storage client (MinIO / Ceph / SeaweedFS - any S3 API).

Acts as the bronze "data lake" - a local alternative to Google Cloud Storage.
"""

from __future__ import annotations

import gzip
import json
from typing import Any, Iterable, Iterator

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from property_etl.utils.hashing import stable_json


class ObjectStorageClient:
    def __init__(self, endpoint: str, access_key: str, secret_key: str, bucket: str,
                 region: str = "us-east-1", secure: bool = False):
        self.bucket = bucket
        self._s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
            use_ssl=secure,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                          retries={"max_attempts": 5, "mode": "standard"}),
        )

    # ---------------------------------------------------------------- bucket
    def ensure_bucket(self) -> None:
        try:
            self._s3.head_bucket(Bucket=self.bucket)
        except ClientError:
            self._s3.create_bucket(Bucket=self.bucket)

    # ----------------------------------------------------------------- write
    def put_bytes(self, key: str, data: bytes, content_type: str,
                  content_encoding: str | None = None, metadata: dict[str, str] | None = None) -> str:
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket, "Key": key, "Body": data, "ContentType": content_type,
            "Metadata": {k: str(v) for k, v in (metadata or {}).items()},
        }
        if content_encoding:
            kwargs["ContentEncoding"] = content_encoding
        self._s3.put_object(**kwargs)
        return key

    def put_jsonl_gz(self, key: str, records: Iterable[dict[str, Any]],
                     metadata: dict[str, str] | None = None) -> str:
        body = "\n".join(stable_json(r) for r in records).encode("utf-8")
        return self.put_bytes(key, gzip.compress(body), "application/x-ndjson", "gzip", metadata)

    def put_html_gz(self, key: str, html: str, metadata: dict[str, str] | None = None) -> str:
        return self.put_bytes(key, gzip.compress(html.encode("utf-8")), "text/html", "gzip", metadata)

    # ------------------------------------------------------------------ read
    def get_bytes(self, key: str) -> bytes:
        return self._s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def read_jsonl_gz(self, key: str) -> list[dict[str, Any]]:
        raw = self.get_bytes(key)
        try:
            raw = gzip.decompress(raw)
        except OSError:  # already decompressed by a proxy / not gzipped
            pass
        return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]

    def list_keys(self, prefix: str, suffix: str = "") -> Iterator[str]:
        paginator = self._s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(suffix):
                    yield obj["Key"]
