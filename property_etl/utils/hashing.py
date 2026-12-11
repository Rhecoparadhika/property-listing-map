from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable


def stable_json(data: Any) -> str:
    return json.dumps(data, sort_keys=True, ensure_ascii=False, default=str, separators=(",", ":"))


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def record_hash(record: dict[str, Any], excluded: Iterable[str] = ()) -> str:
    """Hash of the business content of a record (volatile fields excluded)."""
    excluded = set(excluded)
    return sha256_text(stable_json({k: v for k, v in record.items() if k not in excluded}))


def short_hash(text: str, length: int = 16) -> str:
    return sha256_text(text)[:length]
