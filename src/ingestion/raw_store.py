from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RawFile:
    path: Path
    sha256: str
    size_bytes: int


def write_raw(
    raw_dir: Path,
    source: str,
    series_id: str,
    payload: dict,
) -> RawFile:

    ts = datetime.now(UTC)

    folder = raw_dir / source.lower() / series_id / f"ingest_date={ts:%Y-%m-%d}"

    folder.mkdir(parents=True, exist_ok=True)

    body = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        indent=2,
    ).encode("utf-8")

    digest = hashlib.sha256(body).hexdigest()

    filename = f"{series_id}_{ts:%Y%m%dT%H%M%S%fZ}.json"

    final_path = folder / filename
    tmp_path = folder / f".{filename}.tmp"

    try:
        tmp_path.write_bytes(body)
        os.replace(tmp_path, final_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()

    log.info(
        "Raw file written: %s | Bytes: %d | SHA256: %s",
        final_path,
        len(body),
        digest,
    )

    return RawFile(
        path=final_path,
        sha256=digest,
        size_bytes=len(body),
    )
