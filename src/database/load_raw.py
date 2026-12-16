logger = logging.getLogger(__name__)
import hashlib
import json
import logging
from datetime import datetime
from pathlib import Path

import oracledb

from src.common.config import get_settings
from src.common.db import oracle_connection


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger(__name__)

BATCH_SIZE = 50


def get_metadata(path, root):
    relative = path.relative_to(root)
    parts = relative.parts

    if len(parts) < 2:
        raise ValueError(f"Unexpected file structure: {path}")

    source = parts[0].upper()
    series_id = parts[1]

    ingest_date = None

    for part in parts:
        if part.startswith("ingest_date="):
            ingest_date = datetime.strptime(
                part.split("=", 1)[1],
                "%Y-%m-%d"
            ).date()

    return source, series_id, ingest_date


def main():
    settings = get_settings()
    root = Path(settings.raw_dir).expanduser().resolve()

    if not root.exists():
        raise FileNotFoundError(f"Raw directory missing: {root}")

    files = sorted(root.rglob("*.json"))

    if not files:
        print("No JSON files found:", root)
        return

    sql = """
        MERGE INTO STG_RAW_FILE t
        USING (
            SELECT :raw_path AS raw_path FROM dual
        ) s
        ON (t.RAW_PATH = s.raw_path)

        WHEN NOT MATCHED THEN
        INSERT (
            SOURCE_NAME,
            SERIES_ID,
            RAW_PATH,
            INGEST_DATE,
            FILE_SHA256,
            FILE_SIZE_BYTES,
            RAW_JSON
        )
        VALUES (
            :source_name,
            :series_id,
            :raw_path,
            :ingest_date,
            :file_sha256,
            :file_size_bytes,
            :raw_json
        )
    """

    processed = 0
    failed = 0
    batch = []

    with oracle_connection() as connection:
        with connection.cursor() as cursor:

            # Prevent ORA-12838 during raw-file loading.
            cursor.execute(
                "ALTER SESSION DISABLE PARALLEL DML"
            )

            cursor.setinputsizes(
                raw_json=oracledb.DB_TYPE_CLOB
            )

            for path in files:
                try:
                    content = path.read_bytes()

                    payload = json.loads(
                        content.decode("utf-8")
                    )

                    source, series_id, ingest_date = get_metadata(
                        path,
                        root
                    )

                    batch.append(
                        {
                            "source_name": source,
                            "series_id": series_id,
                            "raw_path": str(path),
                            "ingest_date": ingest_date,
                            "file_sha256": hashlib.sha256(
                                content
                            ).hexdigest(),
                            "file_size_bytes": len(content),
                            "raw_json": json.dumps(
                                payload,
                                ensure_ascii=False,
                                separators=(",", ":")
                            ),
                        }
                    )

                    if len(batch) >= BATCH_SIZE:
                        cursor.executemany(sql, batch)
                        connection.commit()

                        processed += len(batch)

                        print("Processed:", processed)

                        batch.clear()

                except Exception:
                    failed += 1

                    logger.exception(
                        "Failed processing raw file: %s",
                        path
                    )

            # Load remaining records.
            if batch:
                cursor.executemany(sql, batch)
                connection.commit()

                processed += len(batch)

    print("\n========== RAW LOAD SUMMARY ==========")
    print("Files processed:", processed)
    print("Failed files:", failed)

    if failed:
        raise RuntimeError(
            f"{failed} files failed"
        )


if __name__ == "__main__":
    main()