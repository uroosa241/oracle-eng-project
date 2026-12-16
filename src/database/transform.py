import json
import logging
import math
import re
from contextlib import contextmanager
from datetime import date, datetime, timedelta

from src.common.db import oracle_connection
from src.common.models import FAR_FUTURE, NO_VINTAGE

logger = logging.getLogger(__name__)

BATCH_SIZE = 2000


def as_date(value):
    if isinstance(value, date):
        return value
    return datetime.strptime(str(value)[:10], "%Y-%m-%d").date()


def as_number(value):
    if value is None:
        return None

    text = str(value).strip()

    if text.lower() in {"", ".", "nan", "none", "null", "na"}:
        return None

    try:
        number = float(text)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None


def metadata_dict(data):
    metadata = data.get("metadata", {})

    if isinstance(metadata, list):
        return metadata[0] if metadata else {}

    return metadata if isinstance(metadata, dict) else {}


def fred_vintage_columns(record, series_id):
    pattern = re.compile(rf"^{re.escape(series_id)}_(\d{{8}})$")
    columns = []

    for key in record:
        match = pattern.match(str(key))

        if match:
            vintage = datetime.strptime(match.group(1), "%Y%m%d").date()
            columns.append((vintage, key))

    return sorted(columns)


def parse_fred(data, series_id):
    """
    Convert FRED's wide vintage matrix into observation-vintage rows.

    Each input row is one observation date.
    Each UNRATE_YYYYMMDD column is a vintage snapshot.
    """
    records = data.get("observations", [])

    if not isinstance(records, list):
        raise TypeError("FRED observations must be a list.")

    if not records:
        return

    vintage_columns = fred_vintage_columns(records[0], series_id)

    if not vintage_columns:
        raise ValueError(f"No vintage columns found for FRED series {series_id}.")

    for record in records:
        observation_date = as_date(record["date"])

        for index, (vintage_start, column) in enumerate(vintage_columns):
            value = as_number(record.get(column))

            if value is None:
                continue

            if index + 1 < len(vintage_columns):
                next_vintage = vintage_columns[index + 1][0]
                vintage_end = next_vintage - timedelta(days=1)
            else:
                vintage_end = FAR_FUTURE

            yield (
                "FRED",
                series_id,
                "US",
                observation_date,
                value,
                vintage_start,
                vintage_end,
            )


def parse_world_bank(data, series_id):
    records = data.get("observations", [])

    if not isinstance(records, list):
        raise TypeError("World Bank observations must be a list.")

    for record in records:
        country = record.get("country") or {}

        entity_code = record.get("countryiso3code") or country.get("id") or "UNKNOWN"

        observation_date = as_date(str(record["date"]) + "-01-01")
        value = as_number(record.get("value"))

        if value is None:
            continue

        yield (
            "WORLD_BANK",
            series_id,
            entity_code,
            observation_date,
            value,
            NO_VINTAGE,
            FAR_FUTURE,
        )


def get_indicator_metadata(source, series_id, data):
    metadata = metadata_dict(data)

    if source == "FRED":
        return {
            "name": metadata.get("title") or series_id,
            "frequency": metadata.get("frequency"),
            "unit": metadata.get("units"),
        }

    records = data.get("observations", [])
    indicator_name = series_id

    if records:
        indicator = records[0].get("indicator") or {}
        indicator_name = indicator.get("value") or series_id

    return {
        "name": indicator_name,
        "frequency": "Annual",
        "unit": metadata.get("unit"),
    }


def get_entity_names(source, data):
    if source == "FRED":
        return {"US": "United States"}

    names = {}

    for record in data.get("observations", []):
        country = record.get("country") or {}

        code = record.get("countryiso3code") or country.get("id") or "UNKNOWN"

        names[code] = country.get("value") or code

    return names


def insert_batches(cursor, rows):
    batch = []
    count = 0

    sql = """
        INSERT INTO STG_OBSERVATION (
            RAW_FILE_ID,
            SOURCE_NAME,
            SERIES_ID,
            ENTITY_CODE,
            OBSERVATION_DATE,
            OBSERVATION_VALUE,
            REALTIME_START,
            REALTIME_END,
            LOADED_AT
        )
        VALUES (
            :1, :2, :3, :4, :5, :6, :7, :8, SYSTIMESTAMP
        )
    """

    for row in rows:
        batch.append(row)

        if len(batch) >= BATCH_SIZE:
            cursor.executemany(sql, batch)
            count += len(batch)
            batch.clear()

    if batch:
        cursor.executemany(sql, batch)
        count += len(batch)

    return count


@contextmanager
def audit_step(connection, pipeline, step, source=None):
    cursor = connection.cursor()
    audit_id_var = cursor.var(int)

    try:
        cursor.execute(
            """
            INSERT INTO ETL_AUDIT_LOG (
                PIPELINE_NAME,
                STEP_NAME,
                SOURCE_NAME,
                STATUS,
                ROWS_PROCESSED,
                STARTED_AT
            )
            VALUES (
                :pipeline,
                :step,
                :source,
                'RUNNING',
                0,
                SYSTIMESTAMP
            )
            RETURNING AUDIT_ID INTO :audit_id
            """,
            {
                "pipeline": pipeline,
                "step": step,
                "source": source,
                "audit_id": audit_id_var,
            },
        )

        audit_id_value = audit_id_var.getvalue()

        audit_id = (
            audit_id_value[0]
            if isinstance(audit_id_value, (list, tuple))
            else audit_id_value
        )

        connection.commit()

        try:
            yield cursor

            cursor.execute(
                """
                UPDATE ETL_AUDIT_LOG
                SET STATUS = 'SUCCESS',
                    COMPLETED_AT = SYSTIMESTAMP
                WHERE AUDIT_ID = :audit_id
                """,
                {"audit_id": audit_id},
            )

            connection.commit()

        except Exception as exc:
            connection.rollback()

            cursor.execute(
                """
                UPDATE ETL_AUDIT_LOG
                SET STATUS = 'FAILED',
                    ERROR_MESSAGE = :error_message,
                    COMPLETED_AT = SYSTIMESTAMP
                WHERE AUDIT_ID = :audit_id
                """,
                {
                    "error_message": str(exc)[:3900],
                    "audit_id": audit_id,
                },
            )

            connection.commit()
            raise

    finally:
        cursor.close()


def load_staging(connection):
    total = 0
    metadata_map = {}
    entity_map = {}

    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT RAW_FILE_ID, SOURCE_NAME, SERIES_ID, RAW_JSON
            FROM STG_RAW_FILE
            ORDER BY RAW_FILE_ID
        """)

        raw_files = cursor.fetchall()

    for raw_file_id, source, series_id, raw_json in raw_files:
        if hasattr(raw_json, "read"):
            raw_json = raw_json.read()

        data = json.loads(raw_json)
        source = source.upper()

        metadata_map[(source, series_id)] = get_indicator_metadata(
            source, series_id, data
        )

        entity_map.update(get_entity_names(source, data))

        if source == "FRED":
            observations = parse_fred(data, series_id)

        elif source in {"WORLD_BANK", "WORLD BANK"}:
            observations = parse_world_bank(data, series_id)

        else:
            logger.warning(
                "Skipping unsupported source: %s",
                source,
            )
            continue

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM STG_OBSERVATION
                WHERE RAW_FILE_ID = :1
                """,
                [raw_file_id],
            )

            existing_count = cursor.fetchone()[0]

            if existing_count > 0:
                inserted = existing_count

                logger.info(
                    "Raw file %s already staged (%s rows); skipping reload.",
                    raw_file_id,
                    existing_count,
                )

            else:
                inserted = insert_batches(
                    cursor,
                    ((raw_file_id, *observation) for observation in observations),
                )

                connection.commit()

        total += inserted

        logger.info(
            "Staged %s rows from raw file %s (%s/%s)",
            inserted,
            raw_file_id,
            source,
            series_id,
        )

    return total, metadata_map, entity_map


def merge_ods(connection):
    sql = """
        MERGE INTO ODS_OBSERVATION target
        USING (
            SELECT
                SOURCE_NAME,
                SERIES_ID,
                ENTITY_CODE,
                OBSERVATION_DATE,
                OBSERVATION_VALUE,
                REALTIME_START,
                REALTIME_END,
                RAW_FILE_ID
            FROM (
                SELECT s.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY
                               SOURCE_NAME,
                               SERIES_ID,
                               ENTITY_CODE,
                               OBSERVATION_DATE,
                               REALTIME_START
                           ORDER BY RAW_FILE_ID DESC,
                                    STG_OBSERVATION_ID DESC
                       ) AS RN
                FROM STG_OBSERVATION s
            )
            WHERE RN = 1
        ) source
        ON (
            target.SOURCE_NAME = source.SOURCE_NAME
            AND target.SERIES_ID = source.SERIES_ID
            AND target.ENTITY_CODE = source.ENTITY_CODE
            AND target.OBSERVATION_DATE = source.OBSERVATION_DATE
            AND target.REALTIME_START = source.REALTIME_START
        )
        WHEN MATCHED THEN UPDATE SET
            target.OBSERVATION_VALUE = source.OBSERVATION_VALUE,
            target.REALTIME_END = source.REALTIME_END,
            target.SOURCE_RAW_FILE_ID = source.RAW_FILE_ID,
            target.UPDATED_AT = SYSTIMESTAMP
        WHEN NOT MATCHED THEN INSERT (
            SOURCE_NAME, SERIES_ID, ENTITY_CODE,
            OBSERVATION_DATE, OBSERVATION_VALUE,
            REALTIME_START, REALTIME_END,
            SOURCE_RAW_FILE_ID, CREATED_AT, UPDATED_AT
        )
        VALUES (
            source.SOURCE_NAME, source.SERIES_ID,
            source.ENTITY_CODE, source.OBSERVATION_DATE,
            source.OBSERVATION_VALUE, source.REALTIME_START,
            source.REALTIME_END, source.RAW_FILE_ID,
            SYSTIMESTAMP, SYSTIMESTAMP
        )
    """

    with connection.cursor() as cursor:
        cursor.execute(sql)
        count = cursor.rowcount

    connection.commit()

    return count


def merge_core(connection, metadata_map, entity_map):
    with connection.cursor() as cursor:
        cursor.execute("""
            MERGE INTO CORE_SOURCE t
            USING (
                SELECT DISTINCT SOURCE_NAME
                FROM ODS_OBSERVATION
            ) s
            ON (t.SOURCE_NAME = s.SOURCE_NAME)
            WHEN NOT MATCHED THEN INSERT (
                SOURCE_NAME, SOURCE_DESCRIPTION, CREATED_AT
            )
            VALUES (
                s.SOURCE_NAME,
                s.SOURCE_NAME || ' economic data source',
                SYSTIMESTAMP
            )
        """)

        for (source, series_id), info in metadata_map.items():
            cursor.execute(
                """
                MERGE INTO CORE_INDICATOR t
                USING (
                    SELECT :1 SOURCE_NAME, :2 SERIES_ID,
                           :3 INDICATOR_NAME, :4 FREQUENCY,
                           :5 UNIT_NAME
                    FROM DUAL
                ) s
                ON (
                    t.SOURCE_NAME = s.SOURCE_NAME
                    AND t.SERIES_ID = s.SERIES_ID
                )
                WHEN MATCHED THEN UPDATE SET
                    t.INDICATOR_NAME = s.INDICATOR_NAME,
                    t.FREQUENCY = s.FREQUENCY,
                    t.UNIT_NAME = s.UNIT_NAME
                WHEN NOT MATCHED THEN INSERT (
                    SOURCE_NAME, SERIES_ID, INDICATOR_NAME,
                    FREQUENCY, UNIT_NAME, CREATED_AT
                )
                VALUES (
                    s.SOURCE_NAME, s.SERIES_ID, s.INDICATOR_NAME,
                    s.FREQUENCY, s.UNIT_NAME, SYSTIMESTAMP
                )
                """,
                [
                    source,
                    series_id,
                    info["name"],
                    info["frequency"],
                    info["unit"],
                ],
            )

        for code, name in entity_map.items():
            cursor.execute(
                """
                MERGE INTO CORE_ENTITY t
                USING (
                    SELECT :1 ENTITY_CODE, :2 ENTITY_NAME FROM DUAL
                ) s
                ON (t.ENTITY_CODE = s.ENTITY_CODE)
                WHEN MATCHED THEN UPDATE SET
                    t.ENTITY_NAME = s.ENTITY_NAME
                WHEN NOT MATCHED THEN INSERT (
                    ENTITY_CODE, ENTITY_NAME, CREATED_AT
                )
                VALUES (
                    s.ENTITY_CODE, s.ENTITY_NAME, SYSTIMESTAMP
                )
                """,
                [code, name],
            )

    connection.commit()


def load_dimensions(connection):
    with connection.cursor() as cursor:
        cursor.execute("""
            MERGE INTO DWH_DIM_INDICATOR t
            USING (
                SELECT SOURCE_NAME, SERIES_ID,
                       INDICATOR_NAME, UNIT_NAME
                FROM CORE_INDICATOR
            ) s
            ON (
                t.SOURCE_NAME = s.SOURCE_NAME
                AND t.SERIES_ID = s.SERIES_ID
            )
            WHEN MATCHED THEN UPDATE SET
                t.INDICATOR_NAME = s.INDICATOR_NAME,
                t.UNIT_NAME = s.UNIT_NAME
            WHEN NOT MATCHED THEN INSERT (
                SOURCE_NAME, SERIES_ID, INDICATOR_NAME, UNIT_NAME
            )
            VALUES (
                s.SOURCE_NAME, s.SERIES_ID,
                s.INDICATOR_NAME, s.UNIT_NAME
            )
        """)

        cursor.execute("""
            MERGE INTO DWH_DIM_ENTITY t
            USING (
                SELECT ENTITY_CODE, ENTITY_NAME
                FROM CORE_ENTITY
            ) s
            ON (t.ENTITY_CODE = s.ENTITY_CODE)
            WHEN MATCHED THEN UPDATE SET
                t.ENTITY_NAME = s.ENTITY_NAME
            WHEN NOT MATCHED THEN INSERT (
                ENTITY_CODE, ENTITY_NAME
            )
            VALUES (s.ENTITY_CODE, s.ENTITY_NAME)
        """)

        cursor.execute("""
            MERGE INTO DWH_DIM_DATE t
            USING (
                SELECT DISTINCT TRUNC(OBSERVATION_DATE) FULL_DATE
                FROM ODS_OBSERVATION
            ) s
            ON (t.FULL_DATE = s.FULL_DATE)
            WHEN NOT MATCHED THEN INSERT (
                DATE_KEY, FULL_DATE, CALENDAR_YEAR,
                CALENDAR_QUARTER, CALENDAR_MONTH, MONTH_NAME
            )
            VALUES (
                TO_NUMBER(TO_CHAR(s.FULL_DATE, 'YYYYMMDD')),
                s.FULL_DATE,
                EXTRACT(YEAR FROM s.FULL_DATE),
                TO_NUMBER(TO_CHAR(s.FULL_DATE, 'Q')),
                EXTRACT(MONTH FROM s.FULL_DATE),
                TO_CHAR(s.FULL_DATE, 'FMMonth')
            )
        """)

    connection.commit()


def load_facts(connection):
    sql = """
        MERGE INTO DWH_FACT_ECONOMIC_OBS t
        USING (
            SELECT
                d.DATE_KEY,
                i.INDICATOR_KEY,
                e.ENTITY_KEY,
                o.OBSERVATION_VALUE,
                o.REALTIME_START,
                o.REALTIME_END,
                o.SOURCE_NAME
            FROM ODS_OBSERVATION o
            JOIN DWH_DIM_DATE d
              ON d.FULL_DATE = o.OBSERVATION_DATE
            JOIN DWH_DIM_INDICATOR i
              ON i.SOURCE_NAME = o.SOURCE_NAME
             AND i.SERIES_ID = o.SERIES_ID
            JOIN DWH_DIM_ENTITY e
              ON e.ENTITY_CODE = o.ENTITY_CODE
        ) s
        ON (
            t.DATE_KEY = s.DATE_KEY
            AND t.INDICATOR_KEY = s.INDICATOR_KEY
            AND t.ENTITY_KEY = s.ENTITY_KEY
            AND t.REALTIME_START = s.REALTIME_START
        )
        WHEN MATCHED THEN UPDATE SET
            t.OBSERVATION_VALUE = s.OBSERVATION_VALUE,
            t.REALTIME_END = s.REALTIME_END,
            t.SOURCE_NAME = s.SOURCE_NAME
        WHEN NOT MATCHED THEN INSERT (
            DATE_KEY, INDICATOR_KEY, ENTITY_KEY,
            OBSERVATION_VALUE, REALTIME_START,
            REALTIME_END, SOURCE_NAME, CREATED_AT
        )
        VALUES (
            s.DATE_KEY, s.INDICATOR_KEY, s.ENTITY_KEY,
            s.OBSERVATION_VALUE, s.REALTIME_START,
            s.REALTIME_END, s.SOURCE_NAME, SYSTIMESTAMP
        )
    """

    with connection.cursor() as cursor:
        cursor.execute(sql)
        count = cursor.rowcount

    connection.commit()

    return count


def run_pipeline():
    print("\n========== ORACLE DATA PLATFORM ==========")

    with oracle_connection() as connection:
        # Avoid parallel-DML transaction restrictions on Autonomous DB.
        with connection.cursor() as cursor:
            cursor.execute("ALTER SESSION DISABLE PARALLEL DML")

        with audit_step(
            connection,
            "ECONOMIC_DATA_PLATFORM",
            "RAW_TO_STAGING",
        ):
            staged, metadata_map, entity_map = load_staging(connection)
            print("STG rows loaded:", staged)

        with audit_step(
            connection,
            "ECONOMIC_DATA_PLATFORM",
            "STAGING_TO_ODS",
        ):
            ods_count = merge_ods(connection)
            print("ODS rows merged:", ods_count)

        with audit_step(
            connection,
            "ECONOMIC_DATA_PLATFORM",
            "CORE_DIMENSIONS",
        ):
            merge_core(connection, metadata_map, entity_map)
            print("CORE source, indicator and entity dimensions updated.")

        with audit_step(
            connection,
            "ECONOMIC_DATA_PLATFORM",
            "DWH_DIMENSIONS",
        ):
            load_dimensions(connection)
            print("DWH dimensions loaded.")

        with audit_step(
            connection,
            "ECONOMIC_DATA_PLATFORM",
            "DWH_FACTS",
        ):
            fact_count = load_facts(connection)
            print("DWH fact rows merged:", fact_count)

    print("\n========== PIPELINE COMPLETED ==========")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    run_pipeline()
