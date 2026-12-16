import logging

from src.common.db import oracle_connection

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

TABLES = {
    "STG_RAW_FILE": """
        CREATE TABLE STG_RAW_FILE (
            RAW_FILE_ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            SOURCE_NAME VARCHAR2(30) NOT NULL,
            SERIES_ID VARCHAR2(100) NOT NULL,
            RAW_PATH VARCHAR2(1000) NOT NULL,
            INGEST_DATE DATE,
            FILE_SHA256 VARCHAR2(64) NOT NULL,
            FILE_SIZE_BYTES NUMBER NOT NULL,
            RAW_JSON CLOB NOT NULL,
            LOADED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
            CONSTRAINT UK_STG_RAW_PATH UNIQUE (RAW_PATH)
        )
    """,
    "STG_OBSERVATION": """
        CREATE TABLE STG_OBSERVATION (
            STG_OBSERVATION_ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            RAW_FILE_ID NUMBER,
            SOURCE_NAME VARCHAR2(30) NOT NULL,
            SERIES_ID VARCHAR2(100) NOT NULL,
            ENTITY_CODE VARCHAR2(30) NOT NULL,
            OBSERVATION_DATE DATE NOT NULL,
            OBSERVATION_VALUE NUMBER(28,10),
            REALTIME_START DATE,
            REALTIME_END DATE,
            LOADED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
            CONSTRAINT FK_STG_OBS_RAW FOREIGN KEY (RAW_FILE_ID)
                REFERENCES STG_RAW_FILE(RAW_FILE_ID)
        )
    """,
    "ODS_OBSERVATION": """
        CREATE TABLE ODS_OBSERVATION (
            ODS_OBSERVATION_ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            SOURCE_NAME VARCHAR2(30) NOT NULL,
            SERIES_ID VARCHAR2(100) NOT NULL,
            ENTITY_CODE VARCHAR2(30) NOT NULL,
            OBSERVATION_DATE DATE NOT NULL,
            OBSERVATION_VALUE NUMBER(28,10),
            REALTIME_START DATE,
            REALTIME_END DATE,
            SOURCE_RAW_FILE_ID NUMBER,
            CREATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
            UPDATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
            CONSTRAINT UK_ODS_OBS UNIQUE (
                SOURCE_NAME, SERIES_ID, ENTITY_CODE,
                OBSERVATION_DATE, REALTIME_START
            )
        )
    """,
    "CORE_SOURCE": """
        CREATE TABLE CORE_SOURCE (
            SOURCE_KEY NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            SOURCE_NAME VARCHAR2(30) NOT NULL UNIQUE,
            SOURCE_DESCRIPTION VARCHAR2(500),
            CREATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL
        )
    """,
    "CORE_INDICATOR": """
        CREATE TABLE CORE_INDICATOR (
            INDICATOR_KEY NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            SOURCE_NAME VARCHAR2(30) NOT NULL,
            SERIES_ID VARCHAR2(100) NOT NULL,
            INDICATOR_NAME VARCHAR2(300),
            FREQUENCY VARCHAR2(30),
            UNIT_NAME VARCHAR2(100),
            CREATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
            CONSTRAINT UK_CORE_INDICATOR UNIQUE (SOURCE_NAME, SERIES_ID)
        )
    """,
    "CORE_ENTITY": """
        CREATE TABLE CORE_ENTITY (
            ENTITY_KEY NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            ENTITY_CODE VARCHAR2(30) NOT NULL UNIQUE,
            ENTITY_NAME VARCHAR2(200),
            CREATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL
        )
    """,
    "DWH_DIM_DATE": """
        CREATE TABLE DWH_DIM_DATE (
            DATE_KEY NUMBER(8) PRIMARY KEY,
            FULL_DATE DATE NOT NULL UNIQUE,
            CALENDAR_YEAR NUMBER(4) NOT NULL,
            CALENDAR_QUARTER NUMBER(1) NOT NULL,
            CALENDAR_MONTH NUMBER(2) NOT NULL,
            MONTH_NAME VARCHAR2(20) NOT NULL
        )
    """,
    "DWH_DIM_INDICATOR": """
        CREATE TABLE DWH_DIM_INDICATOR (
            INDICATOR_KEY NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            SOURCE_NAME VARCHAR2(30) NOT NULL,
            SERIES_ID VARCHAR2(100) NOT NULL,
            INDICATOR_NAME VARCHAR2(300),
            UNIT_NAME VARCHAR2(100),
            CONSTRAINT UK_DWH_INDICATOR UNIQUE (SOURCE_NAME, SERIES_ID)
        )
    """,
    "DWH_DIM_ENTITY": """
        CREATE TABLE DWH_DIM_ENTITY (
            ENTITY_KEY NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            ENTITY_CODE VARCHAR2(30) NOT NULL UNIQUE,
            ENTITY_NAME VARCHAR2(200)
        )
    """,
    "DWH_FACT_ECONOMIC_OBS": """
        CREATE TABLE DWH_FACT_ECONOMIC_OBS (
            FACT_ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            DATE_KEY NUMBER(8) NOT NULL,
            INDICATOR_KEY NUMBER NOT NULL,
            ENTITY_KEY NUMBER NOT NULL,
            OBSERVATION_VALUE NUMBER(28,10),
            REALTIME_START DATE,
            REALTIME_END DATE,
            SOURCE_NAME VARCHAR2(30) NOT NULL,
            CREATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
            CONSTRAINT FK_FACT_DATE FOREIGN KEY (DATE_KEY)
                REFERENCES DWH_DIM_DATE(DATE_KEY),
            CONSTRAINT FK_FACT_IND FOREIGN KEY (INDICATOR_KEY)
                REFERENCES DWH_DIM_INDICATOR(INDICATOR_KEY),
            CONSTRAINT FK_FACT_ENTITY FOREIGN KEY (ENTITY_KEY)
                REFERENCES DWH_DIM_ENTITY(ENTITY_KEY)
        )
    """,
    "ETL_AUDIT_LOG": """
        CREATE TABLE ETL_AUDIT_LOG (
            AUDIT_ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            PIPELINE_NAME VARCHAR2(200) NOT NULL,
            STEP_NAME VARCHAR2(200) NOT NULL,
            SOURCE_NAME VARCHAR2(30),
            STATUS VARCHAR2(20) NOT NULL,
            ROWS_PROCESSED NUMBER DEFAULT 0,
            ERROR_MESSAGE VARCHAR2(4000),
            STARTED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
            COMPLETED_AT TIMESTAMP
        )
    """,
    "ETL_REJECTED_RECORDS": """
        CREATE TABLE ETL_REJECTED_RECORDS (
            REJECT_ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            SOURCE_NAME VARCHAR2(30),
            SERIES_ID VARCHAR2(100),
            RAW_RECORD CLOB,
            REJECTION_REASON VARCHAR2(2000),
            REJECTED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL
        )
    """,
}

INDEXES = {
    "IX_STG_OBS_SERIES_DATE": "CREATE INDEX IX_STG_OBS_SERIES_DATE ON STG_OBSERVATION (SERIES_ID, OBSERVATION_DATE)",
    "IX_ODS_OBS_SERIES_DATE": "CREATE INDEX IX_ODS_OBS_SERIES_DATE ON ODS_OBSERVATION (SERIES_ID, OBSERVATION_DATE)",
    "IX_FACT_DATE": "CREATE INDEX IX_FACT_DATE ON DWH_FACT_ECONOMIC_OBS (DATE_KEY)",
    "IX_FACT_INDICATOR": "CREATE INDEX IX_FACT_INDICATOR ON DWH_FACT_ECONOMIC_OBS (INDICATOR_KEY)",
}


def main():
    with oracle_connection() as connection:
        with connection.cursor() as cursor:
            for table_name, ddl in TABLES.items():
                cursor.execute(
                    "SELECT COUNT(*) FROM user_tables WHERE table_name = :name",
                    {"name": table_name},
                )
                exists = cursor.fetchone()[0]

                if not exists:
                    cursor.execute(ddl)
                    logger.info("Created table %s", table_name)
                else:
                    logger.info("Already exists: %s", table_name)

            for index_name, ddl in INDEXES.items():
                cursor.execute(
                    "SELECT COUNT(*) FROM user_indexes WHERE index_name = :name",
                    {"name": index_name},
                )
                if cursor.fetchone()[0] == 0:
                    cursor.execute(ddl)
                    logger.info("Created index %s", index_name)

        connection.commit()

    print("\nWAREHOUSE INITIALIZATION SUCCESSFUL")
    print("Created or verified all warehouse tables and indexes.")


if __name__ == "__main__":
    main()
