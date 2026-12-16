from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator


PROJECT_DIR = "/opt/oracle-eng-project"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="oracle_economic_data_platform",
    description="FRED and World Bank Oracle Economic Data Platform",
    default_args=default_args,
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 12, 10, tz="Asia/Karachi"),
    catchup=False,
    max_active_runs=1,
    tags=["oracle", "fred", "world-bank", "data-engineering"],
) as dag:
    ingest_fred = BashOperator(
        task_id="ingest_fred",
        bash_command=(
            "python -m src.ingestion.run_fetch "
            "--source fred "
            "--series UNRATE "
            "--entity US"
        ),
        cwd=PROJECT_DIR,
    )

    ingest_wb_gdp = BashOperator(
        task_id="ingest_world_bank_gdp",
        bash_command=(
            "python -m src.ingestion.run_fetch "
            "--source world_bank "
            "--series NY.GDP.MKTP.CD "
            "--entity PAK "
            "--start-year 2010 "
            "--end-year 2024"
        ),
        cwd=PROJECT_DIR,
    )

    ingest_wb_inflation = BashOperator(
        task_id="ingest_world_bank_inflation",
        bash_command=(
            "python -m src.ingestion.run_fetch "
            "--source world_bank "
            "--series FP.CPI.TOTL.ZG "
            "--entity PAK "
            "--start-year 2010 "
            "--end-year 2024"
        ),
        cwd=PROJECT_DIR,
    )

    ingest_wb_unemployment = BashOperator(
        task_id="ingest_world_bank_unemployment",
        bash_command=(
            "python -m src.ingestion.run_fetch "
            "--source world_bank "
            "--series SL.UEM.TOTL.ZS "
            "--entity PAK "
            "--start-year 2010 "
            "--end-year 2024"
        ),
        cwd=PROJECT_DIR,
    )

    ingest_wb_population = BashOperator(
        task_id="ingest_world_bank_population",
        bash_command=(
            "python -m src.ingestion.run_fetch "
            "--source world_bank "
            "--series SP.POP.TOTL "
            "--entity PAK "
            "--start-year 2010 "
            "--end-year 2024"
        ),
        cwd=PROJECT_DIR,
    )

    transform = BashOperator(
        task_id="transform_oracle_data",
        bash_command="python -m src.database.transform",
        cwd=PROJECT_DIR,
    )

    quality = BashOperator(
        task_id="run_data_quality",
        bash_command="python -m src.database.run_quality",
        cwd=PROJECT_DIR,
    )

    (
        [
            ingest_fred,
            ingest_wb_gdp,
            ingest_wb_inflation,
            ingest_wb_unemployment,
            ingest_wb_population,
        ]
        >> transform
        >> quality
    )
