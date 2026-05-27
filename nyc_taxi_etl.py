"""
NYC Taxi Data Pipeline — Airflow DAG
Ingests monthly NYC TLC trip data, transforms it with SQL,
and loads clean partitioned Parquet files to AWS S3.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.utils.dates import days_ago

import logging
import os

logger = logging.getLogger(__name__)

# ── Default args ──────────────────────────────────────────────────────────────
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="nyc_taxi_etl_pipeline",
    default_args=default_args,
    description="Monthly ETL pipeline for NYC Yellow Taxi trip data",
    schedule_interval="0 6 1 * *",          # 1st of every month at 06:00 UTC
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["nyc-taxi", "etl", "s3", "production"],
) as dag:

    # ── Task 1: Health check ──────────────────────────────────────────────────
    health_check = BashOperator(
        task_id="health_check",
        bash_command="echo 'Pipeline starting — {{ ds }}' && python -c 'import pandas, pyarrow, duckdb; print(\"Dependencies OK\")'",
    )

    # ── Task 2: Download raw data ─────────────────────────────────────────────
    def download_raw_data(**context):
        """Download monthly Parquet file from NYC TLC open data."""
        import requests, pathlib

        year  = context["data_interval_start"].year
        month = context["data_interval_start"].month
        url   = (
            f"https://d37ci6vzurychx.cloudfront.net/trip-data/"
            f"yellow_tripdata_{year}-{month:02d}.parquet"
        )

        local_path = f"/tmp/yellow_tripdata_{year}-{month:02d}.parquet"
        logger.info("Downloading %s → %s", url, local_path)

        with requests.get(url, stream=True, timeout=120) as r:
            r.raise_for_status()
            with open(local_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=8192):
                    f.write(chunk)

        context["ti"].xcom_push(key="raw_file", value=local_path)
        logger.info("Download complete: %s", local_path)

    ingest_raw = PythonOperator(
        task_id="ingest_raw_data",
        python_callable=download_raw_data,
    )

    # ── Task 3: Validate & profile ────────────────────────────────────────────
    def validate_and_profile(**context):
        """Run data quality checks and emit basic profile metrics."""
        import duckdb, json

        raw_file = context["ti"].xcom_pull(key="raw_file", task_ids="ingest_raw_data")
        con = duckdb.connect()

        profile = con.execute(f"""
            SELECT
                COUNT(*)                                  AS total_rows,
                COUNT(*) FILTER (WHERE fare_amount <= 0)  AS negative_fares,
                COUNT(*) FILTER (WHERE trip_distance = 0) AS zero_distance,
                COUNT(*) FILTER (WHERE tpep_pickup_datetime IS NULL) AS null_pickup,
                ROUND(AVG(fare_amount), 2)                AS avg_fare,
                ROUND(AVG(trip_distance), 2)              AS avg_distance
            FROM read_parquet('{raw_file}')
        """).fetchdf().to_dict(orient="records")[0]

        logger.info("Profile: %s", json.dumps(profile, indent=2))

        # Quality gate
        null_pct = profile["null_pickup"] / profile["total_rows"]
        if null_pct > 0.01:
            raise ValueError(f"NULL pickup rate too high: {null_pct:.2%}")

        context["ti"].xcom_push(key="profile", value=profile)

    validate = PythonOperator(
        task_id="validate_and_profile",
        python_callable=validate_and_profile,
    )

    # ── Task 4: Transform ─────────────────────────────────────────────────────
    def transform_data(**context):
        """Apply business logic and clean the raw dataset."""
        import duckdb, pathlib

        raw_file   = context["ti"].xcom_pull(key="raw_file",  task_ids="ingest_raw_data")
        year       = context["data_interval_start"].year
        month      = context["data_interval_start"].month
        output_dir = f"/tmp/transformed_{year}_{month:02d}"
        pathlib.Path(output_dir).mkdir(parents=True, exist_ok=True)

        sql_path = "/opt/airflow/sql/transform_trips.sql"
        with open(sql_path) as f:
            transform_sql = f.read()

        con = duckdb.connect()
        con.execute(f"CREATE VIEW raw_trips AS SELECT * FROM read_parquet('{raw_file}')")

        # Run transformation SQL and write partitioned Parquet
        output_file = f"{output_dir}/trips.parquet"
        con.execute(f"""
            COPY ({transform_sql}) TO '{output_file}'
            (FORMAT PARQUET, COMPRESSION SNAPPY)
        """)

        logger.info("Transformed data written to %s", output_file)
        context["ti"].xcom_push(key="transformed_file", value=output_file)
        context["ti"].xcom_push(key="partition", value=f"year={year}/month={month:02d}")

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    # ── Task 5: Load to S3 ────────────────────────────────────────────────────
    def load_to_s3(**context):
        """Upload transformed Parquet to S3 with Hive-style partitioning."""
        transformed_file = context["ti"].xcom_pull(key="transformed_file", task_ids="transform_data")
        partition        = context["ti"].xcom_pull(key="partition",         task_ids="transform_data")

        bucket  = os.environ["S3_BUCKET"]
        s3_key  = f"nyc-taxi/yellow/{partition}/trips.parquet"

        hook = S3Hook(aws_conn_id="aws_default")
        hook.load_file(
            filename=transformed_file,
            key=s3_key,
            bucket_name=bucket,
            replace=True,
        )
        logger.info("Uploaded → s3://%s/%s", bucket, s3_key)

    load_s3 = PythonOperator(
        task_id="load_to_s3",
        python_callable=load_to_s3,
    )

    # ── Task 6: Notify success ────────────────────────────────────────────────
    notify = BashOperator(
        task_id="notify_success",
        bash_command="echo '✅ Pipeline complete for {{ ds }} — partition loaded to S3'",
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    health_check >> ingest_raw >> validate >> transform >> load_s3 >> notify
