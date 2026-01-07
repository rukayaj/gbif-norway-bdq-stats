import hashlib
import io
import logging
import os
import tempfile
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

import boto3
import pandas as pd
import requests
import yaml
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text
from elasticsearch import Elasticsearch, helpers


DATASET_CONFIG = Path("/opt/airflow/config/datasets.yaml")
S3_ENDPOINT = os.environ.get("AIRFLOW_VAR_S3_ENDPOINT", "http://minio:9000")
RAW_BUCKET = os.environ.get("AIRFLOW_VAR_S3_BUCKET_RAW", "raw")
PROCESSED_BUCKET = os.environ.get("AIRFLOW_VAR_S3_BUCKET_PROCESSED", "processed")
DATABASE_URL = os.environ.get("DATABASE_URL")
ELASTICSEARCH_HOST = os.environ.get("ELASTICSEARCH_HOST", "http://elasticsearch:9200")
SPARK_JAR_PATH = "/opt/airflow/spark-jars/mini-gbif-spark.jar"


def load_dataset_config() -> List[Dict[str, Any]]:
    with DATASET_CONFIG.open("r", encoding="utf-8") as stream:
        data = yaml.safe_load(stream)
    return data.get("datasets", [])


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
    )


def _dwca_download_url(raw_url: str) -> str:
    if "archive.do" in raw_url:
        return raw_url
    return raw_url.replace("/resource?", "/archive.do?")


def fetch_dataset(**context):
    dataset = context["params"]["dataset"]
    dataset_key = dataset["dataset_key"]
    ingest_date = context["ds"]
    run_id = context["ts_nodash"]
    dwca_url = _dwca_download_url(dataset["dwca_url"])

    logging.info("Downloading DwC-A for %s from %s", dataset_key, dwca_url)
    response = requests.get(dwca_url, timeout=120)
    response.raise_for_status()

    with tempfile.TemporaryDirectory() as tmp_dir:
        archive_path = Path(tmp_dir) / "archive.zip"
        archive_path.write_bytes(response.content)

        with zipfile.ZipFile(archive_path, "r") as archive:
            member = next((m for m in archive.namelist() if m.endswith("occurrence.txt")), None)
            if member is None:
                raise ValueError("occurrence.txt not present in archive")
            occurrence_bytes = archive.read(member)

    checksum = hashlib.sha256(occurrence_bytes).hexdigest()
    s3_key = f"datasetKey={dataset_key}/ingestDate={ingest_date}/occurrence.txt"
    s3_uri = f"s3a://{RAW_BUCKET}/{s3_key}"
    client = get_s3_client()
    client.put_object(Bucket=RAW_BUCKET, Key=s3_key, Body=occurrence_bytes)

    logging.info("Uploaded %s (%s bytes) to %s", dataset_key, len(occurrence_bytes), s3_uri)

    return {
        "dataset_key": dataset_key,
        "dataset_label": dataset.get("label", dataset_key),
        "ingest_date": ingest_date,
        "run_id": run_id,
        "raw_key": s3_key,
        "raw_uri": s3_uri,
        "raw_checksum": checksum,
    }


def load_processed_into_postgres(**context):
    dataset = context["params"]["dataset"]
    dataset_key = dataset["dataset_key"]
    ti = context["ti"]
    fetch_metadata = ti.xcom_pull(task_ids=f"fetch_{context['params']['task_suffix']}")
    run_id = context["ts_nodash"]
    processed_prefix = f"s3://{PROCESSED_BUCKET}/datasetKey={dataset_key}/run_id={run_id}"
    storage_options = {
        "key": os.environ.get("AWS_ACCESS_KEY_ID"),
        "secret": os.environ.get("AWS_SECRET_ACCESS_KEY"),
        "client_kwargs": {"endpoint_url": S3_ENDPOINT},
    }

    valid_path = f"{processed_prefix}/valid"
    invalid_path = f"{processed_prefix}/invalid"

    df_valid = pd.read_parquet(valid_path, storage_options=storage_options)
    try:
        df_invalid = pd.read_parquet(invalid_path, storage_options=storage_options)
        invalid_count = len(df_invalid)
    except Exception:
        invalid_count = 0

    valid_count = len(df_valid)
    df_valid["event_date"] = pd.to_datetime(df_valid["event_date"]).dt.date
    columns_to_keep = [
        "gbif_id",
        "dataset_key",
        "scientific_name",
        "country_code",
        "basis_of_record",
        "decimal_latitude",
        "decimal_longitude",
        "event_date",
        "event_year",
        "lat_bucket",
        "lon_bucket",
        "taxon_key_hash",
        "run_id",
    ]
    df_valid = df_valid[columns_to_keep]
    df_valid["ingest_run_id"] = None  # placeholder until we persist run metadata

    engine = create_engine(DATABASE_URL)
    with engine.begin() as conn:
        result = conn.execute(
            text(
                """
                INSERT INTO ingest.ingest_run (
                    dataset_key,
                    dataset_label,
                    run_id,
                    ingest_date,
                    raw_object_key,
                    raw_checksum,
                    valid_count,
                    invalid_count
                )
                VALUES (:dataset_key::uuid, :dataset_label, :run_id, :ingest_date::date,
                        :raw_key, :raw_checksum, :valid_count, :invalid_count)
                ON CONFLICT (dataset_key, run_id) DO UPDATE
                    SET valid_count = EXCLUDED.valid_count,
                        invalid_count = EXCLUDED.invalid_count,
                        raw_checksum = EXCLUDED.raw_checksum,
                        updated_at = now()
                RETURNING id
                """
            ),
            {
                "dataset_key": dataset_key,
                "dataset_label": dataset.get("label", dataset_key),
                "run_id": run_id,
                "ingest_date": fetch_metadata["ingest_date"],
                "raw_key": fetch_metadata["raw_key"],
                "raw_checksum": fetch_metadata["raw_checksum"],
                "valid_count": valid_count,
                "invalid_count": invalid_count,
            },
        )
        run_db_id = result.scalar_one()
        conn.execute(
            text("DELETE FROM ingest.occurrence_valid WHERE ingest_run_id = :run_id"),
            {"run_id": run_db_id},
        )
        df_valid["ingest_run_id"] = run_db_id
        df_valid.to_sql(
            "occurrence_valid",
            con=conn,
            schema="ingest",
            if_exists="append",
            index=False,
            method="multi",
            chunksize=500,
        )

    return {"run_db_id": run_db_id, "valid_count": valid_count, "invalid_count": invalid_count}


def index_into_elasticsearch(**context):
    dataset = context["params"]["dataset"]
    dataset_key = dataset["dataset_key"]
    ti = context["ti"]
    load_metadata = ti.xcom_pull(task_ids=f"load_postgres_{context['params']['task_suffix']}")
    run_db_id = load_metadata["run_db_id"]
    engine = create_engine(DATABASE_URL)
    with engine.begin() as conn:
        df = pd.read_sql(
            text(
                """
                SELECT gbif_id, dataset_key, scientific_name, country_code,
                       basis_of_record, decimal_latitude, decimal_longitude,
                       event_year, event_date, lat_bucket, lon_bucket, taxon_key_hash,
                       run_id
                FROM ingest.occurrence_valid
                WHERE ingest_run_id = :run_id
                """
            ),
            conn,
            params={"run_id": run_db_id},
        )

    if df.empty:
        logging.info("No records to index for dataset %s", dataset_key)
        return

    es = Elasticsearch(ELASTICSEARCH_HOST)
    index_name = "occurrence"

    if not es.indices.exists(index=index_name):
        es.indices.create(
            index=index_name,
            mappings={
                "properties": {
                    "gbif_id": {"type": "keyword"},
                    "dataset_key": {"type": "keyword"},
                    "scientific_name": {"type": "text"},
                    "country_code": {"type": "keyword"},
                    "basis_of_record": {"type": "keyword"},
                    "event_year": {"type": "integer"},
                    "event_date": {"type": "date"},
                    "lat_bucket": {"type": "integer"},
                    "lon_bucket": {"type": "integer"},
                    "taxon_key_hash": {"type": "keyword"},
                    "run_id": {"type": "keyword"},
                    "location": {"type": "geo_point"},
                }
            },
        )

    def build_doc(row):
        doc = {
            "gbif_id": row["gbif_id"],
            "dataset_key": row["dataset_key"],
            "scientific_name": row["scientific_name"],
            "country_code": row["country_code"],
            "basis_of_record": row["basis_of_record"],
            "event_year": int(row["event_year"]) if pd.notnull(row["event_year"]) else None,
            "event_date": row["event_date"].isoformat() if pd.notnull(row["event_date"]) else None,
            "lat_bucket": int(row["lat_bucket"]) if pd.notnull(row["lat_bucket"]) else None,
            "lon_bucket": int(row["lon_bucket"]) if pd.notnull(row["lon_bucket"]) else None,
            "taxon_key_hash": row["taxon_key_hash"],
            "run_id": row["run_id"],
        }
        if pd.notnull(row["decimal_latitude"]) and pd.notnull(row["decimal_longitude"]):
            doc["location"] = {
                "lat": float(row["decimal_latitude"]),
                "lon": float(row["decimal_longitude"]),
            }
        return doc

    actions = (
        {
            "_index": index_name,
            "_id": f"{row.gbif_id}_{row.dataset_key}",
            "_source": build_doc(row),
        }
        for row in df.itertuples()
    )

    helpers.bulk(es, actions, request_timeout=120)


default_args = {
    "owner": "gbif-mini-pipeline",
    "start_date": datetime(2024, 1, 1),
    "retries": 0,
}

datasets = load_dataset_config()

with DAG(
    dag_id="mini_gbif_ingest",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:
    for dataset in datasets:
        dataset_key = dataset["dataset_key"]
        task_suffix = dataset_key.replace("-", "_")
        fetch = PythonOperator(
            task_id=f"fetch_{task_suffix}",
            python_callable=fetch_dataset,
            params={"dataset": dataset},
        )

        spark = BashOperator(
            task_id=f"spark_transform_{dataset_key}",
            bash_command=f"""
            set -euo pipefail
            ls {SPARK_JAR_PATH}
            $SPARK_HOME/bin/spark-submit \
                --master local[*] \
                --conf spark.hadoop.fs.s3a.access.key=$AWS_ACCESS_KEY_ID \
                --conf spark.hadoop.fs.s3a.secret.key=$AWS_SECRET_ACCESS_KEY \
                --conf spark.hadoop.fs.s3a.endpoint={S3_ENDPOINT} \
                --conf spark.hadoop.fs.s3a.path.style.access=true \
                --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
                --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
                --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
                {SPARK_JAR_PATH} \
                --dataset-id={dataset_key} \
                --input={{{{ ti.xcom_pull(task_ids='fetch_{task_suffix}')['raw_uri'] }}}} \
                --output-valid=s3a://{PROCESSED_BUCKET}/datasetKey={dataset_key}/run_id={{{{ ts_nodash }}}}/valid \
                --output-invalid=s3a://{PROCESSED_BUCKET}/datasetKey={dataset_key}/run_id={{{{ ts_nodash }}}}/invalid \
                --stats-output=s3a://{PROCESSED_BUCKET}/datasetKey={dataset_key}/run_id={{{{ ts_nodash }}}}/stats \
                --run-id={{{{ ts_nodash }}}}
            """,
        )

        load_postgres = PythonOperator(
            task_id=f"load_postgres_{task_suffix}",
            python_callable=load_processed_into_postgres,
            params={"dataset": dataset, "task_suffix": task_suffix},
        )

        index_es = PythonOperator(
            task_id=f"index_elasticsearch_{task_suffix}",
            python_callable=index_into_elasticsearch,
            params={"dataset": dataset, "task_suffix": task_suffix},
        )

        fetch >> spark >> load_postgres >> index_es
