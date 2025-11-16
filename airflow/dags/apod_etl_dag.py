"""
Airflow DAG that ingests the NASA Astronomy Picture of the Day (APOD) feed,
cleans the payload, loads it into Postgres and a CSV artifact, and finally
tracks the artifact with DVC/Git for reproducibility.

The DAG is intentionally Docker-free so it can run inside a bare-metal Airflow
installation or an Astronomer deployment that already manages the runtime
environment.
"""
from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict

import pandas as pd
import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# ---- Runtime configuration -------------------------------------------------
NASA_API_URL = os.environ.get("APOD_API_URL", "https://api.nasa.gov/planetary/apod")
NASA_API_KEY = os.environ.get("APOD_API_KEY", "DEMO_KEY")
POSTGRES_CONN_ID = os.environ.get("APOD_POSTGRES_CONN_ID", "apod_postgres")
TABLE_NAME = os.environ.get("APOD_TABLE_NAME", "public.apod_daily")
REPO_ROOT = Path(
    os.environ.get("APOD_PIPELINE_ROOT", Path(__file__).resolve().parents[2])
).resolve()
DATA_DIR = Path(os.environ.get("APOD_DATA_DIR", REPO_ROOT / "data")).resolve()
CSV_PATH = Path(os.environ.get("APOD_CSV_PATH", DATA_DIR / "apod_data.csv")).resolve()
CSV_RELATIVE = Path(os.path.relpath(CSV_PATH, REPO_ROOT))
if CSV_RELATIVE.parts and CSV_RELATIVE.parts[0] == "..":
    raise ValueError(
        "APOD_CSV_PATH must live inside APOD_PIPELINE_ROOT for DVC tracking."
    )
CSV_DVC_PATH = CSV_RELATIVE.with_suffix(CSV_RELATIVE.suffix + ".dvc")

DEFAULT_ARGS = {
    "owner": "apod-mlops",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# ---- Helper utilities ------------------------------------------------------
def _ensure_data_dir() -> None:
    """Create the local data directory if it does not already exist."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)


def _run_command(command: list[str]) -> str:
    """
    Execute a shell command inside the repository root and return stdout.

    Raises:
        AirflowException: if the command exits with a failure code.
    """
    completed = subprocess.run(
        command,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise AirflowException(
            f"Command {' '.join(command)} failed with code {completed.returncode}:\n"
            f"{completed.stdout}\n{completed.stderr}"
        )
    return completed.stdout.strip()


# ---- Task callables --------------------------------------------------------
def extract_apod(**context: Any) -> Dict[str, Any]:
    """Pull the raw APOD payload from NASA's public API."""
    response = requests.get(
        NASA_API_URL,
        params={"api_key": NASA_API_KEY},
        timeout=30,
    )
    response.raise_for_status()
    payload = response.json()
    context["ti"].xcom_push(key="raw_payload", value=payload)
    return payload


def transform_apod(**context: Any) -> Dict[str, Any]:
    """Trim the NASA payload to the fields needed downstream."""
    payload = context["ti"].xcom_pull(key="raw_payload", task_ids="extract_apod")
    if not payload:
        raise AirflowException("No payload found in XCom for transform stage.")

    transformed = {
        "apod_date": payload.get("date"),
        "title": payload.get("title"),
        "media_url": payload.get("url"),
        "explanation": payload.get("explanation"),
        "service_version": payload.get("service_version"),
        "hdurl": payload.get("hdurl"),
        "ingested_at": datetime.utcnow().isoformat(),
    }
    df = pd.DataFrame([transformed])
    context["ti"].xcom_push(key="transformed_df", value=df.to_dict(orient="records")[0])
    return transformed


def load_targets(**context: Any) -> str:
    """Persist the transformed data into Postgres and CSV storage."""
    _ensure_data_dir()
    record = context["ti"].xcom_pull(
        key="transformed_df", task_ids="transform_apod"
    )
    if not record:
        raise AirflowException("Missing transformed record for load stage.")

    df = pd.DataFrame([record])
    file_exists = CSV_PATH.exists()
    df.to_csv(
        CSV_PATH,
        mode="a" if file_exists else "w",
        header=not file_exists,
        index=False,
    )

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    create_sql = f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            apod_date DATE PRIMARY KEY,
            title TEXT NOT NULL,
            media_url TEXT NOT NULL,
            explanation TEXT NOT NULL,
            service_version TEXT,
            hdurl TEXT,
            ingested_at TIMESTAMPTZ DEFAULT NOW()
        );
    """
    hook.run(create_sql)

    upsert_sql = f"""
        INSERT INTO {TABLE_NAME} (
            apod_date, title, media_url, explanation, service_version, hdurl, ingested_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (apod_date) DO UPDATE SET
            title = EXCLUDED.title,
            media_url = EXCLUDED.media_url,
            explanation = EXCLUDED.explanation,
            service_version = EXCLUDED.service_version,
            hdurl = EXCLUDED.hdurl,
            ingested_at = EXCLUDED.ingested_at;
    """
    hook.run(
        upsert_sql,
        parameters=[
            record["apod_date"],
            record["title"],
            record["media_url"],
            record["explanation"],
            record.get("service_version"),
            record.get("hdurl"),
            record.get("ingested_at"),
        ],
    )
    return f"Stored APOD for {record['apod_date']}"


def dvc_track(**context: Any) -> str:
    """Track the CSV artifact with DVC for full lineage."""
    relative_csv = CSV_RELATIVE.as_posix()
    _run_command(["dvc", "add", relative_csv])
    return f"DVC tracked {relative_csv}"


def git_commit_dvc(**context: Any) -> str:
    """Commit the updated DVC metadata file to Git."""
    target = CSV_DVC_PATH.as_posix()
    status = _run_command(["git", "status", "--porcelain", target])
    if not status:
        return f"No Git changes detected for {target}, skipping commit."

    run_id = context["dag_run"].run_id if context.get("dag_run") else "manual"
    _run_command(["git", "add", target])
    message = f"[APOD DAG] Track data artifact for run {run_id}"
    _run_command(["git", "commit", "-m", message])
    return f"Committed {target} to Git"


# ---- DAG definition --------------------------------------------------------
with DAG(
    dag_id="apod_etl_dag",
    default_args=DEFAULT_ARGS,
    description="NASA APOD ingestion with Postgres + DVC lineage",
    schedule_interval="0 6 * * *",
    catchup=False,
    start_date=datetime(2024, 1, 1),
    tags=["apod", "mlops", "astronomer"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract_apod",
        python_callable=extract_apod,
    )

    transform_task = PythonOperator(
        task_id="transform_apod",
        python_callable=transform_apod,
    )

    load_task = PythonOperator(
        task_id="load_targets",
        python_callable=load_targets,
    )

    dvc_task = PythonOperator(
        task_id="dvc_track_artifact",
        python_callable=dvc_track,
    )

    git_task = PythonOperator(
        task_id="git_commit_dvc_metadata",
        python_callable=git_commit_dvc,
    )

    extract_task >> transform_task >> load_task >> dvc_task >> git_task
