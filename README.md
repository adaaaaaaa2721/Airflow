# NASA APOD Reproducible ETL (Airflow + DVC + Postgres)

This project is a Docker-free capstone that wires together **Airflow**, **Postgres**, **DVC**, **Git**, and **Astronomer-ready** assets to build a reproducible Extract-Transform-Load (ETL) workflow for the NASA Astronomy Picture of the Day (APOD) API.  
Every DAG run fetches the latest APOD payload, cleans it, stores it both in Postgres and on disk, versions the artifact with DVC, and commits the lineage metadata to Git.

> NOTE: You can run this locally with a bare-metal Airflow install, point it at an existing Postgres instance, and later ship the exact same DAG to Astronomer for hosted orchestration; no Docker compose is required for local development.

---

## Repository layout

```
.
|-- airflow/dags/apod_etl_dag.py   # The Airflow DAG implementing the five pipeline steps
|-- data/                          # Working directory for persisted CSV artifacts (git-tracked via DVC)
|-- requirements.txt               # Python dependencies for Airflow workers/scheduler
|-- scripts/bootstrap_apod_table.sql  # Helper SQL to create the target Postgres table
`-- README.md
```

---

## Pipeline stages (Airflow DAG)

| Stage | Task ID | What happens |
| ----- | ------- | ------------- |
| Extract | `extract_apod` | Calls `https://api.nasa.gov/planetary/apod` with your API key and captures the JSON payload. |
| Transform | `transform_apod` | Reduces the payload to `date`, `title`, `url`, `explanation`, `service_version`, `hdurl`, and stamps an `ingested_at` timestamp using Pandas. |
| Load | `load_targets` | 1) Upserts the record into Postgres (table `public.apod_daily` by default). 2) Appends the record to `data/apod_data.csv`, creating the folder/file if necessary. |
| Data Versioning | `dvc_track_artifact` | Runs `dvc add data/apod_data.csv` so the CSV and its hash metadata (`apod_data.csv.dvc`) stay in sync with the DVC cache. |
| Code/Data Linking | `git_commit_dvc_metadata` | Stages the `.dvc` file and commits it with a run-specific message so code history points to the exact dataset version. |

All tasks run sequentially to keep lineage simple and deterministic.

---

## Prerequisites

1. **Python 3.10+** (recommended to manage via `pyenv` or `conda`).
2. **Airflow** (installed from `requirements.txt`).
3. **Operational Postgres instance** reachable from the Airflow worker.
4. **Git** and **DVC** installed on the same host the DAG executes.
5. **NASA API key** (optional; falls back to `DEMO_KEY` with public rate limits).

> Tip: Astronomer projects typically rely on Docker, but Astronomer deployments (including Astro Hosted/Software) can import this DAG directly because it only requires Python dependencies listed in `requirements.txt`. The DAG avoids any Docker-specific paths, so local + hosted environments stay consistent.

---

## Local setup (no Docker)

1. **Clone & prepare the repo**
   ```bash
   git clone <your-fork-url> apod-mlops
   cd apod-mlops
   python -m venv .venv
   source .venv/bin/activate  # (or .venv\Scripts\Activate.ps1 on Windows)
   pip install --upgrade pip
   pip install -r requirements.txt
   ```

2. **Initialize DVC**
   ```bash
   dvc init
   git add .dvc .gitignore
   git commit -m "Initialize DVC"
   ```

3. **Configure Postgres**
   - Create a database and run `scripts/bootstrap_apod_table.sql`.
   - Create an Airflow connection named `apod_postgres` with either the UI or CLI:
     ```bash
     airflow connections add apod_postgres \
       --conn-uri 'postgresql+psycopg2://user:pass@host:5432/dbname'
     ```

4. **Set helpful environment variables** (optional)
   ```bash
   export APOD_API_KEY=<your-nasa-key>
   export APOD_PIPELINE_ROOT=$(pwd)
   export APOD_DATA_DIR=$(pwd)/data
   export APOD_CSV_PATH=$(pwd)/data/apod_data.csv
   ```

5. **Bootstrap Airflow metadata DB and scheduler/webserver**
   ```bash
   airflow db init
   airflow users create \
     --username admin --firstname Air --lastname Flow \
     --role Admin --email admin@example.com --password admin
   airflow scheduler   # in one shell
   airflow webserver   # in another
   ```

6. **Trigger the DAG**
   - Turn on `apod_etl_dag` from the UI, or run `airflow dags trigger apod_etl_dag`.

---

## Postgres details

- Default table name: `public.apod_daily`.
- Schema: see `scripts/bootstrap_apod_table.sql`.
- The DAG performs an `UPSERT` on `apod_date` so reruns remain idempotent.

---

## DVC & Git lifecycle

1. `load_targets` writes/updates `data/apod_data.csv`.
2. `dvc_track_artifact` runs `dvc add data/apod_data.csv`, generating `data/apod_data.csv.dvc`.
3. `git_commit_dvc_metadata` stages **only** the `.dvc` file and commits it with a message such as `[APOD DAG] Track data artifact for run manual__2024-05-01T06:00:00`.
4. Push your Git branch + `dvc push` (if you configured remote storage) as part of your release workflow.

This guarantees that anyone checking out the DAG plus the `.dvc` pointer can reproduce the CSV used for downstream ML experiments.

---

## Running on Astronomer (optional)

- Push this repo to GitHub and wire the project into an Astronomer Deployment.
- In the deployment's **Image** or **Runtime configuration**, include the dependencies from `requirements.txt`.
- Set the same environment variables (`APOD_*`) and connection (`apod_postgres`) via the Astronomer UI or environment settings.
- Because the DAG shell commands operate relative to `APOD_PIPELINE_ROOT`, they work whether Astronomer checks out the repo at `/usr/local/airflow` or another path.

---

## Troubleshooting & tips

- **Missing Postgres connection**: the DAG will fail fast; verify the connection name matches `APOD_POSTGRES_CONN_ID`.
- **DVC/Git not installed**: `dvc_track_artifact` or `git_commit_dvc_metadata` will raise an `AirflowException`; install the binaries on every worker node.
- **Windows paths**: Set `APOD_PIPELINE_ROOT` explicitly so that the DAG resolves `data/apod_data.csv` correctly when running under WSL or PowerShell.
- **Rate limiting**: replace `DEMO_KEY` with your personal key and consider caching results if you expect multiple daily DAG runs.
- **Astronomer sync**: when using Astro Hosted, add this repo as a deployment Git sync target; each commit automatically updates the DAG without Docker.

---

## Next steps / extensions

- Add data quality checks (e.g., ensure `media_type` is `image`) before loading.
- Send notifications or create a lineage artifact (OpenLineage) after successful Git commits.
- Schedule a nightly DVC push task to ensure the remote cache mirrors local artifacts.
- Add pytest-based unit tests for the extraction/transform helpers.
