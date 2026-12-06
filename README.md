# Chicago Traffic Crashes Data Engineering Pipeline

An end-to-end data engineering project that extracts traffic crash data from the City of Chicago Open Data API, processes it through a Bronze–Silver–Gold architecture, and stores the resulting datasets in Supabase Storage and PostgreSQL.

The pipeline is orchestrated with **Prefect 3** and deployed to **Prefect Cloud**, where it is configured to run automatically every weekday at 9:00 AM Ghana time.

## Table of Contents

- [Project Overview](#project-overview)
- [Objectives](#objectives)
- [Architecture](#architecture)
- [Data Pipeline Layers](#data-pipeline-layers)
- [Incremental Data Processing](#incremental-data-processing)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Database Design](#database-design)
- [Local Setup](#local-setup)
- [Running Tests and Quality Checks](#running-tests-and-quality-checks)
- [Cloud Deployment](#cloud-deployment)
- [Security and Configuration](#security-and-configuration)
- [Current Project Status](#current-project-status)
- [Future Improvements](#future-improvements)

## Project Overview

This project implements a cloud-based data engineering pipeline using the Chicago Traffic Crashes dataset from the City of Chicago Open Data Portal.

The objective is to build a reliable and reproducible workflow that retrieves source data, preserves raw records, validates and transforms the data, engineers analytical features, and loads processed datasets into a PostgreSQL database.

Beyond data processing, the project demonstrates practical implementation of:

- Incremental data ingestion.
- Data validation and quarantine management.
- Data lake-style storage using Bronze, Silver, and Gold layers.
- Workflow orchestration and retries with Prefect.
- Cloud object storage with Supabase Storage.
- PostgreSQL database integration.
- Automated testing and code quality checks.
- Cloud deployment and secure secret management.

**Data source:** [Chicago Traffic Crashes API](https://data.cityofchicago.org/resource/u6pd-qa9d.json)

Dataset identifier: `u6pd-qa9d`.

## Objectives

- Extract traffic crash records from a public API.
- Preserve raw API responses for traceability and reprocessing.
- Validate records and separate invalid data from accepted records.
- Develop structured datasets for downstream analytics and machine learning.
- Implement incremental processing to avoid repeatedly extracting the entire dataset.
- Store data reliably in cloud object storage and PostgreSQL.
- Orchestrate the pipeline with Prefect.
- Deploy the pipeline to a managed cloud execution environment.
- Establish automated tests and reproducible dependency management.

## Architecture

The pipeline follows a layered architecture in which each processing stage has a distinct responsibility.

```mermaid
flowchart TD
    A["Chicago Open Data API"] --> B["Extract"]
    B --> C["Bronze: Raw JSON"]
    C --> D["Silver: Validation and Transformation"]
    D --> E["Accepted Silver Records"]
    D --> F["Quarantine: Invalid Records"]
    E --> G["Gold: Feature Engineering"]
    E --> H["Supabase Storage"]
    F --> H
    G --> H
    E --> I["Supabase PostgreSQL"]
    G --> I
    J["Prefect Cloud"] -.-> B
    J -.-> D
    J -.-> G
    J -.-> I
```

Prefect orchestrates the workflow, while Supabase provides persistent object storage and PostgreSQL database services.

## Data Pipeline Layers

### 1. Bronze Layer — Raw Data

The Bronze layer preserves the original JSON records retrieved from the Chicago API.

Responsibilities:

- Retrieve records from the source API.
- Handle paginated API responses.
- Preserve the original source payload.
- Record ingestion metadata.
- Store raw data in date-partitioned folders.

Example storage structure:

```text
bronze/
└── ingest_date=YYYY-MM-DD/
    └── <uuid>.json
```

The purpose of this layer is to preserve source data so that downstream transformations can be repeated without necessarily querying the API again.

### 2. Silver Layer — Validated Data

The Silver layer converts raw records into structured, validated data.

Responsibilities:

- Validate required columns.
- Check data types and expected values.
- Apply data quality rules.
- Standardize records.
- Separate invalid records into quarantine.
- Store accepted and rejected records independently.

Examples of validation rules include:

- Required identifiers must be present.
- Age must fall within the accepted range of 0–120.
- Blood alcohol concentration values must not be negative.
- Required crash and person identifiers must be available.

Example storage structure:

```text
silver/
└── ingest_date=YYYY-MM-DD/
    └── <uuid>.json

quarantine/
└── ingest_date=YYYY-MM-DD/
    └── <uuid>.json
```

The quarantine layer preserves rejected records for inspection rather than silently discarding them.

### 3. Gold Layer — Analytical Features

The Gold layer produces a structured Parquet dataset for analytical and machine learning applications.

It uses Polars to transform validated Silver records into a traffic injury classification dataset.

The feature engineering process includes:

- Age and age groups.
- Person type.
- Safety equipment.
- Airbag deployment.
- Ejection information.
- Driver actions and vision.
- Physical condition.
- Blood alcohol concentration fields.
- Crash date and time features.
- Weekend indicators.
- Night-time indicators.
- Crash time periods.

The target variable, `serious_injury`, is derived from injury classification categories.

Fatal and incapacitating injuries are mapped to the positive class, while non-incapacitating, reported-not-evident, and no-indication categories are mapped to the negative class.

The resulting Gold dataset is stored in Parquet format.

Example:

```text
gold/
└── ingest_date=YYYY-MM-DD/
    └── traffic_injury_prediction.parquet
```

## Incremental Data Processing

The pipeline implements an incremental extraction strategy to reduce unnecessary API requests while accounting for updates to previously retrieved records.

The strategy uses a database watermark based on the latest stored Silver crash date.

| Scenario            | Extraction behaviour                         |
| ------------------- | -------------------------------------------- |
| First load          | Retrieves the most recent 30 days            |
| Subsequent runs     | Starts 3 days before the latest stored date  |
| Default end date    | Yesterday                                    |
| Historical backfill | Uses explicitly supplied start and end dates |

The three-day overlap is intentional. It allows the pipeline to capture source records that may have been updated after their initial ingestion.

The database uses upsert operations to update existing records instead of creating unnecessary duplicates.

This approach makes repeated ingestion more reliable and supports recovery after missed scheduled runs.

## Technology Stack

| Area                   | Technology            |
| ---------------------- | --------------------- |
| Programming language   | Python 3.14           |
| Dependency management  | uv                    |
| Data manipulation      | Pandas, NumPy, Polars |
| API integration        | HTTPX                 |
| Data storage formats   | JSON, Parquet         |
| Local database         | SQLite                |
| Cloud database         | Supabase PostgreSQL   |
| Cloud object storage   | Supabase Storage      |
| Database driver        | Psycopg               |
| Workflow orchestration | Prefect 3             |
| Cloud orchestration    | Prefect Cloud         |
| Testing                | Pytest                |
| Code quality           | Ruff                  |
| Version control        | Git and GitHub        |

## Repository Structure

```text
data-engineering-pipeline/
│
├── data/
│   ├── bronze/
│   ├── silver/
│   ├── quarantine/
│   ├── gold/
│   └── pipeline.sqlite3
│
├── src/
│   └── data_engineering_pipeline/
│       ├── config.py
│       ├── extract.py
│       ├── transform.py
│       ├── gold.py
│       ├── database.py
│       ├── storage.py
│       └── flow.py
│
├── tests/
│   ├── test_database.py
│   ├── test_extract.py
│   ├── test_transform.py
│   ├── test_flow.py
│   ├── test_flow_dependencies.py
│   ├── test_retries.py
│   ├── test_postgres_integration.py
│   ├── test_gold.py
│   └── test_live_storage_pipeline.py
│
├── docs/
│   └── plan.md
│
├── .gitignore
├── prefect.yaml
├── pyproject.toml
├── uv.lock
├── requirements.txt
└── README.md
```

### Important modules

| Module         | Responsibility                                                             |
| -------------- | -------------------------------------------------------------------------- |
| `config.py`    | Central configuration, environment variables, and Prefect Secret retrieval |
| `extract.py`   | API extraction and Bronze storage                                          |
| `transform.py` | Silver transformation, validation, and quarantine                          |
| `gold.py`      | Gold feature engineering and Parquet generation                            |
| `storage.py`   | Local and Supabase Storage operations                                      |
| `database.py`  | SQLite/PostgreSQL operations and database loading                          |
| `flow.py`      | Prefect tasks and end-to-end workflow orchestration                        |

## Database Design

The pipeline loads structured data into PostgreSQL.

Two principal database tables are maintained:

- `silver_traffic_people`: validated person-level traffic crash records.
- `gold_traffic_injury`: engineered features for traffic injury analysis.

The database layer supports:

- SQLite for local development.
- PostgreSQL for cloud execution.
- Table creation and schema handling.
- Record insertion and upsert operations.
- Transaction management.
- Rollback when database operations fail.
- Watermark retrieval for incremental processing.

## Local Setup

### Prerequisites

- Python 3.14 or compatible version.
- [uv](https://docs.astral.sh/uv/).
- Git.

### 1. Clone the repository

```bash
git clone https://github.com/michaelaboagye2527/machine-learning-data-engineering-pipeline.git

cd machine-learning-data-engineering-pipeline
```

### 2. Install dependencies

```bash
uv sync
```

This installs the project dependencies and development tools using the project's dependency configuration and lock file.

### 3. Configure environment variables

Create a local `.env` file in the project root.

For local development, configure the storage backend as:

```env
STORAGE_BACKEND=local
```

The pipeline can use SQLite locally by default.

Other optional configuration values include:

```env
CHICAGO_APP_TOKEN=
DATABASE_URL=
```

Do not commit your `.env` file or place actual credentials in the README.

### 4. Run the pipeline locally

The Prefect flow entrypoint is:

```text
src/data_engineering_pipeline/flow.py:traffic_crashes_pipeline
```

A local module execution can be started with:

```bash
uv run python -m data_engineering_pipeline.flow
```

Use the project's configured local environment when testing cloud services or PostgreSQL integrations.

## Running Tests and Quality Checks

The project includes unit tests, database integration tests, workflow tests, and an opt-in live cloud integration test.

Run the complete test suite:

```bash
uv run pytest -v
```

Run Ruff:

```bash
uv run ruff check .
```

The live integration test verifies the actual interaction between:

- Supabase Storage.
- Bronze ingestion.
- Silver transformation.
- Quarantine handling.
- Gold Parquet generation.
- PostgreSQL loading.

It is opt-in and requires the live integration configuration. It is intentionally skipped during ordinary local test runs when the storage backend is set to local.

The live end-to-end integration test has been executed successfully.

## Cloud Deployment

The pipeline is deployed using Prefect Cloud and a Prefect Managed work pool.

### Deployment configuration

| Setting         | Configuration                    |
| --------------- | -------------------------------- |
| Prefect flow    | `traffic_crashes_pipeline`       |
| Deployment      | `chicago-traffic-crashes-daily`  |
| Work pool       | `custom-managed-pool`            |
| Work pool type  | Prefect Managed                  |
| Runtime image   | `prefecthq/prefect:3-python3.14` |
| Compute profile | Small                            |
| Source control  | GitHub                           |
| Branch          | `main`                           |
| Cloud storage   | Supabase Storage                 |
| Database        | Supabase PostgreSQL              |

### Scheduled execution

The deployment is configured to execute:

**Every Monday to Friday at 9:00 AM Africa/Accra time.**

Cron expression:

```text
0 9 * * 1-5
```

### Deployment command

```bash
uv run prefect deploy \
  --name chicago-traffic-crashes-daily \
  --pool custom-managed-pool \
  --cron "0 9 * * 1-5" \
  --timezone Africa/Accra \
  --no-prompt
```

### Trigger a manual run

```bash
uv run prefect deployment run chicago-traffic-crashes-pipeline/chicago-traffic-crashes-daily
```

Prefect Cloud provides flow run statuses, task execution details, and logs for monitoring pipeline operations.

### Cloud dependency installation

The deployment clones the GitHub repository and installs dependencies from `requirements.txt`.

The requirements file is exported from the project's lock file without including the project itself:

```bash
uv export --no-dev --no-emit-project --format requirements-txt --output-file requirements.txt
```

The project package is installed separately during deployment.

## Security and Configuration

Sensitive configuration is managed outside the source code.

The project uses:

- Local `.env` configuration for development.
- Prefect Secret blocks for cloud credentials.
- Environment variables for runtime configuration.
- `.gitignore` rules to exclude local secrets.

The following Prefect Secret blocks are configured:

| Environment variable  | Prefect Secret block           |
| --------------------- | ------------------------------ |
| `DATABASE_URL`        | `pipeline-database-url`        |
| `CHICAGO_APP_TOKEN`   | `pipeline-chicago-app-token`   |
| `SUPABASE_URL`        | `pipeline-supabase-url`        |
| `SUPABASE_SECRET_KEY` | `pipeline-supabase-secret-key` |

The cloud deployment enables runtime secret retrieval through:

```env
PREFECT_LOAD_SECRETS=true
```

Actual credentials must never be committed to GitHub, embedded in deployment configuration, or printed in application logs.

## Current Project Status

The following milestones have been implemented and verified.

- [x] Chicago Open Data API integration.
- [x] Paginated data extraction.
- [x] Bronze raw data storage.
- [x] Silver data transformation and validation.
- [x] Quarantine handling for invalid records.
- [x] Gold feature engineering with Polars.
- [x] Parquet dataset generation.
- [x] Incremental extraction and watermark logic.
- [x] SQLite and PostgreSQL database support.
- [x] Supabase Storage integration.
- [x] Supabase PostgreSQL integration.
- [x] Prefect workflow orchestration.
- [x] Automated unit and integration tests.
- [x] Ruff code quality checks.
- [x] Reproducible dependency management with uv.
- [x] Prefect Cloud deployment.
- [x] Prefect Secret block configuration.
- [x] Weekday 9:00 AM Ghana-time schedule configuration.
- [x] Successful cloud execution of all six pipeline stages.
- [x] Successful population of the Supabase Storage bucket.

**Cloud execution has been verified end to end:** the pipeline successfully extracted data, populated the Bronze, Silver, Quarantine, and Gold storage layers, and loaded the database.

## Future Improvements

Although the pipeline has completed a successful cloud execution, further improvements can strengthen its operational reliability.

- Add automated failure notifications.
- Improve structured logging and run-level metrics.
- Monitor database row counts and data freshness.
- Verify idempotency across repeated scheduled runs.
- Add automated deployment checks through GitHub Actions.
- Introduce pull-request-based release management.
- Add data quality reporting and monitoring.
- Develop analytical dashboards using the Gold dataset.
- Explore downstream machine learning applications for traffic injury prediction.

---

## Author

**Project:** Chicago Traffic Crashes Data Engineering Pipeline
**Author:** Michael O. Aboagye
**GitHub:** [michaelaboagye2527](https://github.com/michaelaboagye2527)
**Repository:** [Machine Learning Data Engineering Pipeline](https://github.com/michaelaboagye2527/machine-learning-data-engineering-pipeline)

**Project focus:** Data Engineering | Python | ETL | Prefect | Supabase | PostgreSQL | Data Quality | Cloud Orchestration

