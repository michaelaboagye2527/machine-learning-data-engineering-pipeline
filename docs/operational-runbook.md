# Chicago Traffic Crashes Data Engineering Pipeline
## Operational Runbook

**Project:** Chicago Traffic Crashes Data Engineering Pipeline  
**Orchestration:** Prefect 3  
**Deployment:** `chicago-traffic-crashes-pipeline/chicago-traffic-crashes-daily`  
**Work Pool:** `custom-managed-pool`  
**Schedule:** Monday–Friday at 09:00 (Africa/Accra)  
**Database:** SQLite / PostgreSQL  
**Object Storage:** Local / Supabase Storage

---

## 1. Overview

This document provides operational procedures for deploying, executing, monitoring, troubleshooting, and maintaining the Chicago Traffic Crashes Data Engineering Pipeline.

The pipeline retrieves traffic crash person-level records from the Chicago Data Portal API, processes and validates the records, separates invalid records into quarantine, generates analytical datasets, and loads the processed data into a relational database.

The system supports:

- Incremental data ingestion.
- Historical data backfills.
- Data quality validation.
- Multi-layer data storage.
- Local and cloud object storage.
- SQLite and PostgreSQL database backends.
- Automated workflow orchestration.
- Failure notifications.

## 2. Technology Stack

| Component | Technology |
|---|---|
| Programming language | Python 3.14 |
| Dependency management | uv |
| Data manipulation | Pandas, Polars, NumPy |
| Workflow orchestration | Prefect 3 |
| Data source | Chicago Data Portal API |
| Data formats | Parquet, JSON |
| Storage layers | Bronze, Silver, Quarantine, Gold |
| Object storage | Local filesystem / Supabase Storage |
| Database | SQLite / PostgreSQL |
| Database driver | psycopg |
| Testing | Pytest |
| Code quality | Ruff |
| Version control | Git and GitHub |
| CI | GitHub Actions |
| Cloud orchestration | Prefect Cloud |

## 3. System Configuration

Configuration is centralized in:

`src/data_engineering_pipeline/config.py`

The application uses environment variables loaded through `python-dotenv`.

It supports two configuration sources:

1. Local environment variables, typically provided through `.env`.
2. Prefect Secret blocks when explicitly enabled.

### 3.1 Environment Variables

| Variable | Purpose | Default |
|---|---|---|
| `DATABASE_URL` | PostgreSQL connection string | SQLite database |
| `PREFECT_LOAD_SECRETS` | Enables Prefect Secret retrieval | `false` |
| `CHICAGO_APP_TOKEN` | Chicago Data Portal API token | None |
| `STORAGE_BACKEND` | Selects storage backend | `local` |
| `BRONZE_DIR` | Bronze storage directory | `data/bronze` |
| `SUPABASE_URL` | Supabase project URL | None |
| `SUPABASE_SECRET_KEY` | Supabase storage authentication | None |
| `SUPABASE_BUCKET` | Supabase storage bucket | `traffic-crash-data` |

### 3.2 Prefect Secret Blocks

The following Prefect Secret blocks are supported:

| Secret block | Environment variable |
|---|---|
| `pipeline-database-url` | `DATABASE_URL` |
| `pipeline-supabase-url` | `SUPABASE_URL` |
| `pipeline-supabase-secret-key` | `SUPABASE_SECRET_KEY` |
| `pipeline-chicago-app-token` | `CHICAGO_APP_TOKEN` |

To retrieve Prefect Secrets, enable:

```env
PREFECT_LOAD_SECRETS=true
```

Local environment variables take precedence over Prefect Secret blocks.

Never commit API tokens, database credentials, or other sensitive values to GitHub.

## 4. Database Configuration

The pipeline supports two database backends.

### SQLite

SQLite is the default backend when `DATABASE_URL` is not configured.

Default database path:

```text
data/pipeline.sqlite3
```

### PostgreSQL

PostgreSQL is selected by providing a valid PostgreSQL connection URL through `DATABASE_URL`.

The application uses `psycopg` and requires SSL for PostgreSQL connections.

### Database Tables

| Table | Purpose |
|---|---|
| `silver_traffic_people` | Stores validated person-level traffic crash records. |
| `gold_traffic_injury` | Stores transformed analytical injury records. |

### Database Reliability

The database layer implements:

- Automatic table creation.
- Schema extension when new DataFrame columns are introduced.
- Primary key validation.
- Upsert operations.
- Transaction management.
- Rollback on transaction failure.

The `person_id` column is used as the primary key.

Silver and Gold datasets are saved within a single database transaction. This ensures that a failure during database loading does not leave only one dataset committed.

## 5. Object Storage Configuration

The pipeline supports two storage backends.

### Local Storage

The default backend is:

```env
STORAGE_BACKEND=local
```

Data is stored in the local project storage directories.

### Supabase Storage

To use Supabase Storage:

```env
STORAGE_BACKEND=supabase
```

The following configuration is required:

```env
SUPABASE_URL=your_supabase_project_url
SUPABASE_SECRET_KEY=your_supabase_secret_key
SUPABASE_BUCKET=traffic-crash-data
```

When using Supabase, Silver and Gold file references are downloaded to temporary local storage before being loaded into the database.

## 6. Pipeline Execution

### 6.1 Scheduled Execution

The pipeline is registered in Prefect Cloud under:

- Flow: `chicago-traffic-crashes-pipeline`
- Deployment: `chicago-traffic-crashes-daily`
- Work pool: `custom-managed-pool`
- Schedule: Weekdays at 09:00 Africa/Accra.

Prefect triggers scheduled flow runs according to the deployment schedule.

### 6.2 Manual Execution

To trigger the deployment manually:

```bash
uv run prefect deployment run "chicago-traffic-crashes-pipeline/chicago-traffic-crashes-daily"
```

### 6.3 Historical Backfills

The pipeline accepts two optional parameters:

- `start`: Backfill start date.
- `end`: Backfill end date.

Both dates must be supplied together in ISO date format (`YYYY-MM-DD`).

Example:

```bash
uv run prefect deployment run "chicago-traffic-crashes-pipeline/chicago-traffic-crashes-daily" --params '{"start": "2026-12-01", "end": "2026-12-10"}'
```

Providing only one date raises a `ValueError` before database watermark retrieval and data extraction.

## 7. Incremental Data Ingestion

The pipeline uses a database watermark to determine the extraction window.

Its extraction strategy follows these rules:

1. If no previous watermark exists, the pipeline performs an initial extraction using the configured first-load window of 30 days.
2. If a previous watermark exists, extraction resumes three days before the latest stored date.
3. The extraction end date defaults to yesterday.
4. Explicit start and end dates override the automatic extraction window for historical backfills.

The three-day overlap helps capture late-arriving or updated records.

Database upserts prevent duplicate records when overlapping extraction windows are processed.

Configuration:

```python
FIRST_LOAD_DAYS = 30
OVERLAP_DAYS = 3
```

## 8. Data Processing and Storage Architecture

The pipeline implements a multi-layer data architecture.

| Layer | Responsibility |
|---|---|
| Bronze | Stores raw API responses and extraction metadata. |
| Silver | Stores validated and cleaned records. |
| Quarantine | Holds records that fail data quality checks. |
| Gold | Contains transformed analytical datasets for downstream use. |

### Data Quality Controls

The transformation process applies validation rules including:

- Required field validation.
- Unique person ID validation.
- Age validation (0–120).
- Non-negative BAC result validation.
- Crash date validation.
- Expected data type validation.

Invalid records are separated from valid records for further investigation.

## 9. Monitoring and Failure Notifications

Prefect Cloud is used to monitor pipeline execution.

Operators should inspect:

- Flow run status.
- Execution history.
- Task failures.
- Error messages.
- Execution duration.
- Deployment health.

### Failure Notifications

An email notification automation is configured in Prefect Cloud.

It monitors the selected Chicago traffic crashes flow and sends an email when a run enters a configured Failed or Crashed state.

Notifications include:

- Flow run name.
- Failure timestamp.
- Flow and flow-run identifiers.
- Direct link to the failed run.
- Exception details.

The notification mechanism was successfully tested using an intentionally invalid backfill request.

## 10. Failure Investigation and Recovery

When a pipeline execution fails:

1. Open Prefect Cloud.
2. Navigate to Flow Runs.
3. Identify the failed execution.
4. Open the flow run details.
5. Inspect the error message and task logs.
6. Identify the failed pipeline stage.
7. Correct the underlying issue.
8. Check whether previous tasks completed partially.
9. Retry or execute the deployment again as appropriate.
10. Confirm that the run completes successfully.

Before retrying, consider whether any previous tasks completed and whether database upserts make the operation safe to repeat.

## 11. Testing and Code Quality

Run the project test suite:

```bash
uv run pytest
```

Check code quality:

```bash
uv run ruff check .
```

Check formatting:

```bash
uv run ruff format --check .
```

These checks help maintain code quality and prevent regressions.

## 12. Continuous Integration

GitHub Actions automates project quality checks.

The workflow is triggered by:

- Pushes to `main` and `develop`.
- Pull requests targeting `main` and `develop`.
- Manual workflow dispatch.

### CI Workflow

The workflow performs:

1. Repository checkout.
2. uv installation.
3. Python 3.14 installation.
4. Dependency installation using the locked dependency file.
5. Dependency security auditing.
6. Ruff linting.
7. Ruff formatting verification.
8. Automated unit testing with Pytest.

Workflow file:

`.github/workflows/`

All configured checks should pass before changes are considered ready for deployment.

Note: The current workflow validates code quality and tests; it does not independently automate Prefect production deployment.

## 13. Operational Best Practices

- Monitor scheduled pipeline executions.
- Investigate failure notifications promptly.
- Protect API tokens and database credentials.
- Validate data quality before downstream consumption.
- Monitor database growth and storage capacity.
- Review quarantined records periodically.
- Test changes before production deployment.
- Maintain historical and operational documentation.
- Verify successful execution after recovery procedures.
- Keep dependency lock files synchronized with project dependencies.

---

## 14. Operational Readiness Checklist

- [ ] Prefect Cloud deployment is registered.
- [ ] Work pool is configured and operational.
- [ ] Scheduled execution is configured.
- [ ] Database connection is verified.
- [ ] Object storage configuration is verified.
- [ ] Environment variables and secrets are configured.
- [ ] Data quality validation is implemented.
- [ ] Database transactions and upserts are implemented.
- [ ] Failure notification automation is configured and tested.
- [ ] Unit tests pass.
- [ ] Ruff checks pass.
- [ ] GitHub Actions quality checks pass.
- [ ] Operational documentation is maintained.

---

**Document status:** Initial operational runbook  
**Project:** Chicago Traffic Crashes Data Engineering Pipeline