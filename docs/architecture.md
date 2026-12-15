# Chicago Traffic Crashes Data Engineering Pipeline
## System Architecture

## 1. Introduction

The Chicago Traffic Crashes Data Engineering Pipeline is a production-oriented data engineering solution designed to automate the extraction, transformation, validation, storage, and analysis of traffic crash person-level records from the Chicago Data Portal.

The system implements a layered data architecture and supports incremental ingestion, historical backfills, automated workflow orchestration, data quality validation, and transactional database loading.

## 2. High-Level Architecture

The pipeline follows a Bronze, Silver, and Gold data architecture, with an additional Quarantine layer for invalid records.

### Architecture Diagram

```mermaid
flowchart TD
    API["Chicago Data Portal API"]
    PREFECT["Prefect Cloud<br/>Scheduling and Orchestration"]
    EXTRACT["Extraction Task"]
    BRONZE["Bronze Layer<br/>Raw API Data"]
    TRANSFORM["Transformation and Validation"]
    SILVER["Silver Layer<br/>Validated Records"]
    QUARANTINE["Quarantine Layer<br/>Invalid Records"]
    GOLD["Gold Layer<br/>Analytical Dataset"]
    LOAD["Database Loading Task"]
    SQLITE["SQLite Database"]
    POSTGRES["PostgreSQL Database"]
    STORAGE["Storage Backend<br/>Local / Supabase"]
    ALERTS["Failure Email Notifications"]
    CI["GitHub Actions<br/>CI Quality Checks"]

    PREFECT --> EXTRACT
    EXTRACT --> API
    API --> BRONZE
    BRONZE --> TRANSFORM
    TRANSFORM --> SILVER
    TRANSFORM --> QUARANTINE
    SILVER --> GOLD
    SILVER --> LOAD
    GOLD --> LOAD
    LOAD --> SQLITE
    LOAD --> POSTGRES

    BRONZE -.-> STORAGE
    SILVER -.-> STORAGE
    GOLD -.-> STORAGE

    PREFECT --> ALERTS
    CI -.-> PREFECT
```

## 3. Architectural Components

### 3.1 Data Source Layer

**Source:** Chicago Data Portal API

The pipeline retrieves traffic crash person-level records through the Chicago Data Portal API.

API endpoint:

`https://data.cityofchicago.org/resource/u6pd-qa9d.json`

The application uses an optional Chicago API application token to authenticate API requests.

The extraction process supports date-based filtering to retrieve records within the required extraction window.

### 3.2 Bronze Layer

The Bronze layer stores raw API responses and associated extraction metadata.

Responsibilities:

- Preserve source data.
- Maintain raw extraction outputs.
- Support downstream transformations.
- Provide a recoverable source for reprocessing.

Raw data is stored in the configured storage backend.

### 3.3 Silver Layer

The Silver layer contains cleaned and validated records.

Transformation operations include:

- Schema validation.
- Required column validation.
- Duplicate identification.
- Data type validation.
- Numeric range validation.
- Timestamp validation.

The primary record identifier is `person_id`.

Records that satisfy the configured validation rules proceed to the Silver layer.

### 3.4 Quarantine Layer

The Quarantine layer isolates records that fail data quality validation.

It supports:

- Invalid record investigation.
- Data quality monitoring.
- Identification of source data inconsistencies.
- Future reprocessing after validation issues are resolved.

### 3.5 Gold Layer

The Gold layer contains transformed analytical datasets derived from Silver data.

The pipeline generates an injury-focused dataset containing analytical features such as:

- Age groups.
- Crash time periods.
- Injury classification.

The Gold dataset is designed to support downstream analysis and reporting.

### 3.6 Storage Layer

The pipeline supports two storage backends.

**Local storage**

Files are maintained in the project's local data directories.

**Supabase Storage**

Cloud object storage is supported through Supabase.

The configured storage backend determines where the pipeline stores and retrieves its data files.

### 3.7 Database Layer

The database layer supports SQLite and PostgreSQL.

Two principal database tables are maintained:

| Table | Description |
|---|---|
| `silver_traffic_people` | Validated person-level traffic crash records. |
| `gold_traffic_injury` | Transformed analytical injury records. |

The database layer implements:

- Automatic table creation.
- Schema extension.
- Primary key validation.
- Upsert operations.
- Transaction management.
- Rollback on database failures.

Both datasets are saved within a single transaction.

The `person_id` field acts as the primary key, allowing existing records to be updated without introducing duplicate identifiers.

## 4. Workflow Orchestration

Prefect 3 manages the execution and scheduling of the pipeline.

The production deployment is registered in Prefect Cloud.

| Configuration | Value |
|---|---|
| Flow | `chicago-traffic-crashes-pipeline` |
| Deployment | `chicago-traffic-crashes-daily` |
| Work pool | `custom-managed-pool` |
| Schedule | Monday–Friday, 09:00 Africa/Accra |

The orchestration workflow coordinates:

1. Database watermark retrieval.
2. Extraction window determination.
3. API data extraction.
4. Bronze storage.
5. Silver transformation and quarantine.
6. Gold dataset generation.
7. Database loading.

Prefect Cloud also provides execution history, task monitoring, and failure notifications.

## 5. Incremental Processing Architecture

The pipeline uses database watermarks to determine the extraction window.

Two configuration parameters control the ingestion strategy:

| Parameter | Value |
|---|---|
| `FIRST_LOAD_DAYS` | 30 |
| `OVERLAP_DAYS` | 3 |

During initial ingestion, the pipeline retrieves the configured first-load window.

For subsequent executions, the extraction process resumes from three days before the latest stored crash date.

The overlap supports the capture of late-arriving or updated records.

Historical backfills can also be initiated by supplying explicit start and end dates.

## 6. Configuration and Secrets Management

The central configuration module is:

`src/data_engineering_pipeline/config.py`

The application supports local environment variables and Prefect Secret blocks.

Sensitive values include:

- Database connection URLs.
- Chicago Data Portal API tokens.
- Supabase project URLs.
- Supabase secret keys.

Prefect Secret retrieval is enabled explicitly through `PREFECT_LOAD_SECRETS=true`.

## 7. Continuous Integration Architecture

GitHub Actions provides automated quality assurance.

The CI workflow executes:

1. Repository checkout.
2. Python 3.14 setup.
3. uv dependency installation.
4. Dependency security auditing.
5. Ruff lint checks.
6. Ruff formatting checks.
7. Pytest automated tests.

The workflow runs on pushes and pull requests targeting the `main` and `develop` branches, as well as manual workflow dispatches.

The current CI workflow validates code quality and tests; production deployment is managed separately through Prefect.

## 8. Reliability and Observability

The system incorporates several reliability mechanisms:

- Incremental extraction with overlapping windows.
- Database upserts.
- Transactional Silver and Gold loading.
- Database rollback on failed transactions.
- Data quality validation.
- Quarantine for invalid records.
- Prefect execution monitoring.
- Automated email notifications for failed and crashed runs.
- Automated testing and CI quality checks.

## 9. Architecture Summary

The architecture separates data ingestion, transformation, validation, storage, orchestration, and database management into distinct responsibilities.

This modular design supports maintainability, incremental processing, recovery, and future scalability.

The combination of Prefect, layered data storage, transactional database loading, and automated CI checks provides a foundation for reliable production data engineering operations.

---

**Document:** System Architecture  
**Project:** Chicago Traffic Crashes Data Engineering Pipeline