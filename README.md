# Chicago Traffic Crashes Data Engineering Pipeline

An end-to-end data engineering pipeline for extracting, validating, transforming, and storing Chicago traffic crash data. The project demonstrates practical data engineering concepts, including incremental data processing, data quality checks, layered data architecture, workflow orchestration, and database management.

## Project Overview

This project uses data from the **Chicago Data Portal** to build a structured and reproducible data pipeline. The pipeline processes traffic crash records and prepares an analytical dataset for traffic injury analysis and machine learning applications.

The system follows a Bronze–Silver–Gold architecture, separating raw data ingestion, data cleaning, and analytical data preparation.

## Architecture

```text
        Chicago Data Portal API
                  |
                  v
          Data Extraction
                  |
                  v
          BRONZE LAYER
       Raw JSON API responses
                  |
                  v
         Data Validation
         & Transformation
                  |
           +------+------+
           |             |
           v             v
      SILVER LAYER   QUARANTINE
      Clean records  Invalid records
           |
           v
       GOLD LAYER
  Analytical feature engineering
           |
           v
      SQLite Database
    Silver and Gold tables
```

## Technologies Used

- **Python** – Core programming language.
- **Polars** – Data transformation and feature engineering.
- **Pandas** – General data analysis where applicable.
- **SQLite** – Relational data storage.
- **Prefect** – Workflow orchestration and task management.
- **HTTPX** – API requests and data extraction.
- **Pytest** – Automated testing.
- **uv** – Python dependency and project management.
- **Parquet** – Storage format for analytical datasets.
- **Git and GitHub** – Version control and project collaboration.

## Project Structure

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
│       ├── database.py
│       ├── extract.py
│       ├── transform.py
│       ├── gold.py
│       └── flow.py
│
├── tests/
│   ├── test_database.py
│   ├── test_extract.py
│   ├── test_transform.py
│   ├── test_flow.py
│   ├── test_flow_dependencies.py
│   └── test_retries.py
│
├── docs/
│   └── plan.md
│
├── pyproject.toml
├── uv.lock
└── README.md
```

*The structure above reflects the main components developed so far. Local data files and other configuration files may vary.*

## Pipeline Components

### 1. Data Extraction – Bronze Layer

The extraction module retrieves traffic crash records from the Chicago Data Portal API.

Implemented functionality includes:

- API requests using HTTPX.
- Optional API token authentication through the `CHICAGO_APP_TOKEN` environment variable.
- Date-based filtering.
- Pagination using API limits and offsets.
- Handling of temporary API failures, including rate limits, server errors, and network timeouts.
- Storage of raw API responses as JSON files.
- Date-partitioned Bronze storage.

The raw data is preserved before transformation, allowing the original source records to remain available for further processing.

### 2. Data Validation and Transformation – Silver Layer

The transformation module prepares the raw records for analytical use.

Implemented functionality includes:

- Validation of required fields such as `person_id` and `crash_record_id`.
- Validation of age, blood alcohol concentration, and crash dates.
- Standardisation of string values.
- Conversion of numeric fields into appropriate data types.
- Separation of invalid records into a quarantine location.
- Storage of validated records in the Silver layer.

This approach prevents invalid records from silently entering the analytical dataset.

### 3. Feature Engineering – Gold Layer

The Gold layer transforms cleaned Silver records into an analytical dataset for traffic injury prediction.

Implemented functionality includes:

- Standardisation of injury classification categories.
- Creation of a binary `serious_injury` target variable.
- Conversion and validation of numerical features.
- Extraction of crash hour, month, and weekday.
- Creation of weekend and night-time indicators.
- Categorisation of individuals into age groups.
- Categorisation of crashes into time periods.
- Storage of the final analytical dataset in Parquet format.

The resulting dataset is designed to support further analysis and machine learning experiments.

### 4. Database Management

The database module manages the storage of Silver and Gold datasets in SQLite.

Implemented functionality includes:

- Automatic database and table creation.
- Dynamic table schema management.
- Primary key validation using `person_id`.
- SQLite data type mapping.
- Conversion of Python values into SQLite-compatible values.
- UPSERT operations to prevent duplicate primary keys.
- Database transactions with commit and rollback handling.
- Retrieval of the latest stored crash date for incremental processing.

The use of transactions helps ensure that Silver and Gold updates are committed together or rolled back if an error occurs.

### 5. Incremental Data Processing

The pipeline supports different extraction strategies:

| Processing type | Behaviour |
|---|---|
| Initial load | Extracts the first 30 days of data. |
| Incremental load | Starts 3 days before the latest stored crash date. |
| Historical backfill | Uses explicitly supplied start and end dates. |

The three-day overlap helps capture records that may have been updated or become available after an earlier extraction.

For example, if the latest stored crash date is November 24, the next incremental extraction starts on November 21.

This reduces unnecessary full-history extraction while providing an opportunity to capture late-arriving records.

### 6. Workflow Orchestration – Prefect

Prefect coordinates the pipeline's execution through individual tasks.

The current workflow follows this sequence:

1. Retrieve the latest stored crash date.
2. Determine the extraction date range.
3. Extract and save raw records.
4. Validate and transform the records.
5. Build the Gold analytical dataset.
6. Load Silver and Gold data into SQLite.

Additional functionality includes:

- Prefect flow and task definitions.
- Task dependency management.
- Extraction retries for temporary source failures.
- Configured retry delays of 5, 30, and 60 seconds.
- Conditional retries based on the type of exception.

This makes the pipeline easier to monitor, execute, and maintain.

## Testing and Data Quality

Automated tests are being developed with Pytest to verify the reliability of the pipeline.

The current test suite covers areas including:

- Database operations.
- Data extraction.
- Data transformation and validation.
- Workflow execution.
- Task dependencies.
- Retry behaviour.

Testing is particularly important for verifying database transactions, handling invalid records, and ensuring that pipeline failures are managed correctly.

## Running the Project

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/machine-learning-data-engineering-pipeline.git

cd machine-learning-data-engineering-pipeline
```

### 2. Install dependencies

```bash
uv sync
```

### 3. Configure environment variables

If you have a Chicago Data Portal application token, configure it as an environment variable.

On Windows PowerShell:

```powershell
$env:CHICAGO_APP_TOKEN="your_api_token"
```

On Linux or macOS:

```bash
export CHICAGO_APP_TOKEN="your_api_token"
```

### 4. Run the pipeline

Run the pipeline through its Python entry point:

```bash
uv run python -m data_engineering_pipeline.flow
```

For a historical backfill, the flow accepts explicit start and end dates. For example:

```python
traffic_crashes_pipeline(
    start="2025-01-01",
    end="2025-01-31"
)
```

### 5. Run automated tests

```bash
uv run pytest
```

## Current Development Progress

The project has progressed beyond basic data extraction and transformation into a multi-stage data engineering workflow.

| Component | Progress |
|---|---|
| Chicago API integration | Implemented |
| Paginated data extraction | Implemented |
| Bronze data storage | Implemented |
| Silver validation and transformation | Implemented |
| Invalid-record quarantine | Implemented |
| Gold feature engineering | Implemented |
| Parquet data storage | Implemented |
| SQLite database management | Implemented |
| Incremental extraction logic | Implemented |
| Prefect workflow orchestration | Implemented |
| Conditional extraction retries | Implemented |
| Automated test suite | Developed; continued verification |
| Production deployment and monitoring | Further work required |

## Areas for Further Improvement

Potential next steps include:

- Strengthening test coverage and edge-case handling.
- Improving large-volume extraction to reduce memory consumption.
- Adding more robust pipeline logging and monitoring.
- Improving watermark management for incremental processing.
- Reviewing duplicate records and late-arriving data handling.
- Adding deployment automation and a production execution environment.
- Improving documentation and reproducibility.

## Key Learning Outcomes

Through this project, I have gained practical experience with:

- Designing multi-stage data pipelines.
- Working with external REST APIs.
- Implementing pagination and incremental extraction.
- Building data validation and quarantine mechanisms.
- Applying analytical transformations with Polars.
- Managing relational databases and transactional operations.
- Orchestrating workflows with Prefect.
- Writing automated tests with Pytest.
- Managing Python projects and dependencies with uv.
- Structuring a data engineering project for maintainability and reproducibility.

## Project Status

**Status: Actively developing**

This project is an ongoing practical exercise in building reliable and reproducible data engineering systems. The objective is to develop a pipeline that goes beyond simply processing data and incorporates data quality, incremental processing, workflow orchestration, testing, and maintainable software design.

---

**Author:** Michael Aboagye

**GitHub:** [View Project Repository](https://github.com/YOUR_USERNAME/machine-learning-data-engineering-pipeline)
