
"""Prefect orchestration for the Chicago traffic crashes pipeline."""

from datetime import date, datetime, timedelta

from prefect import flow, task
from prefect.states import State

from data_engineering_pipeline.config import (
    FIRST_LOAD_DAYS,
    OVERLAP_DAYS,
)

from data_engineering_pipeline.database import (
    get_latest_stored_date,
    load_latest_batches,
)

from data_engineering_pipeline.extract import (
    TemporarySourceError,
    extract_and_save,
)

from data_engineering_pipeline.transform import (
    transform_bronze_file,
)

from data_engineering_pipeline.gold import build_gold


# ==========================================
# 1. RETRY CONDITION
# ==========================================

def is_temporary(task, task_run, state: State) -> bool:
    """Retry only TemporarySourceError failures."""

    try:
        state.result()
    except TemporarySourceError:
        return True
    except Exception:
        return False

    return False


# ==========================================
# 2. PREFECT TASKS
# ==========================================

#Find the latest stored crash date
@task(name="get-database-watermark")
def get_watermark_task():
    return get_latest_stored_date()

#extracts API data into Bronze
@task(
    name="extract-bronze-data",
    retries=3,
    retry_delay_seconds=[5, 30, 60],
    retry_condition_fn=is_temporary,
)

def extract_task(start: date, end: date):
    return extract_and_save(start=start, end=end)


@task(name="transform-bronze-to-silver")
def transform_task(bronze_file):
    return transform_bronze_file(str(bronze_file))


@task(name="build-gold-dataset")
def gold_task(silver_file):
    return build_gold(silver_file=silver_file)


@task(name="load-data-into-database")
def load_task(silver_file, gold_file):
    return load_latest_batches(
        silver_file=silver_file,
        gold_file=gold_file,
    )


# ==========================================
# 3. DATE RANGE LOGIC
# ==========================================

def determine_date_range(
    latest_date: date | None,
    start: date | None = None,
    end: date | None = None,
) -> tuple[date, date]:
    """Determine initial, incremental or backfill date range."""

    yesterday = date.today() - timedelta(days=1)

    # Explicit dates mean historical backfill.
    if start is not None:
        if end is None:
            raise ValueError(
                "Both start and end dates are required for backfill."
            )

        if start > end:
            raise ValueError(
                "Start date cannot be after end date."
            )

        return start, end

    # End defaults to yesterday.
    end = end or yesterday

    # First pipeline execution.
    if latest_date is None:
        start = end - timedelta(days=FIRST_LOAD_DAYS - 1)

    # Subsequent executions.
    else:
        start = latest_date - timedelta(days=OVERLAP_DAYS)

    if start > end:
        raise ValueError(
            "Calculated start date is after end date."
        )

    return start, end


# ==========================================
# 4. MAIN PREFECT FLOW
# ==========================================

@flow(name="chicago-traffic-crashes-pipeline")
def traffic_crashes_pipeline(
    start: str | None = None,
    end: str | None = None,
):
    """Orchestrate the complete Chicago traffic crashes pipeline."""

    print("Starting Chicago traffic crashes pipeline.")

    # Convert explicit date strings to date objects.
    start_date = (
        date.fromisoformat(start)
        if start is not None
        else None
    )

    end_date = (
        date.fromisoformat(end)
        if end is not None
        else None
    )

    if (start_date is None) != (end_date is None):
        raise ValueError(
            "Provide both start and end dates for backfill."
        )

    # 1. Retrieve database watermark.
    latest_date = get_watermark_task()

    print(f"Latest stored date: {latest_date}")

    # 2. Determine extraction window.
    extraction_start, extraction_end = determine_date_range(
        latest_date=latest_date,
        start=start_date,
        end=end_date,
    )

    print(
        f"Extraction window: "
        f"{extraction_start} to {extraction_end}"
    )

    # 3. Extract API data into Bronze.
    bronze_file = extract_task(
        start=extraction_start,
        end=extraction_end,
    )

    # 4. Transform Bronze into Silver and Quarantine.
    silver_file, quarantine_file = transform_task(
        bronze_file
    )

    print(f"Silver file: {silver_file}")
    print(f"Quarantine file: {quarantine_file}")

    # 5. Build Gold dataset.
    gold_file = gold_task(silver_file)

    # 6. Load Silver and Gold into SQLite.
    load_task(
        silver_file=silver_file,
        gold_file=gold_file,
    )

    print("Chicago traffic crashes pipeline completed successfully.")

    return {
        "bronze_file": str(bronze_file),
        "silver_file": str(silver_file),
        "quarantine_file": (
            str(quarantine_file)
            if quarantine_file else None
        ),
        "gold_file": str(gold_file),
        "extraction_start": str(extraction_start),
        "extraction_end": str(extraction_end),
    }


if __name__ == "__main__":
    traffic_crashes_pipeline()
