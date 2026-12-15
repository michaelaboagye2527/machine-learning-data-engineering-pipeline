"""Validate Bronze data and produce clean Silver data."""

import json
import logging
import tempfile
from contextlib import nullcontext
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

from data_engineering_pipeline.config import (
    REQUIRED_COLUMNS,
    SCHEMA,
    STORAGE_BACKEND,
)
from data_engineering_pipeline.storage import (
    SUPABASE_PREFIX,
    download_file,
    upload_file,
)

logger = logging.getLogger(__name__)


def detect_schema_drift(incoming_columns: set[str]) -> None:
    """Detect missing required columns and unexpected source columns."""
    expected_columns = set(SCHEMA.keys())
    required_columns = set(REQUIRED_COLUMNS)

    missing_required = required_columns - incoming_columns
    unexpected_columns = incoming_columns - expected_columns

    if missing_required:
        raise ValueError(f"Incoming data is missing required columns: {sorted(missing_required)}")

    if unexpected_columns:
        logger.warning(
            "Schema drift detected. Unexpected columns found: %s",
            sorted(unexpected_columns),
        )
    else:
        logger.info("No schema drift detected.")


# validation stage: checks whether the data is acceptable
def validate_record(record: dict) -> list:
    """Return a list of validation errors for one record."""

    errors = []

    # Required fields
    for column in ["person_id", "crash_record_id"]:
        value = record.get(column)

        if value is None or str(value).strip() == "":
            errors.append(f"{column} cannot be empty")

    # Validate age when provided
    age = record.get("age")

    if age not in (None, ""):
        try:
            age_value = float(age)

            if not 0 <= age_value <= 120:
                errors.append("age must be between 0 and 120")

        except ValueError, TypeError:
            errors.append("age must be numeric")

    # Validate BAC result when provided
    bac = record.get("bac_result_value")

    if bac not in (None, ""):
        try:
            bac_value = float(bac)

            if bac_value < 0:
                errors.append("bac_result_value cannot be negative")

        except ValueError, TypeError:
            errors.append("bac_result_value must be numeric")

    # Validate crash date (mandatory and not in the future)
    crash_date = record.get("crash_date")

    if not crash_date:
        errors.append("crash_date cannot be empty")
    else:
        try:
            parsed_date = datetime.fromisoformat(str(crash_date).replace("Z", "+00:00"))

            if parsed_date.tzinfo is None:
                parsed_date = parsed_date.replace(tzinfo=UTC)

            if parsed_date > datetime.now(UTC):
                errors.append("crash_date cannot be in the future")

        except ValueError:
            errors.append("crash_date must be a valid timestamp")

    return errors


# transformation stage: changes the format of the acceptable data.
def transform_record(record: dict) -> dict:
    """Clean and standardize a valid record."""

    # retrieves records that has passed validation.
    cleaned = record.copy()

    # Standardize text fields
    for column, value in cleaned.items():
        if isinstance(value, str):
            cleaned[column] = value.strip()

    # Convert numeric fields
    if cleaned.get("age") not in (None, ""):
        age = float(cleaned["age"])
        cleaned["age"] = int(age) if age.is_integer() else age

    if cleaned.get("bac_result_value") not in (None, ""):
        cleaned["bac_result_value"] = float(cleaned["bac_result_value"])

    return cleaned


def transform_bronze_file(
    bronze_file: str | Path,
    silver_dir: str = "data/silver",
    quarantine_dir: str = "data/quarantine",
) -> tuple[str | Path, str | Path | None]:
    """Read Bronze data, validate it and save Silver output."""

    bronze_ref = str(bronze_file)
    is_supabase = STORAGE_BACKEND == "supabase"

    # Supabase processing uses temporary local files.
    temp_context = tempfile.TemporaryDirectory() if is_supabase else nullcontext(None)

    with temp_context as temp_dir:
        if is_supabase:
            work_dir = Path(temp_dir)

            # Download remote Bronze data when necessary.
            if bronze_ref.startswith(SUPABASE_PREFIX):
                bronze_path = download_file(
                    bronze_ref,
                    work_dir
                    / "bronze"
                    / PurePosixPath(bronze_ref.removeprefix(SUPABASE_PREFIX)).name,
                )
            else:
                bronze_path = Path(bronze_ref)

            # Temporary output directories.
            silver_output_dir = work_dir / "silver"
            quarantine_output_dir = work_dir / "quarantine"

        else:
            bronze_path = Path(bronze_ref)
            silver_output_dir = Path(silver_dir)
            quarantine_output_dir = Path(quarantine_dir)

        # Read Bronze data.
        with bronze_path.open(encoding="utf-8") as file:
            bronze_data = json.load(file)

        records = bronze_data["data"]

        # Detect schema drift before processing records.
        if records:
            incoming_columns = {column for record in records for column in record.keys()}

            detect_schema_drift(incoming_columns)
        else:
            logger.info("No records returned. Skipping schema drift detection.")

        valid_records = []
        rejected_records = []

        # Validate and transform each record.
        for record in records:
            errors = validate_record(record)

            if errors:
                rejected_records.append({"record": record, "errors": errors})
            else:
                valid_records.append(transform_record(record))

        # Create date-partitioned output directories.
        date_folder = datetime.now(UTC).strftime("%Y-%m-%d")
        partition = f"ingest_date={date_folder}"

        silver_dir_path = silver_output_dir / partition
        silver_dir_path.mkdir(parents=True, exist_ok=True)

        silver_file = silver_dir_path / f"{bronze_path.stem}.json"

        with silver_file.open("w", encoding="utf-8") as file:
            json.dump(valid_records, file, indent=4, ensure_ascii=False)

        # Save rejected records separately.
        quarantine_file = None

        if rejected_records:
            quarantine_dir_path = quarantine_output_dir / partition
            quarantine_dir_path.mkdir(parents=True, exist_ok=True)

            quarantine_file = quarantine_dir_path / f"{bronze_path.stem}.json"

            with quarantine_file.open("w", encoding="utf-8") as file:
                json.dump(
                    rejected_records,
                    file,
                    indent=4,
                    ensure_ascii=False,
                )

        # Upload outputs when Supabase is active.
        if is_supabase:
            silver_result = upload_file(
                silver_file,
                object_path=f"silver/{partition}/{silver_file.name}",
            )

            quarantine_result = None

            if quarantine_file is not None:
                quarantine_result = upload_file(
                    quarantine_file,
                    object_path=(f"quarantine/{partition}/{quarantine_file.name}"),
                )

        else:
            silver_result = silver_file
            quarantine_result = quarantine_file

        # Print transformation summary.
        print(f"Total records: {len(records)}")
        print(f"Valid records: {len(valid_records)}")
        print(f"Rejected records: {len(rejected_records)}")
        print(f"Silver file reference: {silver_result}")
        print(f"Quarantine file reference: {quarantine_result}")

        return silver_result, quarantine_result
