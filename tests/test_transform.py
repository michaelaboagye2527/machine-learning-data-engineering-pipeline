
import json
from datetime import datetime, timedelta, timezone

import pytest

from data_engineering_pipeline.transform import (
    validate_record,
    transform_record,
    transform_bronze_file,
)


@pytest.fixture
def valid_record():
    return {
        "person_id": "12345",
        "crash_record_id": "CR001",
        "age": "30",
        "bac_result_value": "0.05",
        "crash_date": "2020-06-15T10:30:00",
    }


# ==========================================
# 1. VALIDATE_RECORD TESTS
# ==========================================

def test_valid_record_returns_no_errors(valid_record):
    assert validate_record(valid_record) == []


@pytest.mark.parametrize(
    "field",
    ["person_id", "crash_record_id"],
)
@pytest.mark.parametrize("value", [None, "", "   "])
def test_required_fields_cannot_be_empty(
    valid_record, field, value
):
    valid_record[field] = value

    errors = validate_record(valid_record)

    assert f"{field} cannot be empty" in errors


@pytest.mark.parametrize("age", [-1, 121])
def test_age_outside_valid_range_is_rejected(
    valid_record, age
):
    valid_record["age"] = age

    errors = validate_record(valid_record)

    assert "age must be between 0 and 120" in errors


@pytest.mark.parametrize("age", [0, 120])
def test_age_boundaries_are_valid(valid_record, age):
    valid_record["age"] = age

    errors = validate_record(valid_record)

    assert "age must be between 0 and 120" not in errors


def test_non_numeric_age_is_rejected(valid_record):
    valid_record["age"] = "unknown"

    errors = validate_record(valid_record)

    assert "age must be numeric" in errors


def test_negative_bac_is_rejected(valid_record):
    valid_record["bac_result_value"] = "-0.5"

    errors = validate_record(valid_record)

    assert "bac_result_value cannot be negative" in errors


def test_non_numeric_bac_is_rejected(valid_record):
    valid_record["bac_result_value"] = "unknown"

    errors = validate_record(valid_record)

    assert "bac_result_value must be numeric" in errors


def test_missing_optional_numeric_values_are_allowed(
    valid_record,
):
    valid_record["age"] = None
    valid_record["bac_result_value"] = None

    assert validate_record(valid_record) == []


def test_missing_crash_date_is_rejected(valid_record):
    valid_record["crash_date"] = None

    errors = validate_record(valid_record)

    assert "crash_date cannot be empty" in errors


def test_invalid_crash_date_is_rejected(valid_record):
    valid_record["crash_date"] = "not-a-date"

    errors = validate_record(valid_record)

    assert "crash_date must be a valid timestamp" in errors


def test_future_crash_date_is_rejected(valid_record):
    future_date = datetime.now(timezone.utc) + timedelta(days=1)

    valid_record["crash_date"] = future_date.isoformat()

    errors = validate_record(valid_record)

    assert "crash_date cannot be in the future" in errors


def test_multiple_validation_errors_are_returned(
    valid_record,
):
    valid_record["person_id"] = ""
    valid_record["age"] = 150
    valid_record["bac_result_value"] = -1

    errors = validate_record(valid_record)

    assert len(errors) == 3


# ==========================================
# 2. TRANSFORM_RECORD TESTS
# ==========================================

def test_transform_record_trims_whitespace(valid_record):
    valid_record["person_id"] = " 12345 "

    transformed = transform_record(valid_record)

    assert transformed["person_id"] == "12345"


def test_transform_record_converts_age_to_integer(
    valid_record,
):
    transformed = transform_record(valid_record)

    assert transformed["age"] == 30
    assert isinstance(transformed["age"], int)


def test_transform_record_preserves_decimal_age(
    valid_record,
):
    valid_record["age"] = "30.5"

    transformed = transform_record(valid_record)

    assert transformed["age"] == 30.5
    assert isinstance(transformed["age"], float)


def test_transform_record_converts_bac_to_float(
    valid_record,
):
    transformed = transform_record(valid_record)

    assert transformed["bac_result_value"] == 0.05
    assert isinstance(transformed["bac_result_value"], float)


def test_transform_record_preserves_missing_values(
    valid_record,
):
    valid_record["age"] = None
    valid_record["bac_result_value"] = ""

    transformed = transform_record(valid_record)

    assert transformed["age"] is None
    assert transformed["bac_result_value"] == ""


def test_transform_record_does_not_modify_original(
    valid_record,
):
    original = valid_record.copy()

    transform_record(valid_record)

    assert valid_record == original


# ==========================================
# 3. TRANSFORM_BRONZE_FILE TESTS
# ==========================================

def test_valid_records_are_saved_to_silver(
    tmp_path, valid_record
):
    bronze_file = tmp_path / "bronze.json"

    bronze_file.write_text(
        json.dumps({"data": [valid_record]}),
        encoding="utf-8",
    )

    silver_file, quarantine_file = transform_bronze_file(
        str(bronze_file),
        str(tmp_path / "silver"),
        str(tmp_path / "quarantine"),
    )

    assert silver_file.exists()
    assert quarantine_file is None

    with silver_file.open(encoding="utf-8") as file:
        silver_data = json.load(file)

    assert len(silver_data) == 1
    assert silver_data[0]["age"] == 30


def test_invalid_records_are_saved_to_quarantine(
    tmp_path, valid_record
):
    invalid_record = valid_record.copy()
    invalid_record["age"] = 150

    bronze_file = tmp_path / "bronze.json"

    bronze_file.write_text(
        json.dumps({"data": [invalid_record]}),
        encoding="utf-8",
    )

    silver_file, quarantine_file = transform_bronze_file(
        str(bronze_file),
        str(tmp_path / "silver"),
        str(tmp_path / "quarantine"),
    )

    assert silver_file.exists()
    assert quarantine_file is not None
    assert quarantine_file.exists()

    with quarantine_file.open(encoding="utf-8") as file:
        quarantine_data = json.load(file)

    assert len(quarantine_data) == 1
    assert "age must be between 0 and 120" in (
        quarantine_data[0]["errors"]
    )


def test_valid_and_invalid_records_are_separated(
    tmp_path, valid_record
):
    invalid_record = valid_record.copy()
    invalid_record["age"] = 150

    bronze_file = tmp_path / "bronze.json"

    bronze_file.write_text(
        json.dumps({
            "data": [valid_record, invalid_record]
        }),
        encoding="utf-8",
    )

    silver_file, quarantine_file = transform_bronze_file(
        str(bronze_file),
        str(tmp_path / "silver"),
        str(tmp_path / "quarantine"),
    )

    with silver_file.open(encoding="utf-8") as file:
        silver_data = json.load(file)

    with quarantine_file.open(encoding="utf-8") as file:
        quarantine_data = json.load(file)

    assert len(silver_data) == 1
    assert len(quarantine_data) == 1


def test_empty_bronze_dataset_creates_empty_silver(
    tmp_path,
):
    bronze_file = tmp_path / "bronze.json"

    bronze_file.write_text(
        json.dumps({"data": []}),
        encoding="utf-8",
    )

    silver_file, quarantine_file = transform_bronze_file(
        str(bronze_file),
        str(tmp_path / "silver"),
        str(tmp_path / "quarantine"),
    )

    assert silver_file.exists()
    assert quarantine_file is None

    with silver_file.open(encoding="utf-8") as file:
        assert json.load(file) == []


def test_quarantine_preserves_original_record(
    tmp_path, valid_record
):
    invalid_record = valid_record.copy()
    invalid_record["age"] = 150

    bronze_file = tmp_path / "bronze.json"

    bronze_file.write_text(
        json.dumps({"data": [invalid_record]}),
        encoding="utf-8",
    )

    _, quarantine_file = transform_bronze_file(
        str(bronze_file),
        str(tmp_path / "silver"),
        str(tmp_path / "quarantine"),
    )

    with quarantine_file.open(encoding="utf-8") as file:
        data = json.load(file)

    assert data[0]["record"] == invalid_record
