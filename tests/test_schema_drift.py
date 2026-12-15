import logging

import pytest

from data_engineering_pipeline.config import SCHEMA
from data_engineering_pipeline.transform import detect_schema_drift


def test_no_schema_drift(caplog):
    """Expected columns should pass without warnings."""

    incoming_columns = set(SCHEMA.keys())

    with caplog.at_level(logging.WARNING):
        detect_schema_drift(incoming_columns)

    assert not caplog.records


def test_one_unexpected_column(caplog):
    """A new column should generate a warning."""

    incoming_columns = set(SCHEMA.keys()) | {"new_column"}

    with caplog.at_level(logging.WARNING):
        detect_schema_drift(incoming_columns)

    assert "new_column" in caplog.text


def test_multiple_unexpected_columns(caplog):
    """Multiple new columns should all be reported."""

    incoming_columns = set(SCHEMA.keys()) | {
        "new_column_one",
        "new_column_two",
    }

    with caplog.at_level(logging.WARNING):
        detect_schema_drift(incoming_columns)

    assert "new_column_one" in caplog.text
    assert "new_column_two" in caplog.text


def test_missing_required_column():
    """Missing required columns should stop processing."""

    incoming_columns = set(SCHEMA.keys()) - {"person_id"}

    with pytest.raises(ValueError, match="person_id"):
        detect_schema_drift(incoming_columns)


def test_renamed_required_column():
    """A renamed required field should be detected as missing."""

    incoming_columns = set(SCHEMA.keys()) - {"person_id"}
    incoming_columns.add("person_identifier")

    with pytest.raises(ValueError, match="person_id"):
        detect_schema_drift(incoming_columns)
