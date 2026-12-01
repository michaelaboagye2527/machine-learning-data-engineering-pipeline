
from datetime import date, timedelta

import pytest

from data_engineering_pipeline.flow import determine_date_range
from data_engineering_pipeline.config import FIRST_LOAD_DAYS, OVERLAP_DAYS


def test_first_load_date_range():
    """First load should retrieve the configured number of days."""

    end = date(2026, 11, 24)
    start_date, end_date = determine_date_range(
        latest_date=None,
        end=end,
    )

    expected_start = end - timedelta(days=FIRST_LOAD_DAYS - 1)

    assert start_date == expected_start
    assert end_date == end


def test_incremental_load_date_range():
    """Incremental load should include the configured overlap."""

    latest_date = date(2026, 11, 20)

    start_date, end_date = determine_date_range(
        latest_date=latest_date,
        end=date(2026, 11, 24),
    )

    assert start_date == latest_date - timedelta(days=OVERLAP_DAYS)
    assert end_date == date(2026, 11, 24)


def test_explicit_backfill_ignores_watermark():
    """Explicit dates should override the stored watermark."""

    start = date(2026, 1, 1)
    end = date(2026, 1, 31)

    start_date, end_date = determine_date_range(
        latest_date=date(2026, 11, 20),
        start=start,
        end=end,
    )

    assert start_date == start
    assert end_date == end


def test_start_date_requires_end_date():
    """Backfill must provide both dates."""

    with pytest.raises(ValueError):
        determine_date_range(
            latest_date=None,
            start=date(2026, 1, 1),
        )


def test_start_date_cannot_be_after_end_date():
    """Start date must not be later than end date."""

    with pytest.raises(ValueError):
        determine_date_range(
            latest_date=None,
            start=date(2026, 2, 1),
            end=date(2026, 1, 1),
        )


def test_incremental_start_cannot_exceed_end():
    """An invalid incremental date range should raise an error."""

    with pytest.raises(ValueError):
        determine_date_range(
            latest_date=date(2026, 11, 27),
            end=date(2026, 11, 23),
        )
