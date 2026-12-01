from unittest.mock import Mock

from data_engineering_pipeline.extract import TemporarySourceError
from data_engineering_pipeline.flow import is_temporary


def test_temporary_error_should_trigger_retry():
    """Temporary source errors should be retried."""

    state = Mock()
    state.result.side_effect = TemporarySourceError(
        "API temporarily unavailable"
    )

    assert is_temporary(None, None, state) is True


def test_permanent_error_should_not_trigger_retry():
    """Permanent errors should not be retried."""

    state = Mock()
    state.result.side_effect = ValueError(
        "Invalid data"
    )

    assert is_temporary(None, None, state) is False


def test_successful_task_should_not_trigger_retry():
    """Successful tasks should not be retried."""

    state = Mock()
    state.result.return_value = "Task completed"

    assert is_temporary(None, None, state) is False