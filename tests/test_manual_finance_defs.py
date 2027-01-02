from __future__ import annotations

from personal_data_warehouse.defs.manual_finance_extraction import (
    manual_finance_extraction,
    manual_finance_extraction_backlog_sensor,
    manual_finance_extraction_hourly,
    manual_finance_extraction_job,
)


def test_extraction_schedule_and_sensor() -> None:
    assert manual_finance_extraction_hourly.cron_schedule == "53 * * * *"
    assert manual_finance_extraction_hourly.default_status.value == "RUNNING"
    assert manual_finance_extraction_backlog_sensor.default_status.value == "RUNNING"
    assert manual_finance_extraction_job.name == "manual_finance_extraction_job"
    assert manual_finance_extraction.key.path == ["manual_finance_extraction"]
