from __future__ import annotations


from personal_data_warehouse.definitions import defs


def test_apple_voice_memos_repository_uses_sensors_for_frequent_work() -> None:
    repository = defs().get_repository_def()

    assert {
        "apple_voice_memos_drive_inbox_sensor",
        "apple_voice_memos_transcription_backlog_sensor",
        "apple_voice_memos_enrichment_backlog_sensor",
    }.issubset({sensor.name for sensor in repository.sensor_defs})
    assert {
        "apple_voice_memos_drive_ingest_every_five_minutes",
        "apple_voice_memos_transcription_every_fifteen_minutes",
    }.isdisjoint({schedule.name for schedule in repository.schedule_defs})
    assert "apple_voice_memos_enrichment_hourly" in {schedule.name for schedule in repository.schedule_defs}
