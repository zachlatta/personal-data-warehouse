"""Frequent jobs carry their own run-time cap.

On 2026-09-09 at 14:00Z, right after a deploy, seven jobs (gmail, contacts,
plaid, drive, pipeline_health, slack coverage, whatsapp) started together and
hung in their step subprocess without logging a line for 3.5 hours, until the
next deploy cancelled them. With ``max_concurrent_runs: 8`` that left one slot
for everything else: the five-minute Slack freshness and timeline syncs sat
QUEUED for up to 46 minutes each, and DM landing p95 read 42 minutes on a day
nothing else was wrong. The global run-monitoring cap (4 hours) exists for the
WhatsApp client's three-hour windows and the multi-hour user sync; a job that
finishes in seconds must not be allowed to hold a slot for four hours.
"""

from __future__ import annotations

import pytest

from personal_data_warehouse.defs import contacts_sync, gmail_settings_sync, gmail_sync, google_drive_source_sync
from personal_data_warehouse.defs import google_reconciliation
from personal_data_warehouse.defs import pipeline_health as pipeline_health_defs
from personal_data_warehouse.defs import plaid_sync, simplefin_sync, slack_sync, timeline_sync
from personal_data_warehouse.defs import search_index as search_index_defs

MAX_RUNTIME_TAG = "dagster/max_runtime"


@pytest.mark.parametrize(
    ("job", "cap_seconds"),
    [
        (pipeline_health_defs.pipeline_health_job, 900),
        (timeline_sync.timeline_sync_job, 1800),
        # Chunk build (240 s budget), index warm and the 180 s heap warm.
        (search_index_defs.search_chunks_job, 1800),
        (slack_sync.slack_workspace_sync_job, 1800),
        (slack_sync.slack_workspace_coverage_sync_job, 3600),
        # A 3 h users.list slice plus up to 30 min waiting for the Slack lock;
        # the walk resumes from its stored cursor, so the cap never loses work.
        (slack_sync.slack_workspace_user_sync_job, 13500),
        (gmail_sync.gmail_mailbox_sync_job, 3600),
        (gmail_settings_sync.gmail_settings_sync_job, 900),
        (contacts_sync.contacts_sync_job, 3600),
        (plaid_sync.plaid_finance_sync_job, 3600),
        (simplefin_sync.simplefin_finance_sync_job, 1800),
        (google_drive_source_sync.google_drive_source_sync_job, 7200),
        # A three-hour listing budget the runner enforces itself, plus room to store.
        (google_reconciliation.google_reconciliation_job, 12600),
    ],
)
def test_frequent_jobs_carry_a_run_time_cap_below_the_global_one(job, cap_seconds) -> None:
    assert MAX_RUNTIME_TAG in job.tags, f"{job.name} has no {MAX_RUNTIME_TAG} tag"
    assert int(job.tags[MAX_RUNTIME_TAG]) == cap_seconds, job.name
    assert int(job.tags[MAX_RUNTIME_TAG]) < 14400


def test_answer_benchmark_has_an_explicit_six_hour_cap() -> None:
    from personal_data_warehouse.defs.answer_benchmark import answer_benchmark_job

    # Dagster uses the job tag in place of the global four-hour fallback.
    assert int(answer_benchmark_job.tags[MAX_RUNTIME_TAG]) == 6 * 60 * 60


def test_the_user_sync_walks_inside_its_runtime_cap(monkeypatch) -> None:
    from datetime import timedelta

    captured = {}

    class Runner:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        def sync_all(self):
            return []

    monkeypatch.setattr(slack_sync, "SlackSyncRunner", Runner)
    monkeypatch.delenv("SLACK_USER_SYNC_BUDGET_SECONDS", raising=False)
    monkeypatch.delenv("SLACK_USER_SYNC_RATE_LIMIT_BUDGET_SECONDS", raising=False)
    monkeypatch.delenv("SLACK_USER_SYNC_PAGE_INTERVAL_SECONDS", raising=False)
    slack_sync.run_slack_user_sync(settings=None, warehouse=None, logger=None)
    budget = captured["user_sync_budget"]
    lock_wait = slack_sync._user_sync_lock_wait_seconds()
    cap = int(slack_sync.slack_workspace_user_sync_job.tags[MAX_RUNTIME_TAG])
    rate_limit_sleep = captured["max_rate_limit_sleep_seconds"]
    assert budget == timedelta(hours=3)
    # The walk budget is checked between pages, so the page fetched after the
    # last check can still spend the whole rate-limit sleep budget on 429s.
    assert budget.total_seconds() + rate_limit_sleep + lock_wait < cap
    assert rate_limit_sleep > 120, "the 5-minute runs' 120 s budget aborted the walk"
    assert captured["user_page_interval_seconds"] == 3.0
