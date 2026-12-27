"""The Slack freshness pass polls: nothing tells PDW which conversations moved."""

from __future__ import annotations

from datetime import UTC, datetime
from functools import partial

import pytest


class NullLog:
    def info(self, *a, **k):
        pass

    def warning(self, *a, **k):
        pass

    def error(self, *a, **k):
        pass


def _settings(monkeypatch):
    from personal_data_warehouse.config import load_settings

    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    return load_settings(require_postgres=False, require_gmail=False, require_slack=True)


class _Warehouse:
    def __init__(self):
        self.deleted = []

    def delete_slack_sync_state(self, account, team_id, object_type, object_id):
        self.deleted.append((account, team_id, object_type, object_id))


def test_the_freshness_pass_polls_and_lists_direct_conversations(monkeypatch):
    """client.counts answered team_is_restricted to a fresh, valid session on
    2026-10-01 and was removed: the pass polls every conversation when it is due
    and finds new DMs and group DMs by listing them, never by a change feed."""
    from personal_data_warehouse.defs import slack_sync as slack_defs

    captured: list[dict] = []

    class _Runner:
        def __init__(self, **kwargs):
            captured.append(kwargs)

        def sync_all(self):
            return []

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", _Runner)
    monkeypatch.setenv("SLACK_ASSET_READ_STATE_WITH_FRESHNESS", "0")
    warehouse = _Warehouse()

    slack_defs.run_slack_freshness_sync(settings=_settings(monkeypatch), warehouse=warehouse, logger=NullLog())

    assert captured and all("conversation_ids" not in kwargs for kwargs in captured)
    assert all(kwargs["discover_new_direct_conversations"] is True for kwargs in captured)
    # The retired feed's last verdict (action_required) must not keep the Slack
    # pipeline in attention forever.
    assert warehouse.deleted == [("zrl", "", "change_feed", "client.counts")]
    assert not hasattr(slack_defs, "slack_change_plan")


def _polling_stages():
    """Every run_slack_*_sync the Dagster module holds, so a new stage is covered
    the day it lands, and coverage once per stage of its rotation."""
    from personal_data_warehouse.defs import slack_sync as slack_defs

    stages = {
        name: getattr(slack_defs, name)
        for name in dir(slack_defs)
        if name.startswith("run_") and name.endswith("_sync") and "slack" in name
    }
    coverage = stages.pop("run_slack_coverage_sync")
    for slot, stage in enumerate(slack_defs.COVERAGE_STAGES):
        at = datetime(2030, 1, 1, 12, slot * 7, tzinfo=UTC)
        stages[f"coverage:{stage['key']}"] = partial(coverage, now=at)
    return stages


@pytest.mark.parametrize("old_setting", [None, "0", "1"])
def test_no_polling_stage_can_get_a_session_client(monkeypatch, old_setting):
    """Slack flagged polling with the pasted session. It is published here, and the
    retired setting is absent, off or on: every stage still gets the OAuth client,
    and none so much as reads the session."""
    from personal_data_warehouse.defs import slack_sync as slack_defs
    from personal_data_warehouse.slack_sync import SlackSyncRunner, SlackWebApiClient

    monkeypatch.delenv("SLACK_ASSET_FRESHNESS_USE_SESSION", raising=False)
    if old_setting is not None:
        monkeypatch.setenv("SLACK_ASSET_FRESHNESS_USE_SESSION", old_setting)
    monkeypatch.delenv("SLACK_ASSET_READ_STATE_WITH_FRESHNESS", raising=False)
    settings = _settings(monkeypatch)
    runners: list[SlackSyncRunner] = []
    session_reads: list[str] = []

    class _Runner(SlackSyncRunner):
        def sync_all(self):
            runners.append(self)
            return []

    class _SessionWarehouse(_Warehouse):
        def load_slack_session(self, *, account, session_key="default"):
            session_reads.append(account)
            return {"session_token": "xoxc-t", "session_cookie": "xoxd-c", "user_agent": "Mozilla/5.0"}

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", _Runner)
    stages = _polling_stages()
    assert {
        "run_slack_freshness_sync", "run_slack_public_sweep_sync", "run_slack_metadata_sync", "run_slack_user_sync",
        "run_slack_thread_sync", "run_slack_thread_backfill_sync", "run_slack_read_state_sync", "run_slack_member_sync",
        "run_intelligent_slack_sync", "coverage:im", "coverage:mpim", "coverage:private_channel",
        "coverage:private_channel_archived", "coverage:public_channel", "coverage:public_channel_archived",
    } <= set(stages)
    for name, run in stages.items():
        runners.clear()
        run(settings=settings, warehouse=_SessionWarehouse(), logger=NullLog())
        assert runners, name
        for runner in runners:
            client = runner._client_factory(settings.slack_accounts[0])
            assert type(client) is SlackWebApiClient, name
            assert client._client.token == "xoxp-test-token", name
        assert session_reads == [], name
