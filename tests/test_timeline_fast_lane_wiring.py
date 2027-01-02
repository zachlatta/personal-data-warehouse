"""Every ingest asset that lands a chat source calls the timeline fast lane when it wrote rows.

Measured 2026-09-25: WhatsApp, iMessage, Slack DMs and Gmail all landed in
p50 4-5 min / p95 9 min, almost entirely two serial five-minute clocks (the
source's own poll, then timeline_sync). Calling the fast lane from the ingest
run itself removes the second clock. A run that wrote nothing must not pay
for it, and a fast-lane failure must never fail ingestion.
"""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

from dagster import build_asset_context

from personal_data_warehouse.defs import agent_sessions_drive_ingest as agent_defs
from personal_data_warehouse.defs import gmail_sync as gmail_defs
from personal_data_warehouse.defs import slack_sync as slack_defs

URL = "postgresql://example/warehouse"


@contextmanager
def _acquired(**_kwargs):
    yield True


class _FakeWarehouse:
    def close(self) -> None:
        pass


class _Settings(SimpleNamespace):
    postgres_database_url = URL


def _runner_returning(summary):
    class _Runner:
        def __init__(self, **_kwargs) -> None:
            pass

        def sync(self):
            return summary

    return _Runner


def _capture(monkeypatch, module):
    calls: list[dict] = []

    def fake_land(*, postgres_url, sources, logger):
        calls.append({"postgres_url": postgres_url, "sources": list(sources)})
        return {"enabled": True, "rows": 1, "adapters": [], "seconds": 0.1, "skipped": [], "errors": {}}

    monkeypatch.setattr(module, "land_sources_on_timeline", fake_land)
    return calls


def test_agent_sessions_land_on_the_timeline_only_when_the_ingest_wrote_rows(monkeypatch) -> None:
    """Every other Drive inbox: tests/test_drive_inboxes.py."""
    monkeypatch.setattr(agent_defs, "load_settings", lambda **_k: _Settings(agent_sessions=object()))
    monkeypatch.setattr(agent_defs, "warehouse_from_settings", lambda _s: _FakeWarehouse())
    monkeypatch.setattr(agent_defs, "INBOX", SimpleNamespace(iter_batch_payloads=lambda **_k: iter(())))
    monkeypatch.setattr(agent_defs, "_agent_sessions_object_store", lambda _s: object())
    calls = _capture(monkeypatch, agent_defs)

    def run(events: int):
        summary = SimpleNamespace(batches_seen=1, events_written=events, files_promoted=1)
        monkeypatch.setattr(agent_defs, "AgentSessionsDriveIngestRunner", _runner_returning(summary))
        return agent_defs.agent_sessions_drive_ingest(build_asset_context()).metadata["timeline_fast_lane"].value

    assert run(0) == {"enabled": False, "rows": 0}
    assert calls == [], "nothing written, nothing to land"
    assert run(3)["rows"] == 1
    assert calls == [{"postgres_url": URL, "sources": ["agent_sessions"]}]


def test_gmail_poll_lands_gmail_on_the_timeline_in_each_tick_that_wrote(monkeypatch) -> None:
    from personal_data_warehouse.gmail_sync import GmailPollSummary

    monkeypatch.setattr(gmail_defs, "load_settings", lambda **_k: _Settings(gmail_accounts=()))
    monkeypatch.setattr(gmail_defs, "build_attachment_object_store_factory", lambda **_k: None)
    monkeypatch.setattr(gmail_defs, "warehouse_from_settings", lambda _s: _FakeWarehouse())
    calls = _capture(monkeypatch, gmail_defs)

    class _PollRunner:
        def __init__(self, **_kwargs) -> None:
            pass

        def run(self, *, config, on_messages_written):
            # Two ticks wrote; the loop calls back once per writing tick.
            on_messages_written()
            on_messages_written()
            return GmailPollSummary(ticks=5, messages_written=3)

    monkeypatch.setattr(gmail_defs, "GmailSyncRunner", _PollRunner)
    result = gmail_defs.gmail_mailbox_sync(build_asset_context())

    assert calls == [{"postgres_url": URL, "sources": ["gmail"]}] * 2
    assert result.metadata["timeline_fast_lane"].value == {"calls": 2, "rows": 2, "errors": 0}


def test_only_the_slack_freshness_stage_lands_slack_on_the_timeline(monkeypatch) -> None:
    monkeypatch.setattr(slack_defs, "load_settings", lambda **_k: _Settings())
    monkeypatch.setattr(slack_defs, "warehouse_from_settings", lambda _s: _FakeWarehouse())
    monkeypatch.setattr(slack_defs, "exclusive_sync_lock", _acquired)
    monkeypatch.setattr(slack_defs, "build_metadata", lambda: {"git_sha": "test"})
    calls = _capture(monkeypatch, slack_defs)

    def workspace(n: int):
        return SimpleNamespace(
            account="z", team_id="T1", sync_type="freshness", conversations_seen=1,
            messages_written=n, users_written=0, files_written=0,
        )

    monkeypatch.setattr(slack_defs, "run_slack_freshness_sync", lambda **_k: [workspace(0)])
    slack_defs.slack_workspace_sync(build_asset_context())
    assert calls == []

    monkeypatch.setattr(slack_defs, "run_slack_freshness_sync", lambda **_k: [workspace(4)])
    slack_defs.slack_workspace_sync(build_asset_context())
    assert calls == [{"postgres_url": URL, "sources": ["slack"]}]

    # Coverage, sweeps and the rest are history and metadata: the scheduled
    # pass lands those, the fast lane is for what a person is waiting on.
    monkeypatch.setattr(slack_defs, "run_slack_coverage_sync", lambda **_k: [workspace(4)])
    slack_defs.slack_workspace_coverage_sync(build_asset_context())
    assert len(calls) == 1


def test_agent_sessions_ingest_lands_muse_files_when_only_workspace_files_changed(monkeypatch) -> None:
    module = agent_defs
    monkeypatch.setattr(module, "load_settings", lambda **_k: _Settings(agent_sessions=object()))
    monkeypatch.setattr(module, "warehouse_from_settings", lambda _s: _FakeWarehouse())
    monkeypatch.setattr(module, "INBOX", SimpleNamespace(iter_batch_payloads=lambda **_k: iter(())))
    monkeypatch.setattr(module, "_agent_sessions_object_store", lambda _s: object())
    calls = _capture(monkeypatch, module)

    summary = SimpleNamespace(batches_seen=1, events_written=0, files_promoted=1, files_written=2)
    monkeypatch.setattr(module, "AgentSessionsDriveIngestRunner", _runner_returning(summary))
    result = module.agent_sessions_drive_ingest(build_asset_context())
    assert calls == [{"postgres_url": URL, "sources": ["muse"]}]
    assert result.metadata["muse_files_written"].value == 2

    summary = SimpleNamespace(batches_seen=1, events_written=4, files_promoted=1, files_written=1)
    monkeypatch.setattr(module, "AgentSessionsDriveIngestRunner", _runner_returning(summary))
    module.agent_sessions_drive_ingest(build_asset_context())
    assert calls[-1] == {"postgres_url": URL, "sources": ["agent_sessions", "muse"]}
