from __future__ import annotations

import re
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import personal_data_warehouse.defs.slack_sync as slack_defs
from personal_data_warehouse.config import Settings
from personal_data_warehouse.defs.slack_sync import (
    _run_locked_slack_stage,
    run_intelligent_slack_sync,
    run_slack_coverage_sync,
    run_slack_freshness_sync,
    run_slack_member_sync,
    run_slack_metadata_sync,
    run_slack_public_sweep_sync,
    run_slack_read_state_sync,
    run_slack_thread_backfill_sync,
    run_slack_thread_sync,
    run_slack_user_sync,
    slack_workspace_member_sync_hourly,
    slack_workspace_coverage_sync_every_seven_minutes,
    slack_workspace_metadata_sync_every_fifteen_minutes,
    slack_workspace_public_sweep_sync_every_five_minutes,
    slack_workspace_read_state_sync_every_five_minutes,
    slack_workspace_sync_every_five_minutes,
    slack_workspace_thread_sync_every_five_minutes,
    slack_workspace_user_sync_daily,
)
from personal_data_warehouse.slack_sync import SlackSyncSummary
from personal_data_warehouse.sync_locks import (
    exclusive_postgres_advisory_lock,
    exclusive_process_lock,
    exclusive_sync_lock,
    lock_env_prefix,
)


class _NullLogger:
    """Dagster's context.log has these; a bare SimpleNamespace does not."""

    def info(self, *args, **kwargs):
        pass

    def warning(self, *args, **kwargs):
        pass

    def error(self, *args, **kwargs):
        pass



def test_advisory_lock_ids_are_unique() -> None:
    source_dir = (
        Path(__file__).resolve().parents[1] / "src" / "personal_data_warehouse"
    )
    assert source_dir.is_dir()

    constant_pattern = re.compile(r"^([A-Z_]*LOCK_ID)\s*=\s*([0-9_]+)", re.MULTILINE)
    derived_pattern = re.compile(
        r"postgres_lock_id\s*=\s*([A-Z_]*LOCK_ID)\s*\+\s*(\d+)"
    )
    by_id: dict[int, list[str]] = {}

    for path in sorted(source_dir.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        relative_path = path.relative_to(source_dir.parent)
        constants: dict[str, int] = {}

        for name, raw in constant_pattern.findall(text):
            value = int(raw.replace("_", ""))
            constants[name] = value
            by_id.setdefault(value, []).append(f"{relative_path}:{name}")

        for name, offset in derived_pattern.findall(text):
            assert name in constants, (
                f"unresolved advisory-lock id expression: {relative_path}:{name}"
            )
            value = constants[name] + int(offset)
            by_id.setdefault(value, []).append(f"{relative_path}:{name} + {offset}")

    collisions = {value: names for value, names in by_id.items() if len(names) > 1}
    assert not collisions, f"advisory-lock id collisions: {collisions}"


def test_lock_env_prefix_normalizes_names() -> None:
    assert lock_env_prefix("slack") == "SLACK"
    assert lock_env_prefix("slack-workspace") == "SLACK_WORKSPACE"


def test_slack_sync_schedule_runs_every_five_minutes_by_default() -> None:
    assert slack_workspace_sync_every_five_minutes.cron_schedule == "*/5 * * * *"
    assert slack_workspace_sync_every_five_minutes.default_status.value == "RUNNING"
    assert slack_workspace_coverage_sync_every_seven_minutes.cron_schedule == "*/7 * * * *"
    assert slack_workspace_coverage_sync_every_seven_minutes.default_status.value == "RUNNING"
    assert slack_workspace_metadata_sync_every_fifteen_minutes.cron_schedule == "*/15 * * * *"
    assert slack_workspace_metadata_sync_every_fifteen_minutes.default_status.value == "RUNNING"
    assert slack_workspace_user_sync_daily.cron_schedule == "11 8 * * *"
    assert slack_workspace_user_sync_daily.default_status.value == "RUNNING"
    assert slack_workspace_thread_sync_every_five_minutes.cron_schedule == "*/5 * * * *"
    assert slack_workspace_thread_sync_every_five_minutes.default_status.value == "RUNNING"
    assert slack_workspace_read_state_sync_every_five_minutes.cron_schedule == "2-59/5 * * * *"
    assert slack_workspace_read_state_sync_every_five_minutes.default_status.value == "RUNNING"
    assert slack_workspace_member_sync_hourly.cron_schedule == "17 * * * *"
    assert slack_workspace_member_sync_hourly.default_status.value == "RUNNING"
    # Offset from the other */5 stages so they queue for the shared Slack lock
    # rather than all firing on the same minute.
    assert slack_workspace_public_sweep_sync_every_five_minutes.cron_schedule == "4-59/5 * * * *"
    assert slack_workspace_public_sweep_sync_every_five_minutes.default_status.value == "RUNNING"


def test_slack_freshness_sync_runs_priority_cycle(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="test",
                    conversations_seen=1,
                    messages_written=2,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_freshness_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    # ONE freshness runner over all four types, not four. Each runner pays a
    # fixed preamble (ensure_slack_tables, the full sync-state read, auth.test,
    # and a derived_slack.inbox_items refresh on the way out); measured
    # 2026-09-16 that was ~4 minutes per type, so a 5-minute cron ran 8-23
    # minutes and DM landing p95 sat at ~30 minutes. The per-type windows and
    # limits survive as maps the runner applies per priority group.
    assert len(summaries) == 2
    freshness = calls[0]
    assert freshness["conversation_types"] == ("im", "mpim", "private_channel", "public_channel")
    assert freshness["freshness_priority"]
    assert freshness["use_existing_conversations"] is True
    assert freshness["freshness_window_by_type"] == {
        "im": timedelta(minutes=240),
        "mpim": timedelta(minutes=240),
        "private_channel": timedelta(minutes=180),
        "public_channel": timedelta(minutes=120),
    }
    # A poll-only pass schedules every DM, group DM and private channel by when it
    # is due, so their caps cover all of them (~3,700 / ~2,900 / ~120 on
    # 2026-10-01); the old 500/250/100 activity caps dropped the long tail before
    # scheduling could reach it. Public channels keep their cap: the public sweep
    # rotates the rest.
    assert freshness["freshness_limit_by_type"] == {
        "im": 10000,
        "mpim": 10000,
        "private_channel": 1000,
        "public_channel": 100,
    }
    # The blanket poll's warm tier: conversations active in the last two weeks
    # are rotated in after the ones active inside the freshness window.
    assert freshness["freshness_warm_window"] == timedelta(days=14)
    # Three minutes of polling, so the whole run -- ~10s of preamble, the
    # polls, the read-state pass and the timeline fast lane -- fits its
    # five-minute schedule. At 240s the pass used to be cut at ~180s by the
    # rate-limit sleep budget anyway; once the sweep gave calls back
    # (2026-11-11) passes ran the full 240s and the runs took 4m53s-5m32s,
    # so the next tick was skipped and a hot DM waited ten minutes.
    assert freshness["freshness_pass_budget"] == timedelta(seconds=180)
    assert all(call["sync_users"] is False for call in calls)
    assert all(call["sync_members"] is False for call in calls)
    # Freshness fetches replies inline so brand-new threads are captured complete.
    assert freshness["sync_thread_replies"] is True
    # A rate-limit budget hit stops the pass gracefully instead of failing the run.
    assert freshness["skip_known_errors"] is True


def test_slack_freshness_sync_piggybacks_read_state(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="test",
                    conversations_seen=1,
                    messages_written=2,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_freshness_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert len(summaries) == 2
    assert calls[-1]["sync_conversation_info_only"] is True
    assert calls[-1]["conversation_limit"] == 25


def _coverage_test_settings() -> Settings:
    return Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )


def _record_coverage_runner_calls(monkeypatch) -> list[dict]:
    calls: list[dict] = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="test",
                    conversations_seen=1,
                    messages_written=2,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    return calls


def test_slack_coverage_sync_runs_current_stage(monkeypatch) -> None:
    calls = _record_coverage_runner_calls(monkeypatch)
    settings = _coverage_test_settings()

    # The coverage job fires every 7 minutes, so stages rotate over minute // 7.
    # Fire-slot 1 (minutes 7..13) is the mpim stage.
    summaries = run_slack_coverage_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
        now=datetime(2026, 4, 24, 17, 7, tzinfo=UTC),
    )

    assert len(summaries) == 1
    coverage_call = calls[0]
    assert coverage_call["use_existing_conversations"] is True
    assert coverage_call["conversation_types"] == ("mpim",)
    assert coverage_call["not_full_only"] is True
    assert coverage_call["skip_known_errors"] is True
    assert coverage_call["conversation_limit"] == 50
    # Coverage must not force a full sync; channels with a partial cursor need to
    # resume from cursor, not restart from the start of history. Forcing full sync
    # on every coverage pass exhausted the rate-limit budget on huge channels
    # before any progress could be recorded.
    assert coverage_call["settings"] is settings
    assert coverage_call["settings"].slack_force_full_sync is False


def test_slack_coverage_sync_includes_im_backfill_stage(monkeypatch) -> None:
    # IMs (DMs) have no path other than coverage to backfill history that predates
    # the freshness window, so the rotation must include an `im` stage. Fire-slot 6
    # (minutes 42..48) is that stage.
    calls = _record_coverage_runner_calls(monkeypatch)
    settings = _coverage_test_settings()

    summaries = run_slack_coverage_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
        now=datetime(2026, 4, 24, 17, 42, tzinfo=UTC),
    )

    assert len(summaries) == 1
    coverage_call = calls[0]
    assert coverage_call["conversation_types"] == ("im",)
    assert coverage_call["not_full_only"] is True
    assert coverage_call["skip_known_errors"] is True
    assert coverage_call["conversation_limit"] == 50


def test_slack_coverage_rotation_reaches_every_stage_under_seven_minute_cron(monkeypatch) -> None:
    # Regression: stage selection must rotate across all conversation kinds when
    # driven by the */7 cron. A naive minute % 7 collapses to a single stage (every
    # */7 fire-minute is congruent to 0 mod 7); minute // 7 cycles through them.
    settings = _coverage_test_settings()
    fire_minutes = [m for m in range(60) if m % 7 == 0]  # 0,7,14,...,56
    seen_types: set[tuple[str, ...]] = set()

    for minute in fire_minutes:
        calls = _record_coverage_runner_calls(monkeypatch)
        run_slack_coverage_sync(
            settings=settings,
            warehouse=SimpleNamespace(),
            logger=_NullLogger(),
            now=datetime(2026, 4, 24, 17, minute, tzinfo=UTC),
        )
        seen_types.add(calls[0]["conversation_types"])

    assert ("im",) in seen_types
    assert ("mpim",) in seen_types
    assert ("private_channel",) in seen_types
    assert ("public_channel",) in seen_types


def test_slack_public_sweep_polls_public_channels_regardless_of_membership(monkeypatch) -> None:
    # The sweep is the only stage that reaches a public channel Zach is not in
    # once its backfill is complete: the change feed reports only conversations
    # he participates in, and coverage drops a channel the moment its history is
    # marked full. Its per-run limits are the sustained API call rate it adds.
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="public_sweep",
                    conversations_seen=50,
                    messages_written=7,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    monkeypatch.delenv("SLACK_ASSET_SWEEP_HOT_LIMIT", raising=False)
    monkeypatch.delenv("SLACK_ASSET_SWEEP_COLD_LIMIT", raising=False)
    monkeypatch.delenv("SLACK_ASSET_SWEEP_HOT_DAYS", raising=False)

    summaries = run_slack_public_sweep_sync(
        settings=_coverage_test_settings(),
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert len(summaries) == 1
    call = calls[0]
    assert call["sync_public_sweep_only"] is True
    # Forty polls a run (the twenty given back from sixty on 2026-11-11 go to
    # the freshness pass, which shares the conversations.history budget), split
    # by where the channels are: measured 2026-12-02, 1,341 live public
    # channels spoke within the week and 14,235 did not, so 30/10 (set for
    # 9,395/5,549 on 2026-11-11) walked the cold bucket in ~5.5 days, past the
    # four-day cycle. Fifteen and twenty-five put the rotations at ~7.5h and
    # ~48h; every 5-minute run is 288 a day.
    assert call["sweep_hot_limit"] + call["sweep_cold_limit"] == 40
    four_days_of_runs = 4 * 288
    assert call["sweep_cold_limit"] * four_days_of_runs >= 14_235 * 1.5
    assert call["sweep_hot_limit"] * four_days_of_runs >= 1_341 * 4
    assert (call["sweep_hot_limit"], call["sweep_cold_limit"]) == (15, 25)
    assert call["sweep_hot_within_days"] == 7
    assert call["skip_known_errors"] is True
    # Replies are left to the thread-backfill drain, as coverage does: fetching
    # them inline would spend the whole rate budget inside one busy channel
    # while thirteen thousand others wait for their turn.
    assert call["sync_thread_replies"] is False


def test_slack_public_sweep_runs_in_its_own_lane(monkeypatch) -> None:
    # On the shared lock the stage with 13k conversations to walk would get
    # whatever is left after six stages whose candidate sets are hundreds.
    captured = {}

    @contextmanager
    def fake_lock(**kwargs):
        captured.update(kwargs)
        yield False

    monkeypatch.setattr(slack_defs, "exclusive_sync_lock", fake_lock)
    monkeypatch.setattr(slack_defs, "load_settings", lambda **kwargs: SimpleNamespace())
    monkeypatch.setattr(slack_defs, "warehouse_from_settings", lambda settings: SimpleNamespace())
    monkeypatch.setattr(slack_defs, "build_metadata", lambda: {"git_sha": "test"})

    _run_locked_slack_stage(
        SimpleNamespace(log=_NullLogger()),
        stage_name="public_sweep",
        run_fn=slack_defs.run_slack_public_sweep_sync,
        lock_name="slack-public-sweep",
        postgres_lock_id=slack_defs.SLACK_PUBLIC_SWEEP_POSTGRES_LOCK_ID,
    )

    assert captured["name"] == "slack-public-sweep"
    assert captured["postgres_lock_id"] == slack_defs.SLACK_PUBLIC_SWEEP_POSTGRES_LOCK_ID
    assert captured["postgres_lock_id"] != slack_defs.SLACK_SYNC_POSTGRES_LOCK_ID


def test_slack_public_sweep_limits_are_tunable_for_a_catch_up(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return []

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    monkeypatch.setenv("SLACK_ASSET_SWEEP_HOT_LIMIT", "80")
    monkeypatch.setenv("SLACK_ASSET_SWEEP_COLD_LIMIT", "120")
    monkeypatch.setenv("SLACK_ASSET_SWEEP_HOT_DAYS", "3")

    run_slack_public_sweep_sync(
        settings=_coverage_test_settings(),
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert calls[0]["sweep_hot_limit"] == 80
    assert calls[0]["sweep_cold_limit"] == 120
    assert calls[0]["sweep_hot_within_days"] == 3


def test_slack_metadata_sync_refreshes_one_conversation_type(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="test",
                    conversations_seen=1,
                    messages_written=0,
                    users_written=1,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_metadata_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
        now=datetime(2026, 4, 24, 17, 15, tzinfo=UTC),
    )

    assert len(summaries) == 1
    assert calls[0]["sync_conversations_only"] is True
    assert calls[0]["conversation_types"] == ("mpim",)
    # A bounded slice per run, but wide enough that a resumable walk cycles the
    # whole list in a few runs rather than a day. Page 1 alone is what left 172
    # group DMs and 1,948 public channels undiscovered for three months.
    assert calls[0]["conversation_page_limit"] == 5


def test_slack_user_sync_refreshes_all_users_without_messages(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="test",
                    conversations_seen=0,
                    messages_written=0,
                    users_written=1,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_user_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert len(summaries) == 1
    assert calls[0]["sync_users"] is True
    assert "user_page_limit" not in calls[0]
    assert calls[0]["use_existing_conversations"] is True
    assert calls[0]["conversation_limit"] == 0
    assert calls[0]["sync_thread_replies"] is False


def test_slack_user_sync_lock_contention_raises_for_retry(monkeypatch) -> None:
    @contextmanager
    def fake_lock(**_kwargs):
        yield False

    class FakeLog:
        def warning(self, *_args):
            pass

    monkeypatch.setattr(slack_defs, "exclusive_sync_lock", fake_lock)
    monkeypatch.setattr(slack_defs, "load_settings", lambda **_kwargs: SimpleNamespace())
    monkeypatch.setattr(slack_defs, "warehouse_from_settings", lambda _settings: SimpleNamespace())

    try:
        _run_locked_slack_stage(
            SimpleNamespace(log=FakeLog()),
            stage_name="users",
            run_fn=lambda **_kwargs: [],
            fail_on_lock_contention=True,
        )
    except RuntimeError as exc:
        assert "could not acquire" in str(exc)
    else:
        raise AssertionError("expected RuntimeError")


def test_run_locked_slack_stage_forwards_lock_wait_seconds(monkeypatch) -> None:
    captured: dict[str, object] = {}

    @contextmanager
    def fake_lock(**kwargs):
        captured.update(kwargs)
        yield True

    class FakeLog:
        def info(self, *_args, **_kwargs):
            pass

        def warning(self, *_args, **_kwargs):
            pass

    monkeypatch.setattr(slack_defs, "exclusive_sync_lock", fake_lock)
    monkeypatch.setattr(slack_defs, "load_settings", lambda **_kwargs: SimpleNamespace())
    monkeypatch.setattr(slack_defs, "warehouse_from_settings", lambda _settings: SimpleNamespace())
    monkeypatch.setattr(slack_defs, "build_metadata", lambda: {"git_sha": "test"})

    _run_locked_slack_stage(
        SimpleNamespace(log=FakeLog()),
        stage_name="users",
        run_fn=lambda **_kwargs: [],
        lock_wait_seconds=1800,
    )

    assert captured["wait_seconds"] == 1800


def test_user_sync_lock_wait_seconds_default_and_override(monkeypatch) -> None:
    monkeypatch.delenv("SLACK_USER_SYNC_LOCK_WAIT_SECONDS", raising=False)
    assert slack_defs._user_sync_lock_wait_seconds() == 1800
    monkeypatch.setenv("SLACK_USER_SYNC_LOCK_WAIT_SECONDS", "600")
    assert slack_defs._user_sync_lock_wait_seconds() == 600


def test_slack_thread_sync_backfills_known_threads_conservatively(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="thread_replies",
                    conversations_seen=1,
                    messages_written=2,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_thread_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert len(summaries) == 1
    assert calls[0]["sync_users"] is False
    assert calls[0]["sync_members"] is False
    assert calls[0]["sync_thread_replies_only"] is True
    assert calls[0]["skip_completed_threads"] is True
    assert calls[0]["skip_known_errors"] is True
    assert calls[0]["thread_order"] == "recent"
    assert calls[0]["thread_limit"] == 25
    assert calls[0]["thread_since_days"] == 30


def test_slack_thread_backfill_drains_missing_replies_newest_first(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="thread_replies",
                    conversations_seen=1,
                    messages_written=2,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_thread_backfill_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert len(summaries) == 1
    assert calls[0]["sync_thread_replies_only"] is True
    assert calls[0]["thread_missing_replies_only"] is True
    # Newest-first: missing_replies_only makes each processed thread leave the
    # candidate set, so there is no churn either way — but ordering matters for
    # which gap closes first. Oldest-first left 35k+ threads from the last 90
    # days (450k+ replies) unfetched in production while the walker ground
    # through years-old history; recent threads are what queries actually hit.
    assert calls[0]["thread_order"] == "recent"
    assert calls[0]["thread_limit"] == 100
    assert calls[0]["skip_completed_threads"] is True
    assert calls[0]["skip_known_errors"] is True


def test_slack_member_sync_refreshes_private_members_conservatively(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="members",
                    conversations_seen=1,
                    messages_written=0,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_member_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert len(summaries) == 1
    assert calls[0]["sync_users"] is False
    assert calls[0]["sync_members"] is False
    assert calls[0]["sync_members_only"] is True
    assert calls[0]["use_existing_conversations"] is True
    assert calls[0]["conversation_types"] == ("private_channel",)
    assert calls[0]["conversation_limit"] == 50
    assert calls[0]["sync_thread_replies"] is False


def test_slack_read_state_sync_refreshes_recent_conversation_info(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="conversation_info",
                    conversations_seen=1,
                    messages_written=0,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_slack_read_state_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
    )

    assert len(summaries) == 1
    assert calls[0]["sync_users"] is False
    assert calls[0]["sync_members"] is False
    assert calls[0]["sync_conversation_info_only"] is True
    assert calls[0]["conversation_limit"] == 25


def test_slack_intelligent_sync_keeps_legacy_combined_behavior(monkeypatch) -> None:
    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl",
                    team_id="T1",
                    sync_type="test",
                    conversations_seen=1,
                    messages_written=2,
                    users_written=0,
                    files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    settings = Settings(
        gmail_accounts=(),
        gmail_oauth_client_secrets_json=None,
        gmail_scopes=(),
        gmail_page_size=500,
        gmail_include_spam_trash=True,
        gmail_force_full_sync=False,
        gmail_full_sync_query=None,
        gmail_attachment_max_bytes=25 * 1024 * 1024,
        gmail_attachment_text_max_chars=1_000_000,
        gmail_attachment_backfill_batch_size=100,
        slack_accounts=(),
        slack_page_size=200,
        slack_lookback_days=14,
        slack_thread_audit_days=30,
        slack_force_full_sync=False,
    )

    summaries = run_intelligent_slack_sync(
        settings=settings,
        warehouse=SimpleNamespace(),
        logger=_NullLogger(),
        now=datetime(2026, 4, 24, 17, 1, tzinfo=UTC),
    )

    # freshness (4 types) + read_state + coverage + public sweep.
    assert len(summaries) == 4
    assert len(calls) == 4


def test_exclusive_process_lock_is_non_blocking(tmp_path) -> None:
    lock_path = tmp_path / "sync.lock"

    with exclusive_process_lock(lock_path) as first_acquired:
        assert first_acquired
        with exclusive_process_lock(lock_path) as second_acquired:
            assert not second_acquired


def test_exclusive_sync_lock_uses_named_postgres_url(monkeypatch) -> None:
    calls: list[tuple[str, int, float | None]] = []

    @contextmanager
    def fake_postgres_lock(postgres_url: str, lock_id: int, *, wait_seconds: float | None = None):
        calls.append((postgres_url, lock_id, wait_seconds))
        yield True

    monkeypatch.setenv("SLACK_SYNC_LOCK_POSTGRES_URL", "postgresql://postgres/slack")
    monkeypatch.setattr(
        "personal_data_warehouse.sync_locks.exclusive_postgres_advisory_lock",
        fake_postgres_lock,
    )

    with exclusive_sync_lock(name="slack", postgres_lock_id=1234) as acquired:
        assert acquired

    assert calls == [("postgresql://postgres/slack", 1234, None)]


def test_exclusive_sync_lock_forwards_wait_seconds(monkeypatch) -> None:
    calls: list[tuple[str, int, float | None]] = []

    @contextmanager
    def fake_postgres_lock(postgres_url: str, lock_id: int, *, wait_seconds: float | None = None):
        calls.append((postgres_url, lock_id, wait_seconds))
        yield True

    monkeypatch.setenv("SLACK_SYNC_LOCK_POSTGRES_URL", "postgresql://postgres/slack")
    monkeypatch.setattr(
        "personal_data_warehouse.sync_locks.exclusive_postgres_advisory_lock",
        fake_postgres_lock,
    )

    with exclusive_sync_lock(name="slack", postgres_lock_id=1234, wait_seconds=42) as acquired:
        assert acquired

    assert calls == [("postgresql://postgres/slack", 1234, 42)]


def test_exclusive_postgres_advisory_lock_releases_all_session_locks(monkeypatch) -> None:
    import psycopg2

    commands: list[str] = []

    class FakeCursor:
        def execute(self, sql, params=None) -> None:
            commands.append(sql)

        def fetchone(self):
            return (True,)

        def close(self) -> None:
            commands.append("cursor.close")

    class FakeConnection:
        autocommit = False

        def cursor(self):
            return FakeCursor()

        def close(self) -> None:
            commands.append("connection.close")

    monkeypatch.setattr(psycopg2, "connect", lambda postgres_url, **_kwargs: FakeConnection())

    with exclusive_postgres_advisory_lock("postgresql://postgres/locks", 1234) as acquired:
        assert acquired

    assert "SELECT pg_try_advisory_lock(%s)" in commands
    assert "SELECT pg_advisory_unlock_all()" in commands
    assert commands[-2:] == ["cursor.close", "connection.close"]


def test_exclusive_process_lock_times_out_when_held(tmp_path) -> None:
    lock_path = tmp_path / "sync.lock"

    with exclusive_process_lock(lock_path) as first_acquired:
        assert first_acquired
        # A bounded wait gives up and reports failure when the holder never releases.
        with exclusive_process_lock(lock_path, wait_seconds=0.2) as second_acquired:
            assert not second_acquired


def test_exclusive_process_lock_waits_for_release(tmp_path) -> None:
    import threading
    import time

    lock_path = tmp_path / "sync.lock"
    holder = exclusive_process_lock(lock_path)
    assert holder.__enter__() is True

    def release_after_delay() -> None:
        time.sleep(0.2)
        holder.__exit__(None, None, None)

    releaser = threading.Thread(target=release_after_delay)
    releaser.start()
    try:
        # The blocking waiter queues behind the holder and acquires once it frees.
        with exclusive_process_lock(lock_path, wait_seconds=5) as acquired:
            assert acquired
    finally:
        releaser.join()
