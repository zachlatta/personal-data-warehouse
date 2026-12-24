from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse.config import load_settings
from personal_data_warehouse.slack_sync import (
    SLACK_FRESHNESS_DUE_INTERVALS,
    iter_cursor_pages,
    SlackRateLimitedError,
    SlackApiCallError,
    SlackWebApiClient,
    SlackSyncRunner,
    SlackTransientError,
    conversation_to_row,
    conversation_activity_ts,
    conversation_may_have_activity_since,
    file_rows_from_message,
    iter_cursor_items,
    message_to_row,
    reaction_rows_from_message,
    slack_account_identity_to_row,
    team_to_row,
    ts_to_datetime,
    user_to_row,
)


class NullLogger:
    def info(self, *args, **kwargs):
        pass

    def warning(self, *args, **kwargs):
        pass


class FakeSlackClient:
    def __init__(self, responses):
        self.responses = {method: list(values) for method, values in responses.items()}
        self.calls = []

    def call(self, method, **params):
        self.calls.append((method, params))
        values = self.responses.get(method, [])
        if not values:
            raise AssertionError(f"Unexpected Slack call: {method} {params}")
        value = values.pop(0)
        if isinstance(value, Exception):
            raise value
        return value


class FakeWarehouse:
    def __init__(self, states=None):
        self.states = states or {}
        self.ensure_calls = 0
        self.conversation_payloads = []
        self.conversation_payload_calls = []
        self.public_sweep_payloads = []
        self.public_sweep_calls = []
        self.conversation_touches = []
        self.member_candidate_payloads = []
        self.member_candidate_calls = []
        self.read_state_candidate_calls = []
        self.read_state_touches = []
        self.thread_refs = []
        self.thread_ref_calls = []
        self.teams = []
        self.identities = []
        self.users = []
        self.conversations = []
        self.members = []
        self.member_replacements = []
        self.messages = []
        self.reactions = []
        self.files = []
        self.state_updates = []
        self.account_state_refreshes = []
        self.inactivated_conversations = []
        self.existing_message_ids: set[str] = set()
        # (account, team_id, conversation_id) -> high-water message ts, used to
        # derive a fallback cursor for conversations whose stored cursor was lost.
        self.message_high_water: dict[tuple[str, str, str], float] = {}
        # (account, team_id, conversation_id) -> oldest top-level message ts we
        # hold, the floor coverage backfills below.
        self.message_low_water: dict[tuple[str, str, str], str] = {}
        self.low_water_calls = []
        self.known_conversation_id_calls: list[list[str]] = []
        self.state_loads: list[str] = []
        self.thread_state_calls: list[list[str]] = []

    def ensure_slack_tables(self):
        self.ensure_calls += 1

    def load_slack_non_thread_sync_state(self):
        self.state_loads.append("non_thread")
        return {key: state for key, state in self.states.items() if key[2] != "thread"}

    def load_slack_thread_sync_state(self, *, account, team_id, object_ids):
        wanted = list(object_ids)
        self.thread_state_calls.append(wanted)
        return {
            key: state
            for key, state in self.states.items()
            if key[:3] == (account, team_id, "thread") and key[3] in set(wanted)
        }

    def insert_slack_teams(self, rows):
        self.teams.extend(rows)

    def insert_slack_account_identities(self, rows):
        self.identities.extend(rows)

    def insert_slack_users(self, rows):
        self.users.extend(rows)

    def insert_slack_conversations(self, rows):
        self.conversations.extend(rows)

    def load_slack_conversation_payloads(
        self,
        *,
        account,
        team_id,
        include_archived=False,
        archived_only=False,
        conversation_types=(),
        not_full_only=False,
        zero_messages_only=False,
        skip_known_errors=False,
        limit=None,
        conversation_ids=None,
    ):
        self.conversation_payload_calls.append(
            {
                "conversation_ids": conversation_ids,
                "account": account,
                "team_id": team_id,
                "include_archived": include_archived,
                "archived_only": archived_only,
                "conversation_types": conversation_types,
                "not_full_only": not_full_only,
                "zero_messages_only": zero_messages_only,
                "skip_known_errors": skip_known_errors,
                "limit": limit,
            }
        )
        payloads = []
        for payload in self.conversation_payloads:
            is_archived = bool(payload.get("is_archived"))
            if archived_only and not is_archived:
                continue
            if not include_archived and not archived_only and is_archived:
                continue
            if conversation_types and conversation_to_row(
                account=account,
                team_id=team_id,
                conversation=payload,
                synced_at=datetime(2026, 4, 24, tzinfo=UTC),
            )["conversation_type"] not in conversation_types:
                continue
            payloads.append(payload)
        if not_full_only:
            payloads = [
                payload
                for payload in payloads
                if self.states.get((account, team_id, "conversation", str(payload["id"])), {}).get("last_sync_type") != "full"
                or self.states.get((account, team_id, "conversation", str(payload["id"])), {}).get("status") != "ok"
            ]
        if skip_known_errors:
            # Like the warehouse: a gone verdict holds only while the
            # conversation is archived; discovery re-listing it live overrules it.
            payloads = [
                payload
                for payload in payloads
                if not payload.get("is_archived")
                or self.states.get((account, team_id, "conversation", str(payload["id"])), {}).get("status") != "gone"
            ]
        if limit is not None:
            payloads = payloads[:limit]
        return payloads

    def load_slack_public_sweep_candidate_payloads(
        self,
        *,
        account,
        team_id,
        hot_within_days=7,
        hot_limit=0,
        cold_limit=0,
    ):
        self.public_sweep_calls.append(
            {
                "account": account,
                "team_id": team_id,
                "hot_within_days": hot_within_days,
                "hot_limit": hot_limit,
                "cold_limit": cold_limit,
            }
        )
        return list(self.public_sweep_payloads)

    def touch_slack_conversation_sync_state(self, **kwargs):
        self.conversation_touches.append(kwargs)

    def touch_slack_read_state_sync_state(self, **kwargs):
        self.read_state_touches.append(kwargs)

    def load_slack_thread_parent_refs(
        self,
        *,
        account,
        team_id,
        since_ts=None,
        before_thread_ts=None,
        before_conversation_id="",
        limit=None,
        skip_completed=False,
        skip_known_errors=False,
        order="recent",
        missing_replies_only=False,
    ):
        self.thread_ref_calls.append(
            {
                "account": account,
                "team_id": team_id,
                "since_ts": since_ts,
                "before_thread_ts": before_thread_ts,
                "before_conversation_id": before_conversation_id,
                "limit": limit,
                "skip_completed": skip_completed,
                "skip_known_errors": skip_known_errors,
                "order": order,
                "missing_replies_only": missing_replies_only,
            }
        )
        refs = list(self.thread_refs)
        if before_thread_ts:
            before_key = (
                float(before_thread_ts),
                str(before_thread_ts),
                str(before_conversation_id),
            )
            refs = [
                ref
                for ref in refs
                if (
                    float(ref["thread_ts"]),
                    str(ref["thread_ts"]),
                    str(ref["conversation_id"]),
                )
                < before_key
            ]
        if skip_known_errors:
            refs = [
                ref
                for ref in refs
                if self.states.get((account, team_id, "thread", f"{ref['conversation_id']}:{ref['thread_ts']}"), {}).get("status")
                != "gone"
            ]
        if skip_completed:
            refs = [
                ref
                for ref in refs
                if not thread_state_covers_ref(
                    self.states.get((account, team_id, "thread", f"{ref['conversation_id']}:{ref['thread_ts']}"), {}),
                    ref,
                )
            ]
        if limit is not None:
            refs = refs[:limit]
        return refs

    def load_slack_read_state_candidate_payloads(self, *, account, team_id, conversation_types=(), limit=None):
        self.read_state_candidate_calls.append(
            {
                "account": account,
                "team_id": team_id,
                "conversation_types": conversation_types,
                "limit": limit,
            }
        )
        payloads = []
        for payload in self.conversation_payloads:
            if conversation_types and conversation_to_row(
                account=account,
                team_id=team_id,
                conversation=payload,
                synced_at=datetime(2026, 4, 24, tzinfo=UTC),
            )["conversation_type"] not in conversation_types:
                continue
            payloads.append(payload)
        if limit is not None:
            payloads = payloads[:limit]
        return payloads

    def load_slack_member_sync_candidate_payloads(
        self,
        *,
        account,
        team_id,
        conversation_types=(),
        limit=None,
        skip_known_errors=False,
    ):
        self.member_candidate_calls.append(
            {
                "account": account,
                "team_id": team_id,
                "conversation_types": conversation_types,
                "limit": limit,
                "skip_known_errors": skip_known_errors,
            }
        )
        payloads = []
        candidates = self.member_candidate_payloads or self.conversation_payloads
        for payload in candidates:
            if conversation_types and conversation_to_row(
                account=account,
                team_id=team_id,
                conversation=payload,
                synced_at=datetime(2026, 4, 24, tzinfo=UTC),
            )["conversation_type"] not in conversation_types:
                continue
            payloads.append(payload)
        if limit is not None:
            payloads = payloads[:limit]
        return payloads

    def insert_slack_conversation_members(self, rows):
        self.members.extend(rows)

    def replace_slack_conversation_members(self, **kwargs):
        self.member_replacements.append(kwargs)
        self.members.extend(kwargs["rows"])

    def insert_slack_messages(self, rows):
        self.messages.extend(rows)

    def insert_slack_message_reactions(self, rows):
        self.reactions.extend(rows)

    def insert_slack_files(self, rows):
        self.files.extend(rows)

    def insert_slack_sync_state(self, **kwargs):
        self.state_updates.append(kwargs)

    def mark_slack_conversation_inactive(self, *, account, team_id, conversation_id):
        self.inactivated_conversations.append(
            {"account": account, "team_id": team_id, "conversation_id": conversation_id}
        )

    def refresh_slack_account_state_items(self, **kwargs):
        self.account_state_refreshes.append(kwargs)

    def existing_slack_message_ids(self, *, account, team_id, conversation_id, oldest_ts, latest_ts):
        # The real implementation filters to is_thread_reply = 0 because
        # conversations.history doesn't return replies and including them here
        # would cause every reply in the window to be tombstoned. Tests set
        # `existing_message_ids` to the set this returns.
        return set(self.existing_message_ids)

    def load_slack_conversation_message_low_water(self, *, account, team_id, conversation_ids):
        self.low_water_calls.append(list(conversation_ids))
        wanted = {str(conversation_id) for conversation_id in conversation_ids}
        return {
            conversation_id: low_water
            for (state_account, state_team_id, conversation_id), low_water in self.message_low_water.items()
            if state_account == account and state_team_id == team_id and conversation_id in wanted
        }

    def load_slack_conversation_message_high_water(self, *, account, team_id, conversation_ids):
        wanted = {str(conversation_id) for conversation_id in conversation_ids}
        return {
            conversation_id: high_water
            for (state_account, state_team_id, conversation_id), high_water in self.message_high_water.items()
            if state_account == account and state_team_id == team_id and conversation_id in wanted
        }

    def load_slack_known_conversation_ids(self, *, account, team_id, conversation_ids):
        wanted = {str(conversation_id) for conversation_id in conversation_ids}
        self.known_conversation_id_calls.append(sorted(wanted))
        return {
            str(payload["id"])
            for payload in self.conversation_payloads
            if str(payload.get("id") or "") in wanted
        }


def test_slack_web_api_client_uses_bounded_timeout(monkeypatch):
    captured = {}

    class FakeWebClient:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setenv("SLACK_API_TIMEOUT_SECONDS", "7")
    monkeypatch.setattr("personal_data_warehouse.slack_sync.WebClient", FakeWebClient)

    SlackWebApiClient("xoxp-test-token")

    assert captured["token"] == "xoxp-test-token"
    assert captured["timeout"] == 7


def test_slack_config_uses_account_slug_for_token(monkeypatch):
    monkeypatch.delenv("GMAIL_ACCOUNTS", raising=False)
    monkeypatch.delenv("GMAIL_OAUTH_CLIENT_SECRETS_JSON", raising=False)
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    monkeypatch.setenv("SLACK_PAGE_SIZE", "123")
    monkeypatch.setenv("SLACK_LOOKBACK_DAYS", "3")
    monkeypatch.setenv("SLACK_THREAD_AUDIT_DAYS", "9")

    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)

    assert len(settings.slack_accounts) == 1
    assert settings.slack_accounts[0].account == "zrl"
    assert settings.slack_accounts[0].token == "xoxp-test-token"
    assert settings.slack_page_size == 123
    assert settings.slack_lookback_days == 3
    assert settings.slack_thread_audit_days == 9


def test_slack_config_requires_user_token_when_slack_required(monkeypatch):
    monkeypatch.delenv("GMAIL_ACCOUNTS", raising=False)
    monkeypatch.delenv("GMAIL_OAUTH_CLIENT_SECRETS_JSON", raising=False)
    monkeypatch.setenv("SLACK_ACCOUNTS", "missing")
    monkeypatch.delenv("SLACK_MISSING_TOKEN", raising=False)

    with pytest.raises(ValueError, match="SLACK_MISSING_TOKEN"):
        load_settings(require_postgres=False, require_gmail=False, require_slack=True)


def test_mapping_rows_preserve_ui_fields_and_raw_json():
    synced_at = datetime(2026, 4, 24, 12, tzinfo=UTC)
    team = team_to_row(
        account="zrl",
        auth_payload={"team_id": "T1", "team": "Hack Club", "user_id": "U1"},
        team_payload={"id": "T1", "name": "Hack Club", "domain": "hackclub"},
        synced_at=synced_at,
    )
    identity = slack_account_identity_to_row(
        account="zrl",
        team_id="T1",
        auth_payload={"team_id": "T1", "team": "Hack Club", "user_id": "U1", "url": "https://hackclub.slack.com/"},
        synced_at=synced_at,
    )
    user = user_to_row(
        account="zrl",
        team_id="T1",
        user={"id": "U2", "name": "alice", "profile": {"real_name": "Alice", "email": "a@example.com"}},
        synced_at=synced_at,
    )
    conversation = conversation_to_row(
        account="zrl",
        team_id="T1",
        conversation={"id": "C1", "name": "hq", "is_channel": True, "is_private": False},
        synced_at=synced_at,
    )
    message = message_to_row(
        account="zrl",
        team_id="T1",
        conversation_id="C1",
        message={
            "ts": "1713974400.000200",
            "thread_ts": "1713974400.000100",
            "user": "U2",
            "text": "hello",
            "reply_count": 2,
            "latest_reply": "1713974500.000000",
            "reactions": [{"name": "wave", "users": ["U1", "U2"], "count": 2}],
            "files": [{"id": "F1", "name": "doc.txt", "created": 1713974300}],
        },
        synced_at=synced_at,
    )

    assert team["team_id"] == "T1"
    assert identity["user_id"] == "U1"
    assert identity["url"] == "https://hackclub.slack.com/"
    assert user["email"] == "a@example.com"
    assert conversation["conversation_type"] == "public_channel"
    assert message["message_datetime"] == ts_to_datetime("1713974400.000200")
    assert message["parent_message_ts"] == "1713974400.000100"
    assert message["is_thread_reply"] == 1
    assert message["is_thread_parent"] == 1
    assert "hello" in message["raw_json"]

    reactions = reaction_rows_from_message(
        account="zrl",
        team_id="T1",
        conversation_id="C1",
        message=message,
        source_message={"ts": "1713974400.000200", "reactions": [{"name": "wave", "users": ["U1"], "count": 1}]},
        synced_at=synced_at,
    )
    files = file_rows_from_message(
        account="zrl",
        team_id="T1",
        conversation_id="C1",
        message_ts="1713974400.000200",
        source_message={"files": [{"id": "F1", "user": "U2", "created": 1713974300, "name": "doc.txt"}]},
        synced_at=synced_at,
    )

    assert reactions[0]["reaction_name"] == "wave"
    assert reactions[0]["user_id"] == "U1"
    assert files[0]["file_id"] == "F1"
    assert files[0]["message_ts"] == "1713974400.000200"


def test_iter_cursor_items_pages_until_next_cursor_is_empty():
    client = FakeSlackClient(
        {
            "users.list": [
                {
                    "ok": True,
                    "members": [{"id": "U1"}],
                    "response_metadata": {"next_cursor": "next"},
                },
                {"ok": True, "members": [{"id": "U2"}], "response_metadata": {}},
            ]
        }
    )

    assert list(iter_cursor_items(client, "users.list", "members", limit=2)) == [{"id": "U1"}, {"id": "U2"}]
    assert client.calls[1][1]["cursor"] == "next"


def test_cursor_pages_halve_the_page_size_when_slack_answers_fatal_error():
    # One public channel (2026-09-19) held dictionary-dump messages so large
    # that conversations.history answered Slack's generic `fatal_error` at any
    # page size of 50 or more while `limit=1` worked. Every sweep re-erred on
    # the same page, so the channel could never be read past it and the row
    # sat in slack_sync_state as a permanent error. The page is retried with
    # a smaller limit from the SAME cursor rather than given up on.
    client = FakeSlackClient(
        {
            "conversations.history": [
                SlackApiCallError("conversations.history failed: fatal_error", code="fatal_error"),
                SlackApiCallError("conversations.history failed: fatal_error", code="fatal_error"),
                {"ok": True, "messages": [{"ts": "1.0"}], "response_metadata": {"next_cursor": "c2"}},
                {"ok": True, "messages": [{"ts": "2.0"}], "response_metadata": {}},
            ]
        }
    )

    pages = list(iter_cursor_pages(client, "conversations.history", "messages", limit=200, channel="C1"))

    assert pages == [[{"ts": "1.0"}], [{"ts": "2.0"}]]
    assert [c[1]["limit"] for c in client.calls] == [200, 100, 50, 50]
    assert [c[1]["cursor"] for c in client.calls] == ["", "", "", "c2"]


def test_cursor_pages_give_up_on_fatal_error_at_the_smallest_page():
    client = FakeSlackClient(
        {
            "conversations.history": [
                SlackApiCallError("conversations.history failed: fatal_error", code="fatal_error")
                for _ in range(9)
            ]
        }
    )
    with pytest.raises(SlackApiCallError, match="fatal_error"):
        list(iter_cursor_pages(client, "conversations.history", "messages", limit=200, channel="C1"))
    assert [c[1]["limit"] for c in client.calls] == [200, 100, 50, 25, 12, 6, 3, 1]


def test_cursor_pages_do_not_shrink_for_other_api_errors():
    client = FakeSlackClient(
        {"conversations.history": [SlackApiCallError("conversations.history failed: channel_not_found", code="channel_not_found")]}
    )
    with pytest.raises(SlackApiCallError, match="channel_not_found"):
        list(iter_cursor_pages(client, "conversations.history", "messages", limit=200, channel="C1"))
    assert len(client.calls) == 1


def test_conversation_recency_uses_latest_or_cursor_state():
    # Slack's `latest.ts`, when present, is authoritative.
    assert conversation_may_have_activity_since({"latest": {"ts": "100.000001"}}, 99.0)
    assert not conversation_may_have_activity_since({"latest": {"ts": "100.000001"}}, 101.0)
    # When no `latest.ts` and no cursor state, default to including the channel.
    # Slack's `updated` (channel-property edit time) is NOT a valid message-activity
    # signal; channels with stale metadata were silently skipped under the old
    # behavior, which is what broke large stale-metadata channels.
    assert conversation_may_have_activity_since({"id": "C1"}, 999.0)
    assert conversation_may_have_activity_since({"updated": 100_000}, 99.0)
    assert conversation_may_have_activity_since({"updated": 100_000}, 200_000)
    # When our own cursor is provided, include regardless of whether we're behind
    # or ahead; the conversation_limit cap bounds the work.
    assert conversation_may_have_activity_since({}, 100.0, cursor_ts=50.0)
    assert conversation_may_have_activity_since({}, 100.0, cursor_ts=200.0)
    # A cached `latest.ts` can be arbitrarily stale (the stored payload is only
    # refreshed periodically), so it must NOT exclude a conversation we already
    # track via our own cursor. A stale latest.ts older than the window used to
    # freeze the conversation on every pass; our cursor must win.
    assert conversation_may_have_activity_since({"latest": {"ts": "100.000001"}}, 101.0, cursor_ts=50.0)

    # Sort key prefers cursor_ts (truthful) over Slack hints.
    assert conversation_activity_ts({"latest": {"ts": "120.000001"}}) == pytest.approx(120.000001)
    assert conversation_activity_ts({"updated": 120_000}) == pytest.approx(120_000)
    assert conversation_activity_ts({"updated": 120_000_000_000}) == pytest.approx(120_000_000)
    assert conversation_activity_ts({"updated": 120_000}, cursor_ts=200.0) == pytest.approx(200.0)
    assert conversation_activity_ts({"latest": {"ts": "100.0"}}, cursor_ts=200.0) == pytest.approx(200.0)


def test_runner_full_sync_collects_workspace_conversations_messages_threads_and_files(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "users.list": [{"ok": True, "members": [{"id": "U1", "name": "zach"}], "response_metadata": {}}],
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "C1", "name": "hq", "is_channel": True}],
                    "response_metadata": {},
                }
            ],
            "conversations.members": [{"ok": True, "members": ["U1"], "response_metadata": {}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974400.000100", "user": "U1", "text": "root", "reply_count": 1},
                        {"ts": "1713974300.000100", "user": "U1", "text": "file", "files": [{"id": "F1"}]},
                    ],
                    "response_metadata": {},
                }
            ],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974400.000100", "user": "U1", "text": "root", "reply_count": 1},
                        {"ts": "1713974500.000100", "thread_ts": "1713974400.000100", "user": "U1", "text": "reply"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )
    warehouse = FakeWarehouse()

    summaries = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sleep=lambda seconds: None,
    ).sync_all()

    assert summaries[0].messages_written == 4
    assert warehouse.ensure_calls == 1
    assert len(warehouse.teams) == 1
    assert warehouse.identities[0]["user_id"] == "U1"
    assert warehouse.account_state_refreshes[0]["account"] == "zrl"
    assert warehouse.account_state_refreshes[0]["team_id"] == "T1"
    assert isinstance(warehouse.account_state_refreshes[0]["synced_at"], datetime)
    assert len(warehouse.users) == 1
    assert len(warehouse.conversations) == 1
    assert len(warehouse.members) == 1
    assert {row["message_ts"] for row in warehouse.messages} == {
        "1713974300.000100",
        "1713974400.000100",
        "1713974500.000100",
    }
    assert warehouse.files[0]["file_id"] == "F1"
    assert any(update["object_type"] == "conversation" and update["cursor_ts"] == "1713974400.000100" for update in warehouse.state_updates)


def test_runner_members_only_syncs_cached_private_member_candidates(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "conversations.members": [{"ok": True, "members": ["U1", "U2"], "response_metadata": {}}],
        }
    )
    warehouse = FakeWarehouse()
    warehouse.member_candidate_payloads = [{"id": "G1", "name": "private", "is_private": True, "is_member": True}]

    summaries = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_members_only=True,
        sync_users=True,
        sync_members=False,
        use_existing_conversations=True,
        conversation_types=("private_channel",),
        conversation_limit=50,
        sleep=lambda seconds: None,
    ).sync_all()

    assert summaries[0].sync_type == "members"
    assert summaries[0].conversations_seen == 1
    assert [method for method, _params in client.calls] == ["auth.test", "team.info", "conversations.members"]
    assert warehouse.member_candidate_calls == [
        {
            "account": "zrl",
            "team_id": "T1",
            "conversation_types": ("private_channel",),
            "limit": 50,
            "skip_known_errors": False,
        }
    ]
    assert [row["user_id"] for row in warehouse.member_replacements[0]["rows"]] == ["U1", "U2"]
    assert warehouse.member_replacements[0]["conversation_id"] == "G1"
    assert warehouse.state_updates[-1]["object_type"] == "conversation_members"
    assert warehouse.state_updates[-1]["object_id"] == "G1"
    assert warehouse.state_updates[-1]["status"] == "ok"


def test_runner_members_only_records_errors_without_replacing_members(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "conversations.members": [SlackApiCallError("conversations.members failed: not_in_channel")],
        }
    )
    warehouse = FakeWarehouse()
    warehouse.member_candidate_payloads = [{"id": "G1", "name": "private", "is_private": True, "is_member": True}]

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_members_only=True,
        use_existing_conversations=True,
        conversation_types=("private_channel",),
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.member_replacements == []
    assert warehouse.members == []
    assert warehouse.state_updates[-1]["object_type"] == "conversation_members"
    assert warehouse.state_updates[-1]["object_id"] == "G1"
    # Constructed without a Slack error code, so we cannot tell it is
    # permanently gone; it stays a retryable error.
    assert warehouse.state_updates[-1]["status"] == "error"
    assert "not_in_channel" in warehouse.state_updates[-1]["error"]


def test_runner_members_only_marks_gone_channel_terminal(monkeypatch):
    # A coded gone failure from conversations.members is terminal: record the
    # 'gone' status so the members stage stops re-offering the channel and the
    # dashboard does not count it as failing forever.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "conversations.members": [
                SlackApiCallError("conversations.members failed: channel_not_found", code="channel_not_found")
            ],
        }
    )
    warehouse = FakeWarehouse()
    warehouse.member_candidate_payloads = [{"id": "G1", "name": "private", "is_private": True, "is_member": True}]

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_members_only=True,
        use_existing_conversations=True,
        conversation_types=("private_channel",),
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.state_updates[-1]["object_type"] == "conversation_members"
    assert warehouse.state_updates[-1]["object_id"] == "G1"
    assert warehouse.state_updates[-1]["status"] == "gone"
    assert "channel_not_found" in warehouse.state_updates[-1]["error"]


def test_runner_can_refresh_conversations_without_fetching_messages(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "C1", "name": "hq", "is_channel": True}],
                    "response_metadata": {"next_cursor": "next"},
                }
            ],
        }
    )
    warehouse = FakeWarehouse()

    summaries = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        conversation_page_limit=1,
        sync_conversations_only=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert summaries[0].sync_type == "conversation_refresh"
    assert summaries[0].conversations_seen == 1
    assert summaries[0].messages_written == 0
    assert len(warehouse.conversations) == 1
    assert [method for method, _params in client.calls] == ["auth.test", "team.info", "conversations.list"]


def test_runner_can_refresh_conversation_info_only(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "conversations.info": [
                {
                    "ok": True,
                    "channel": {
                        "id": "C1",
                        "name": "hq",
                        "is_channel": True,
                        "is_member": True,
                        "last_read": "1713974400.000100",
                    },
                }
            ],
        }
    )
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [{"id": "C1", "name": "hq", "is_channel": True, "is_member": True}]

    summaries = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        conversation_limit=1,
        sync_conversation_info_only=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert summaries[0].sync_type == "conversation_info"
    assert summaries[0].conversations_seen == 1
    assert summaries[0].messages_written == 0
    assert warehouse.read_state_candidate_calls[0]["limit"] == 1
    assert warehouse.conversations[0]["conversation_id"] == "C1"
    assert "last_read" in warehouse.conversations[0]["raw_json"]
    assert [method for method, _params in client.calls] == ["auth.test", "team.info", "conversations.info"]
    # The refresh is stamped, so the next run's candidates rotate past it.
    assert [touch["conversation_ids"] for touch in warehouse.read_state_touches] == [["C1"]]


def test_runner_conversation_info_stamps_a_conversation_slack_refused(monkeypatch):
    # A conversation whose info call fails is stamped too: unstamped it would
    # sort first on every run and spend a slot forever.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "conversations.info": [
                {"ok": False, "error": "channel_not_found"},
                {"ok": True, "channel": {"id": "D2", "is_im": True, "user": "U2", "last_read": "1713974400.000100"}},
            ],
        }
    )
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C1", "name": "gone", "is_channel": True, "is_member": True},
        {"id": "D2", "is_im": True, "user": "U2"},
    ]

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        conversation_limit=2,
        sync_conversation_info_only=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert [row["conversation_id"] for row in warehouse.conversations] == ["D2"]
    assert [touch["conversation_ids"] for touch in warehouse.read_state_touches] == [["C1", "D2"]]
    assert warehouse.read_state_touches[0]["team_id"] == "T1"


def test_runner_incremental_uses_lookback_and_skips_unchanged_threads(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    monkeypatch.setenv("SLACK_LOOKBACK_DAYS", "2")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    state_key = ("zrl", "T1", "conversation", "C1")
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "users.list": [{"ok": True, "members": [], "response_metadata": {}}],
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "C1", "name": "hq", "is_channel": True}],
                    "response_metadata": {},
                }
            ],
            "conversations.members": [{"ok": True, "members": [], "response_metadata": {}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1713974600.000100", "user": "U1", "text": "new"}],
                    "response_metadata": {},
                }
            ],
        }
    )
    warehouse = FakeWarehouse(states={state_key: {"cursor_ts": "1713974400.000100", "updated_at": datetime(2026, 4, 23, tzinfo=UTC)}})

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime(2026, 4, 24, 12, tzinfo=UTC),
        sleep=lambda seconds: None,
    ).sync_all()

    history_params = [params for method, params in client.calls if method == "conversations.history"][0]
    assert float(history_params["oldest"]) == pytest.approx(1713974400.000100 - 2 * 24 * 60 * 60)
    assert warehouse.messages[0]["text"] == "new"


def test_runner_retries_slack_rate_limits(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    sleeps = []
    client = FakeSlackClient(
        {
            "auth.test": [SlackRateLimitedError(retry_after=2), {"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "users.list": [{"ok": True, "members": [], "response_metadata": {}}],
            "conversations.list": [{"ok": True, "channels": [], "response_metadata": {}}],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=FakeWarehouse(),
        logger=NullLogger(),
        client_factory=lambda account: client,
        sleep=sleeps.append,
    ).sync_all()

    assert sleeps == [2]


def test_runner_fails_when_slack_rate_limit_budget_is_exceeded(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    sleeps = []
    client = FakeSlackClient(
        {
            "auth.test": [
                SlackRateLimitedError(retry_after=2),
                SlackRateLimitedError(retry_after=2),
                {"ok": True, "team_id": "T1", "team": "Hack Club"},
            ],
        }
    )

    with pytest.raises(RuntimeError, match="rate limit budget exceeded"):
        SlackSyncRunner(
            settings=settings,
            warehouse=FakeWarehouse(),
            logger=NullLogger(),
            client_factory=lambda account: client,
            sleep=sleeps.append,
            max_rate_limit_sleep_seconds=3,
        ).sync_all()

    assert sleeps == [2]


def test_runner_returns_partial_when_known_error_sync_hits_rate_limit_budget(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    sleeps = []
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_RATE_LIMITED", "name": "slow", "is_channel": True},
        {"id": "C_NOT_REACHED", "name": "later", "is_channel": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackRateLimitedError(retry_after=2),
                SlackRateLimitedError(retry_after=2),
            ],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        not_full_only=True,
        skip_known_errors=True,
        sync_thread_replies=False,
        sleep=sleeps.append,
        max_rate_limit_sleep_seconds=3,
    ).sync_all()[0]

    assert sleeps == [2]
    assert summary.conversations_seen == 2
    assert summary.messages_written == 0
    assert [params["channel"] for method, params in client.calls if method == "conversations.history"] == [
        "C_RATE_LIMITED",
        "C_RATE_LIMITED",
    ]
    assert len(warehouse.account_state_refreshes) == 1
    assert warehouse.account_state_refreshes[0]["account"] == "zrl"
    assert warehouse.account_state_refreshes[0]["team_id"] == "T1"


def test_runner_retries_transient_slack_request_failures(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    sleeps = []
    client = FakeSlackClient(
        {
            "auth.test": [SlackTransientError("read timed out"), {"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "users.list": [{"ok": True, "members": [], "response_metadata": {}}],
            "conversations.list": [{"ok": True, "channels": [], "response_metadata": {}}],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=FakeWarehouse(),
        logger=NullLogger(),
        client_factory=lambda account: client,
        sleep=sleeps.append,
    ).sync_all()

    assert sleeps == [5]


def test_call_raises_after_transient_attempts_exceed_cap(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    sleeps = []
    client = FakeSlackClient(
        {
            "some.method": [
                SlackTransientError("read timed out"),
                SlackTransientError("read timed out"),
                SlackTransientError("read timed out"),
            ],
        }
    )

    runner = SlackSyncRunner(
        settings=settings,
        warehouse=FakeWarehouse(),
        logger=NullLogger(),
        client_factory=lambda account: client,
        sleep=sleeps.append,
        max_transient_attempts=3,
    )

    with pytest.raises(SlackTransientError):
        runner._call(client, "some.method")

    assert sleeps == [5, 10]


def test_call_recovers_from_transient_failure_before_cap(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    sleeps = []
    client = FakeSlackClient(
        {
            "some.method": [
                SlackTransientError("read timed out"),
                {"ok": True, "value": "recovered"},
            ],
        }
    )

    runner = SlackSyncRunner(
        settings=settings,
        warehouse=FakeWarehouse(),
        logger=NullLogger(),
        client_factory=lambda account: client,
        sleep=sleeps.append,
        max_transient_attempts=3,
    )

    result = runner._call(client, "some.method")

    assert result == {"ok": True, "value": "recovered"}
    assert sleeps == [5]


def test_runner_can_backfill_archived_cached_conversations(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C1", "name": "active", "is_channel": True, "is_archived": False},
        {"id": "C2", "name": "old", "is_channel": True, "is_archived": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "archived"}], "response_metadata": {}}
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        archived_only=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.conversation_payload_calls[0]["archived_only"] is True
    assert [params["channel"] for method, params in client.calls if method == "conversations.history"] == ["C2"]
    assert warehouse.messages[0]["conversation_id"] == "C2"


def test_runner_can_filter_cached_conversations_by_type(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C1", "name": "public", "is_channel": True},
        {"id": "D1", "user": "U1", "is_im": True},
        {"id": "G1", "name": "group", "is_mpim": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "dm"}], "response_metadata": {}},
                {"ok": True, "messages": [{"ts": "1713974500.000100", "user": "U2", "text": "mpim"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        conversation_types=("im", "mpim"),
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.conversation_payload_calls[0]["conversation_types"] == ("im", "mpim")
    assert [params["channel"] for method, params in client.calls if method == "conversations.history"] == ["D1", "G1"]


def test_runner_can_load_only_not_full_cached_conversations(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse(
        states={("zrl", "T1", "conversation", "C_DONE"): {"status": "ok", "last_sync_type": "full"}}
    )
    warehouse.conversation_payloads = [
        {"id": "C_DONE", "name": "done", "is_channel": True},
        {"id": "C_BACKLOG", "name": "backlog", "is_channel": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "backlog"}], "response_metadata": {}}
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        not_full_only=True,
        conversation_limit=10,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.conversation_payload_calls[0]["not_full_only"] is True
    assert warehouse.conversation_payload_calls[0]["limit"] == 10
    assert [params["channel"] for method, params in client.calls if method == "conversations.history"] == ["C_BACKLOG"]


def test_runner_can_skip_known_conversation_errors(monkeypatch):
    # skip_known_errors excludes archived conversations recorded as terminally
    # 'gone' (the archived-only coverage stages); transiently-errored ones stay
    # in the candidate set for retry. A live conversation's gone verdict is
    # overruled by discovery re-listing it, so it is retried too.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse(
        states={("zrl", "T1", "conversation", "C_ERROR"): {"status": "gone", "last_sync_type": "full"}}
    )
    warehouse.conversation_payloads = [
        {"id": "C_ERROR", "name": "error", "is_channel": True, "is_archived": True},
        {"id": "C_OK", "name": "ok", "is_channel": True, "is_archived": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "ok"}], "response_metadata": {}}
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        archived_only=True,
        not_full_only=True,
        skip_known_errors=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.conversation_payload_calls[0]["skip_known_errors"] is True
    assert [params["channel"] for method, params in client.calls if method == "conversations.history"] == ["C_OK"]


def test_runner_records_conversation_errors_and_continues(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_DENIED", "name": "denied", "is_channel": True},
        {"id": "C_OK", "name": "ok", "is_channel": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackApiCallError("conversations.history failed: not_in_channel"),
                {"ok": True, "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "ok"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert any(
        update["object_type"] == "conversation"
        and update["object_id"] == "C_DENIED"
        and update["status"] == "error"
        for update in warehouse.state_updates
    )
    assert warehouse.messages[0]["conversation_id"] == "C_OK"
    # The error was constructed without a Slack error code, so we cannot tell it is
    # permanently gone and must leave the channel active for a later retry.
    assert warehouse.inactivated_conversations == []


def test_runner_full_sync_marks_gone_channel_inactive(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_GONE", "name": "gone", "is_channel": True},
        {"id": "C_OK", "name": "ok", "is_channel": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackApiCallError("conversations.history failed: channel_not_found", code="channel_not_found"),
                {"ok": True, "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "ok"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    # Gone-for-good channels record the terminal 'gone' status, not 'error':
    # nothing will ever retry them, so an error row would sit in the failing
    # count on the pipeline health dashboard forever.
    assert any(
        update["object_id"] == "C_GONE" and update["status"] == "gone"
        for update in warehouse.state_updates
    )
    assert warehouse.inactivated_conversations == [
        {"account": "zrl", "team_id": "T1", "conversation_id": "C_GONE"}
    ]
    # The run keeps going and still syncs the healthy channel.
    assert warehouse.messages[0]["conversation_id"] == "C_OK"


def test_runner_full_sync_keeps_transient_error_channel_active(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_FLAKY", "name": "flaky", "is_channel": True},
        {"id": "C_OK", "name": "ok", "is_channel": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackApiCallError("conversations.history failed: internal_error", code="internal_error"),
                {"ok": True, "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "ok"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert any(
        update["object_id"] == "C_FLAKY" and update["status"] == "error"
        for update in warehouse.state_updates
    )
    # A non-"gone" error is potentially transient; never deactivate the channel.
    assert warehouse.inactivated_conversations == []
    assert warehouse.messages[0]["conversation_id"] == "C_OK"


def test_runner_freshness_priority_skips_and_deactivates_gone_channel(monkeypatch):
    # Regression: a single channel_not_found in the freshness window used to
    # propagate out of _sync_account_freshness_priority -> sync_all and fail the
    # entire 5-minute run, discarding the window. It must now be skipped, recorded,
    # and the dead channel marked inactive while the rest of the window syncs.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_GONE", "name": "gone", "is_channel": True, "latest": {"ts": "1999.000000"}},
        {"id": "C_OK", "name": "ok", "is_channel": True, "latest": {"ts": "1995.000000"}},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackApiCallError("conversations.history failed: channel_not_found", code="channel_not_found"),
                {"ok": True, "messages": [{"ts": "1995.000000", "user": "U4", "text": "public"}], "response_metadata": {}},
            ],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()[0]

    history_channels = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert history_channels == ["C_GONE", "C_OK"]
    assert summary.sync_type == "freshness_priority"
    # Only the healthy channel's message is written; the run did not abort.
    assert summary.messages_written == 1
    assert warehouse.messages[0]["conversation_id"] == "C_OK"
    assert warehouse.inactivated_conversations == [
        {"account": "zrl", "team_id": "T1", "conversation_id": "C_GONE"}
    ]
    assert any(
        update["object_id"] == "C_GONE" and update["status"] == "gone"
        for update in warehouse.state_updates
    )


def test_runner_freshness_priority_refreshes_conversations_and_syncs_ui_order(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [
                        {"id": "C_PUBLIC", "name": "public", "is_channel": True, "latest": {"ts": "1995.000000"}},
                        {"id": "G_PRIVATE", "name": "private", "is_private": True, "latest": {"ts": "1996.000000"}},
                        {"id": "G_MPIM", "name": "mpim", "is_mpim": True, "latest": {"ts": "1997.000000"}},
                        {"id": "D_OLD", "user": "U0", "is_im": True, "latest": {"ts": "1000.000000"}},
                        {"id": "D_NEW", "user": "U1", "is_im": True, "latest": {"ts": "1999.000000"}},
                    ],
                    "response_metadata": {},
                }
            ],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1999.000000", "user": "U1", "text": "dm"}], "response_metadata": {}},
                {"ok": True, "messages": [{"ts": "1997.000000", "user": "U2", "text": "group"}], "response_metadata": {}},
                {"ok": True, "messages": [{"ts": "1996.000000", "user": "U3", "text": "private"}], "response_metadata": {}},
                {"ok": True, "messages": [{"ts": "1995.000000", "user": "U4", "text": "public"}], "response_metadata": {}},
            ],
        }
    )
    warehouse = FakeWarehouse()

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()[0]

    list_params = [params for method, params in client.calls if method == "conversations.list"][0]
    history_params = [params for method, params in client.calls if method == "conversations.history"]
    assert list_params["exclude_archived"] == "true"
    assert list_params["types"] == "public_channel,private_channel,mpim,im"
    assert [params["channel"] for params in history_params] == ["D_NEW", "G_MPIM", "G_PRIVATE", "C_PUBLIC"]
    assert all(float(params["oldest"]) == pytest.approx(1400.0) for params in history_params)
    assert summary.sync_type == "freshness_priority"
    assert summary.conversations_seen == 4
    assert summary.messages_written == 4
    assert len(warehouse.conversations) == 5


def test_runner_freshness_priority_can_use_cached_conversations_for_fast_polls(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_PUBLIC", "name": "public", "is_channel": True, "latest": {"ts": "1995.000000"}},
        {"id": "D_NEW", "user": "U1", "is_im": True, "latest": {"ts": "1999.000000"}},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1999.000000", "user": "U1", "text": "dm"}], "response_metadata": {}},
                {"ok": True, "messages": [{"ts": "1995.000000", "user": "U4", "text": "public"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert not any(method == "conversations.list" for method, _params in client.calls)
    assert [params["channel"] for method, params in client.calls if method == "conversations.history"] == ["D_NEW", "C_PUBLIC"]
    assert warehouse.conversation_payload_calls[0]["include_archived"] is False


def test_runner_freshness_priority_stops_gracefully_when_rate_limit_budget_is_exceeded(monkeypatch):
    # Regression: the freshness stage (slack_workspace_sync) was the only Slack job
    # that hard-failed when the per-runner rate-limit budget was exhausted, because
    # _sync_account_freshness_priority let SlackRateLimitBudgetExceeded propagate out
    # of sync_all (~33% of prod runs failed this way). With skip_known_errors=True it
    # now stops gracefully, persisting the history cursor so the next pass resumes.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    sleeps = []
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "D_SLOW", "user": "U1", "is_im": True, "latest": {"ts": "1999.000000"}},
        {"id": "D_NOT_REACHED", "user": "U2", "is_im": True, "latest": {"ts": "1999.000000"}},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackRateLimitedError(retry_after=2),
                SlackRateLimitedError(retry_after=2),
            ],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        skip_known_errors=True,
        sync_thread_replies=False,
        sleep=sleeps.append,
        max_rate_limit_sleep_seconds=3,
    ).sync_all()[0]

    assert sleeps == [2]
    assert summary.sync_type == "freshness_priority"
    assert summary.conversations_seen == 1
    # Stopped before touching the second conversation rather than failing the run.
    history_channels = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert set(history_channels) == {"D_SLOW"}
    assert "D_NOT_REACHED" not in history_channels


def test_runner_freshness_priority_fetches_thread_replies_inline(monkeypatch):
    # Regression: the freshness sync used to skip replies (sync_thread_replies=False),
    # so brand-new threads landed in the warehouse as a lone parent and their replies
    # fell to a heavily throttled backfill job. With inline replies enabled, a thread
    # parent that appears in the recent window is captured complete in the same pass.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_PUBLIC", "name": "public", "is_channel": True, "latest": {"ts": "1999.000000"}},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1999.000000", "user": "U1", "text": "parent", "reply_count": 2}],
                    "response_metadata": {},
                },
            ],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1999.000000", "user": "U1", "text": "parent", "reply_count": 2},
                        {"ts": "1999.000100", "thread_ts": "1999.000000", "user": "U2", "text": "reply one"},
                        {"ts": "1999.000200", "thread_ts": "1999.000000", "user": "U3", "text": "reply two"},
                    ],
                    "response_metadata": {},
                },
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=True,
        sleep=lambda seconds: None,
    ).sync_all()

    replies_calls = [params for method, params in client.calls if method == "conversations.replies"]
    assert [params["channel"] for params in replies_calls] == ["C_PUBLIC"]
    assert replies_calls[0]["ts"] == "1999.000000"
    stored_replies = {
        row["message_ts"] for row in warehouse.messages if row["is_thread_reply"] == 1
    }
    assert stored_replies == {"1999.000100", "1999.000200"}


def test_runner_freshness_priority_syncs_stuck_channel_without_latest_metadata(monkeypatch):
    # Regression: Slack does not populate `latest` for channels in stored payloads,
    # so the freshness path used to fall back to `conversation.updated` (channel-
    # property edit time, not message activity), which silently skipped any
    # channel whose metadata had not changed recently. With cursor-aware filtering
    # the channel is included via its stored sync_state.cursor_ts.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        # No `latest.ts`. `updated` is before the freshness window (oldest_ts=1400).
        # Under the old behavior this channel would have been skipped silently
        # because the activity filter fell back to `updated < oldest_ts`.
        {"id": "C_STUCK", "name": "large-channel", "is_channel": True, "updated": 500},
    ]
    warehouse.states = {
        ("zrl", "T1", "conversation", "C_STUCK"): {
            "cursor_ts": "1900.000000",
            "last_sync_type": "partial",
            "status": "ok",
        }
    }
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1999.000000", "user": "U1", "text": "fresh"}],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    history_channels = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert history_channels == ["C_STUCK"]


def test_runner_freshness_priority_syncs_frozen_dm_with_stale_latest_metadata(monkeypatch):
    # Regression (stale-latest DM freeze): some IM payloads carry a `latest.ts` from an
    # earlier conversations.info read. That cached `latest.ts` goes stale because the
    # stored payload is only refreshed periodically, and the activity filter used it to
    # *exclude* the DM on every freshness pass (latest.ts < freshness window), freezing
    # its cursor forever. A DM whose cached latest.ts predates the window must still be
    # synced when we hold our own cursor, and it must resume from that cursor so the gap
    # that accumulated while it was frozen is backfilled, not just the last window.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        # Stale `latest.ts` (900) is far before the freshness window (oldest_ts=1400).
        # Under the old behavior the activity filter returned latest.ts < oldest_ts and
        # skipped the DM on every pass, never advancing its cursor.
        {"id": "D_FROZEN", "user": "U1", "is_im": True, "latest": {"ts": "900.000000"}},
    ]
    warehouse.states = {
        ("zrl", "T1", "conversation", "D_FROZEN"): {
            "cursor_ts": "1000.000000",
            "last_sync_type": "partial",
            "status": "ok",
        }
    }
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1500.000000", "user": "U1", "text": "missed while frozen"}],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    history_calls = [params for method, params in client.calls if method == "conversations.history"]
    assert [params["channel"] for params in history_calls] == ["D_FROZEN"]
    # Resumes from the stored cursor (1000), not just the freshness window start (1400),
    # so messages that accumulated while the DM was frozen are backfilled.
    assert float(history_calls[0]["oldest"]) == pytest.approx(1000.0)


def test_runner_freshness_priority_derives_cursor_for_cleared_dm_from_message_high_water(monkeypatch):
    # Regression (cleared-cursor DM freeze): a DM whose stored cursor was wiped to ''
    # (the pre-"Preserve Slack cursor on empty partial sync" empty-window bug overwrote
    # real cursors with an empty string) has no cursor to trust, so the activity sort and
    # gate fall back to a stale cached `latest.ts`/`updated`. That buries the DM below the
    # conversation_limit and freezes it forever even though we have its history on disk.
    # The runner must derive a fallback cursor from the high-water mark of the messages we
    # already stored, so the DM is ranked by real progress and backfilled from that mark.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        # No `latest.ts`; a stale `updated` (900) that predates our real progress. Under
        # the old behavior the sort key fell back to `updated`, ranking the DM as if it
        # were last active at 900 and burying it.
        {"id": "D_CLEARED", "user": "U1", "is_im": True, "updated": 900_000},
    ]
    warehouse.states = {
        ("zrl", "T1", "conversation", "D_CLEARED"): {
            # Cursor was clobbered to '' — the exact state that strands a DM.
            "cursor_ts": "",
            "last_sync_type": "partial",
            "status": "ok",
        }
    }
    # We have history on disk up to ts 1000; that high-water mark is the cursor we lost.
    warehouse.message_high_water = {("zrl", "T1", "D_CLEARED"): 1000.0}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1500.000000", "user": "U1", "text": "missed while stranded"}],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    history_calls = [params for method, params in client.calls if method == "conversations.history"]
    assert [params["channel"] for params in history_calls] == ["D_CLEARED"]
    # Resumes from the derived high-water mark (1000), not the freshness window start
    # (1400), so the gap that accumulated while the DM was stranded is backfilled.
    assert float(history_calls[0]["oldest"]) == pytest.approx(1000.0)


def test_runner_freshness_priority_can_refresh_one_conversation_type(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "D_NEW", "user": "U1", "is_im": True, "latest": {"ts": "1999.000000"}}],
                    "response_metadata": {},
                }
            ],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1999.000000", "user": "U1", "text": "dm"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=FakeWarehouse(),
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        freshness_priority=True,
        conversation_types=("im",),
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    list_params = [params for method, params in client.calls if method == "conversations.list"][0]
    assert list_params["types"] == "im"
    assert [params["channel"] for method, params in client.calls if method == "conversations.history"] == ["D_NEW"]


def test_runner_thread_replies_only_is_resumable(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C1", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": "1713974500.000100"},
        {"conversation_id": "C2", "thread_ts": "1713974600.000100", "reply_count": 1, "latest_reply_ts": "1713974700.000100"},
    ]
    warehouse.states = {
        ("zrl", "T1", "thread", "C1:1713974400.000100"): {
            "status": "ok",
            "last_sync_type": "thread_replies",
            "cursor_ts": "1713974500.000100",
        }
    }
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974600.000100", "user": "U1", "text": "root", "reply_count": 1},
                        {"ts": "1713974700.000100", "thread_ts": "1713974600.000100", "user": "U2", "text": "reply"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        skip_completed_threads=True,
        thread_order="reply_count",
        thread_limit=10,
        sleep=lambda seconds: None,
    ).sync_all()[0]

    assert warehouse.thread_ref_calls[0]["skip_completed"] is True
    assert warehouse.thread_ref_calls[0]["order"] == "reply_count"
    assert [params["channel"] for method, params in client.calls if method == "conversations.replies"] == ["C2"]
    assert summary.sync_type == "thread_replies"
    assert summary.messages_written == 2
    assert any(update["object_type"] == "thread" and update["object_id"] == "C2:1713974600.000100" for update in warehouse.state_updates)


def test_runner_loads_run_wide_state_without_threads_and_fetches_only_the_batch(monkeypatch):
    """Threads are nearly all of ops.slack_sync_state; no run loads them all.

    The run-wide state is every non-thread row (conversation polling state
    included, so S1 is unchanged); the thread stage asks for exactly the
    threads in the bounded batch it is about to walk, and still honours them.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C1", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": "1713974500.000100"},
        {"conversation_id": "C2", "thread_ts": "1713974600.000100", "reply_count": 1, "latest_reply_ts": "1713974700.000100"},
        {"conversation_id": "C3", "thread_ts": "1713974800.000100", "reply_count": 1, "latest_reply_ts": "1713974900.000100"},
    ]
    warehouse.states = {
        ("zrl", "T1", "thread", "C1:1713974400.000100"): {
            "status": "gone",
            "last_sync_type": "thread_replies",
            "cursor_ts": "1713974400.000100",
        },
        ("zrl", "T1", "thread", "C9:1713970000.000100"): {"status": "ok", "cursor_ts": ""},
        ("zrl", "T1", "conversation", "C1"): {"status": "ok", "last_sync_type": "partial"},
    }
    # The refs query is the database's filter; return the raw batch so the
    # runner's own check against the fetched thread state is what skips C1.
    warehouse.load_slack_thread_parent_refs = lambda **kwargs: warehouse.thread_refs[: kwargs["limit"]]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [{"ts": "1713974600.000100", "user": "U1", "text": "root", "reply_count": 1}],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        skip_known_errors=True,
        thread_limit=2,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.state_loads == ["non_thread"]
    # Only the bounded batch's threads, never C9's (outside the batch).
    assert warehouse.thread_state_calls == [["C1:1713974400.000100", "C2:1713974600.000100"]]
    # The fetched state is honoured: C1 is gone, so only C2 is walked.
    assert [params["channel"] for method, params in client.calls if method == "conversations.replies"] == ["C2"]


def test_runner_reprocesses_completed_thread_when_latest_reply_advances(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C1", "thread_ts": "1713974400.000100", "reply_count": 2, "latest_reply_ts": "1713974600.000100"},
    ]
    warehouse.states = {
        ("zrl", "T1", "thread", "C1:1713974400.000100"): {
            "status": "ok",
            "last_sync_type": "thread_replies",
            "cursor_ts": "1713974500.000100",
        }
    }
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974400.000100", "user": "U1", "text": "root", "reply_count": 2},
                        {"ts": "1713974500.000100", "thread_ts": "1713974400.000100", "user": "U2", "text": "old reply"},
                        {"ts": "1713974600.000100", "thread_ts": "1713974400.000100", "user": "U3", "text": "new reply"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        skip_completed_threads=True,
        sleep=lambda seconds: None,
    ).sync_all()[0]

    assert [params["channel"] for method, params in client.calls if method == "conversations.replies"] == ["C1"]
    assert summary.messages_written == 3
    assert warehouse.state_updates[-1]["cursor_ts"] == "1713974600.000100"


def test_runner_thread_replies_only_can_skip_known_errors(monkeypatch):
    # skip_known_errors skips threads recorded as terminally 'gone'; plain
    # 'error' rows are transient and stay retryable (see the retry test below).
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C_ERROR", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": "1713974500.000100"},
        {"conversation_id": "C_OK", "thread_ts": "1713974600.000100", "reply_count": 1, "latest_reply_ts": "1713974700.000100"},
    ]
    warehouse.states = {
        ("zrl", "T1", "thread", "C_ERROR:1713974400.000100"): {
            "status": "gone",
            "last_sync_type": "thread_replies",
            "cursor_ts": "1713974400.000100",
        }
    }
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974600.000100", "user": "U1", "text": "root", "reply_count": 1},
                        {"ts": "1713974700.000100", "thread_ts": "1713974600.000100", "user": "U2", "text": "reply"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        skip_known_errors=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.thread_ref_calls[0]["skip_known_errors"] is True
    assert [params["channel"] for method, params in client.calls if method == "conversations.replies"] == ["C_OK"]


def test_runner_thread_replies_only_retries_previously_errored_thread(monkeypatch):
    # A thread whose last attempt recorded a transient 'error' must be offered
    # again under skip_known_errors, so it can self-heal to 'ok' instead of
    # sitting in the dashboard's failing count forever.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C_RETRY", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": "1713974500.000100"},
    ]
    warehouse.states = {
        ("zrl", "T1", "thread", "C_RETRY:1713974400.000100"): {
            "status": "error",
            "last_sync_type": "thread_replies",
            "cursor_ts": "1713974400.000100",
        }
    }
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974400.000100", "user": "U1", "text": "root", "reply_count": 1},
                        {"ts": "1713974500.000100", "thread_ts": "1713974400.000100", "user": "U2", "text": "reply"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        skip_known_errors=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert [params["channel"] for method, params in client.calls if method == "conversations.replies"] == ["C_RETRY"]
    assert any(
        update["object_type"] == "thread" and update["status"] == "ok" and update["object_id"] == "C_RETRY:1713974400.000100"
        for update in warehouse.state_updates
    )


def test_runner_thread_replies_marks_gone_channel_inactive(monkeypatch):
    # Regression: conversations.replies failing with channel_not_found (etc.) used
    # to just record a per-thread error and move on, so every other not-yet-tried
    # thread in the same dead channel wasted its own API call on the same
    # guaranteed failure, one by one, forever. It must instead deactivate the
    # channel immediately, like the conversation-level sync passes already do.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C_GONE", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": "1713974500.000100"},
        {"conversation_id": "C_OK", "thread_ts": "1713974600.000100", "reply_count": 1, "latest_reply_ts": "1713974700.000100"},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                SlackApiCallError("conversations.replies failed: channel_not_found", code="channel_not_found"),
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974600.000100", "user": "U1", "text": "root", "reply_count": 1},
                        {"ts": "1713974700.000100", "thread_ts": "1713974600.000100", "user": "U2", "text": "reply"},
                    ],
                    "response_metadata": {},
                },
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.inactivated_conversations == [
        {"account": "zrl", "team_id": "T1", "conversation_id": "C_GONE"}
    ]
    # Terminal status, not 'error': the thread will never be retried, so an
    # error row would count as an active failure on the dashboard forever.
    assert any(
        update["object_type"] == "thread" and update["status"] == "gone" and update["object_id"] == "C_GONE:1713974400.000100"
        for update in warehouse.state_updates
    )
    # The run keeps going and still syncs the healthy thread.
    assert [params["channel"] for method, params in client.calls if method == "conversations.replies"] == ["C_GONE", "C_OK"]


def test_runner_thread_replies_marks_deleted_thread_gone_without_deactivating_channel(monkeypatch):
    # thread_not_found means the parent message was deleted: terminal for that
    # one thread, but the channel itself is fine and must stay active.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C1", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": "1713974500.000100"},
        {"conversation_id": "C1", "thread_ts": "1713974600.000100", "reply_count": 1, "latest_reply_ts": "1713974700.000100"},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                SlackApiCallError("conversations.replies failed: thread_not_found", code="thread_not_found"),
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974600.000100", "user": "U1", "text": "root", "reply_count": 1},
                        {"ts": "1713974700.000100", "thread_ts": "1713974600.000100", "user": "U2", "text": "reply"},
                    ],
                    "response_metadata": {},
                },
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.inactivated_conversations == []
    assert any(
        update["object_type"] == "thread" and update["status"] == "gone" and update["object_id"] == "C1:1713974400.000100"
        for update in warehouse.state_updates
    )
    # The channel's other threads still sync.
    assert [params["channel"] for method, params in client.calls if method == "conversations.replies"] == ["C1", "C1"]


def test_runner_thread_replies_keeps_transient_error_retryable(monkeypatch):
    # A transient failure (5xx HTML page, internal_error, ...) records status
    # 'error' — NOT the terminal 'gone' — so later passes retry it and either
    # heal it to 'ok' or keep an honest, recent failing signal on the dashboard.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C1", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": "1713974500.000100"},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                SlackApiCallError("conversations.replies failed: internal_error", code="internal_error"),
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.inactivated_conversations == []
    assert any(
        update["object_type"] == "thread" and update["status"] == "error" and update["object_id"] == "C1:1713974400.000100"
        for update in warehouse.state_updates
    )


def test_runner_thread_replies_only_can_select_missing_replies(monkeypatch):
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C1", "thread_ts": "1713974400.000100", "reply_count": 1, "latest_reply_ts": ""},
    ]
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1713974400.000100", "user": "U1", "text": "root"},
                        {"ts": "1713974500.000100", "thread_ts": "1713974400.000100", "user": "U2", "text": "reply"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_thread_replies_only=True,
        thread_missing_replies_only=True,
        thread_order="oldest",
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.thread_ref_calls[0]["missing_replies_only"] is True
    assert warehouse.thread_ref_calls[0]["order"] == "oldest"


def test_runner_partial_sync_tombstones_missing_top_level_but_not_replies(monkeypatch):
    # Regression: when partial sync's deletion-detection compared the set of
    # `conversations.history` results against everything in DB within the
    # window (including thread replies the API never returns inline), every
    # reply in the window got tombstoned. Filter is now applied at the warehouse
    # level (is_thread_reply = 0); assert the runner relies on that and only
    # tombstones top-level messages.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse(states={("zrl", "T1", "conversation", "C_STUCK"): {"cursor_ts": "1900.000000"}})
    warehouse.conversation_payloads = [
        {"id": "C_STUCK", "name": "large-channel", "is_channel": True, "latest": {"ts": "1999.000000"}},
    ]
    # Top-level messages the API returns now: 1999 and 1990.
    # `existing_message_ids` simulates the warehouse layer correctly filtering
    # to is_thread_reply = 0; replies must NOT appear here. The only stale
    # top-level row in the window is "1980.000000".
    warehouse.existing_message_ids = {"1990.000000", "1999.000000", "1980.000000"}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1999.000000", "user": "U1", "text": "newest"},
                        {"ts": "1990.000000", "user": "U2", "text": "older"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(seconds=200),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    tombstones = [row for row in warehouse.messages if row.get("is_deleted") == 1]
    assert [row["message_ts"] for row in tombstones] == ["1980.000000"]


def test_runner_partial_sync_with_empty_window_does_not_clear_cursor(monkeypatch):
    # A partial freshness pass can legitimately find no messages in its recent
    # window. That must not overwrite an existing high-water cursor with "",
    # because cached public channels often lack Slack `latest.ts` metadata and
    # rely on warehouse state for prioritization/resume behavior.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "C_STALE"): {
                "cursor_ts": "1778000000.000100",
                "last_sync_type": "partial",
                "status": "ok",
            }
        }
    )
    warehouse.conversation_payloads = [
        {"id": "C_STALE", "name": "stale-channel", "is_channel": True, "latest": {"ts": "1779999999.000000"}},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [{"ok": True, "messages": [], "response_metadata": {}}],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(1_780_001_000, tz=UTC),
        history_window=timedelta(hours=2),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()[0]

    assert summary.conversations_seen == 1
    assert summary.messages_written == 0
    assert warehouse.messages == []
    assert [
        update
        for update in warehouse.state_updates
        if update["object_type"] == "conversation" and update["object_id"] == "C_STALE"
    ] == []


def test_runner_partial_sync_persists_progress_across_pages(monkeypatch):
    # Regression: when a partial sync of a huge channel exhausted the rate-limit
    # budget mid-page, the old materialize-all-then-write approach lost the
    # cursor advance, so the next pass re-fetched the same window and got stuck
    # in the same place. The new streaming partial sync writes rows and updates
    # the cursor per page so progress survives the abort.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "C_BIG", "name": "large-channel", "is_channel": True, "latest": {"ts": "5000.000000"}},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            # First page returns messages and a next_cursor; the budget is then
            # exhausted before the second page is fetched.
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "3000.000000", "user": "U1", "text": "first"}],
                    "response_metadata": {"next_cursor": "next"},
                },
                SlackRateLimitedError(retry_after=999),
            ],
        }
    )

    sleeps: list[int] = []
    with pytest.raises(RuntimeError):
        SlackSyncRunner(
            settings=settings,
            warehouse=warehouse,
            logger=NullLogger(),
            client_factory=lambda account: client,
            now=lambda: datetime.fromtimestamp(3500, tz=UTC),
            history_window=timedelta(seconds=2000),
            sync_users=False,
            sync_members=False,
            use_existing_conversations=True,
            freshness_priority=True,
            sync_thread_replies=False,
            sleep=sleeps.append,
            max_rate_limit_sleep_seconds=10,
        ).sync_all()

    # Page 1 messages must have been persisted before the abort.
    assert any(row["message_ts"] == "3000.000000" for row in warehouse.messages)
    # And the cursor must have advanced to the page 1 high-water mark, so the
    # next pass continues forward instead of restarting.
    assert any(
        update["object_id"] == "C_BIG" and update["cursor_ts"] == "3000.000000"
        for update in warehouse.state_updates
    )


def thread_state_covers_ref(state, ref):
    if state.get("status") != "ok":
        return False
    latest_reply_ts = str(ref.get("latest_reply_ts") or "")
    cursor_ts = str(state.get("cursor_ts") or "")
    if not latest_reply_ts or not cursor_ts:
        return True
    return float(cursor_ts) >= float(latest_reply_ts)


def _conversation_refresh_runner(monkeypatch, *, client, warehouse, page_limit=1, types=("mpim",)):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        conversation_page_limit=page_limit,
        conversation_types=types,
        sync_conversations_only=True,
        sleep=lambda seconds: None,
    )


def _auth_pages():
    return {
        "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
        "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
    }


def test_conversation_refresh_records_its_next_cursor(monkeypatch):
    # A bounded metadata pass must remember where it stopped. Without this the
    # walk restarts at page 1 every run, so a workspace with more conversations
    # of one type than a single page can never discover the rest: in production
    # 172 group DMs created after the last full walk were invisible for months.
    client = FakeSlackClient(
        {
            **_auth_pages(),
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "C1", "name": "mpdm-zach--alpha-1", "is_mpim": True}],
                    "response_metadata": {"next_cursor": "page2"},
                }
            ],
        }
    )
    warehouse = FakeWarehouse()

    _conversation_refresh_runner(monkeypatch, client=client, warehouse=warehouse).sync_all()

    cursor_updates = [u for u in warehouse.state_updates if u["object_type"] == "conversation_list"]
    assert cursor_updates, "the conversation walk must persist its cursor"
    assert cursor_updates[-1]["object_id"] == "mpim"
    assert cursor_updates[-1]["cursor_ts"] == "page2"
    assert cursor_updates[-1]["status"] == "ok"


def test_conversation_refresh_resumes_from_the_stored_cursor(monkeypatch):
    # The regression that hid 172 group DMs: page 1 of conversations.list for
    # mpim is entirely conversations we already have, and every new one lives on
    # the last pages. Resuming from the stored cursor is what reaches them.
    client = FakeSlackClient(
        {
            **_auth_pages(),
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "C_NEW", "name": "mpdm-zach--alpha--bravo-1", "is_mpim": True}],
                    "response_metadata": {"next_cursor": ""},
                }
            ],
        }
    )
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation_list", "mpim"): {
                "cursor_ts": "page12",
                "status": "ok",
            }
        }
    )

    # A finished walk keeps its last cursor_ts on the row (the upsert preserves
    # it), so 'complete' is the only thing that can mean "start over".

    _conversation_refresh_runner(monkeypatch, client=client, warehouse=warehouse).sync_all()

    list_calls = [params for method, params in client.calls if method == "conversations.list"]
    assert list_calls[0]["cursor"] == "page12"
    assert [row["conversation_id"] for row in warehouse.conversations] == ["C_NEW"]


def test_conversation_refresh_restarts_the_walk_after_the_last_page(monkeypatch):
    # Slack signals the end of the list with an empty cursor, and the next pass
    # must start over at page 1 so the walk keeps cycling and re-stamps older
    # conversations. That completion CANNOT be recorded by blanking cursor_ts:
    # ops.slack_sync_state preserves a non-empty cursor_ts against an empty
    # write (so a per-conversation error row cannot wipe a message high-water
    # mark), so the blank is silently dropped and the walk would stay pinned to
    # the last page forever. It is recorded in `status` instead.
    client = FakeSlackClient(
        {
            **_auth_pages(),
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "C_LAST", "name": "mpdm-last-1", "is_mpim": True}],
                    "response_metadata": {"next_cursor": ""},
                }
            ],
        }
    )
    warehouse = FakeWarehouse(states={("zrl", "T1", "conversation_list", "mpim"): {"cursor_ts": "page14"}})

    _conversation_refresh_runner(monkeypatch, client=client, warehouse=warehouse).sync_all()

    cursor_updates = [u for u in warehouse.state_updates if u["object_type"] == "conversation_list"]
    assert cursor_updates[-1]["status"] == "complete"


def test_conversation_refresh_restarts_when_slack_rejects_a_stale_cursor(monkeypatch):
    # Slack cursors expire. A rejected cursor must restart the walk rather than
    # wedge discovery for that conversation type forever.
    client = FakeSlackClient(
        {
            **_auth_pages(),
            "conversations.list": [
                SlackApiCallError("conversations.list failed: invalid_cursor", code="invalid_cursor"),
                {
                    "ok": True,
                    "channels": [{"id": "C_FIRST", "name": "mpdm-first-1", "is_mpim": True}],
                    "response_metadata": {"next_cursor": "page2"},
                },
            ],
        }
    )
    warehouse = FakeWarehouse(states={("zrl", "T1", "conversation_list", "mpim"): {"cursor_ts": "expired"}})

    _conversation_refresh_runner(monkeypatch, client=client, warehouse=warehouse).sync_all()

    list_calls = [params for method, params in client.calls if method == "conversations.list"]
    assert list_calls[0]["cursor"] == "expired"
    assert list_calls[1]["cursor"] == ""
    assert [row["conversation_id"] for row in warehouse.conversations] == ["C_FIRST"]


def test_metadata_rotation_prefers_the_conversation_type_furthest_behind(monkeypatch):
    # Wall-clock rotation gives each conversation type one 15-minute slot an hour
    # and silently forfeits it whenever that run loses the shared Slack lock —
    # which in production was most of them, leaving mpim metadata 11.5h stale.
    # Driving the rotation from persisted state instead makes a lost slot
    # recoverable on the very next metadata run.
    from personal_data_warehouse.defs.slack_sync import _metadata_conversation_types

    now = datetime(2026, 8, 24, 1, 45, tzinfo=UTC)  # a wall-clock 'public_channel' slot
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation_list", "im"): {
                "cursor_ts": "", "status": "complete", "updated_at": now - timedelta(minutes=5)},
            ("zrl", "T1", "conversation_list", "mpim"): {
                "cursor_ts": "", "status": "complete", "updated_at": now - timedelta(hours=11)},
            ("zrl", "T1", "conversation_list", "private_channel"): {
                "cursor_ts": "", "status": "complete", "updated_at": now - timedelta(minutes=20)},
            ("zrl", "T1", "conversation_list", "public_channel"): {
                "cursor_ts": "", "status": "complete", "updated_at": now - timedelta(minutes=30)},
        }
    )

    assert _metadata_conversation_types(warehouse=warehouse, now=now) == ("mpim",)


def test_metadata_rotation_finishes_a_started_walk_before_moving_on(monkeypatch):
    # A type mid-walk holds a live cursor. Finishing that walk is what actually
    # reaches the last pages, where every newly created conversation lives.
    from personal_data_warehouse.defs.slack_sync import _metadata_conversation_types

    now = datetime(2026, 8, 24, 1, 45, tzinfo=UTC)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation_list", "im"): {
                "cursor_ts": "", "status": "complete", "updated_at": now - timedelta(hours=9)},
            ("zrl", "T1", "conversation_list", "mpim"): {
                "cursor_ts": "page12", "status": "ok", "updated_at": now - timedelta(minutes=1)},
            ("zrl", "T1", "conversation_list", "private_channel"): {
                "cursor_ts": "", "status": "complete", "updated_at": now - timedelta(hours=8)},
            ("zrl", "T1", "conversation_list", "public_channel"): {
                "cursor_ts": "", "status": "complete", "updated_at": now - timedelta(hours=7)},
        }
    )

    assert _metadata_conversation_types(warehouse=warehouse, now=now) == ("mpim",)


def test_metadata_rotation_falls_back_to_the_clock_without_state(monkeypatch):
    # A warehouse that cannot answer (or a first run with no rows) must still
    # rotate rather than pinning one type forever.
    from personal_data_warehouse.defs.slack_sync import _metadata_conversation_types
    from types import SimpleNamespace

    now = datetime(2026, 4, 24, 17, 15, tzinfo=UTC)
    assert _metadata_conversation_types(warehouse=SimpleNamespace(), now=now) == ("mpim",)
    assert _metadata_conversation_types(warehouse=FakeWarehouse(), now=now) == ("im",)


def test_conversation_refresh_starts_over_when_the_previous_walk_completed(monkeypatch):
    # cursor_ts survives on the row after a completed walk because the upsert
    # preserves it. Only status='complete' can distinguish "finished the list,
    # begin a new cycle" from "stopped mid-list, resume here".
    client = FakeSlackClient(
        {
            **_auth_pages(),
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "C_PAGE1", "name": "mpdm-page-one-1", "is_mpim": True}],
                    "response_metadata": {"next_cursor": "page2"},
                }
            ],
        }
    )
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation_list", "mpim"): {
                "cursor_ts": "page14",
                "status": "complete",
            }
        }
    )

    _conversation_refresh_runner(monkeypatch, client=client, warehouse=warehouse).sync_all()

    list_calls = [params for method, params in client.calls if method == "conversations.list"]
    assert list_calls[0]["cursor"] == ""


def test_coverage_rotation_prefers_the_stage_that_has_waited_longest(monkeypatch):
    # Coverage rotates over seven stages on a wall-clock slot, and a run that
    # loses the shared Slack lock still returns a green MaterializeResult having
    # done nothing -- so that stage's slot is simply forfeited. Measured in
    # production over six hours, 38 of 54 coverage runs (70%) were lock-skipped
    # no-ops, and unarchived public channels only get two slots an hour, so a
    # 1,929-channel backlog drained at roughly one channel per hour. Choosing the
    # stage from persisted state makes a lost slot recoverable on the next run.
    from personal_data_warehouse.defs.slack_sync import _coverage_stage

    now = datetime(2026, 8, 24, 15, 30, tzinfo=UTC)  # a wall-clock archived-public slot
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "coverage_stage", "public_channel"): {"updated_at": now - timedelta(hours=9)},
            ("zrl", "T1", "coverage_stage", "mpim"): {"updated_at": now - timedelta(minutes=5)},
            ("zrl", "T1", "coverage_stage", "private_channel"): {"updated_at": now - timedelta(minutes=20)},
            ("zrl", "T1", "coverage_stage", "private_channel_archived"): {"updated_at": now - timedelta(minutes=30)},
            ("zrl", "T1", "coverage_stage", "public_channel_archived_zero"): {"updated_at": now - timedelta(minutes=40)},
            ("zrl", "T1", "coverage_stage", "public_channel_archived"): {"updated_at": now - timedelta(minutes=50)},
            ("zrl", "T1", "coverage_stage", "im"): {"updated_at": now - timedelta(hours=1)},
        }
    )

    stage = _coverage_stage(warehouse=warehouse, now=now)
    assert stage["key"] == "public_channel"
    assert stage["conversation_types"] == ("public_channel",)
    assert stage["archived_only"] is False


def test_coverage_rotation_runs_a_never_run_stage_first(monkeypatch):
    from personal_data_warehouse.defs.slack_sync import _coverage_stage

    now = datetime(2026, 8, 24, 15, 30, tzinfo=UTC)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "coverage_stage", "public_channel"): {"updated_at": now - timedelta(hours=9)},
        }
    )
    # Every other stage has no row at all, so one of those wins over the
    # nine-hour-old public_channel stage.
    assert _coverage_stage(warehouse=warehouse, now=now)["key"] != "public_channel"


def test_coverage_rotation_falls_back_to_the_clock_without_state(monkeypatch):
    from personal_data_warehouse.defs.slack_sync import _coverage_stage, _coverage_stage_for_time
    from types import SimpleNamespace

    now = datetime(2026, 8, 24, 15, 30, tzinfo=UTC)
    assert _coverage_stage(warehouse=SimpleNamespace(), now=now) == _coverage_stage_for_time(now)


def test_coverage_sync_records_the_stage_it_ran(monkeypatch):
    # The rotation can only be state-driven if each run writes its own state.
    import personal_data_warehouse.defs.slack_sync as slack_defs
    from personal_data_warehouse.slack_sync import SlackSyncSummary

    calls = []

    class FakeRunner:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def sync_all(self):
            return [
                SlackSyncSummary(
                    account="zrl", team_id="T1", sync_type="partial",
                    conversations_seen=25, messages_written=3, users_written=0, files_written=0,
                )
            ]

    monkeypatch.setattr(slack_defs, "SlackSyncRunner", FakeRunner)
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()

    slack_defs.run_slack_coverage_sync(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        now=datetime(2026, 8, 24, 15, 30, tzinfo=UTC),
    )

    stage_writes = [u for u in warehouse.state_updates if u["object_type"] == "coverage_stage"]
    assert len(stage_writes) == 1
    assert stage_writes[0]["object_id"] == calls[0]["conversation_types"][0] or stage_writes[0]["object_id"]


def test_freshness_does_not_share_a_lock_with_the_slow_slack_sweeps():
    """The stage that sets DM latency must not queue behind the sweeps.

    Every Slack stage used to serialize on one advisory lock with a
    NON-BLOCKING try, so `slack_workspace_sync` (freshness) simply forfeited
    its turn whenever coverage, threads-backfill or metadata held it -- and
    still returned a green MaterializeResult. Measured in production
    2026-08-26: freshness executed 84 of 225 ticks in 24h (63% were
    `skipped_due_to_lock` no-ops), with p50 15 min, p90 30 min and max 160 min
    between real executions. DM ingest latency was p50 13.4 min but **p95 10.3
    days**, and 13.6% of DMs landed more than a day late.

    Serializing it was right when freshness called conversations.history on
    ~950 conversations against a ~39/min ceiling. The client.counts change feed
    ended that: production logs show it fetching 11-43 of ~690 conversations
    per tick. The sweeps still serialize against each other; freshness no
    longer waits for them.
    """

    from personal_data_warehouse.defs.slack_sync import (
        SLACK_FRESHNESS_POSTGRES_LOCK_ID,
        SLACK_SYNC_POSTGRES_LOCK_ID,
    )
    from personal_data_warehouse.sync_locks import lock_env_prefix, sync_lock_path

    assert SLACK_FRESHNESS_POSTGRES_LOCK_ID != SLACK_SYNC_POSTGRES_LOCK_ID, (
        "freshness must hold a different advisory lock id than the sweeps, or it "
        "keeps losing its turn to them"
    )
    # The file-lock fallback has to separate too, or a host without
    # DAGSTER_POSTGRES_URL silently reintroduces the shared lock.
    assert sync_lock_path("slack-freshness") != sync_lock_path("slack")
    # The lock name has to survive env-prefix normalisation as its own key.
    assert lock_env_prefix("slack-freshness") == "SLACK_FRESHNESS"


def test_only_the_freshness_stage_gets_the_freshness_lock():
    """The sweeps must stay serialized with each other.

    Giving every stage its own lock would let coverage, threads-backfill and
    metadata run concurrently and multiply Slack API concurrency against a
    ~39 conversations.history calls/min ceiling -- the oversubscription the
    change feed was built to end. Only freshness is cheap enough to run beside
    them.
    """

    import inspect

    from personal_data_warehouse.defs import slack_sync

    source = inspect.getsource(slack_sync)
    assert source.count("SLACK_FRESHNESS_POSTGRES_LOCK_ID") == 2, (
        "the freshness lock id should be defined once and used by exactly one "
        "stage; another stage adopting it would un-serialize the sweeps"
    )


def _thread_backfill_runner(settings, warehouse, client, now):
    from personal_data_warehouse.slack_sync import SlackSyncRunner

    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: now,
        sync_thread_replies_only=True,
        skip_completed_threads=True,
        skip_known_errors=True,
        thread_limit=100,
        thread_missing_replies_only=True,
        sleep=lambda seconds: None,
    )


def test_drained_thread_backfill_walk_is_remembered_and_bounded_until_cooldown(monkeypatch):
    """The unbounded missing-replies walk reads every thread parent in the
    workspace. Once it comes up empty it must not run again every five
    minutes; only the recent window is checked until the cooldown elapses."""

    from personal_data_warehouse.slack_sync import (
        THREAD_BACKFILL_DRAINED_COOLDOWN,
        THREAD_BACKFILL_RECENT_WINDOW,
        THREAD_BACKFILL_WALK_ID,
        THREAD_BACKFILL_WALK_TYPE,
    )

    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}] * 3,
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}] * 3,
        }
    )
    now = datetime(2026, 8, 26, 12, tzinfo=UTC)

    # First walk: unbounded, finds nothing -> the drained marker is written.
    warehouse = FakeWarehouse()
    _thread_backfill_runner(settings, warehouse, client, now).sync_all()
    assert warehouse.thread_ref_calls[0]["since_ts"] is None
    marker = [
        u for u in warehouse.state_updates
        if u["object_type"] == THREAD_BACKFILL_WALK_TYPE and u["object_id"] == THREAD_BACKFILL_WALK_ID
    ]
    assert len(marker) == 1 and marker[0]["status"] == "ok"

    # Inside the cooldown: only the recent window is walked, no new marker.
    warehouse = FakeWarehouse(
        states={("zrl", "T1", THREAD_BACKFILL_WALK_TYPE, THREAD_BACKFILL_WALK_ID): {
            "status": "ok", "updated_at": now,
        }}
    )
    later = now + timedelta(hours=1)
    _thread_backfill_runner(settings, warehouse, client, later).sync_all()
    expected_since = later.timestamp() - THREAD_BACKFILL_RECENT_WINDOW.total_seconds()
    assert warehouse.thread_ref_calls[0]["since_ts"] == expected_since
    assert not [u for u in warehouse.state_updates if u["object_type"] == THREAD_BACKFILL_WALK_TYPE]

    # After the cooldown: the full walk runs again.
    warehouse = FakeWarehouse(
        states={("zrl", "T1", THREAD_BACKFILL_WALK_TYPE, THREAD_BACKFILL_WALK_ID): {
            "status": "ok", "updated_at": now,
        }}
    )
    much_later = now + THREAD_BACKFILL_DRAINED_COOLDOWN + timedelta(minutes=1)
    _thread_backfill_runner(settings, warehouse, client, much_later).sync_all()
    assert warehouse.thread_ref_calls[0]["since_ts"] is None


def test_full_thread_backfill_walk_that_hits_its_limit_saves_a_keyset_cursor(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    from personal_data_warehouse.slack_sync import (
        THREAD_BACKFILL_WALK_ID,
        THREAD_BACKFILL_WALK_TYPE,
    )

    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {"conversation_id": "C1", "thread_ts": f"17139744{i:02d}.000100", "reply_count": 1, "latest_reply_ts": ""}
        for i in range(100)
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {"ok": True, "messages": [], "response_metadata": {}} for _ in range(100)
            ],
        }
    )
    _thread_backfill_runner(settings, warehouse, client, datetime(2026, 8, 26, tzinfo=UTC)).sync_all()
    markers = [
        update
        for update in warehouse.state_updates
        if update["object_type"] == THREAD_BACKFILL_WALK_TYPE
        and update["object_id"] == THREAD_BACKFILL_WALK_ID
    ]
    assert len(markers) == 1
    assert markers[0]["status"] == "running"
    assert markers[0]["cursor_ts"] == "1713974499.000100|C1"


def test_thread_backfill_walk_resumes_after_its_saved_keyset(monkeypatch):
    from personal_data_warehouse.slack_sync import (
        THREAD_BACKFILL_WALK_ID,
        THREAD_BACKFILL_WALK_TYPE,
    )

    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", THREAD_BACKFILL_WALK_TYPE, THREAD_BACKFILL_WALK_ID): {
                "status": "running",
                "cursor_ts": "1713974499.000100|C1",
                "updated_at": datetime(2026, 8, 26, tzinfo=UTC),
            }
        }
    )
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
        }
    )

    _thread_backfill_runner(
        settings, warehouse, client, datetime(2026, 8, 26, 0, 5, tzinfo=UTC)
    ).sync_all()

    call = warehouse.thread_ref_calls[0]
    assert call["since_ts"] is None
    assert call["before_thread_ts"] == "1713974499.000100"
    assert call["before_conversation_id"] == "C1"


def test_thread_backfill_cursor_does_not_advance_past_a_transient_error(monkeypatch):
    """The persisted walk must leave a failed parent visible for retry."""

    from personal_data_warehouse.slack_sync import (
        THREAD_BACKFILL_WALK_ID,
        THREAD_BACKFILL_WALK_TYPE,
    )

    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.thread_refs = [
        {
            "conversation_id": "C1",
            "thread_ts": "1713974500.000100",
            "reply_count": 1,
            "latest_reply_ts": "",
        },
        {
            "conversation_id": "C1",
            "thread_ts": "1713974400.000100",
            "reply_count": 1,
            "latest_reply_ts": "",
        },
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.replies": [
                {"ok": True, "messages": [], "response_metadata": {}},
                SlackApiCallError(
                    "conversations.replies failed: internal_error",
                    code="internal_error",
                ),
            ],
        }
    )

    _thread_backfill_runner(
        settings, warehouse, client, datetime(2026, 8, 26, tzinfo=UTC)
    ).sync_all()

    marker = next(
        update
        for update in warehouse.state_updates
        if update["object_type"] == THREAD_BACKFILL_WALK_TYPE
        and update["object_id"] == THREAD_BACKFILL_WALK_ID
    )
    assert marker["status"] == "running"
    assert marker["cursor_ts"] == "1713974500.000100|C1"


def _sweep_settings(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    return load_settings(require_postgres=False, require_gmail=False, require_slack=True)


def test_runner_public_sweep_resumes_a_frozen_non_member_channel_from_its_cursor(monkeypatch):
    # The gap this stage exists to close: a public channel Zach is not in is
    # backfilled once, marked 'full', and then never offered to coverage or the
    # change feed again. The sweep must poll it anyway, resuming at its cursor so
    # a quiet channel costs one call rather than a re-stream of its history.
    settings = _sweep_settings(monkeypatch)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "C_FROZEN"): {
                "status": "ok",
                "last_sync_type": "full",
                "cursor_ts": "1713974400.000100",
            }
        }
    )
    warehouse.public_sweep_payloads = [{"id": "C_FROZEN", "name": "not-a-member", "is_channel": True}]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1713980000.000100", "user": "U1", "text": "posted while frozen"}],
                    "response_metadata": {},
                }
            ],
        }
    )

    summaries = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        sync_public_sweep_only=True,
        sweep_hot_within_days=7,
        sweep_hot_limit=30,
        sweep_cold_limit=20,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.public_sweep_calls == [
        {
            "account": "zrl",
            "team_id": "T1",
            "hot_within_days": 7,
            "hot_limit": 30,
            "cold_limit": 20,
        }
    ]
    history_calls = [params for method, params in client.calls if method == "conversations.history"]
    assert [params["channel"] for params in history_calls] == ["C_FROZEN"]
    # Resumed at the cursor, not restreamed from the beginning of history.
    assert history_calls[0]["oldest"] == pytest.approx(1713974400.000100)
    assert [row["message_ts"] for row in warehouse.messages] == ["1713980000.000100"]
    assert summaries[0].sync_type == "public_sweep"
    assert summaries[0].conversations_seen == 1


def test_runner_public_sweep_stamps_a_poll_that_found_nothing(monkeypatch):
    # Candidates are ordered by when they were last polled, and a poll that
    # returns no messages writes no cursor. Without an explicit stamp the same
    # quiet channels sort first on every run and the other ~13k are never
    # reached, which is the failure mode the rotation exists to avoid.
    settings = _sweep_settings(monkeypatch)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "C_QUIET"): {
                "status": "ok",
                "last_sync_type": "full",
                "cursor_ts": "1713974400.000100",
            }
        }
    )
    warehouse.public_sweep_payloads = [{"id": "C_QUIET", "name": "quiet", "is_channel": True}]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [{"ok": True, "messages": [], "response_metadata": {}}],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        sync_public_sweep_only=True,
        sweep_hot_limit=30,
        sweep_cold_limit=20,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.messages == []
    assert [touch["conversation_id"] for touch in warehouse.conversation_touches] == ["C_QUIET"]


def test_runner_public_sweep_streams_a_channel_that_has_never_been_synced(monkeypatch):
    # New channels are discovered constantly (601 created in July 2026 had still
    # never been fetched by 2026-08-27). One with no cursor has no history at
    # all, so the sweep streams it in full rather than asking for messages since
    # an epoch it does not have.
    settings = _sweep_settings(monkeypatch)
    warehouse = FakeWarehouse()
    warehouse.public_sweep_payloads = [{"id": "C_NEW", "name": "brand-new", "is_channel": True}]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "first post"}],
                    "response_metadata": {},
                }
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        sync_public_sweep_only=True,
        sweep_hot_limit=30,
        sweep_cold_limit=20,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    history_calls = [params for method, params in client.calls if method == "conversations.history"]
    assert history_calls[0].get("oldest") is None
    assert [row["message_ts"] for row in warehouse.messages] == ["1713974400.000100"]
    assert [touch["conversation_id"] for touch in warehouse.conversation_touches] == ["C_NEW"]


def test_runner_public_sweep_records_a_gone_channel_and_keeps_going(monkeypatch):
    settings = _sweep_settings(monkeypatch)
    warehouse = FakeWarehouse()
    warehouse.public_sweep_payloads = [
        {"id": "C_GONE", "name": "gone", "is_channel": True},
        {"id": "C_LIVE", "name": "live", "is_channel": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                SlackApiCallError("conversations.history failed: channel_not_found", code="channel_not_found"),
                {
                    "ok": True,
                    "messages": [{"ts": "1713974400.000100", "user": "U1", "text": "still here"}],
                    "response_metadata": {},
                },
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        sync_public_sweep_only=True,
        sweep_hot_limit=30,
        sweep_cold_limit=20,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    assert warehouse.inactivated_conversations == [
        {"account": "zrl", "team_id": "T1", "conversation_id": "C_GONE"}
    ]
    assert [row["message_ts"] for row in warehouse.messages] == ["1713974400.000100"]
    # The gone channel is recorded by the error path, not stamped as polled.
    assert [touch["conversation_id"] for touch in warehouse.conversation_touches] == ["C_LIVE"]


def test_runner_public_sweep_keeps_a_completed_backfill_marked_full(monkeypatch):
    # Coverage selects backfill candidates with NOT (status ok AND type full).
    # Topping a channel up does not make its history incomplete, and demoting it
    # would hand coverage all ~13k public channels to re-walk out of the same
    # rate budget the sweep needs.
    settings = _sweep_settings(monkeypatch)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "C_FULL"): {
                "status": "ok",
                "last_sync_type": "full",
                "cursor_ts": "1713974400.000100",
            },
            ("zrl", "T1", "conversation", "C_PARTIAL"): {
                "status": "ok",
                "last_sync_type": "partial",
                "cursor_ts": "1713974400.000100",
            },
        }
    )
    warehouse.public_sweep_payloads = [
        {"id": "C_FULL", "name": "backfilled", "is_channel": True},
        {"id": "C_PARTIAL", "name": "mid-backfill", "is_channel": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1713980000.000100", "user": "U1", "text": "a"}], "response_metadata": {}},
                {"ok": True, "messages": [{"ts": "1713980000.000200", "user": "U1", "text": "b"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        sync_public_sweep_only=True,
        sweep_hot_limit=30,
        sweep_cold_limit=20,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    written = {update["object_id"]: update["last_sync_type"] for update in warehouse.state_updates}
    assert written["C_FULL"] == "full"
    # An unfinished backfill stays unfinished, so coverage keeps working on it.
    assert written["C_PARTIAL"] == "partial"


# --- coverage must backfill below a cursor that was set without history ------


def _coverage_runner(settings, warehouse, client, **overrides):
    kwargs = dict(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        not_full_only=True,
        skip_known_errors=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    )
    kwargs.update(overrides)
    return SlackSyncRunner(**kwargs)


def _history_calls(client):
    return [params for method, params in client.calls if method == "conversations.history"]


def test_coverage_backfill_resumes_from_the_floor_after_a_rate_limit_abort(monkeypatch):
    """A budget abort must leave the conversation partial with its cursor intact.

    The floor is the messages table, so nothing else needs recording: the next
    slice reads a lower floor and continues. What must NOT happen is the state
    flipping to ``full`` (coverage would drop it) or the cursor being written.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "C_BIG"): {
                "cursor_ts": "1787832000.000200",
                "last_sync_type": "partial",
                "status": "ok",
            }
        }
    )
    warehouse.conversation_payloads = [{"id": "C_BIG", "name": "big", "is_channel": True, "is_member": True}]
    warehouse.message_low_water[("zrl", "T1", "C_BIG")] = "1787800000.000100"
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1787700000.000100", "user": "U2", "text": "one page down"}],
                    "response_metadata": {"next_cursor": "page2"},
                },
                SlackRateLimitedError(retry_after=30),
            ],
        }
    )

    summary = _coverage_runner(settings, warehouse, client, max_rate_limit_sleep_seconds=1).sync_all()[0]

    assert summary.sync_type == "backfill"
    assert [row["message_ts"] for row in warehouse.messages] == ["1787700000.000100"], "the page before the abort is kept"
    state_writes = [u for u in warehouse.state_updates if u["object_type"] == "conversation"]
    assert state_writes, "progress below the floor is recorded as partial"
    assert all(u["last_sync_type"] == "partial" for u in state_writes)
    assert all(u["cursor_ts"] == "" for u in state_writes)


def test_coverage_still_streams_a_conversation_with_no_cursor_from_the_top(monkeypatch):
    """No state at all means no history at all: the existing full stream is right.

    The floor lookup is only for conversations that hold *some* history, so a
    never-synced channel must not be asked for a floor it cannot have.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [{"id": "C_FRESH", "name": "fresh", "is_channel": True}]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1787832000.000200", "user": "U2", "text": "hi"}], "response_metadata": {}}
            ],
        }
    )

    _coverage_runner(settings, warehouse, client).sync_all()

    assert warehouse.low_water_calls == []
    call = _history_calls(client)[0]
    assert "latest" not in call and "oldest" not in call
    assert [u for u in warehouse.state_updates if u["object_type"] == "conversation"][-1]["last_sync_type"] == "full"


def test_runner_freshness_applies_window_and_limit_per_conversation_type(monkeypatch):
    """One runner serves every type, with each type's own window and cap.

    The freshness stage used to build four runners so each type could carry
    its own history window and candidate limit, and every runner paid the same
    fixed preamble and inbox refresh. With the maps below one runner keeps the
    per-type behaviour: an im is fetched inside a 10-minute window, a public
    channel only inside a 1-minute one, and the im group is capped at one.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "D_OLD", "user": "U0", "is_im": True, "latest": {"ts": "1450.000000"}},
        {"id": "D_NEW", "user": "U1", "is_im": True, "latest": {"ts": "1500.000000"}},
        {"id": "C_STALE", "name": "stale", "is_channel": True, "latest": {"ts": "1500.000000"}},
        {"id": "C_LIVE", "name": "live", "is_channel": True, "latest": {"ts": "1990.000000"}},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1500.000000", "user": "U1", "text": "dm"}], "response_metadata": {}},
                {"ok": True, "messages": [{"ts": "1990.000000", "user": "U4", "text": "public"}], "response_metadata": {}},
            ],
        }
    )

    summary = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        freshness_window_by_type={"im": timedelta(minutes=10), "public_channel": timedelta(minutes=1)},
        freshness_limit_by_type={"im": 1},
        conversation_types=("im", "public_channel"),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()[0]

    history_calls = [params for method, params in client.calls if method == "conversations.history"]
    assert [params["channel"] for params in history_calls] == ["D_NEW", "C_LIVE"]
    assert history_calls[0]["oldest"] == 1400.0
    assert history_calls[1]["oldest"] == 1940.0
    assert summary.messages_written == 2


def test_blanket_freshness_rotates_types_by_last_poll_and_reaches_quiet_group_dms(monkeypatch):
    """Without the change feed, every conversation type must get a turn.

    From 2026-09-21 the change feed was unusable (a session for the wrong
    workspace) and every five-minute pass fell back to the blanket poll. That
    poll walked im, then mpim, then channels, each sorted by activity, and the
    shared rate budget ran out ~30 IMs in -- the same 30 every run. Measured
    2026-09-28 against Slack: 164 of 219 group-DM messages from the previous
    week were not in the warehouse, several group DMs untouched since 09-17.

    So the blanket poll takes candidates in tiers -- active inside the
    freshness window, then inside the warm window, then the rest -- and inside
    each tier by when we last polled them, across types, and stamps every poll
    so the rotation advances even when nothing new arrived.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)

    def state(conversation_id, cursor, polled_minutes_ago):
        return {
            "account": "zrl",
            "team_id": "T1",
            "object_type": "conversation",
            "object_id": conversation_id,
            "cursor_ts": f"{cursor:.6f}",
            "last_sync_type": "partial",
            "status": "ok",
            "error": "",
            "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    hot = 1_790_000_000 - 60  # a minute ago: inside the four-hour window
    warm = 1_790_000_000 - 3 * 86_400  # three days ago: outside the window, inside the warm one
    cold = 1_790_000_000 - 60 * 86_400
    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "D_RECENT"): state("D_RECENT", hot, 1),
            ("zrl", "T1", "conversation", "D_WAITING"): state("D_WAITING", hot, 10),
            ("zrl", "T1", "conversation", "G_QUIET"): state("G_QUIET", warm, 3 * 1440),
            ("zrl", "T1", "conversation", "D_COLD"): state("D_COLD", cold, 50 * 1440),
        }
    )
    warehouse.conversation_payloads = [
        {"id": "D_RECENT", "user": "U1", "is_im": True},
        {"id": "D_WAITING", "user": "U2", "is_im": True},
        {"id": "G_HOT", "name": "mpdm-a--b-1", "is_mpim": True, "latest": {"ts": f"{hot:.6f}"}},
        {"id": "G_QUIET", "name": "mpdm-c--d-1", "is_mpim": True},
        {"id": "D_COLD", "user": "U3", "is_im": True},
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                empty,
                empty,
                empty,
                empty,
                {"ok": True, "messages": [{"ts": f"{warm + 60:.6f}", "user": "U9", "text": "hi"}], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: now,
        history_window=timedelta(hours=4),
        freshness_warm_window=timedelta(days=14),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    history = [params for method, params in client.calls if method == "conversations.history"]
    # Conversations active inside the window go first (never polled, then the
    # longest-waiting; types interleave). Everything else follows by how overdue
    # it is: the cold DM last polled 50 days ago before the quiet group DM last
    # polled 3 days ago.
    assert [params["channel"] for params in history] == ["G_HOT", "D_WAITING", "D_RECENT", "D_COLD", "G_QUIET"]
    # The quiet group DM is read from its own cursor, not from the window.
    assert float(history[4]["oldest"]) == pytest.approx(warm)
    assert [m["conversation_id"] for m in warehouse.messages] == ["G_QUIET"]
    # Every poll is stamped, so the next pass starts somewhere else.
    assert {touch["conversation_id"] for touch in warehouse.conversation_touches} == {
        "G_HOT", "D_WAITING", "D_RECENT", "G_QUIET", "D_COLD"
    }


def test_blanket_freshness_polls_each_conversation_when_it_is_due(monkeypatch):
    """Polling every candidate in tier order spent each pass on the ~250
    conversations active in the last fortnight and never reached the rest:
    measured 2026-10-01, 108 of 3,717 DMs and 114 of 2,889 group DMs had been
    polled at all in 24 hours, and a group DM quiet since 09-10 took 28 hours to
    land. Each conversation is now due again after an interval set by how
    recently it was active, the most overdue go first, and one not yet due is
    skipped -- which is what leaves budget for the quiet ones."""
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    day = 86_400

    def state(conversation_id, cursor, polled_minutes_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": f"{cursor:.6f}", "last_sync_type": "partial",
            "status": "ok", "error": "", "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    t = 1_790_000_000
    warehouse = FakeWarehouse(
        states={
            # warm (3 days) -- due every 10 minutes
            ("zrl", "T1", "conversation", "D_WARM_FRESH"): state("D_WARM_FRESH", t - 3 * day, 5),
            ("zrl", "T1", "conversation", "D_WARM_DUE"): state("D_WARM_DUE", t - 3 * day, 20),
            # cool (60 days) -- due every four hours
            ("zrl", "T1", "conversation", "G_COOL_FRESH"): state("G_COOL_FRESH", t - 60 * day, 180),
            ("zrl", "T1", "conversation", "G_COOL_DUE"): state("G_COOL_DUE", t - 60 * day, 270),
            # cold (two years) -- due every twenty hours
            ("zrl", "T1", "conversation", "D_COLD_FRESH"): state("D_COLD_FRESH", t - 700 * day, 10 * 60),
            ("zrl", "T1", "conversation", "D_COLD_DUE"): state("D_COLD_DUE", t - 700 * day, 21 * 60),
        }
    )
    warehouse.conversation_payloads = [
        {"id": cid, "user": "U1", "is_im": True} if cid.startswith("D") else {"id": cid, "name": "mpdm-x", "is_mpim": True}
        for cid in ("D_WARM_FRESH", "D_WARM_DUE", "G_COOL_FRESH", "G_COOL_DUE", "D_COLD_FRESH", "D_COLD_DUE")
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [empty, empty, empty],
        }
    )
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), freshness_warm_window=timedelta(days=14),
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, sync_thread_replies=False, sleep=lambda seconds: None,
    ).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    # Most overdue first: the cold DM (due 60 minutes ago), the cool group DM
    # (due 30 minutes ago), the warm DM (due 10 minutes ago). Nothing not yet due.
    assert polled == ["D_COLD_DUE", "G_COOL_DUE", "D_WARM_DUE"]


def test_freshness_polls_every_due_dm_before_any_public_channel(monkeypatch):
    """On the OAuth token a pass ends at the rate limit after ~210-250 polls.

    Measured 2026-10-03, the first passes after session polling was switched off
    reached 211-417 of 1,327-1,440 due conversations, and ~95 of each pass's polls
    went to public channels active in the last two hours -- mostly chatter not
    aimed at Zach -- while DMs waited. So DMs, group DMs and private channels,
    hot and due, go before any public channel; the public sweep covers what a
    pass does not reach.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    t = 1_790_000_000

    def state(conversation_id, cursor, polled_minutes_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": f"{cursor:.6f}", "last_sync_type": "partial",
            "status": "ok", "error": "", "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "C_PUBLIC_HOT"): state("C_PUBLIC_HOT", t - 60, 30),
            ("zrl", "T1", "conversation", "D_HOT"): state("D_HOT", t - 60, 5),
            ("zrl", "T1", "conversation", "D_WARM_DUE"): state("D_WARM_DUE", t - 3 * 86_400, 20),
            ("zrl", "T1", "conversation", "C_PRIVATE_HOT"): state("C_PRIVATE_HOT", t - 60, 5),
        }
    )
    warehouse.conversation_payloads = [
        {"id": "C_PUBLIC_HOT", "name": "lounge", "is_channel": True, "is_member": False},
        {"id": "D_HOT", "user": "U1", "is_im": True},
        {"id": "D_WARM_DUE", "user": "U2", "is_im": True},
        {"id": "C_PRIVATE_HOT", "name": "team", "is_channel": True, "is_private": True, "is_member": True},
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [empty, empty, empty, empty],
        }
    )
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), freshness_warm_window=timedelta(days=14),
        freshness_window_by_type={
            "im": timedelta(hours=4), "mpim": timedelta(hours=4),
            "private_channel": timedelta(hours=3), "public_channel": timedelta(hours=2),
        },
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, sync_thread_replies=False, sleep=lambda seconds: None,
    ).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert polled == ["D_HOT", "C_PRIVATE_HOT", "D_WARM_DUE", "C_PUBLIC_HOT"]


def test_freshness_polls_due_dms_and_group_dms_before_any_channel(monkeypatch):
    """The OAuth token's rate limit ends every pass after ~230 polls of ~1,000 due.

    Measured 2026-11-10/11, every five-minute freshness pass stopped at the
    rate-limit budget after 209-249 conversations.history calls with 789-1,214
    candidates due, so the schedule was a permanent backlog ordered only by how
    overdue each conversation was. A DM quiet for a few hours, due every
    fifteen minutes, waited behind member public channels and private channels
    as overdue as itself: warm DMs were polled p50 24 and p95 39 minutes apart,
    and the im row of marts_ops.slack_conversation_health read late at p95
    2,626s. DMs and group DMs are where a person is waiting, so the ones that
    are due go before every channel; a hot private channel still goes every
    pass, and channels share whatever budget is left by how overdue they are.
    A member public channel active in the last two hours is no longer polled
    every pass ahead of due DMs: it is due on every pass, in the channel lane.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    t = 1_790_000_000
    day = 86_400

    def state(conversation_id, cursor, polled_minutes_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": f"{cursor:.6f}", "last_sync_type": "partial",
            "status": "ok", "error": "", "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    warehouse = FakeWarehouse(
        states={
            # A member public channel active a minute ago, last polled 30 min ago.
            ("zrl", "T1", "conversation", "C_MINE_HOT"): state("C_MINE_HOT", t - 60, 30),
            # A warm private channel, due 50 minutes ago.
            ("zrl", "T1", "conversation", "G_PRIVATE_WARM"): state("G_PRIVATE_WARM", t - 2 * day, 60),
            # A hot private channel: still every pass, first.
            ("zrl", "T1", "conversation", "G_PRIVATE_HOT"): state("G_PRIVATE_HOT", t - 60, 5),
            # A warm DM due a minute ago and a cool group DM due five.
            ("zrl", "T1", "conversation", "D_WARM_DUE"): state("D_WARM_DUE", t - 3 * day, 11),
            ("zrl", "T1", "conversation", "G_COOL_DUE"): state("G_COOL_DUE", t - 60 * day, 245),
            # A non-member public channel, hot: last.
            ("zrl", "T1", "conversation", "C_CHATTER"): state("C_CHATTER", t - 60, 60),
        }
    )
    warehouse.conversation_payloads = [
        {"id": "C_MINE_HOT", "name": "mine", "is_channel": True, "is_member": True},
        {"id": "G_PRIVATE_WARM", "name": "team", "is_channel": True, "is_private": True, "is_member": True},
        {"id": "G_PRIVATE_HOT", "name": "core", "is_channel": True, "is_private": True, "is_member": True},
        {"id": "D_WARM_DUE", "user": "U2", "is_im": True},
        {"id": "G_COOL_DUE", "name": "mpdm-a--b-1", "is_mpim": True},
        {"id": "C_CHATTER", "name": "chatter", "is_channel": True, "is_member": False},
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [empty] * 6,
        }
    )
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), freshness_warm_window=timedelta(days=14),
        freshness_window_by_type={
            "im": timedelta(hours=4), "mpim": timedelta(hours=4),
            "private_channel": timedelta(hours=3), "public_channel": timedelta(hours=2),
        },
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, sync_thread_replies=False, sleep=lambda seconds: None,
    ).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert polled == [
        "G_PRIVATE_HOT",  # hot: every pass
        "G_COOL_DUE",  # due DMs and group DMs, most overdue first
        "D_WARM_DUE",
        "G_PRIVATE_WARM",  # channels by how overdue: due 50 minutes ago
        "C_MINE_HOT",  # due since its poll 30 minutes ago
        "C_CHATTER",  # non-member public last
    ]


def _scheduler_runner(settings, warehouse, client, now):
    return SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), freshness_warm_window=timedelta(days=14),
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, sync_thread_replies=False, sleep=lambda seconds: None,
    )


def test_freshness_polls_a_never_written_dm_on_first_contact_and_otherwise_every_twenty_hours(monkeypatch):
    """A DM that never held a message is quiet until someone writes in it.

    Measured 2026-11-11: 2,198 of ~6,800 DMs and group DMs had never held a
    message. With no cursor the scheduler dated them by conversations.list's
    `updated` and polled ~2,140 of them every two hours: ~90 of each pass's
    ~250 polls. But a first message is the case where landing matters most, so
    the signal is `updated` itself: the pass already lists every DM and group
    DM, and of the 14 first messages in 30 days in DMs opened 39-338 days
    earlier, `updated` equalled the first message's time in 10 and was at or
    after it in 12 (7 of the 8 from other people), while it never moved for an
    untouched one. So a never-written conversation listed with `updated` at or
    after its last poll is polled at once, ahead of everything; the rest are due
    every twenty hours. One never polled is due at once.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    t = 1_790_000_000
    day = 86_400

    def empty_state(conversation_id, polled_minutes_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": "", "last_sync_type": "full",
            "status": "ok", "error": "", "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    warehouse = FakeWarehouse(
        states={
            # Opened 200 days ago, `updated` yesterday (a profile edit), polled 10h ago.
            ("zrl", "T1", "conversation", "D_EMPTY_QUIET"): empty_state("D_EMPTY_QUIET", 10 * 60),
            # The same, polled 21h ago: due on the twenty-hour backstop interval.
            ("zrl", "T1", "conversation", "G_EMPTY_DUE"): empty_state("G_EMPTY_DUE", 21 * 60),
            # Polled 20 minutes ago; Slack lists it as updated 5 minutes ago.
            ("zrl", "T1", "conversation", "D_FIRST_CONTACT"): empty_state("D_FIRST_CONTACT", 20),
        }
    )
    cached = [
        {"id": "D_EMPTY_QUIET", "user": "U1", "is_im": True, "created": t - 200 * day, "updated": (t - day) * 1000},
        {"id": "G_EMPTY_DUE", "name": "mpdm-a--b-1", "is_mpim": True, "created": t - 200 * day,
         "updated": (t - day) * 1000},
        {"id": "D_FIRST_CONTACT", "user": "U2", "is_im": True, "created": t - 300 * day,
         "updated": (t - 300 * day) * 1000},
        # Listed but never polled: due at once whatever its dates say.
        {"id": "D_NEVER_POLLED", "user": "U3", "is_im": True, "created": t - 900 * day},
    ]
    warehouse.conversation_payloads = cached
    # The listing the pass makes: the first-contact DM's `updated` has moved.
    listed = [dict(item) for item in cached]
    listed[2]["updated"] = (t - 300) * 1000
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.list": [{"ok": True, "channels": listed, "response_metadata": {"next_cursor": ""}}],
            "conversations.history": [empty] * 4,
        }
    )
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), freshness_warm_window=timedelta(days=14),
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, discover_new_direct_conversations=True,
        sync_thread_replies=False, sleep=lambda seconds: None,
    ).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert polled == ["D_FIRST_CONTACT", "D_NEVER_POLLED", "G_EMPTY_DUE"]
    # Nothing known is rewritten by the listing.
    assert warehouse.conversations == []


def test_freshness_polls_channels_on_their_own_slower_intervals(monkeypatch):
    """Warm private channels and active member public channels poll every ten
    minutes, quieter warm member public channels stay on thirty minutes, and
    member public channels are never polled every pass. A hot private channel
    still is."""
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    t = 1_790_000_000

    def state(conversation_id, cursor, polled_minutes_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": f"{cursor:.6f}", "last_sync_type": "partial",
            "status": "ok", "error": "", "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "G_PRIVATE_HOT"): state("G_PRIVATE_HOT", t - 60, 5),
            ("zrl", "T1", "conversation", "G_PRIVATE_WARM_FRESH"): state("G_PRIVATE_WARM_FRESH", t - 86_400, 5),
            ("zrl", "T1", "conversation", "G_PRIVATE_WARM_DUE"): state("G_PRIVATE_WARM_DUE", t - 86_400, 11),
            ("zrl", "T1", "conversation", "C_MINE_HOT_FRESH"): state("C_MINE_HOT_FRESH", t - 60, 5),
            ("zrl", "T1", "conversation", "C_MINE_HOT_DUE"): state("C_MINE_HOT_DUE", t - 60, 9),
            ("zrl", "T1", "conversation", "C_MINE_WARM_FRESH"): state("C_MINE_WARM_FRESH", t - 86_400, 15),
            ("zrl", "T1", "conversation", "C_MINE_WARM_DUE"): state("C_MINE_WARM_DUE", t - 86_400, 29),
        }
    )
    warehouse.conversation_payloads = [
        {"id": "G_PRIVATE_HOT", "name": "core", "is_channel": True, "is_private": True, "is_member": True},
        {"id": "G_PRIVATE_WARM_FRESH", "name": "team", "is_channel": True, "is_private": True, "is_member": True},
        {"id": "G_PRIVATE_WARM_DUE", "name": "ops", "is_channel": True, "is_private": True, "is_member": True},
        {"id": "C_MINE_HOT_FRESH", "name": "mine", "is_channel": True, "is_member": True},
        {"id": "C_MINE_HOT_DUE", "name": "mine-too", "is_channel": True, "is_member": True},
        {"id": "C_MINE_WARM_FRESH", "name": "mine-warm-fresh", "is_channel": True, "is_member": True},
        {"id": "C_MINE_WARM_DUE", "name": "mine-warm-due", "is_channel": True, "is_member": True},
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [empty] * 4,
        }
    )
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), freshness_warm_window=timedelta(days=30),
        freshness_window_by_type={
            "im": timedelta(hours=4), "mpim": timedelta(hours=4),
            "private_channel": timedelta(hours=3), "public_channel": timedelta(hours=2),
        },
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, sync_thread_replies=False, sleep=lambda seconds: None,
    ).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    # The hot private channel every pass; the warm private channel and active
    # member public channel at ten minutes (within half-tick tolerance); the
    # quieter warm member public channel at thirty minutes.
    assert polled == ["G_PRIVATE_HOT", "G_PRIVATE_WARM_DUE", "C_MINE_HOT_DUE", "C_MINE_WARM_DUE"]


def test_freshness_polls_a_conversation_due_before_the_next_pass_would_reach_it(monkeypatch):
    """A due time between two passes is met by the earlier one, not the later.

    Passes start on a five-minute schedule, give or take half a minute. A DM
    due ten minutes after a poll was checked by the next-but-one pass a few
    seconds before it fell due, skipped, and polled a third pass later: warm
    DMs were polled every ~15 minutes on 2026-11-11, not every 10. A
    conversation that falls due within half a schedule tick of now is polled
    now, so the warm interval is two passes however their start times jitter.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    t = 1_790_000_000

    def state(conversation_id, polled_seconds_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": f"{t - 3 * 86_400:.6f}", "last_sync_type": "partial",
            "status": "ok", "error": "", "updated_at": now - timedelta(seconds=polled_seconds_ago),
        }

    warehouse = FakeWarehouse(
        states={
            # Polled 9m40s ago: due in 20 seconds, before the next pass.
            ("zrl", "T1", "conversation", "D_ALMOST_DUE"): state("D_ALMOST_DUE", 580),
            # Polled one pass ago (5m10s): due in 4m50s, the next pass gets it.
            ("zrl", "T1", "conversation", "D_ONE_PASS_AGO"): state("D_ONE_PASS_AGO", 310),
        }
    )
    warehouse.conversation_payloads = [
        {"id": "D_ALMOST_DUE", "user": "U1", "is_im": True},
        {"id": "D_ONE_PASS_AGO", "user": "U2", "is_im": True},
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [empty] * 2,
        }
    )
    _scheduler_runner(settings, warehouse, client, now).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert polled == ["D_ALMOST_DUE"]


def test_freshness_schedules_member_public_channels_with_dms_not_behind_the_public_cap(monkeypatch):
    """A public channel Zach is in is his conversation, not workspace chatter.

    Measured 2026-10-17: his own channel ranked 223rd of 14,562 public channels
    by recent activity, so the 100-channel public cap dropped it from every
    freshness pass, and the public sweep reached it nine hours after its last
    poll -- a 168-reply thread he posted in was not in PDW at all. The median
    member public channel active in the last fortnight was 10.5 hours past its
    last poll. Member public channels are now scheduled with private channels by
    how overdue they are, outside the public cap; only non-member public
    channels go last, capped.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    t = 1_790_000_000
    day = 86_400

    def state(conversation_id, cursor, polled_minutes_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": f"{cursor:.6f}", "last_sync_type": "partial",
            "status": "ok", "error": "", "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    warehouse = FakeWarehouse(
        states={
            # Two busy channels he is not in, both more recently active than his own.
            ("zrl", "T1", "conversation", "C_BUSY_A"): state("C_BUSY_A", t - 60, 30),
            ("zrl", "T1", "conversation", "C_BUSY_B"): state("C_BUSY_B", t - 120, 30),
            # His channel: warm (a day quiet at the top level), due 25 minutes ago.
            ("zrl", "T1", "conversation", "C_MINE"): state("C_MINE", t - day, 40),
            # A warm DM due 5 minutes ago.
            ("zrl", "T1", "conversation", "D_WARM_DUE"): state("D_WARM_DUE", t - 3 * day, 20),
        }
    )
    warehouse.conversation_payloads = [
        {"id": "C_BUSY_A", "name": "chatter-a", "is_channel": True, "is_member": False},
        {"id": "C_BUSY_B", "name": "chatter-b", "is_channel": True, "is_member": False},
        {"id": "C_MINE", "name": "my-channel", "is_channel": True, "is_member": True},
        {"id": "D_WARM_DUE", "user": "U2", "is_im": True},
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [empty, empty, empty],
        }
    )
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), freshness_warm_window=timedelta(days=14),
        freshness_window_by_type={
            "im": timedelta(hours=4), "mpim": timedelta(hours=4),
            "private_channel": timedelta(hours=3), "public_channel": timedelta(hours=2),
        },
        freshness_limit_by_type={"public_channel": 1},
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, sync_thread_replies=False, sleep=lambda seconds: None,
    ).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    # His channel is polled even though the cap of one takes only the busiest
    # non-member channel, which goes last. A due DM goes before it although his
    # channel is more overdue (see
    # test_freshness_polls_due_dms_and_group_dms_before_any_channel).
    assert polled == ["D_WARM_DUE", "C_MINE", "C_BUSY_A"]


def test_freshness_due_intervals_fit_the_oauth_token_and_can_be_tightened(monkeypatch):
    from personal_data_warehouse.defs import slack_sync as slack_sync_defs

    # Warm is ten minutes so a DM waking inside the 30-day warm window lands
    # inside the fifteen-minute target: one interval of waiting plus the pass
    # that fetches it and lands it on the timeline (~3.5 minutes).
    assert SLACK_FRESHNESS_DUE_INTERVALS == (timedelta(minutes=10), timedelta(hours=4), timedelta(hours=20))
    monkeypatch.delenv("SLACK_ASSET_FRESHNESS_DUE_MINUTES", raising=False)
    assert slack_sync_defs._freshness_due_intervals() == SLACK_FRESHNESS_DUE_INTERVALS
    monkeypatch.setenv("SLACK_ASSET_FRESHNESS_DUE_MINUTES", "15,60,360")
    assert slack_sync_defs._freshness_due_intervals() == (
        timedelta(minutes=15), timedelta(hours=1), timedelta(hours=6)
    )
    monkeypatch.setenv("SLACK_ASSET_FRESHNESS_DUE_MINUTES", "15,60")
    with pytest.raises(ValueError):
        slack_sync_defs._freshness_due_intervals()


def test_freshness_keeps_20_day_quiet_dms_in_the_ten_minute_warm_tier(monkeypatch):
    """A DM quiet for 20 days stays in the 30-day warm tier (10m poll) instead
    of dropping into the 4h cool tier."""
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    t = 1_790_000_000
    day = 86_400

    def state(conversation_id, cursor, polled_minutes_ago):
        return {
            "account": "zrl", "team_id": "T1", "object_type": "conversation",
            "object_id": conversation_id, "cursor_ts": f"{cursor:.6f}", "last_sync_type": "partial",
            "status": "ok", "error": "", "updated_at": now - timedelta(minutes=polled_minutes_ago),
        }

    warehouse = FakeWarehouse(
        states={
            # Quiet 20 days: still warm (due every 10m).
            ("zrl", "T1", "conversation", "D_20D_DUE"): state("D_20D_DUE", t - 20 * day, 11),
            # Quiet 45 days: cool (due every 4h, not due at 11m).
            ("zrl", "T1", "conversation", "D_45D_FRESH"): state("D_45D_FRESH", t - 45 * day, 11),
            # Quiet 45 days: cool, polled 4h10m ago -> due.
            ("zrl", "T1", "conversation", "D_45D_DUE"): state("D_45D_DUE", t - 45 * day, 250),
        }
    )
    warehouse.conversation_payloads = [
        {"id": "D_20D_DUE", "user": "U1", "is_im": True},
        {"id": "D_45D_FRESH", "user": "U2", "is_im": True},
        {"id": "D_45D_DUE", "user": "U3", "is_im": True},
    ]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Example"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Example"}}],
            "conversations.history": [empty] * 2,
        }
    )
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4),
        freshness_warm_window=timedelta(days=30),
        sync_users=False, sync_members=False, use_existing_conversations=True,
        freshness_priority=True, sync_thread_replies=False, sleep=lambda seconds: None,
    ).sync_all()

    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert polled == ["D_45D_DUE", "D_20D_DUE"]


def test_member_channel_first_seen_by_freshness_is_backfilled_below_its_floor_by_coverage(monkeypatch):
    """The 2026-08-28 hole: discovered late, cursor at "now", history never fetched.

    A member channel that discovery first lists months after its creation
    reaches the freshness stage through the change feed. Freshness fetches its
    four-hour window, persists the newest message as the cursor and the state
    as ``partial`` -- correct so far. Coverage then selected it (not full) and
    topped it up from ``cursor - lookback``, which never reaches further back
    than the window it already had, so the channel stayed ``partial`` forever
    with nothing older than the day it was discovered. Eight of fifteen such
    channels were in that state in production, one of them a 3k-messages-a-day
    channel created in May holding nothing before 08-25.

    Coverage must read the floor -- the oldest message stored -- and stream
    everything older, leaving the forward cursor alone, until the start of the
    conversation marks it ``full``.
    """
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime(2026, 8, 24, 12, 0, tzinfo=UTC)
    channel = {"id": "C_LATE", "name": "late-discovered", "is_channel": True, "is_member": True}

    # Step 1: freshness polls the channel and reads its window.
    freshness_warehouse = FakeWarehouse()
    freshness_warehouse.conversation_payloads = [channel]
    freshness_client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [
                        {"ts": "1787832000.000200", "user": "U2", "text": "newest"},
                        {"ts": "1787830000.000100", "user": "U2", "text": "older, still in window"},
                    ],
                    "response_metadata": {},
                }
            ],
        }
    )
    SlackSyncRunner(
        settings=settings,
        warehouse=freshness_warehouse,
        logger=NullLogger(),
        client_factory=lambda account: freshness_client,
        now=lambda: now,
        history_window=timedelta(hours=4),
        freshness_priority=True,
        use_existing_conversations=True,
        conversation_types=("public_channel",),
        sync_users=False,
        sync_members=False,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    window_call = _history_calls(freshness_client)[0]
    assert "oldest" in window_call, "freshness reads a window, not the whole history"
    state_write = [u for u in freshness_warehouse.state_updates if u["object_type"] == "conversation"][-1]
    assert state_write["cursor_ts"] == "1787832000.000200"
    assert state_write["last_sync_type"] == "partial", "a windowed first read must not claim complete history"

    # Step 2: coverage sees exactly that state shape, plus the messages the
    # window stored -- the oldest of which is the floor.
    coverage_warehouse = FakeWarehouse(
        states={
            ("zrl", "T1", "conversation", "C_LATE"): {
                "cursor_ts": state_write["cursor_ts"],
                "last_sync_type": state_write["last_sync_type"],
                "status": state_write["status"],
            }
        }
    )
    coverage_warehouse.conversation_payloads = [channel]
    coverage_warehouse.message_low_water[("zrl", "T1", "C_LATE")] = "1787830000.000100"
    coverage_client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [
                {
                    "ok": True,
                    "messages": [{"ts": "1779000000.000100", "user": "U2", "text": "from May"}],
                    "response_metadata": {"next_cursor": "page2"},
                },
                {
                    "ok": True,
                    "messages": [{"ts": "1778000000.000100", "user": "U2", "text": "first ever"}],
                    "response_metadata": {},
                },
            ],
        }
    )
    summary = _coverage_runner(settings, coverage_warehouse, coverage_client, now=lambda: now).sync_all()[0]

    assert coverage_warehouse.low_water_calls == [["C_LATE"]]
    calls = _history_calls(coverage_client)
    assert calls, "coverage must still select a conversation whose history is incomplete"
    assert calls[0]["latest"] == "1787830000.000100", "the walk starts below the oldest stored message"
    assert "oldest" not in calls[0], "a backfill has no lower bound: it runs to the start of the conversation"
    assert summary.messages_written == 2
    assert {row["message_ts"] for row in coverage_warehouse.messages} == {"1779000000.000100", "1778000000.000100"}

    state_writes = [u for u in coverage_warehouse.state_updates if u["object_type"] == "conversation"]
    assert all(u["cursor_ts"] == "" for u in state_writes), (
        "the forward cursor is preserved by the upsert on empty, and must never be regressed to May"
    )
    assert state_writes[-1]["last_sync_type"] == "full"
    assert state_writes[-1]["status"] == "ok"
    assert summary.sync_type == "backfill"


def test_a_poll_only_freshness_pass_lists_direct_conversations_to_find_new_ones(monkeypatch):
    # Without client.counts (team_is_restricted since 2026-10-01) nothing names a
    # conversation created since the paged discovery walk last passed, and that walk
    # covers five 200-row pages a run across four rotating types. Group DMs created on
    # 2026-09-30 waited ~8 hours to land. A poll-only pass therefore lists every DM, group
    # DM and private channel itself -- about eight calls at 1,000 a page -- and streams
    # any id we have never cached, in full, in the same pass.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [
        {"id": "D_KNOWN", "user": "U1", "is_im": True},
    ]
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.list": [
                {
                    "ok": True,
                    "channels": [{"id": "D_KNOWN", "user": "U1", "is_im": True}],
                    "response_metadata": {"next_cursor": "page2"},
                },
                {
                    "ok": True,
                    "channels": [{"id": "C_NEW_GROUP", "is_mpim": True, "created": 1990}],
                    "response_metadata": {"next_cursor": ""},
                },
            ],
            "conversations.history": [
                {"ok": True, "messages": [{"ts": "1995.000000", "user": "U2", "text": "hey all"}], "response_metadata": {}},
                {"ok": True, "messages": [], "response_metadata": {}},
            ],
        }
    )

    SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        now=lambda: datetime.fromtimestamp(2000, tz=UTC),
        history_window=timedelta(minutes=10),
        sync_users=False,
        sync_members=False,
        use_existing_conversations=True,
        freshness_priority=True,
        conversation_types=("im", "mpim", "private_channel"),
        discover_new_direct_conversations=True,
        sync_thread_replies=False,
        sleep=lambda seconds: None,
    ).sync_all()

    list_calls = [params for method, params in client.calls if method == "conversations.list"]
    assert list_calls and list_calls[0]["types"] == "im,mpim,private_channel"
    assert int(list_calls[0]["limit"]) == 1000
    # Only the never-cached conversation is written, so a five-minute walk of ~6,700 rows
    # does not rewrite them all.
    assert [row["conversation_id"] for row in warehouse.conversations] == ["C_NEW_GROUP"]
    history = [params for method, params in client.calls if method == "conversations.history"]
    assert history[0]["channel"] == "C_NEW_GROUP" and "oldest" not in history[0]
    assert [row["message_ts"] for row in warehouse.messages] == ["1995.000000"]


def test_a_freshness_pass_stops_polling_at_its_time_budget(monkeypatch):
    """With the pasted session (2026-10-01) a pass is no longer stopped by the
    OAuth token's rate limit, so a backlog of thousands would make one run poll
    for twenty minutes while hot DMs waited behind it. A pass stops at its time
    budget instead and the next one resumes from the most overdue."""
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    now = datetime.fromtimestamp(1_790_000_000, tz=UTC)
    warehouse = FakeWarehouse()
    warehouse.conversation_payloads = [{"id": f"D{i}", "user": "U1", "is_im": True} for i in range(5)]
    empty = {"ok": True, "messages": [], "response_metadata": {}}
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club"}}],
            "conversations.history": [empty] * 5,
        }
    )
    ticks = iter(range(0, 1000, 100))  # every read of the clock is 100 seconds later
    SlackSyncRunner(
        settings=settings, warehouse=warehouse, logger=NullLogger(),
        client_factory=lambda account: client, now=lambda: now,
        history_window=timedelta(hours=4), sync_users=False, sync_members=False,
        use_existing_conversations=True, freshness_priority=True, sync_thread_replies=False,
        sleep=lambda seconds: None,
        freshness_pass_budget=timedelta(seconds=240), monotonic=lambda: float(next(ticks)),
    ).sync_all()
    polled = [params["channel"] for method, params in client.calls if method == "conversations.history"]
    assert len(polled) == 2, polled


def _user_sync_runner(settings, warehouse, client, *, budget_seconds, clock):
    return SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: client,
        sleep=lambda seconds: None,
        sync_users=True,
        sync_members=False,
        use_existing_conversations=True,
        conversation_limit=0,
        sync_thread_replies=False,
        user_sync_budget=timedelta(seconds=budget_seconds),
        monotonic=clock,
    )


def test_an_interrupted_user_sync_resumes_from_its_stored_cursor(monkeypatch):
    # 2026-11-10..23: a 253k-user users.list walk restarted at page 1 every day
    # and was killed at the 4 h cap near user 200k, so the last ~3.8k users
    # went more than 14 days stale. Each page commits its cursor and a run
    # stops inside its budget; the next run continues from the cursor.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    identity = {
        "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
        "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
    }
    first = FakeSlackClient(
        {
            **identity,
            "users.list": [
                {"ok": True, "members": [{"id": "U1"}], "response_metadata": {"next_cursor": "c1"}},
                {"ok": True, "members": [{"id": "U2"}], "response_metadata": {"next_cursor": "c2"}},
            ],
        }
    )
    # The walk starts at 0 s, has used 10 s after page 1 and 100 s after page 2.
    ticks = iter([0, 10, 100])
    warehouse = FakeWarehouse()
    _user_sync_runner(settings, warehouse, first, budget_seconds=60, clock=lambda: next(ticks, 1000)).sync_all()

    assert [row["user_id"] for row in warehouse.users] == ["U1", "U2"]
    cursors = [u for u in warehouse.state_updates if u["object_type"] == "user_list"]
    assert [u["cursor_ts"] for u in cursors] == ["c1", "c2"]
    assert all(u["status"] == "ok" for u in cursors)
    assert not [u for u in warehouse.state_updates if u["object_type"] == "user_list_pass"]

    # The next run starts at the stored cursor, not at page 1.
    second = FakeSlackClient(
        {
            **identity,
            "users.list": [{"ok": True, "members": [{"id": "U3"}], "response_metadata": {}}],
        }
    )
    stored = {("zrl", "T1", "user_list", "users"): cursors[-1]}
    resumed = FakeWarehouse(states=stored)
    _user_sync_runner(settings, resumed, second, budget_seconds=60, clock=lambda: 0).sync_all()

    assert [params.get("cursor") for method, params in second.calls if method == "users.list"] == ["c2"]
    assert [row["user_id"] for row in resumed.users] == ["U3"]
    done = [u for u in resumed.state_updates if u["object_type"] == "user_list"]
    assert done[-1]["cursor_ts"] == "" and done[-1]["status"] == "complete"
    passes = [u for u in resumed.state_updates if u["object_type"] == "user_list_pass"]
    assert len(passes) == 1 and passes[0]["status"] == "ok"

    # A finished walk starts the next pass at page 1.
    third = FakeSlackClient(
        {**identity, "users.list": [{"ok": True, "members": [{"id": "U1"}], "response_metadata": {}}]}
    )
    restarted = FakeWarehouse(states={("zrl", "T1", "user_list", "users"): done[-1]})
    _user_sync_runner(settings, restarted, third, budget_seconds=60, clock=lambda: 0).sync_all()
    assert [params.get("cursor") for method, params in third.calls if method == "users.list"] == [""]


def test_a_rejected_user_list_cursor_restarts_the_walk(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "users.list": [
                SlackApiCallError("users.list failed: invalid_cursor", code="invalid_cursor"),
                {"ok": True, "members": [{"id": "U1"}], "response_metadata": {}},
            ],
        }
    )
    stored = {("zrl", "T1", "user_list", "users"): {"status": "ok", "cursor_ts": "expired"}}
    warehouse = FakeWarehouse(states=stored)
    _user_sync_runner(settings, warehouse, client, budget_seconds=60, clock=lambda: 0).sync_all()
    assert [params.get("cursor") for method, params in client.calls if method == "users.list"] == ["expired", ""]
    assert [row["user_id"] for row in warehouse.users] == ["U1"]


def test_user_sync_stops_gracefully_on_rate_limit_budget_and_resumes_from_cursor(monkeypatch):
    # A daily user sync run hitting rate limits used to crash on the short
    # sleep budget. Rate-limit exhaustion must stop cleanly at the last
    # committed cursor so the next run resumes instead of failing the job.
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    identity = {
        "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
        "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
    }
    first = FakeSlackClient(
        {
            **identity,
            "users.list": [
                {"ok": True, "members": [{"id": "U1"}], "response_metadata": {"next_cursor": "c1"}},
                SlackRateLimitedError(retry_after=30),
            ],
        }
    )
    warehouse = FakeWarehouse()
    summaries = SlackSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda account: first,
        sleep=lambda seconds: None,
        sync_users=True,
        sync_members=False,
        use_existing_conversations=True,
        conversation_limit=0,
        sync_thread_replies=False,
        user_sync_budget=timedelta(hours=3),
        max_rate_limit_sleep_seconds=10,
    ).sync_all()

    assert [s.users_written for s in summaries] == [1]
    cursors = [u for u in warehouse.state_updates if u["object_type"] == "user_list"]
    assert cursors[-1]["cursor_ts"] == "c1" and cursors[-1]["status"] == "ok"
    assert not [u for u in warehouse.state_updates if u["object_type"] == "user_list_pass"]

    second = FakeSlackClient(
        {
            **identity,
            "users.list": [{"ok": True, "members": [{"id": "U2"}], "response_metadata": {}}],
        }
    )
    resumed = FakeWarehouse(states={("zrl", "T1", "user_list", "users"): cursors[-1]})
    SlackSyncRunner(
        settings=settings,
        warehouse=resumed,
        logger=NullLogger(),
        client_factory=lambda account: second,
        sleep=lambda seconds: None,
        sync_users=True,
        sync_members=False,
        use_existing_conversations=True,
        conversation_limit=0,
        sync_thread_replies=False,
        user_sync_budget=timedelta(hours=3),
        max_rate_limit_sleep_seconds=1800,
    ).sync_all()
    assert [params.get("cursor") for method, params in second.calls if method == "users.list"] == ["c1"]
    assert [row["user_id"] for row in resumed.users] == ["U2"]
    assert len([u for u in resumed.state_updates if u["object_type"] == "user_list_pass"]) == 1


def test_user_sync_paces_fast_pages_without_delaying_slow_pages(monkeypatch):
    monkeypatch.setenv("SLACK_ACCOUNTS", "zrl")
    monkeypatch.setenv("SLACK_ZRL_TOKEN", "xoxp-test-token")
    settings = load_settings(require_postgres=False, require_gmail=False, require_slack=True)
    client = FakeSlackClient(
        {
            "auth.test": [{"ok": True, "team_id": "T1", "team": "Hack Club", "user_id": "U1"}],
            "team.info": [{"ok": True, "team": {"id": "T1", "name": "Hack Club", "domain": "hackclub"}}],
            "users.list": [
                {"ok": True, "members": [{"id": "U1"}], "response_metadata": {"next_cursor": "c1"}},
                {"ok": True, "members": [{"id": "U2"}], "response_metadata": {"next_cursor": "c2"}},
                {"ok": True, "members": [{"id": "U3"}], "response_metadata": {}},
            ],
        }
    )
    # started=0, page1 now_mono=0.5 (sleeps 2.5s), page2_start=3.0
    # page2 slow -> now_mono=17.0 (14s > 3s, sleeps 0s), page3_start=17.0
    ticks = iter([0.0, 0.5, 3.0, 17.0, 17.0])
    sleeps: list[float] = []
    SlackSyncRunner(
        settings=settings,
        warehouse=FakeWarehouse(),
        logger=NullLogger(),
        client_factory=lambda account: client,
        sleep=sleeps.append,
        sync_users=True,
        sync_members=False,
        use_existing_conversations=True,
        conversation_limit=0,
        sync_thread_replies=False,
        user_sync_budget=timedelta(hours=3),
        user_page_interval_seconds=3.0,
        monotonic=lambda: next(ticks, 100.0),
    ).sync_all()
    assert sleeps == [2.5]
