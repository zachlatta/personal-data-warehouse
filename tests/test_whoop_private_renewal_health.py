"""What ``marts_ops.pipeline_health`` says about renewing the private WHOOP login.

The real sync runs against a stand-in for WHOOP and the real test warehouse, and the
collector then writes the row ``/pipelines`` shows. Every value here is made up.
"""

from __future__ import annotations

import base64
from datetime import UTC, datetime, timedelta
import json

import pytest

from personal_data_warehouse import whoop_private_renewal
from personal_data_warehouse.pipeline_health import PipelineHealthCollector, pipeline
from personal_data_warehouse.whoop_private_api import RENEWAL_REQUEST_FORM, WHOOP_WEB_CLIENT_ID
from personal_data_warehouse.whoop_private_sync import (
    WHOOP_PRIVATE_COLLECTIONS,
    WhoopPrivateActionRequiredError,
    WhoopPrivateSyncRunner,
)
from tests.test_marts_layering import warehouse  # noqa: F401
from tests.test_schema_reorg_contract import _provision_everything
from tests.test_whoop_private_sync import ACCOUNT, FakeAnswer, NullLogger, _settings

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)


def _stamp(moment: datetime) -> str:
    return f"{moment:%Y-%m-%d %H:%M} UTC"


SIGNED_IN = datetime(2035, 1, 1, 3, 0, tzinfo=UTC)


def access_token(claims: object) -> str:
    """A made-up token of the shape Cognito issues, with private claims that must never show."""
    if isinstance(claims, dict):
        claims = {"sub": "private-user-id", "username": "private-name", "jti": "private-jti", **claims}
    return "access-header." + base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=") + ".signature"


def claims(*, issued_after: timedelta = timedelta(0), client_id: object = WHOOP_WEB_CLIENT_ID) -> dict:
    signed_in = int(SIGNED_IN.timestamp())
    return {"client_id": client_id, "auth_time": signed_in, "iat": signed_in + int(issued_after.total_seconds())}


class Whoop:
    """WHOOP as the sync sees it: ``renewal`` is its answer to a refresh, ``live`` whether the access token works."""

    def __init__(self) -> None:
        self.renewal: object = "rotate"
        self.live = True
        self.refreshes = 0

    def request(self, method, url, **_kwargs):
        if method != "POST":
            return FakeAnswer(200, {"profile": {"user_id": 42}}) if self.live else FakeAnswer(401, {})
        self.refreshes += 1
        if isinstance(self.renewal, Exception):
            raise self.renewal
        if self.renewal == "refuse":
            return FakeAnswer(
                401,
                {"__type": "NotAuthorizedException", "message": "Incorrect username or password."},
                {"server": "edge"},
            )
        result = {"AccessToken": f"access-new-{self.refreshes}", "ExpiresIn": 86_400}
        if self.renewal == "rotate":
            result["RefreshToken"] = f"refresh-new-{self.refreshes}"
        return FakeAnswer(200, {"AuthenticationResult": result})


class Feed:
    def __init__(self, wh, monkeypatch) -> None:
        self.wh, self.monkeypatch, self.whoop = wh, monkeypatch, Whoop()
        self.now = datetime.now(tz=UTC).replace(microsecond=0)

    def publish(self, *, ago=2 * HOUR, access_ends, refresh_token="refresh-a", account=ACCOUNT, session_key="default",
                access="access-a"):
        self.wh.replace_whoop_private_session(
            account=account,
            session_key=session_key,
            access_token=access,
            refresh_token=refresh_token,
            access_expires_at=access_ends,
            refresh_expires_at=self.now + timedelta(days=29),
            published_at=self.now - ago,
            updated_at=self.now - ago,
        )

    def sync(self, *, ago=timedelta(0), account=ACCOUNT, dies=False) -> None:
        at = self.now - ago
        runner = WhoopPrivateSyncRunner(
            settings=_settings(self.monkeypatch, WHOOP_PRIVATE_ACCOUNT=account),
            warehouse=self.wh,
            logger=NullLogger(),
            now=lambda: at,
            http_factory=lambda: self.whoop,
        )

        def one_request(*, client, state, synced_at, **_kwargs):
            client.get_json("/any")
            return 1, "incremental", synced_at

        self.monkeypatch.setattr(runner, "_sync_collection", one_request)
        if dies:
            with pytest.raises(WhoopPrivateActionRequiredError):
                runner.sync_all()
        else:
            runner.sync_all()

    def rows(self) -> dict[str, dict]:
        collector = PipelineHealthCollector(self.wh, now=lambda: self.now)
        pipelines, tables = collector.collect()
        self.wh.write_pipeline_health(pipelines, tables, collected_at=self.now)
        columns = (
            "pipeline, status, run_status, state_rows, state_error_rows, state_attention_rows,"
            " last_error, last_error_at, note, sla_detector_status"
        )
        return {row["pipeline"]: row for row in self.wh._query_dicts(f"SELECT {columns} FROM @marts_pipeline_health")}

    def row(self) -> dict:
        row = self.rows()["whoop_private"]
        shown = f"{row['last_error']} {row['note']}"
        assert not any(private in shown for private in ("refresh-", "access-", "private-", "signature", ACCOUNT, "early_refresh:"))
        return row


@pytest.fixture
def feed(warehouse, monkeypatch) -> Feed:  # noqa: F811
    _provision_everything(warehouse)
    return Feed(warehouse, monkeypatch)


def test_a_login_whose_early_renewal_was_refused_reads_attention_with_its_stop_time(feed):
    ends = feed.now + 9 * HOUR
    feed.whoop.renewal = "refuse"
    feed.publish(access_ends=ends)
    for ago in (HOUR, 45 * MINUTE, 15 * MINUTE):
        feed.sync(ago=ago)

    row = feed.row()

    assert (row["status"], row["state_error_rows"], row["state_attention_rows"]) == ("attention", 0, 1)
    assert row["last_error"].startswith(f"the feed stops at {_stamp(ends)}")
    assert f"WHOOP refused to renew this login at {_stamp(feed.now - HOUR)}" in row["last_error"]
    assert "HTTP 401, NotAuthorizedException: Incorrect username or password." in row["last_error"]
    assert "x-amzn" not in row["last_error"]
    assert row["last_error_at"] == feed.now - HOUR


def test_the_feed_that_died_of_a_refused_renewal_stays_attention_and_says_it_stopped(feed):
    ends = feed.now - 20 * MINUTE
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=ends)
    feed.sync(ago=4 * HOUR)
    feed.sync(ago=10 * MINUTE, dies=True)

    row = feed.row()

    # One per collection, which is what the sync itself recorded.
    counts = (row["status"], row["state_error_rows"], row["state_attention_rows"])
    assert counts == ("attention", 0, len(WHOOP_PRIVATE_COLLECTIONS))
    assert row["last_error"].startswith(
        f"the feed has stopped: WHOOP refused this login at {_stamp(feed.now - 10 * MINUTE)}; "
        f"its access ended at {_stamp(ends)}"
    )
    assert f"It had refused the early renewal at {_stamp(feed.now - 4 * HOUR)}" in row["last_error"]
    assert "pdw whoop publish-session" in row["last_error"]
    assert row["last_error_at"] == feed.now - 10 * MINUTE


def test_a_login_refused_only_at_its_normal_renewal_says_the_feed_stopped_too(feed):
    feed.publish(ago=30 * HOUR, access_ends=feed.now + 5 * HOUR)
    feed.sync(ago=29 * HOUR)
    feed.whoop.renewal, feed.whoop.live = "refuse", False
    feed.sync(dies=True)

    dead = feed.row()
    assert dead["status"] == "attention"
    assert dead["last_error"].startswith("the feed has stopped: ")


def test_whoop_dropping_the_access_token_early_says_so(feed):
    ends = feed.now + 9 * HOUR
    feed.whoop.renewal = "refuse"
    feed.publish(access_ends=ends)
    feed.sync(ago=HOUR)
    feed.whoop.live = False
    feed.sync(dies=True)

    row = feed.row()

    assert (row["status"], row["state_error_rows"]) == ("attention", 0)
    assert row["last_error"].startswith("the feed has stopped: ")
    assert f"before its access was due to end at {_stamp(ends)}" in row["last_error"]


def test_an_early_renewal_that_worked_is_ok_and_the_row_says_when(feed):
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)

    row = feed.row()

    assert (row["status"], row["last_error"]) == ("ok", None)
    renewed = feed.now - HOUR
    assert row["note"].endswith(
        f"This login was last renewed at {_stamp(renewed)}; its access lasts until {_stamp(renewed + 24 * HOUR)}"
    )


def test_a_login_waiting_for_its_first_sync_is_not_a_warning(feed):
    ends = feed.now + 9 * HOUR
    feed.publish(access_ends=ends - 9 * HOUR + HOUR, refresh_token="refresh-old", ago=3 * HOUR)
    feed.sync(ago=2 * HOUR)
    feed.publish(access_ends=ends, ago=5 * MINUTE)

    row = feed.row()

    assert row["status"] == "ok"
    assert row["note"].endswith(
        f"This login was published at {_stamp(feed.now - 5 * MINUTE)} and has not been renewed yet; "
        f"its access lasts until {_stamp(ends)}"
    )


def test_an_early_renewal_without_an_answer_is_unproven_not_refused(feed):
    ends = feed.now + 9 * HOUR
    feed.whoop.renewal = TimeoutError("timed out")
    feed.publish(access_ends=ends)
    feed.sync(ago=HOUR)

    row = feed.row()

    assert (row["status"], row["last_error"]) == ("ok", None)
    assert f"The early try to renew this login at {_stamp(feed.now - HOUR)} got no usable answer" in row["note"]
    assert _stamp(ends) in row["note"]


def test_a_new_login_after_a_refusal_clears_the_warning(feed):
    feed.whoop.renewal = "refuse"
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)
    assert feed.row()["status"] == "attention"

    feed.publish(ago=5 * MINUTE, access_ends=feed.now + 24 * HOUR, refresh_token="refresh-b")
    assert feed.row()["status"] == "ok"
    feed.whoop.renewal = "rotate"
    feed.sync()
    assert feed.row()["status"] == "ok"


def test_a_new_login_after_the_feed_died_waits_for_its_first_sync_and_then_reads_ok(feed):
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=feed.now - HOUR)
    feed.sync(ago=30 * MINUTE, dies=True)
    dead = feed.row()
    assert dead["status"] == "attention"
    assert dead["last_error"].startswith("the feed has stopped: ")

    feed.publish(ago=5 * MINUTE, access_ends=feed.now + 24 * HOUR, refresh_token="refresh-b")
    waiting = feed.row()
    assert waiting["status"] == "attention"
    assert "has not been renewed yet" in waiting["note"]
    feed.whoop.renewal = "rotate"
    feed.sync()
    assert feed.row()["status"] == "ok"


def test_publishing_the_dead_login_again_does_not_hide_that_it_is_dead(feed):
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=feed.now - HOUR)
    feed.sync(ago=30 * MINUTE, dies=True)
    feed.publish(ago=5 * MINUTE, access_ends=feed.now - HOUR)

    dead = feed.row()
    assert dead["status"] == "attention"
    assert dead["last_error"].startswith("the feed has stopped: ")


def test_publishing_the_refused_login_again_keeps_the_warning(feed):
    feed.whoop.renewal = "refuse"
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)
    feed.publish(ago=5 * MINUTE, access_ends=feed.now + 9 * HOUR)
    feed.sync()

    assert feed.row()["status"] == "attention"
    assert feed.whoop.refreshes == 1


@pytest.mark.parametrize("renewal", ["rotate", "keep"])
def test_a_later_renewal_that_works_clears_the_warning_for_good(feed, renewal):
    """``keep``: the same refresh token stays, so its own recorded refusal has to go."""
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=feed.now - HOUR)
    feed.sync(ago=4 * HOUR)
    feed.whoop.renewal = renewal
    feed.sync(ago=45 * MINUTE)
    feed.sync(ago=30 * MINUTE)

    row = feed.row()

    assert (row["status"], row["last_error"]) == ("ok", None)
    assert f"last renewed at {_stamp(feed.now - 45 * MINUTE)}" in row["note"]
    # The same token published again must not bring the overturned refusal back.
    if renewal == "keep":
        feed.publish(ago=MINUTE, access_ends=feed.now + 9 * HOUR)
        assert feed.row()["status"] == "ok"


def test_a_refusal_whose_access_has_just_ended_waits_for_the_next_sync(feed):
    ends = feed.now - 5 * MINUTE
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=ends)
    feed.sync(ago=4 * HOUR)

    row = feed.row()

    assert row["status"] == "attention"
    assert row["last_error"].startswith(f"access ended at {_stamp(ends)} and the next sync")


def test_a_refused_login_is_dead_once_its_access_ended_and_no_sync_revived_it(feed):
    ends = feed.now - 100 * MINUTE
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=ends)
    feed.sync(ago=4 * HOUR)

    row = feed.row()

    assert (row["status"], row["state_error_rows"]) == ("attention", 0)
    assert row["last_error"].startswith("the feed has stopped: ")
    assert f"its access ended at {_stamp(ends)}" in row["last_error"]


def test_an_unknown_access_end_is_said_not_shown_as_1970(feed):
    feed.whoop.renewal = "refuse"
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)
    feed.publish(ago=MINUTE, access_ends=EPOCH)

    row = feed.row()

    assert row["status"] == "attention"
    assert "1970" not in row["last_error"] + row["note"]
    assert row["last_error"].startswith("the feed stops when this login's access ends (time unknown)")


def test_only_the_login_the_sync_uses_is_judged(feed):
    """A refused copy under another label, or an old key, must not colour the feed."""
    feed.whoop.renewal = "refuse"
    feed.publish(access_ends=feed.now + 9 * HOUR, refresh_token="refresh-b", account="second@example.com")
    feed.sync(ago=HOUR, account="second@example.com")
    feed.whoop.renewal = "rotate"
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=30 * MINUTE)
    feed.publish(access_ends=feed.now - HOUR, refresh_token="refresh-b", session_key="old", ago=MINUTE)

    # The synced login has rotated, so its own row is the one the sync just marked.
    assert feed.row()["status"] == "ok"


def test_a_feed_with_no_login_at_all_stays_a_setup_gap(feed):
    feed.sync()

    row = feed.rows()["whoop_private"]

    assert row["status"] == "attention"
    assert row["last_error"].startswith("no WHOOP private session has been published")


def test_the_marts_of_a_dead_feed_keep_the_status_the_sync_state_alone_gives_them(feed, monkeypatch):
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=feed.now - 20 * MINUTE)
    feed.sync(ago=4 * HOUR)
    feed.sync(ago=10 * MINUTE, dies=True)

    def marts() -> dict[str, tuple]:
        PipelineHealthCollector(feed.wh, now=lambda: feed.now).run_all()
        return {
            row["view_id"]: (row["status"], row["input_status"], row["cause_pipelines"])
            for row in feed.wh._query_dicts(
                "SELECT view_id, status, input_status, cause_pipelines FROM @marts_mart_view_health"
                " WHERE 'whoop_private' = ANY(input_pipelines)"
            )
        }

    judged = marts()
    monkeypatch.setattr(PipelineHealthCollector, "_apply_whoop_private_login", lambda *_args, **_kwargs: None)

    assert judged == marts()
    assert judged and "failing" not in {status for status, _, _ in judged.values()}


def test_the_official_feed_is_untouched(feed):
    feed.wh._command(
        "INSERT INTO @whoop_sync_state (account, collection, status, updated_at) VALUES (%s, 'cycles', 'ok', %s)",
        (ACCOUNT, feed.now),
    )
    before = feed.rows()["whoop"]
    feed.whoop.renewal = "refuse"
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)

    rows = feed.rows()

    assert rows["whoop_private"]["status"] == "attention"
    assert rows["whoop"] == before
    assert rows["whoop"]["note"] == pipeline("whoop").note


def test_a_login_check_that_fails_leaves_the_rest_of_the_row(feed, monkeypatch):
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)
    monkeypatch.setattr(whoop_private_renewal, "LOGIN_SQL", "SELECT 1 FROM no_such_table")

    row = feed.row()

    assert (row["status"], row["note"]) == ("ok", pipeline("whoop_private").note)


def test_the_stored_answer_is_read_without_its_diagnostics():
    error = "refused while fresh: HTTP 401, SomeException: No.; x-amzn-errortype=none, server=edge, via=none, body=" + (
        json.dumps({"message": "No."})
    )
    assert whoop_private_renewal.refusal_reason(error) == "HTTP 401, SomeException: No."
    assert whoop_private_renewal.refusal_reason("") == "no reason given"


# --- what the captured login says about itself --------------------------------------


@pytest.mark.parametrize(
    ("token", "client", "renewed"),
    [
        (access_token(claims()), "yes", "no"),
        (access_token(claims(issued_after=30 * timedelta(seconds=1))), "yes", "no"),
        (access_token(claims(issued_after=2 * HOUR)), "yes", "yes"),
        (access_token(claims(client_id="another-client")), "no", "no"),
        (access_token({"client_id": WHOOP_WEB_CLIENT_ID}), "yes", "unknown"),
        (access_token({**claims(), "auth_time": "soon"}), "yes", "unknown"),
        (access_token({**claims(), "iat": True}), "yes", "unknown"),
        (access_token({**claims(), "iat": 10**30}), "yes", "unknown"),
        (access_token({**claims(), "iat": float("inf")}), "yes", "unknown"),
        (access_token({**claims(), "iat": 0}), "yes", "unknown"),
        (access_token(claims(issued_after=-HOUR)), "yes", "unknown"),
        (access_token(claims(client_id=None)), "unknown", "no"),
        (access_token(claims(client_id=["x"])), "unknown", "no"),
        (access_token(["not", "claims"]), "unknown", "unknown"),
        ("access-header.!!!.signature", "unknown", "unknown"),
        ("access-header.\u00e9\u00e9.signature", "unknown", "unknown"),
        ("one-part", "unknown", "unknown"),
        ("", "unknown", "unknown"),
    ],
)
def test_a_captured_login_gives_yes_no_facts_and_never_fails(token, client, renewed):
    facts = whoop_private_renewal.captured_login_facts(token)

    assert facts.startswith(f"client id match: {client}, renewed before capture: {renewed}, signed in: ")
    assert not any(private in facts for private in ("private-", "another-client", WHOOP_WEB_CLIENT_ID, "signature"))
    assert "1970" not in facts


def test_the_times_of_a_captured_login():
    facts = whoop_private_renewal.captured_login_facts(access_token(claims(issued_after=2 * HOUR)))
    assert facts.endswith("signed in: 2035-01-01 03:00 UTC, access issued: 2035-01-01 05:00 UTC")


def test_a_refused_login_shows_its_facts_before_and_after_the_feed_stops(feed):
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=feed.now - 20 * MINUTE, access=access_token(claims(issued_after=2 * HOUR)))
    feed.sync(ago=4 * HOUR)
    shown = "client id match: yes, renewed before capture: yes, signed in: 2035-01-01 03:00 UTC"
    before = feed.row()["last_error"]
    assert shown in before and "HTTP 401, NotAuthorizedException: Incorrect username or password." in before

    feed.sync(ago=10 * MINUTE, dies=True)
    after = feed.row()["last_error"]
    assert after.startswith("the feed has stopped: ") and shown in after


def test_an_unanswered_early_try_shows_the_facts_in_the_note(feed):
    feed.whoop.renewal = TimeoutError("timed out")
    feed.publish(access_ends=feed.now + 9 * HOUR, access=access_token(claims()))
    feed.sync(ago=HOUR)

    row = feed.row()

    assert row["status"] == "ok"
    assert "client id match: yes, renewed before capture: no" in row["note"]


def test_a_refusal_recorded_before_the_facts_existed_reads_as_it_did():
    row = {"early_status": "refused_while_fresh", "early_error": "refused while fresh: HTTP 401, No.; x-amzn-errortype=none"}
    detail = whoop_private_renewal.login_health(row, now=SIGNED_IN, expiry_grace=HOUR).detail
    assert "HTTP 401, No." in detail
    assert "client id" not in detail and "Request form" not in detail


# --- which form of the renewal request the row is about ------------------------------

FORM = f"Request form: {RENEWAL_REQUEST_FORM}. "


def test_a_refused_early_renewal_names_its_request_form_and_still_says_what_to_do(feed):
    feed.whoop.renewal = "refuse"
    feed.publish(ago=5 * HOUR, access_ends=feed.now - 20 * MINUTE, access=access_token(claims()))
    feed.sync(ago=4 * HOUR)
    waiting = feed.row()["last_error"]
    feed.sync(ago=10 * MINUTE, dies=True)
    dead = feed.row()["last_error"]

    for shown in (waiting, dead):
        assert shown.count(FORM) == 1
        # The row holds 500 characters, and the repair comes last.
        assert "`pdw whoop publish-session`" in shown


@pytest.mark.parametrize("renewal", ["rotate", "keep"])
def test_every_renewal_that_worked_names_its_request_form(feed, monkeypatch, renewal):
    feed.whoop.renewal = renewal
    feed.publish(ago=26 * HOUR, access_ends=feed.now - 17 * HOUR)
    feed.sync(ago=25 * HOUR)
    assert f"{FORM}This login was last renewed at {_stamp(feed.now - 25 * HOUR)}" in feed.row()["note"]

    monkeypatch.setattr("personal_data_warehouse.whoop_private_sync.RENEWAL_REQUEST_FORM", "next-form")
    feed.sync(ago=30 * MINUTE)
    assert f"Request form: next-form. This login was last renewed at {_stamp(feed.now - 30 * MINUTE)}" in (
        feed.row()["note"]
    )
    assert feed.whoop.refreshes == 2


def test_a_renewal_refused_a_day_later_names_the_form_that_was_refused(feed, monkeypatch):
    feed.publish(ago=26 * HOUR, access_ends=feed.now - 17 * HOUR)
    feed.sync(ago=25 * HOUR)
    feed.whoop.renewal = "refuse"
    monkeypatch.setattr("personal_data_warehouse.whoop_private_api.RENEWAL_REQUEST_FORM", "next-form")
    feed.sync(ago=30 * MINUTE, dies=True)

    shown = feed.row()["last_error"]

    assert "Request form: next-form. " in shown and FORM not in shown


def test_an_early_try_without_an_answer_names_its_request_form(feed):
    feed.whoop.renewal = TimeoutError("timed out")
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)
    assert f"{FORM}The early try to renew this login" in feed.row()["note"]


def test_a_login_that_was_never_renewed_borrows_no_form_from_the_one_before(feed):
    feed.publish(access_ends=feed.now + 9 * HOUR)
    feed.sync(ago=HOUR)
    feed.publish(ago=5 * MINUTE, access_ends=feed.now + 9 * HOUR, refresh_token="refresh-b")
    feed.whoop.renewal = "refuse"
    assert "Request form" not in feed.row()["note"]
