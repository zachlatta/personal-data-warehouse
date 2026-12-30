"""Whether the private WHOOP login can still be renewed, for ``/pipelines``.

An access token lives 24 hours. The sync tries one renewal on a login's first run, so
a refusal is known about a day before the feed dies of it. This module turns what the
sync stored into the words and the colour of the ``whoop_private`` health row. The
token itself never leaves the database: rows are matched by its hash.
"""

from __future__ import annotations

import base64
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import json
import re
from typing import Any

from personal_data_warehouse.whoop_private_api import REFRESH_PATH, WHOOP_WEB_CLIENT_ID

#: A newly published login is refreshed once on its first sync, so a refusal is
#: known in minutes instead of when the access token expires a day later. The
#: try has its own row in ops.whoop_private_sync_state, named by the refresh
#: token's hash. Its account is empty because the token, not the label it was
#: published under, is what may be tried only once.
WHOOP_PRIVATE_EARLY_REFRESH_ACCOUNT = ""
WHOOP_PRIVATE_EARLY_REFRESH_PREFIX = "early_refresh:"
#: Written before the request, so a run that dies in it has still used the try.
WHOOP_PRIVATE_EARLY_REFRESH_STARTED = "started"
#: Neither is one of pipeline_health's error statuses: they outlive the login
#: they describe, so ``login_health`` judges only the login in use.
WHOOP_PRIVATE_EARLY_REFRESH_REFUSED = "refused_while_fresh"
WHOOP_PRIVATE_EARLY_REFRESH_UNANSWERED = "unanswered"

WHOOP_PRIVATE_STATUS_ACTION_REQUIRED = "action_required"

#: The last renewal WHOOP accepted: one row, with an empty account, tied to its login by
#: the hash of the refresh token it left. Here and in an early try's row,
#: ``collection_signature`` holds the form of the request that was sent.
WHOOP_PRIVATE_LAST_RENEWAL = "last_renewal"

#: The login the sync used last: of the newest synced account, the session its
#: rows name, else the newest one (published since, and not synced yet).
LOGIN_SQL = """
WITH synced AS (
    SELECT account FROM @whoop_private_sync_state WHERE account <> ''
    ORDER BY updated_at DESC LIMIT 1
),
logins AS (
    SELECT s.account, s.published_at, s.updated_at, s.access_expires_at,
           encode(sha256(convert_to(s.refresh_token, 'UTF8')), 'hex') AS login_sha256,
           encode(sha256(convert_to(%(refresh_path)s || chr(10) || s.refresh_token, 'UTF8')), 'hex') AS state_sha256
    FROM @whoop_private_sessions s JOIN synced USING (account)
    WHERE s.refresh_token <> ''
)
SELECT l.published_at, l.updated_at, l.access_expires_at,
       early.status AS early_status, early.error AS early_error, early.updated_at AS early_at,
       early.collection_signature AS early_form, renewed.collection_signature AS renewed_form,
       used.rejected_at, used.rejected_error
FROM logins l
LEFT JOIN @whoop_private_sync_state early
    ON early.account = %(early_account)s AND early.collection = %(early_prefix)s || l.login_sha256
LEFT JOIN @whoop_private_sync_state renewed
    ON renewed.account = %(early_account)s AND renewed.collection = %(last_renewal)s
   AND renewed.credential_sha256 = l.login_sha256
CROSS JOIN LATERAL (
    SELECT count(*) AS state_rows, max(state.updated_at) FILTER (WHERE state.status = %(rejected)s) AS rejected_at,
           max(state.error) FILTER (WHERE state.status = %(rejected)s) AS rejected_error
    FROM @whoop_private_sync_state state
    WHERE state.account = l.account AND state.credential_sha256 = l.state_sha256
) used
ORDER BY (used.state_rows > 0) DESC, l.updated_at DESC
LIMIT 1
"""
LOGIN_SQL_PARAMS = {
    "refresh_path": REFRESH_PATH,
    "early_account": WHOOP_PRIVATE_EARLY_REFRESH_ACCOUNT,
    "early_prefix": WHOOP_PRIVATE_EARLY_REFRESH_PREFIX,
    "last_renewal": WHOOP_PRIVATE_LAST_RENEWAL,
    "rejected": WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
}

NEW_LOGIN_HINT = "sign in at app.whoop.com, then run `pdw whoop publish-session`"


#: Cognito stamps a sign-in's own access token with the sign-in time.
RENEWED_AFTER = timedelta(minutes=1)


def captured_login_facts(access_token: str) -> str:
    """What the captured access token says about its login: yes, no or unknown, and two times.

    WHOOP's web code stores the access and refresh tokens together, so these facts
    are the best evidence about the refresh token, which nobody but WHOOP can read.
    A token that cannot be read gives ``unknown``. Nothing else of it is returned.
    """
    try:
        payload = access_token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except Exception:  # noqa: BLE001 - a diagnostic must never stop the sync
        claims = None
    claims = claims if isinstance(claims, dict) else {}

    def moment(name: str) -> datetime | None:
        value = claims.get(name)
        if type(value) is not int or value <= 0:
            return None
        try:
            return datetime.fromtimestamp(value, UTC)
        except (ValueError, OverflowError, OSError):
            return None

    client_id, signed_in, issued = claims.get("client_id"), moment("auth_time"), moment("iat")
    client = "unknown"
    if isinstance(client_id, str) and client_id:
        client = "yes" if client_id == WHOOP_WEB_CLIENT_ID else "no"
    renewed = "unknown"
    if signed_in and issued and issued >= signed_in:
        renewed = "yes" if issued - signed_in > RENEWED_AFTER else "no"
    return (
        f"client id match: {client}, renewed before capture: {renewed}, "
        f"signed in: {_time(signed_in)}, access issued: {_time(issued)}"
    )


def with_login_facts(reason: str, access_token: str) -> str:
    """The stored reason of an early try that failed, led by the login's facts."""
    return f"[{captured_login_facts(access_token)}] {reason}"


def _split_facts(error: str) -> tuple[str, str]:
    """The facts and the reason of a stored error. An older row has no facts."""
    found = re.match(r"\[(client id match: [^\]]*)\] ", error)
    return (found[1], error[found.end():]) if found else ("", error)


def _time(moment: datetime | None) -> str:
    return f"{moment:%Y-%m-%d %H:%M} UTC" if moment else "a time not known"


def _request_form(form: object) -> str:
    """Which renewal request the row is about. A result stored before the form was has none."""
    return f"Request form: {form}. " if form else ""


@dataclass(frozen=True)
class LoginHealth:
    """``status`` is ``ok`` or ``attention``; ``detail`` says whether the feed will stop or has."""

    status: str
    detail: str
    at: datetime | None = None


def refusal_reason(error: str) -> str:
    """WHOOP's own answer in a stored refusal, without the response headers and body."""
    return _split_facts(error)[1].removeprefix("refused while fresh: ").split("; x-amzn-errortype=")[0].strip() or "no reason given"


def login_health(row: Mapping[str, Any], *, now: datetime, expiry_grace: timedelta) -> LoginHealth:
    """Judge one ``LOGIN_SQL`` row. ``expiry_grace`` is how long a sync may take to use an ended login."""

    def when(column: str) -> datetime | None:
        moment = row.get(column)
        return moment if moment is not None and moment.year > 1970 else None

    ends, early_at, rejected_at = when("access_expires_at"), when("early_at"), when("rejected_at")
    refused = row.get("early_status") == WHOOP_PRIVATE_EARLY_REFRESH_REFUSED
    ended = ends is not None and ends <= now
    facts, _ = _split_facts(str(row.get("early_error") or ""))
    captured = f"The login says: {facts}. " if facts else ""
    sent = _request_form(row.get("early_form"))
    early_refusal = (
        f"WHOOP refused to renew this login at {_time(early_at)}: {refusal_reason(str(row.get('early_error') or ''))}"
        if refused
        else ""
    )

    if rejected_at is not None:
        final = re.search(r"; request form=([\w-]+)", str(row.get("rejected_error") or ""))
        access = "before its access was due to end" if ends and ends > rejected_at else "its access ended"
        return LoginHealth(
            "attention",
            f"the feed has stopped: WHOOP refused this login at {_time(rejected_at)}; {access} at {_time(ends)}. "
            + (f"It had refused the early renewal at {_time(early_at)}. " if refused else "")
            + (_request_form(final[1]) if final else sent)
            + captured
            + f"To repair it, {NEW_LOGIN_HINT}",
            rejected_at,
        )
    if refused and ended and now - ends > expiry_grace:
        return LoginHealth(
            "attention",
            f"the feed has stopped: its access ended at {_time(ends)} and no sync has renewed it. {early_refusal} "
            f"{sent}{captured}To repair it, {NEW_LOGIN_HINT}",
            early_at,
        )
    if refused:
        if ended:
            stops = f"access ended at {_time(ends)} and the next sync will try once more to renew it"
        elif ends:
            stops = f"the feed stops at {_time(ends)} unless WHOOP renews this login by then"
        else:
            stops = "the feed stops when this login's access ends (time unknown) unless WHOOP renews it"
        return LoginHealth("attention", f"{stops}. {early_refusal} {sent}{captured}To keep it running, {NEW_LOGIN_HINT}", early_at)

    published, updated = when("published_at"), when("updated_at")
    lasts = f"its access lasts until {_time(ends)}"
    if updated and (published is None or updated > published):
        return LoginHealth("ok", f"{_request_form(row.get('renewed_form'))}This login was last renewed at {_time(updated)}; {lasts}")
    if early_at is not None and row.get("early_status") in (
        WHOOP_PRIVATE_EARLY_REFRESH_STARTED,
        WHOOP_PRIVATE_EARLY_REFRESH_UNANSWERED,
    ):
        return LoginHealth(
            "ok",
            f"{sent}The early try to renew this login at {_time(early_at)} got no usable answer, "
            f"so renewal is unproven; {lasts}" + (f". {captured[:-2]}" if captured else ""),
        )
    return LoginHealth("ok", f"This login was published at {_time(published)} and has not been renewed yet; {lasts}")
