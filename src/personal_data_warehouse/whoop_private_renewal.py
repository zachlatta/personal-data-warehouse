"""Whether the private WHOOP login can still be renewed, for ``/pipelines``.

An access token lives 24 hours. The sync tries one renewal on a login's first run, so
a refusal is known about a day before the feed dies of it. This module turns what the
sync stored into the words and the colour of the ``whoop_private`` health row. The
token itself never leaves the database: rows are matched by its hash.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from personal_data_warehouse.whoop_private_api import REFRESH_PATH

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
       used.rejected_at
FROM logins l
LEFT JOIN @whoop_private_sync_state early
    ON early.account = %(early_account)s AND early.collection = %(early_prefix)s || l.login_sha256
CROSS JOIN LATERAL (
    SELECT count(*) AS state_rows, max(state.updated_at) FILTER (WHERE state.status = %(rejected)s) AS rejected_at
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
    "rejected": WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
}

NEW_LOGIN_HINT = "sign in at app.whoop.com, then run `pdw whoop publish-session`"


@dataclass(frozen=True)
class LoginHealth:
    """``status`` is ``ok`` or ``attention``; ``detail`` says whether the feed will stop or has."""

    status: str
    detail: str
    at: datetime | None = None


def refusal_reason(error: str) -> str:
    """WHOOP's own answer in a stored refusal, without the response headers and body."""
    return error.removeprefix("refused while fresh: ").split("; x-amzn-errortype=")[0].strip() or "no reason given"


def login_health(row: Mapping[str, Any], *, now: datetime, expiry_grace: timedelta) -> LoginHealth:
    """Judge one ``LOGIN_SQL`` row. ``expiry_grace`` is how long a sync may take to use an ended login."""

    def when(column: str) -> datetime | None:
        moment = row.get(column)
        return moment if moment is not None and moment.year > 1970 else None

    def text(moment: datetime | None) -> str:
        return f"{moment:%Y-%m-%d %H:%M} UTC" if moment else "a time not known"

    ends, early_at, rejected_at = when("access_expires_at"), when("early_at"), when("rejected_at")
    refused = row.get("early_status") == WHOOP_PRIVATE_EARLY_REFRESH_REFUSED
    ended = ends is not None and ends <= now
    early_refusal = (
        f"WHOOP refused to renew this login at {text(early_at)}: {refusal_reason(str(row.get('early_error') or ''))}"
        if refused
        else ""
    )

    if rejected_at is not None:
        access = "before its access was due to end" if ends and ends > rejected_at else "its access ended"
        return LoginHealth(
            "attention",
            f"the feed has stopped: WHOOP refused this login at {text(rejected_at)}; {access} at {text(ends)}. "
            + (f"It had refused the early renewal at {text(early_at)}. " if refused else "")
            + f"To repair it, {NEW_LOGIN_HINT}",
            rejected_at,
        )
    if refused and ended and now - ends > expiry_grace:
        return LoginHealth(
            "attention",
            f"the feed has stopped: its access ended at {text(ends)} and no sync has renewed it. {early_refusal} "
            f"To repair it, {NEW_LOGIN_HINT}",
            early_at,
        )
    if refused:
        if ended:
            stops = f"access ended at {text(ends)} and the next sync will try once more to renew it"
        elif ends:
            stops = f"the feed stops at {text(ends)} unless WHOOP renews this login by then"
        else:
            stops = "the feed stops when this login's access ends (time unknown) unless WHOOP renews it"
        return LoginHealth("attention", f"{stops}. {early_refusal} To keep it running, {NEW_LOGIN_HINT}", early_at)

    published, updated = when("published_at"), when("updated_at")
    lasts = f"its access lasts until {text(ends)}"
    if updated and (published is None or updated > published):
        return LoginHealth("ok", f"This login was last renewed at {text(updated)}; {lasts}")
    if early_at is not None and row.get("early_status") in (
        WHOOP_PRIVATE_EARLY_REFRESH_STARTED,
        WHOOP_PRIVATE_EARLY_REFRESH_UNANSWERED,
    ):
        return LoginHealth(
            "ok",
            f"The early try to renew this login at {text(early_at)} got no usable answer, "
            f"so renewal is unproven; {lasts}",
        )
    return LoginHealth("ok", f"This login was published at {text(published)} and has not been renewed yet; {lasts}")
