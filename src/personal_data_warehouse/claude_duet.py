"""Read-only Claude Duet polling. Channel posts are canonical, including task threads."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from hashlib import sha256
import logging
import re
import time

from curl_cffi import requests

from personal_data_warehouse import duet_store as store
from personal_data_warehouse.agent_sessions_drive_ingest import (
    _base_row,
    claude_code_event_row,
    raw_json,
)
from personal_data_warehouse.source_sla import record_upstream_observation
from personal_data_warehouse_claude_desktop.api import DEFAULT_IMPERSONATE

_CHANNELS = "/v1/code/channels"
_SESSIONS = "/v1/code/sessions"
_ID = r"[a-zA-Z0-9_-]+"
_READ = re.compile(
    rf"/api/(?:account|organizations)|{_CHANNELS}(?:/{_ID}(?:/timeline|/threads/{_ID}|/artifacts)?)?"
    rf"|/v1/code/aibo/channels/{_ID}/tasks|{_SESSIONS}(?:/{_ID}(?:/events)?)?"
)


class ProtocolError(RuntimeError):
    pass


class LoginRequired(ProtocolError):
    pass


class RateLimited(ProtocolError):
    pass


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(_ID, value):
        raise ProtocolError("Missing or invalid Duet identifier")
    return value


def objects(value):
    if not isinstance(value, list) or not all(isinstance(x, dict) for x in value):
        raise ProtocolError("Invalid Duet list")
    return value


class Client:
    def __init__(self, key, *, transport=None):
        if not key or re.search(r"[;\s\x00-\x1f\x7f]", key):
            raise LoginRequired(store.HINT)
        self._key = key
        self._transport = transport or requests.Session(impersonate=DEFAULT_IMPERSONATE)
        self._next = 0.0

    def get(self, path, org=None, **params):
        if not _READ.fullmatch(path):
            raise ProtocolError("Unexpected Duet path")
        headers = {
            "Cookie": "sessionKey=" + self._key,
            "Accept": "application/json",
            "anthropic-client-platform": "web_claude_ai",
        }
        if org:
            headers.update(
                {
                    "anthropic-version": "2023-06-01",
                    "anthropic-beta": "ccr-byoc-2025-07-29",
                    "anthropic-client-feature": "ccr",
                    # Omitting this selects another application and succeeds with an empty list.
                    "anthropic-client-app": "com.anthropic.aibo.web",
                    "x-organization-uuid": identifier(org),
                }
            )
        time.sleep(max(0.0, self._next - time.monotonic()))
        self._next = time.monotonic() + 1
        try:
            response = self._transport.get(
                "https://claude.ai" + path, headers=headers, params=params, timeout=45, allow_redirects=False
            )
        except requests.exceptions.RequestException:
            raise ProtocolError("Duet transport failure") from None
        status = response.status_code
        if status in (401, 403):
            raise LoginRequired(store.HINT)
        if status == 429:
            raise RateLimited("Duet throttled the poll")
        if status != 200:
            raise ProtocolError(f"Duet returned HTTP {status}")
        try:
            if self._key in response.text:
                raise ProtocolError("Unsafe Duet response")
            return response.json()
        except ValueError:
            raise ProtocolError("Invalid Duet JSON") from None

    def pages(self, path, org, *, field="data", limit=100, **params):
        seen = set()
        received = 0
        for _ in range(10000):
            token = params.get("cursor")
            seen.add(token)
            page = self.get(path, org, limit=limit, **params)
            if not isinstance(page, dict):
                raise ProtocolError("Expected a Duet page")
            rows = objects(page.get(field))
            received += len(rows)
            following = page.get("next_cursor")
            for key in ("next_cursor", "resume_cursor"):
                token = page.get(key)
                if token is not None and (not isinstance(token, str) or not token.strip()):
                    raise ProtocolError("Invalid Duet cursor")
            if following and (not isinstance(following, str) or following in seen or not rows):
                raise ProtocolError("Invalid Duet continuation")
            if not following and (page.get("truncated") or page.get("has_more")):
                raise ProtocolError("Truncated Duet listing")
            if not following and path.endswith("/artifacts") and page.get("total", received) != received:
                raise ProtocolError("Incomplete Duet artifact listing")
            yield page
            if not following:
                return
            params["cursor"] = following
        raise ProtocolError("Duet page budget exceeded")


def timestamp(value):
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is not None:
            return stamp.astimezone(UTC)
    except (TypeError, ValueError):
        pass
    raise ProtocolError("Invalid Duet timestamp")


def activity(item):
    fields = ("last_activity_at", "last_message_at", "last_event_at", "updated_at", "created_at")
    stamps = [timestamp(item[k]) for k in fields if item.get(k)]
    if not stamps:
        raise ProtocolError("Duet item has no activity timestamp")
    return max(stamps)


def revision(item):
    # The API's sequence and thread counts can stay at zero on active channels.
    keys = (
        "last_activity_at",
        "last_message_at",
        "last_event_at",
        "updated_at",
        "created_at",
        "archived_at",
        "last_timeline_seq",
        "status",
        "thread_count",
    )
    return sha256(raw_json([item.get(k) for k in keys]).encode()).hexdigest()


def message_rows(messages, channel, account, owner, previous):
    # Channel sequence numbers are sometimes all zero. Allocate distinct, stable
    # timeline references even when several posts share the same timestamp.
    now = datetime.now(UTC)
    used = set(previous.values())
    for message_id, m in sorted(messages.items()):
        when = timestamp(m.get("created_at"))
        seq = previous.get(message_id)
        if seq is None:
            seq = int(when.timestamp() * 1_000_000)
            while seq in used:
                seq += 1
        used.add(seq)
        row = _base_row(
            source="claude_duet",
            session_id=channel["id"],
            account=account,
            device="web",
            seq=seq,
            line=m,
            event_uuid=message_id,
            occurred_at=when,
            ingested_at=now,
        )
        author = m.get("author_account_id")
        human = author and not any(
            m.get(k) for k in ("author_agent_id", "author_routine_id", "routine_relay", "server_notice")
        )
        body = m.get("body") or ("[attachment]" if m.get("has_attachments") else "[unavailable]")
        row.update(
            role="user" if human else "assistant",
            entrypoint="duet_peer" if human and author != owner else "duet_channel",
            event_type="channel_message",
            subtype="routine" if m.get("author_routine_id") else "message",
            parent_uuid=m.get("thread_root_id") or message_id,
            text=body,
            session_title=channel.get("name") or "",
        )
        yield row


def event_row(event, session, account, linked):
    payload = event["payload"]
    kind = event["event_type"]
    line = dict(payload, timestamp=timestamp(event.get("created_at")).isoformat(), type=kind)
    message = payload.get("message")
    if kind == "assistant" and isinstance(message, dict) and isinstance(message.get("content"), str):
        line["message"] = dict(message, content=[{"type": "text", "text": message["content"]}])
    row = claude_code_event_row(
        line,
        session_id=session["id"],
        account=account,
        device="web",
        seq=int(event["sequence_num"]),
        ingested_at=datetime.now(UTC),
    )
    row.update(
        source="claude_duet",
        event_uuid=identifier(event["event_id"]),
        raw_json=raw_json(event),
        session_title=session.get("title") or "",
        entrypoint="duet_work" if linked else "duet_session",
    )
    # Work sessions echo the channel through wakes, tool requests and results.
    # Preserve that evidence in the mart without creating another searchable turn.
    if row["role"] == "user" and (
        linked
        or payload.get("wake_envelope")
        or payload.get("isSynthetic")
        or payload.get("text_not_typed")
        or row["text"].lstrip().startswith("<wake")
        or event.get("source") != "client"
    ):
        row["role"] = "system"
    if row["role"] == "assistant" and (linked or row["tool_name"] == "mcp__hearthbot__post_message"):
        row["role"] = "tool" if row["tool_name"] else "meta"
    return row


def import_session(wh, client, org, account, channel, sid, known):
    path = _SESSIONS + "/" + identifier(sid)
    detail = client.get(path, org, omit_bound_device="true")
    session = detail.get("response_shape") or detail.get("session") or detail
    if session.get("id") != sid:
        raise ProtocolError("Wrong Duet session")
    channel = session.get("created_for_hearth_channel_id") or channel
    version = revision(session)
    if known.get(sid) == version:
        return
    token = store.cursor(wh, org, sid)
    for page in client.pages(
        path + "/events", org, limit=500, sort_order="asc", **({"cursor": token} if token else {})
    ):
        rows = [event_row(e, session, account, channel) for e in page["data"]]
        wh.insert_agent_session_events(rows)
        token = page.get("next_cursor") or page.get("resume_cursor")
        if token:
            store.checkpoint(wh, org, sid, token)
    store.write(
        wh,
        "sessions",
        org,
        session,
        session_id=sid,
        channel_id=channel,
        title=session.get("title") or "",
        last_event_at=activity(session),
        revision=version,
    )
    known[sid] = version


def import_channel(wh, client, org, account, owner, summary, known, visited):
    cid = identifier(summary["id"])
    path = _CHANNELS + "/" + cid
    channel = client.get(path, org)["channel"]
    if channel.get("id") != cid:
        raise ProtocolError("Wrong Duet channel")
    sessions = {channel.get("channel_session_id"), channel.get("overview_session_id")}
    roots = set()
    messages = {}
    tasks = []
    for page in client.pages(
        f"/v1/code/aibo/channels/{cid}/tasks",
        org,
        field="tasks",
        limit=500,
        include_adopted="true",
        include_every_decision="true",
        include_decision_put_aside="true",
    ):
        for task in page["tasks"]:
            data = task["data"]
            roots.add(data.get("threadRootId"))
            sessions.update([task.get("thread_own_session_id"), data.get("threadOwnSessionId")])
            tasks.append(task)
    for page in client.pages(path + "/artifacts", org, limit=50):
        for art in page["data"]:
            roots.update(art.get("thread_ids") or [])
            store.write(
                wh,
                "artifacts",
                org,
                art,
                channel_id=cid,
                slug=art["slug"],
                title=art.get("title") or "",
                url=art.get("url") or "",
                updated_at=activity(art) if art.get("updated_at") else activity(summary),
            )

    def collect(route, **options):
        for page in client.pages(path + route, org, **options):
            for linked in page.get("linked_sessions") or []:
                sessions.add(linked["id"])
            for m in page["data"]:
                mid = identifier(m["id"])
                if m.get("channel_id", cid) != cid:
                    raise ProtocolError("Duet channel mismatch")
                messages[mid] = m
                sessions.add(m.get("author_session_id"))
                sessions.update(s["id"] for s in m.get("bound_sessions") or [])
                if (
                    m.get("has_thread")
                    or m.get("replies")
                    or int(m.get("reply_count") or 0)
                    or (m.get("thread_root_id") and m["thread_root_id"] != mid)
                ):
                    roots.add(m.get("thread_root_id") or mid)

    collect("/timeline")
    collect("/timeline", thread_roots_only="true")
    for root in sorted(roots - {None, ""}):
        collect("/threads/" + identifier(root))
    previous = store.message_sequences(wh, cid)
    wh.insert_agent_session_events(list(message_rows(messages, channel, account, owner, previous)))
    for task in tasks:
        data = task["data"]
        status = "retired" if data.get("retired") else "done" if data.get("done") else "open"
        store.write(
            wh,
            "tasks",
            org,
            task,
            channel_id=cid,
            task_id=identifier(task["id"]),
            thread_root_id=data.get("threadRootId") or "",
            title=data.get("title") or "",
            status=status,
            steps_json=raw_json(data.get("steps") or []),
            updates_json=raw_json(data.get("reports") or []),
            outcome_json=raw_json(data.get("outcome")),
            updated_at=activity(task) if task.get("updated_at") else activity(summary),
        )
    for sid in sorted(sessions - {None, ""} - visited):
        import_session(wh, client, org, account, cid, sid, known)
        visited.add(sid)
    store.write(
        wh,
        "channels",
        org,
        channel,
        channel_id=cid,
        name=channel.get("name") or "",
        topic=channel.get("topic") or "",
        is_archived=int(bool(channel.get("archived_at"))),
        last_event_at=activity(summary),
        revision=revision(summary),
    )


def sync(wh, client):
    identity = client.get("/api/account")
    identity = identity.get("account") or identity
    owner = identifier(identity.get("tagged_id"))
    account = identity["email_address"]
    orgs = objects(client.get("/api/organizations"))
    if not orgs:
        raise LoginRequired(store.HINT)
    found = False
    for item in orgs:
        org = identifier(item["uuid"])
        channels = [
            c
            for page in client.pages(
                _CHANNELS, org, scope="all", include_members="true", include_archived="true"
            )
            for c in page["data"]
        ]
        standalone = [
            s
            for page in client.pages(_SESSIONS, org, tags="aibo-app-start")
            for s in page["data"]
            if "aibo-app-start" in (s.get("tags") or []) and not s.get("created_for_hearth_channel_id")
        ]
        prior = store.revisions(wh, org, "channel")
        if prior and not channels:
            raise LoginRequired(store.HINT)
        newest = max(channels + standalone, key=activity, default=None)
        if not newest:
            continue
        found = True
        record_upstream_observation(
            wh,
            logging.getLogger(__name__),
            pipeline="claude_duet",
            scope=org,
            upstream_newest_at=activity(newest),
            upstream_newest_id=newest["id"],
        )
        visited = set()
        known = store.revisions(wh, org, "session")
        for c in channels:
            if prior.get(c["id"]) != revision(c):
                import_channel(wh, client, org, account, owner, c, known, visited)
        for s in standalone:
            if s["id"] not in visited and known.get(s["id"]) != revision(s):
                import_session(wh, client, org, account, "", s["id"], known)
    if not found:
        raise LoginRequired(store.HINT)


def fingerprint(key):
    return sha256(key.encode()).hexdigest()


def should_wait(row):
    return bool(
        row
        and row["status"] == "action_required"
        and row["rejected_session_sha256"] == fingerprint(row["session_key"])
        and datetime.now(UTC) - row["updated_at"] < timedelta(hours=1)
    )


def poll(wh, factory=Client):
    key = (store.login(wh) or {}).get("session_key", "")
    try:
        sync(wh, factory(key))
    except LoginRequired:
        store.verdict(wh, key, "action_required", store.HINT, fingerprint(key))
        raise
    except RateLimited:
        store.verdict(wh, key, "error", "Duet throttled this poll. Retry on the next tick.")
        raise
    except Exception:
        store.verdict(wh, key, "error", "Duet import interrupted. Check the poller.")
        raise
    store.verdict(wh, key, "ok")
