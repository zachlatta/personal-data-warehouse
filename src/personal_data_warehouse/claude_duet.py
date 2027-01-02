"""Read-only Claude Duet polling. Channel posts are canonical, including task threads.

Sessions, channels and messages are here. What hangs off them (routines, files,
artifacts, memory, settings and ordinary chats) is in ``duet_details``.
"""

from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import logging
from pathlib import Path
import traceback

from curl_cffi import requests

from personal_data_warehouse import duet_details, duet_store as store
from personal_data_warehouse.agent_sessions_drive_ingest import (
    _base_row,
    claude_code_event_row,
)
from personal_data_warehouse.export_batches import raw_json
from personal_data_warehouse.duet_client import (
    CHANNELS,
    SESSIONS,
    Client,
    InvalidPage,
    LoginRequired,
    ProtocolError,
    RateLimited,
    Refused,
    Unavailable,
    identifier,
    objects,
    timestamp,
)

#: The names the web app itself asks for. The plain listing leaves out a channel's
#: work sessions, with no sign that it did, unless they are asked for by tag.
WORK_TAGS = (
    "config:aibo",
    "config:aibo-routine-fire",
    "config:aibo-project-routine",
    "aibo-heartbeat",
    "aibo-morning-brief",
)
#: How long a "no such item" answer stands before the item is asked for again.
RECHECK_HOURS = 24
#: Duet adds a session's closing events without moving its last-event time. So a
#: quiet session's events are asked for once a day until it has been quiet this long.
TAIL_DAYS = 7
#: At most this many of those in one poll, to keep every poll short.
TAIL_CHECKS = 20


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
    # A sub-agent's event names the tool call that started it, so parent_uuid is
    # that call's turn_id. The provider has no isSidechain flag.
    parent = payload.get("parent_tool_use_id")
    if parent or payload.get("agent_id"):
        row.update(is_sidechain=1, parent_uuid=parent or "")
    # Work sessions echo the channel through wakes, tool requests and results.
    # Preserve that evidence in the mart without creating another searchable turn.
    if row["role"] == "user" and (
        linked
        or payload.get("wake_envelope")
        or row["is_sidechain"]
        or payload.get("isSynthetic")
        or payload.get("text_not_typed")
        or row["text"].lstrip().startswith("<wake")
        or event.get("source") != "client"
    ):
        row["role"] = "system"
    if row["role"] == "assistant" and (linked or row["tool_name"] == "mcp__hearthbot__post_message"):
        row["role"] = "tool" if row["tool_name"] else "meta"
    if row["role"] in ("assistant", "meta", "tool") and not row["text"]:
        show_thinking(row, line.get("message"))
    return row


def show_thinking(row, message):
    """Readable reasoning, kept out of the conversation turns that search and the timeline show."""
    content = message.get("content") if isinstance(message, dict) else None
    blocks = content if isinstance(content, list) else []
    text = "\n".join(
        b["thinking"] for b in blocks if isinstance(b, dict) and b.get("type") == "thinking" and b.get("thinking")
    )
    if text:
        row.update(text=text, role="tool" if row["tool_name"] else "meta")


class Observation:
    """One organization per poll. Record new high water marks before importing them."""

    def __init__(self, wh, org):
        self.wh = wh
        self.org = org
        self.newest = None
        self.item = ""
        self.errors = Counter()

    def observe(self, item, stamp):
        if self.newest is None or stamp > self.newest:
            self.newest, self.item = stamp, item
            self.record()

    def record(self):
        self.wh.record_source_upstream_observation(
            pipeline="claude_duet",
            scope=self.org,
            upstream_newest_at=self.newest,
            upstream_newest_id=self.item,
            read_error=", ".join(f"{kind} reads failed: {count}" for kind, count in self.errors.items()),
        )

    @contextmanager
    def detail(self, kind):
        """A resource beside the conversations: nothing wrong with it may stop them."""
        with self.resource(kind):
            try:
                yield
            except (InvalidPage, AttributeError, KeyError, TypeError, ValueError) as error:
                # Name the line, so a fault of ours is not taken for one of the provider's.
                line = error.__traceback__ and traceback.extract_tb(error.__traceback__)[-1]
                logging.getLogger(__name__).warning(
                    "Duet %s: %s at %s:%s", kind, type(error).__name__, line and Path(line.filename).name, line and line.lineno
                )
                raise ProtocolError("Unexpected Duet response") from None

    @contextmanager
    def resource(self, kind):
        try:
            yield
        except (RateLimited, InvalidPage):
            raise
        except (ProtocolError, requests.exceptions.RequestException, TimeoutError):
            # Account authentication already succeeded. Do not log URLs, identifiers or bodies.
            self.errors[kind] += 1
            logging.getLogger(__name__).warning("Duet %s read failed. Retrying on next poll.", kind)
            self.record()


def session_activity(session):
    return timestamp(session["last_event_at"]) if session.get("last_event_at") else activity(session)


def tail_due(answers, sid, stamp):
    item = "events:" + sid
    if item not in answers:
        return True
    return not store.recent(answers, item, RECHECK_HOURS) and answers[item][1] - stamp < timedelta(days=TAIL_DAYS)


def import_session(wh, client, org, account, channel, sid, known, observation, tail=False):
    path = SESSIONS + "/" + identifier(sid)
    detail = client.get(path, org, omit_bound_device="true")
    session = detail.get("response_shape") or detail.get("session") or detail
    if session.get("id") != sid:
        raise ProtocolError("Wrong Duet session")
    channel = session.get("created_for_hearth_channel_id") or channel
    routine = session.get("trigger_id") or ""
    stamp = session_activity(session)
    observation.observe(sid, stamp)
    version = revision(session)
    if known.get(sid) == (version, stamp) and not tail:
        return
    token = store.cursor(wh, org, sid)
    for page in client.pages(
        path + "/events", org, limit=500, sort_order="asc", **({"cursor": token} if token else {})
    ):
        rows = [event_row(e, session, account, channel or routine) for e in page["data"]]
        wh.insert_agent_session_events(rows)
        token = page.get("next_cursor") or page.get("resume_cursor")
        if token:
            store.checkpoint(wh, org, sid, token)
    store.record_answer(wh, org, "events:" + sid, "read")
    store.write(
        wh,
        "sessions",
        org,
        session,
        session_id=sid,
        channel_id=channel,
        routine_id=routine,
        title=session.get("title") or "",
        last_event_at=stamp,
        revision=version,
    )


def task_content(task):
    # asOf is the time of the read, not an edit. Keep the full original JSON on each real change.
    data = task["data"]
    state = data.get("threadState")
    if not isinstance(state, dict):
        return task
    return dict(task, data=dict(data, threadState={k: v for k, v in state.items() if k != "asOf"}))


def import_tasks(wh, client, org, summary, observation, sessions, roots):
    cid = summary["id"]
    previous = store.tasks(wh, org, cid)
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
            tid = identifier(task["id"])
            stamp = activity(task) if task.get("updated_at") else activity(summary)
            observation.observe(f"{cid}/{tid}", stamp)
            if tid not in previous or task_content(previous[tid]) != task_content(task):
                write_task(wh, org, cid, task, stamp)


def write_task(wh, org, cid, task, stamp):
    data = task["data"]
    status = "retired" if data.get("retired") else "done" if data.get("done") else "open"
    store.write(
        wh,
        "tasks",
        org,
        task,
        channel_id=cid,
        task_id=task["id"],
        thread_root_id=data.get("threadRootId") or "",
        title=data.get("title") or "",
        status=status,
        steps_json=raw_json(data.get("steps") or []),
        updates_json=raw_json(data.get("reports") or []),
        outcome_json=raw_json(data.get("outcome")),
        updated_at=stamp,
    )


def import_artifacts(wh, client, org, summary, roots):
    cid = summary["id"]
    path = CHANNELS + "/" + cid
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


def import_channel(wh, client, org, account, owner, summary, changed, links, observation, opened=(), answers=None):
    cid = identifier(summary["id"])
    path = CHANNELS + "/" + cid
    answers = {} if answers is None else answers
    sessions = set()
    roots = set(opened)
    messages = {}
    failures = observation.errors.total()
    with observation.resource("tasks"):
        import_tasks(wh, client, org, summary, observation, sessions, roots)
    if changed:
        channel = client.get(path, org)["channel"]
        if channel.get("id") != cid:
            raise ProtocolError("Wrong Duet channel")
        sessions.update([channel.get("channel_session_id"), channel.get("overview_session_id")])
        with observation.resource("artifacts"):
            import_artifacts(wh, client, org, summary, roots)

    def collect(route, **options):
        # A partially read task thread must not become a known root. Merge
        # only once every page of this route has been read successfully.
        collected = {}
        for page in client.pages(path + route, org, **options):
            for linked in page.get("linked_sessions") or []:
                sessions.add(linked["id"])
            for m in page["data"]:
                mid = identifier(m["id"])
                if m.get("channel_id", cid) != cid:
                    raise ProtocolError("Duet channel mismatch")
                collected[mid] = m
                sessions.add(m.get("author_session_id"))
                sessions.update(s["id"] for s in m.get("bound_sessions") or [])
                if (
                    m.get("has_thread")
                    or m.get("replies")
                    or int(m.get("reply_count") or 0)
                    or (m.get("thread_root_id") and m["thread_root_id"] != mid)
                ):
                    roots.add(m.get("thread_root_id") or mid)
        messages.update(collected)

    if changed:
        with observation.resource("timeline"):
            collect("/timeline")
        with observation.resource("timeline"):
            collect("/timeline", thread_roots_only="true")
    elif roots:
        # A task can introduce a thread without moving the channel listing.
        roots.difference_update(store.known_roots(wh, cid))
    for root in sorted(roots - {None, ""}):
        item = f"thread:{cid}/{root}"
        if store.recent(answers, item, RECHECK_HOURS):
            continue
        with observation.resource("thread"):
            try:
                collect("/threads/" + identifier(root))
            except (Refused, Unavailable) as gone:
                # Only a thread named by a tool's answer alone may be missing. One
                # with known posts must not go quiet because the request changed.
                if root not in opened:
                    raise
                store.record_answer(wh, org, item, str(gone))
    if messages:
        previous = store.message_sequences(wh, cid)
        wh.insert_agent_session_events(
            list(message_rows(messages, channel if changed else summary, account, owner, previous))
        )
    for sid in sessions - {None, ""} - links.keys():
        store.remember_link(wh, org, identifier(sid), cid)
        links[sid] = cid
    if not changed:
        return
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
        revision=revision(summary) if observation.errors.total() == failures else "",
    )


def opened_threads(wh, org):
    """Work sessions an agent started for a thread: session, channel and root message.

    Only the tool's answer names them when nobody has posted in the thread.
    """
    for call in store.tool_results(wh, org, r"^mcp__hearthbot__start_thread_session$"):
        try:
            answer = store.leading_json(call["result"])
            sid, root = identifier(answer["session_id"]), identifier(answer["thread_id"])
        except (ValueError, KeyError, TypeError, ProtocolError):
            continue
        yield sid, call["channel_id"], root


def sync(wh, client, files=None):
    identity = client.get("/api/account")
    identity = identity.get("account") or identity
    owner = identifier(identity.get("tagged_id"))
    account = identity["email_address"]
    orgs = objects(client.get("/api/organizations"))
    if not orgs:
        raise ProtocolError("Duet account has no organizations")
    found = False
    for item in orgs:
        org = identifier(item["uuid"])
        observation = Observation(wh, org)
        channels = []
        listed = {}
        prior = store.channels(wh, org)
        known = store.sessions(wh, org)
        links = store.linked_sessions(wh, org)
        with observation.resource("channels"):
            for page in client.pages(
                CHANNELS, org, scope="all", include_members="true", include_archived="true"
            ):
                channels.extend(page["data"])
            if prior and not channels:
                raise ProtocolError("Duet returned no previously visible channels")
        answers = store.answers(wh, org)
        opened = {}
        threads = list(opened_threads(wh, org))
        for _, cid, root in threads:
            opened.setdefault(cid, set()).add(root)
        with observation.resource("session listing"):
            # Without this option the list leaves out every routine run.
            for tags in ({}, {"tags": list(WORK_TAGS)}):
                for page in client.pages(SESSIONS, org, include_trigger_sessions="true", **tags):
                    listed.update((identifier(s["id"]), s) for s in page["data"])
        for c in channels:
            observation.observe(c["id"], activity(c))
        for sid, s in listed.items():
            observation.observe(sid, session_activity(s))
        for c in channels:
            with observation.resource("channel"):
                import_channel(
                    wh,
                    client,
                    org,
                    account,
                    owner,
                    c,
                    prior.get(c["id"]) != revision(c),
                    links,
                    observation,
                    opened.get(c["id"], ()),
                    answers,
                )
        visible = {c["id"] for c in channels}
        targets = {sid: cid for sid, cid, _ in threads if cid in visible} | dict.fromkeys(listed, "")
        targets |= store.routine_runs(wh, org) | links
        tails = TAIL_CHECKS
        for sid, cid in sorted(targets.items()):
            item = listed.get(sid)
            tail = tails > 0 and sid in known and tail_due(answers, sid, known[sid][1])
            tails -= tail
            if item and not tail and known.get(sid) == (revision(item), session_activity(item)):
                continue
            if not item and store.recent(answers, sid, RECHECK_HOURS):
                continue
            with observation.resource("session"):
                try:
                    import_session(wh, client, org, account, cid, sid, known, observation, tail)
                except Unavailable as gone:
                    if item:
                        raise
                    store.record_answer(wh, org, sid, str(gone))
        duet_details.sync(wh, client, org, account, channels, known, observation, files)
        found |= bool(channels or listed or links or observation.errors)
    if not found:
        raise ProtocolError("No Duet activity visible for this account")


def fingerprint(key):
    return sha256(key.encode()).hexdigest()


def should_wait(row):
    return bool(
        row
        and row["status"] == "action_required"
        and row["rejected_session_sha256"] == fingerprint(row["session_key"])
        and datetime.now(UTC) - row["updated_at"] < timedelta(hours=1)
    )


def poll(wh, factory=Client, files=None):
    key = (store.login(wh) or {}).get("session_key", "")
    try:
        sync(wh, factory(key), files)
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
