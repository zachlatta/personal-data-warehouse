"""What hangs off a Duet conversation: routines, files, artifacts, memory, settings, ordinary chats.

Each part runs on its own. A failure is counted in upstream health and retried on
the next poll, and never stops the conversations from landing.
"""

from __future__ import annotations

import base64
from datetime import UTC, datetime
from hashlib import sha256
import json
import mimetypes
from pathlib import Path
import re
import tempfile

from personal_data_warehouse import duet_store as store
from personal_data_warehouse.agent_sessions_drive_ingest import claude_desktop_event_row
from personal_data_warehouse.duet_client import (
    CHANNELS,
    FRAMES,
    OUTPUT_ID,
    ROUTINES,
    ProtocolError,
    Unavailable,
    identifier,
    objects,
    timestamp,
)
from personal_data_warehouse_claude_desktop.sync import conversation_lines

#: Settings and project files change rarely and a change does not move the channel listing.
SLOW_HOURS = 1
#: A routine's own fields. Everything else is left out by default, because its
#: connector settings, request headers and token hints could hold a credential.
ROUTINE_FIELDS = (
    "id",
    "name",
    "cron_expression",
    "run_once_at",
    "enabled",
    "ended_reason",
    "suspension_reason",
    "created_at",
    "updated_at",
    "last_fired_at",
    "next_run_at",
    "hearth_channel_id",
    "persist_session",
    "persistent_session_id",
    "created_kind",
    "created_surface",
    "created_via",
)
SETTING_FIELDS = (
    "agent_id",
    "system_prompt_addendum",
    "default_model",
    "channel_session_model",
    "default_effort_level",
    "channel_session_effort_level",
    "memory_enabled",
    "use_account_memory",
    "tasks_enabled",
    "allow_worker_chrome",
    "default_skill_ids",
    "default_plugin_ids",
)
_RUNTIME = re.compile(rb"<!-- frame-runtime -->.*?<!-- /frame-runtime -->", re.S)


def sync(wh, client, org, account, channels, known, observation, files):
    with observation.detail("chats"):
        import_chats(wh, client, org, account, known, observation)
    answers = store.answers(wh, org)
    failures = observation.errors.total()
    # Reading back stored tool calls is only worth doing when there are new ones.
    newest = store.newest_event(wh)
    fresh = answers.get("tool_calls", ("",))[0] != newest
    with observation.detail("routines"):
        import_routines(wh, client, org, channels, observation, recorded_routines(wh, org) if fresh else [])
    if fresh:
        with observation.detail("memory"):
            import_memory(wh, org)
        with observation.detail("documents"):
            import_documents(wh, org)
        if observation.errors.total() == failures:
            store.record_answer(wh, org, "tool_calls", newest)
    for channel in channels:
        cid = identifier(channel["id"])
        if not store.recent(answers, "settings:" + cid, SLOW_HOURS):
            with observation.detail("channel settings"):
                import_settings(wh, client, org, cid)
                store.record_answer(wh, org, "settings:" + cid, "read")
    if files is None:
        return
    # Opened last: a broken file store must not stop anything above from landing.
    files = files()
    import_files(wh, client, org, account, files, answers, observation)
    for channel in channels:
        cid = channel["id"]
        if not store.recent(answers, "files:" + cid, SLOW_HOURS):
            with observation.detail("project files"):
                import_project_files(wh, client, org, account, cid, files)
                store.record_answer(wh, org, "files:" + cid, "read")
    import_artifacts(wh, client, org, account, files, answers, observation)


# Ordinary claude.ai chats on the Duet account


def import_chats(wh, client, org, account, known, observation):
    path = f"/api/organizations/{identifier(org)}/chat_conversations"
    limit, offset = 100, 0
    while True:
        page = objects(client.get(path, limit=limit, offset=offset))
        for summary in page:
            sid = identifier(summary["uuid"])
            stamp = timestamp(summary["updated_at"])
            observation.observe(sid, stamp)
            if known.get(sid) == (summary["updated_at"], stamp):
                continue
            with observation.detail("chat"):
                import_chat(wh, client, org, account, path, summary, stamp)
        if len(page) < limit:
            return
        offset += limit


def import_chat(wh, client, org, account, path, summary, stamp):
    from personal_data_warehouse.claude_duet import show_thinking

    sid = summary["uuid"]
    chat = client.get(f"{path}/{sid}", tree="True", rendering_mode="messages", render_all_tools="true")
    if chat.get("uuid") != sid:
        raise ProtocolError("Wrong Duet chat")
    objects(chat.get("chat_messages"))
    rows = []
    for seq, line in enumerate(conversation_lines(chat)):
        row = claude_desktop_event_row(
            line, session_id=sid, account=account, device="web", seq=seq, ingested_at=datetime.now(UTC)
        )
        row.update(source="claude_duet", entrypoint="claude_chat", session_title=chat.get("name") or "")
        if row["role"] == "assistant" and not row["text"]:
            show_thinking(row, line)
        rows.append(row)
    wh.insert_agent_session_events(rows)
    store.write(
        wh,
        "sessions",
        org,
        summary,
        session_id=sid,
        channel_id="",
        routine_id="",
        title=chat.get("name") or "",
        last_event_at=stamp,
        revision=summary["updated_at"],
    )


# Routines


def moment(value):
    return timestamp(value) if value else store.EPOCH


def routine_record(routine):
    """The fields worth keeping, by name: an unknown new field is dropped, not stored."""
    state = routine.get("derived_state") or {}
    run = routine.get("last_run") or {}
    return {k: routine[k] for k in ROUTINE_FIELDS if k in routine} | {
        "derived_state": {k: state[k] for k in ("prompt", "model", "permission_mode") if k in state},
        "last_run": {
            k: run[k] for k in ("status", "failure_reason", "fired_at", "finished_at", "session_id") if k in run
        },
    }


def add_routine_version(versions, record, provenance):
    versions.add(
        record["id"],
        timestamp(record["updated_at"]),
        record,
        channel=record.get("hearth_channel_id") or "",
        title=record.get("name") or "",
        content=record["derived_state"]["prompt"],
        settings=record.get("cron_expression") or record.get("run_once_at") or "",
        provenance=provenance,
    )


def write_routine(wh, org, record, deleted=0):
    run = record["last_run"]
    store.write(
        wh,
        "routines",
        org,
        record,
        routine_id=record["id"],
        channel_id=record.get("hearth_channel_id") or "",
        session_id=(record.get("persistent_session_id") or "").replace("session_", "cse_", 1),
        name=record.get("name") or "",
        prompt=record["derived_state"].get("prompt") or "",
        model=record["derived_state"].get("model") or "",
        cron_expression=record.get("cron_expression") or "",
        run_once_at=moment(record.get("run_once_at")),
        is_enabled=int(bool(record.get("enabled"))),
        is_deleted=deleted,
        created_at=moment(record.get("created_at")),
        updated_at=moment(record.get("updated_at")),
        next_run_at=moment(record.get("next_run_at")),
        last_run_at=moment(run.get("fired_at") or record.get("last_fired_at")),
        last_run_session_id=run.get("session_id") or "",
    )


def recorded_routines(wh, org):
    """Routines as agents' own routine tools returned them, oldest first.

    These answers carry the full instructions, so they hold wordings replaced
    before the first poll, and routines that no longer exist.
    """
    states = []
    for call in store.tool_results(wh, org, r"^mcp__claude-code-remote__(list|get|create|update|delete)_triggers?$"):
        try:
            answer = store.leading_json(call["result"])
            found = answer.get("data") or [answer.get("trigger")]
            for routine in found:
                record = routine_record(routine)
                identifier(record["id"])
                if record["derived_state"].get("prompt"):
                    states.append((timestamp(record["updated_at"]), record["id"], record))
        except (ProtocolError, AttributeError, KeyError, TypeError, ValueError):
            continue
    return [record for _, _, record in sorted(states, key=lambda state: state[:2])]


def import_routines(wh, client, org, channels, observation, recorded):
    versions = store.Versions(wh, org, "routine")
    last_seen = {}
    for record in recorded:
        add_routine_version(versions, record, "tool_result")
        last_seen[record["id"]] = record
    live = {}
    for channel in channels:
        owner = channel.get("channel_session_id")
        if not owner:
            continue
        with observation.detail("routine listing"):
            # The list is empty, with no error, unless it is asked for one owner session at a time.
            for page in client.pages(ROUTINES, org, persistent_session_id=identifier(owner)):
                live.update((identifier(r["id"]), r) for r in page["data"])
    stored = store.routine_ids(wh, org)
    for rid in sorted((stored.keys() | last_seen.keys()) - live.keys()):
        if stored.get(rid):
            continue
        with observation.detail("routine"):
            try:
                live[rid] = client.get(f"{ROUTINES}/{identifier(rid)}", org)["trigger"]
            except Unavailable:
                # Deleted. Its last known state stays, and its runs still name it.
                if rid in last_seen or not store.routine_known(wh, org, rid):
                    blank = {"id": rid, "derived_state": {}, "last_run": {}}
                    write_routine(wh, org, last_seen.get(rid, blank), deleted=1)
                store.retire_routine(wh, org, rid)
    for rid, routine in sorted(live.items()):
        with observation.detail("routine"):
            if routine["id"] != rid:
                raise ProtocolError("Wrong Duet routine")
            record = routine_record(routine)
            add_routine_version(versions, record, "provider")
            write_routine(wh, org, record)


# Memory notes


_NOTE = re.compile(r"\[version: ([0-9a-f]{12})\]")
_WRAPPED = re.compile(r"\A<own-project-notes nonce=\"(\w+)\"[^>]*>\n[^\n]*\n(.*)\n</own-project-notes nonce=\"\1\">\s*\Z", re.S)


def note_version(text):
    """The provider names a note's version by the first 12 hex digits of its SHA-256."""
    return sha256(text.encode("utf-8", "surrogatepass")).hexdigest()[:12]


def rebuild_notes(calls):
    """Every version of each memory note that stored tool calls can prove.

    No address serves the notes, so they are replayed from the reads, writes and
    edits agents made. An edit counts only when the result hashes to the version
    the provider returned for it.
    """
    contents, steps, seen = {}, [], set()
    for call in calls:
        path, version = call["call"].get("path"), _NOTE.search(call["result"])
        if not isinstance(path, str) or not version:
            continue
        # /account notes are shared by every channel. Any other path is the channel's own.
        item = path if path.startswith("/account/") else f"{call['channel_id']}:{path}"
        action = call["tool_name"].rsplit("__memory_", 1)[-1]
        key = (item, version[1])
        step = dict(item=item, path=path, version=version[1], action=action, call=call)
        if action == "read":
            body = call["result"].partition("\n")[2]
            wrapped = _WRAPPED.match(body)
            step["text"] = wrapped[2] if wrapped else body
            contents.setdefault(key, step["text"])
            if key in seen:
                continue
        elif action == "write":
            text = call["call"].get("content")
            if isinstance(text, str) and note_version(text) == version[1]:
                contents[key] = text
        seen.add(key)
        steps.append(step)
    pending = [s for s in steps if s["action"] in ("append", "str_replace")]
    while True:
        waiting = []
        for step in pending:
            key = (step["item"], step["version"])
            base = contents.get((step["item"], step["call"]["call"].get("if_version")))
            text = None if base is None else edited(base, step["action"], step["call"]["call"])
            if text is not None and note_version(text) == step["version"]:
                contents[key] = text
            elif key not in contents:
                waiting.append(step)
        if len(waiting) == len(pending) or not waiting:
            break
        pending = waiting
    for step in steps:
        text = contents.get((step["item"], step["version"]))
        if text is None:
            provenance = "not_rebuilt"
        elif note_version(text) == step["version"]:
            provenance = "rebuilt"
        else:
            # Shown by the provider itself, though not byte for byte what it hashed.
            provenance = "read_result"
        yield dict(step, text=text or "", provenance=provenance)


def edited(base, action, call):
    if action == "append":
        return base + call["content"] if isinstance(call.get("content"), str) else None
    old, new = call.get("old_str"), call.get("new_str")
    if not isinstance(old, str) or not isinstance(new, str) or base.count(old) != 1:
        return None
    return base.replace(old, new)


def import_memory(wh, org):
    versions = store.Versions(wh, org, "memory_note")
    calls = store.tool_results(wh, org, r"^mcp__memory__memory_(read|write|append|str_replace)$")
    for note in rebuild_notes(calls):
        call = note["call"]
        versions.add(
            note["item"],
            call["occurred_at"],
            {
                "path": note["path"],
                "provider_version": note["version"],
                "action": note["action"],
                "session_id": call["session_id"],
                "event_uuid": call["event_uuid"],
            },
            version=call["event_uuid"],
            channel="" if note["path"].startswith("/account/") else call["channel_id"],
            title=note["path"],
            content=note["text"],
            provenance=note["provenance"],
        )


# Claude Docs documents


def import_documents(wh, org):
    """A document's text is served only to its own editor, so keep each complete read an agent made."""
    reads = {}
    for call in store.tool_results(wh, org, r"^mcp__Claude_Docs__read$"):
        try:
            slug, node = identifier(call["call"]["container"]["id"]), call["call"]["ref"]["id"]
            answer = store.leading_json(call["result"])
            data = answer["data"]
            if data["complete"] is not True or not data["xml"].startswith("<doc "):
                continue
            revision = str(int(data["rev"]))
        except (ProtocolError, AttributeError, KeyError, TypeError, ValueError):
            continue
        reads[f"{slug}/{node}", revision] = dict(
            recorded_at=call["occurred_at"],
            raw={"slug": slug, "node": node, "revision": revision, "event_uuid": call["event_uuid"]},
            channel=call["channel_id"],
            content=data["xml"],
        )
    versions = store.Versions(wh, org, "document")
    for (item, revision), read in reads.items():
        versions.add(item, version=revision, provenance="read_result", **read)


# Channel settings and project files


def import_settings(wh, client, org, cid):
    config = client.get(f"{CHANNELS}/{cid}/config", org)["config"]
    kept = {k: config[k] for k in SETTING_FIELDS if k in config}
    store.Versions(wh, org, "channel_settings").add(
        cid,
        datetime.now(UTC),
        kept,
        channel=cid,
        content=config.get("system_prompt_addendum") or "",
        # Compared too, so a changed model or memory switch is also a version.
        settings=json.dumps({k: v for k, v in kept.items() if k != "system_prompt_addendum"}, sort_keys=True),
    )


def import_project_files(wh, client, org, account, cid, files):
    """List a project's files, and read each one that a message also offers as an output.

    Opening a project file is a write request, so a file no message names is
    listed only. An output's address always serves the file as it is now, which
    is why a changed file is read again and kept as another version.
    """
    answer = client.project_files(org, cid)
    listing = objects(answer["files"])
    if answer.get("has_more") or answer.get("truncated") or answer.get("next_cursor"):
        raise ProtocolError("Truncated Duet file listing")
    outputs = store.outputs(wh, cid)
    done = store.file_versions(wh, org, "project_file")
    for item in listing:
        path, changed = item["path"], str(item["modified_at"])
        file_id = f"{cid}:{path}"
        fields = dict(
            kind="project_file",
            file_id=file_id,
            account=account,
            channel_id=cid,
            parent_id=cid,
            filename=item.get("name") or "",
            path=path,
            size_bytes=int(item.get("size_bytes") or 0),
            created_at=moment(changed),
        )
        if (file_id, changed) in done:
            store.restore_file(wh, org, file_id)
            continue
        try:
            if path not in outputs:
                raise Unavailable("listing_only")
            kept = read_output(client, org, cid, outputs[path], fields["filename"], files)
        except Unavailable:
            write_file(wh, org, item, **fields, not_stored_reason="listing_only")
            continue
        write_file(wh, org, item, **(fields | kept), version_id=changed)
        store.forget_listing(wh, org, file_id)
    store.retire_files(wh, org, "project_file", cid, [f"{cid}:{item['path']}" for item in listing])


# File bytes


def write_file(wh, org, raw, **fields):
    blank = dict.fromkeys(
        ("version_id", "path", "mime_type", "content_sha256", "not_stored_reason", "storage_backend")
        + ("storage_key", "storage_file_id", "storage_url"),
        "",
    )
    fields["mime_type"] = fields.get("mime_type") or mimetypes.guess_type(fields["filename"])[0] or ""
    store.write(wh, "files", org, raw, **(blank | {"is_deleted": 0} | fields))


def keep_bytes(files, data, filename, mime):
    """Store one file under its hash. The same bytes are never uploaded twice."""
    digest = sha256(data).hexdigest()
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "file"
        path.write_bytes(data)
        stored = files.put_file(
            path=path,
            object_key=f"claude-duet/files/{digest[:2]}/{digest}",
            content_sha256=digest,
            content_type=mime or "application/octet-stream",
            app_properties={"source": "claude_duet"},
        )
    keys = ("storage_backend", "storage_key", "storage_file_id", "storage_url")
    return {"content_sha256": digest, "size_bytes": len(data)} | {k: stored[k] for k in keys}


def import_files(wh, client, org, account, files, answers, observation):
    for found in store.unread_files(wh, org):
        check = f"file:{found['kind']}/{found['file_id']}"
        if store.recent(answers, check, 24):
            continue
        with observation.detail("file"):
            item, cid, file_id = found["item"], identifier(found["channel_id"]), found["file_id"]
            filename = item.get("filename") or ""
            fields = dict(
                kind=found["kind"],
                file_id=file_id,
                account=account,
                channel_id=cid,
                parent_id=found["message_id"],
                filename=filename,
                path=item.get("path") or "",
                mime_type=item.get("mime_type") or "",
                size_bytes=int(item.get("size_bytes") or 0),
                created_at=found["occurred_at"],
            )
            try:
                if found["kind"] == "output":
                    kept = read_output(client, org, cid, file_id, filename, files)
                else:
                    answer = client.get(f"{CHANNELS}/{cid}/attachments/{identifier(file_id)}/content", org)
                    kept = keep_answer(answer, filename, files)
            except Unavailable as gone:
                write_file(wh, org, item, **fields, not_stored_reason=str(gone))
                store.record_answer(wh, org, check, str(gone))
                continue
            write_file(wh, org, item, **(fields | kept))


def read_output(client, org, cid, output, filename, files):
    path = f"{CHANNELS}/{cid}/attached_outputs/{identifier(output, OUTPUT_ID)}"
    return keep_answer(client.get(path, org), filename, files)


def keep_answer(answer, filename, files):
    data = file_bytes(answer)
    if int(answer.get("size_bytes") or len(data)) != len(data):
        raise ProtocolError("Incomplete Duet file")
    mime = answer.get("mime_type") or mimetypes.guess_type(filename)[0] or ""
    return {"mime_type": mime} | keep_bytes(files, data, filename, mime)


def file_bytes(answer):
    if isinstance(answer.get("data"), str):
        return base64.b64decode(answer["data"], validate=True)
    if answer.get("type") == "text" and isinstance(answer.get("content"), str):
        return answer["content"].encode()
    if answer.get("type") == "unavailable":
        raise Unavailable("Duet says this file is unavailable")
    raise ProtocolError("Unexpected Duet file")


# Artifact pages


def import_artifacts(wh, client, org, account, files, answers, observation):
    channels = store.artifacts(wh, org)
    slugs = sorted(channels)
    updated = {}
    with observation.detail("artifact listing"):
        for start in range(0, len(slugs), 50):
            ids = ",".join(identifier(s) for s in slugs[start : start + 50])
            listing = client.get(FRAMES + "/artifacts", org, ids=ids, rel="all", view="lean")
            updated.update((a["id"], str(a["updated_at"])) for a in objects(listing["artifacts"]))
    for slug in slugs:
        item = "artifact:" + slug
        if slug in updated:
            # A daily second look covers an edit that left the listing's time alone.
            if answers.get(item, ("",))[0] == updated[slug] and store.recent(answers, item, 24):
                continue
        elif store.recent(answers, item, 24):
            continue
        with observation.detail("artifact"):
            try:
                import_artifact(wh, client, org, account, files, slug, channels[slug])
                answer = updated.get(slug, "read")
            except Unavailable as gone:
                answer = str(gone)
            store.record_answer(wh, org, item, answer)


def own_files(manifest, slug):
    """The artifact's own pages. Files of a shared viewer belong to its type, not to it."""
    return {f["path"]: f for f in manifest.get("files") or [] if (f.get("src") or {}).get("slug", slug) == slug}


def import_artifact(wh, client, org, account, files, slug, cid):
    view = dict(via="hover_card", bk="probe")
    manifest = client.get(f"{FRAMES}/{slug}", org, **view)
    history = client.get(f"{FRAMES}/versions/{slug}", org)
    live = identifier(history["live"])
    if manifest["ver"] != live:
        raise ProtocolError("The Duet artifact changed during its read")
    pages = own_files(manifest, slug)
    document = manifest.get("contentStore") == "pages"
    done = store.file_versions(wh, org, "artifact_page")
    versions = store.Versions(wh, org, "artifact")
    recorded = {version for _, version, *_ in versions.known.get(slug, ())}
    for version in dict.fromkeys([*history["history"], live]):
        about = history["versions"].get(version) or {}
        if version in recorded:
            continue
        # A page token opens one version only. An older version has no file list,
        # so ask for the files the live one has.
        token = manifest
        if version != live:
            try:
                token = client.get(f"{FRAMES}/{slug}", org, ver=identifier(version), **view)
            except Unavailable:
                token = None  # This version is gone. The live one may still be there.
        text, served = "", False
        for path in [] if document or not token else sorted(pages.keys() | {"index.html"}):
            file_id = f"{slug}/{path}"
            expected = pages.get(path) if version == live else None
            if version == live and not expected:
                continue
            try:
                data = client.page_file(slug, version, path, token["assetToken"])
            except Unavailable:
                if expected:
                    raise ProtocolError("A Duet artifact page is missing") from None
                continue
            served = True
            data = _RUNTIME.sub(b"", data)
            if expected and sha256(data).hexdigest() != expected["sha256"]:
                raise ProtocolError("A Duet artifact page does not match its hash")
            mime = (expected or pages.get(path) or {}).get("contentType") or mimetypes.guess_type(path)[0] or ""
            if path == "index.html":
                text = data.decode("utf-8", "replace")
            if (file_id, version) in done:
                continue
            write_file(
                wh,
                org,
                {"path": path, "checked_against_manifest": bool(expected)},
                kind="artifact_page",
                file_id=file_id,
                version_id=version,
                account=account,
                channel_id=cid,
                parent_id=slug,
                filename=path.rsplit("/", 1)[-1],
                path=path,
                mime_type=mime,
                created_at=moment(about.get("created_at")),
                **keep_bytes(files, data, path, mime),
            )
        # Last, because a stored version means all of its pages are stored.
        versions.add(
            slug,
            moment(about.get("created_at")),
            {k: about[k] for k in ("title", "label", "author", "created_at", "seq") if k in about}
            | {"type": manifest.get("typeTitle") or ""},
            version=version,
            channel=cid,
            title=about.get("title") or manifest.get("title") or "",
            content=text,
            provenance="document_text_not_served" if document else "provider" if served else "pages_not_served",
        )
