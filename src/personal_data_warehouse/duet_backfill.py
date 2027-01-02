"""Apply today's Duet event rules to rows stored under earlier ones.

Counts by default, writes with ``--apply``. Everything needed is in each row's own
``raw_json``, so nothing is read from claude.ai. Sessions, routines, files and
notes need no command: the ordinary poll finds whatever is not stored yet.

    python -m personal_data_warehouse.duet_backfill [--apply]

``--scrub-apx`` is a separate repair: it masks ``apx_`` keys, and no other secret,
in the Duet events stored before that rule and in the tables that copied them.
Writers may stay up, because a row is written only if it still holds what was read.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, datetime
import json

from personal_data_warehouse import duet_store as store
from personal_data_warehouse.agent_sessions_drive_ingest import sync_version
from personal_data_warehouse.card_redaction import _apply_edits, redact_row
from personal_data_warehouse.claude_duet import event_row
from personal_data_warehouse.credential_redaction import credential_edits
from personal_data_warehouse.duet_client import ProtocolError, whole_text
from personal_data_warehouse.postgres import (
    POSTGRES_TEXT_NUL_REPLACEMENT,
    ai_conversation_session_rollup_upsert_sql,
)
from personal_data_warehouse.relations import CANONICAL_RELATIONS

LOCK_ID = 8_407_112_495  # the poller's own lock: the two never write at once
_FIELDS = ("role", "text", "is_sidechain", "parent_uuid", "entrypoint")
ROLLUPS = "ai_conversation_session_rollups"
#: Where an apx_ key from a Duet conversation was copied: primary key, text columns.
#: The agent run tables log what PDW's own enrichment agents read.
KEY_TABLES = {
    "claude_duet_events": (
        ("source", "session_id", "event_uuid"),
        ("text", "raw_json", "tool_result_json", "tool_input_json", "session_title"),
    ),
    ROLLUPS: (("source", "session_id"), ("title", "first_prompt", "opening_prompt_text")),
    "agent_run_events": (("run_id", "event_index"), ("event_json", "text")),
    "agent_run_tool_calls": (
        ("run_id", "event_index", "tool_name"),
        ("arguments_json", "result_json", "error"),
    ),
}


def pages(wh, size):
    after = ("", "")
    while True:
        rows = wh._query_dicts(
            f"""
            SELECT e.session_id, e.event_uuid, e.account, e.role, e.text, e.is_sidechain, e.parent_uuid,
                   e.entrypoint, e.session_title, e.raw_json, e.tool_name,
                   COALESCE(NULLIF(s.channel_id, ''), NULLIF({store.SAFE_JSON.format('s.raw_json')}->>'trigger_id', ''), '') AS linked
            FROM @claude_duet_events e LEFT JOIN @claude_duet_sessions s ON s.session_id = e.session_id
            WHERE e.entrypoint IN ('duet_work', 'duet_session') AND (e.session_id, e.event_uuid) > (%s, %s)
            ORDER BY e.session_id, e.event_uuid LIMIT %s
        """,
            (*after, size),
        )
        if not rows:
            return
        yield rows
        after = (rows[-1]["session_id"], rows[-1]["event_uuid"])


def repaired(row):
    session = {"id": row["session_id"], "title": row["session_title"]}
    new = event_row(json.loads(whole_text(row["raw_json"])), session, row["account"], row["linked"])
    # raw_json was masked when it was stored, so only the rebuilt fields need the masker.
    clean = redact_row({k: new[k] for k in _FIELDS})
    # As the writer stores it, or the same row would count as changed every time.
    return clean | {"text": clean["text"].replace("\x00", POSTGRES_TEXT_NUL_REPLACEMENT)}


def backfill(wh, *, apply=False, size=1000):
    counts = Counter()
    for rows in pages(wh, size):
        changed = []
        for row in rows:
            counts["scanned"] += 1
            try:
                new = repaired(row)
            except (ProtocolError, AttributeError, KeyError, TypeError, ValueError):
                counts["unreadable"] += 1
                continue
            if all(new[k] == row[k] for k in _FIELDS):
                continue
            counts["changed"] += 1
            counts["thinking_text"] += not row["text"] and bool(new["text"])
            counts["sub_agent"] += new["is_sidechain"] and not row["is_sidechain"]
            changed.append((row["session_id"], row["event_uuid"], *new.values()))
        if apply and changed:
            now = datetime.now(UTC)
            columns = list(zip(*changed))
            wh._command(
                """
                UPDATE @claude_duet_events e
                SET role=n.role, text=n.text, is_sidechain=n.side, parent_uuid=n.parent,
                    entrypoint=n.entry, ingested_at=%s, sync_version=%s
                FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::bigint[], %s::text[], %s::text[])
                    AS n(session_id, event_uuid, role, text, side, parent, entry)
                WHERE e.source='claude_duet' AND e.session_id=n.session_id AND e.event_uuid=n.event_uuid
            """,
                (now, sync_version(now), *map(list, columns)),
            )
    trigger = store.SAFE_JSON.format("raw_json") + "->>'trigger_id'"
    where = f"routine_id = '' AND COALESCE({trigger}, '') <> ''"
    counts["sessions_with_a_routine"] = wh._query(f"SELECT count(*) FROM @claude_duet_sessions WHERE {where}")[0][0]
    if apply:
        wh._command(
            f"UPDATE @claude_duet_sessions SET routine_id={trigger}, ingested_at=now() WHERE {where}"
        )
    return dict(counts)


def mask_keys(value):
    """``value`` with its apx_ keys masked and every other byte, other secrets included, as it was."""
    if not value or "apx_" not in value:
        return value
    return _apply_edits(value, [edit for edit in credential_edits(value) if "apx_key" in edit[2]])


def naming_a_key(table):
    """SQL for the rows worth reading: a superset of those that hold a key, without those already masked."""
    named = " OR ".join(
        f"({column} LIKE '%apx\\_%' AND {column} ~ 'apx_[A-Za-z0-9_-]{{20}}')" for column in KEY_TABLES[table][1]
    )
    return f"source = 'claude_duet' AND ({named})" if table == ROLLUPS else named


def rows_with_keys(wh, table):
    """Each row that holds a key: its primary key, then {column: (stored, masked)}."""
    key, columns = KEY_TABLES[table]
    if not wh._relation_exists(table):
        return
    for row in wh._query(f"SELECT {', '.join(key + columns)} FROM @{table} WHERE {naming_a_key(table)}"):
        masked = {c: (old, mask_keys(old)) for c, old in zip(columns, row[len(key) :])}
        changed = {c: values for c, values in masked.items() if values[0] != values[1]}
        if changed:
            yield row[: len(key)], changed


def count_keys(wh):
    counts = {}
    for table in KEY_TABLES:
        found = [changed for _, changed in rows_with_keys(wh, table)]
        relation = CANONICAL_RELATIONS[table]
        counts[f"{relation.schema}.{relation.name}"] = {
            "rows": len(found),
            "columns": dict(sorted(Counter(column for changed in found for column in changed).items())),
        }
    return counts


def scrub_keys(wh, *, apply=False):
    """Count the rows holding an apx_ key by table. With ``apply``, mask them and prove none is left."""
    counts = count_keys(wh)
    if not apply:
        return counts
    for table, (key, _) in KEY_TABLES.items():
        if table == ROLLUPS:
            # A summary is derived, so it is rebuilt from its events, never edited.
            # Their update trigger has usually done it by now.
            if any(rows_with_keys(wh, table)):
                stale = f"SELECT source, session_id FROM @{table} WHERE {naming_a_key(table)}"
                wh._command(ai_conversation_session_rollup_upsert_sql(stale))
            continue
        for identity, changed in list(rows_with_keys(wh, table)):
            now = datetime.now(UTC)
            values = {c: new for c, (_, new) in changed.items()} | {"sync_version": sync_version(now)}
            if table == "claude_duet_events":
                values["ingested_at"] = now
            same = [f"{c} = %s" for c in (*key, *changed)]
            wh._command(
                f"UPDATE @{table} SET {', '.join(f'{c} = %s' for c in values)} WHERE {' AND '.join(same)}",
                (*values.values(), *identity, *(old for old, _ in changed.values())),
            )
    left = {name: found["rows"] for name, found in count_keys(wh).items() if found["rows"]}
    if left:
        raise RuntimeError(
            "Keys remain, run this again. " + ", ".join(f"{name}: {rows}" for name, rows in left.items())
        )
    return counts


def main(argv=None):
    from personal_data_warehouse.config import load_settings
    from personal_data_warehouse.sync_locks import exclusive_sync_lock
    from personal_data_warehouse.warehouse import warehouse_from_settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="write the changes (default: count them)")
    parser.add_argument("--scrub-apx", action="store_true", help="mask apx_ keys instead of repairing labels")
    options = parser.parse_args(argv)
    repair = scrub_keys if options.scrub_apx else backfill
    with exclusive_sync_lock(name="claude_duet", postgres_lock_id=LOCK_ID) as acquired:
        if not acquired:
            raise SystemExit("A Duet poll is running. Run this again when it has finished.")
        wh = warehouse_from_settings(load_settings(require_gmail=False))
        try:
            print(json.dumps({"applied": options.apply, **repair(wh, apply=options.apply)}, sort_keys=True))
        finally:
            wh.close()


if __name__ == "__main__":
    main()
