"""Where Intelligence keeps what the sync reads: in its tables of 2026, or in the fewer ones that take their place.

Intelligence merges and renames tables from January 2027 on, one family a
release. A release copies the rows to their new place at once. The old tables
and columns stay for one release more, frozen. So each is read from its new
place as soon as there is one: a read of the old one would miss all that was
written since, with no error. Until then, and again if Intelligence is put back
to a database from before, the old one is read.

A new place is read under the old names. ``Move.rows`` is a FROM item with the
columns of the old table, so the sync's queries, its keys and the rows it stores
are the same for both. Two things cannot be:

- A topic's turn hung on a hidden thread, which Intelligence deletes. From then
  on ``bot_turns.thread_id`` of such a turn is its topic's id.
- ``bot_turns.workspace_id`` goes. It was the workspace of the turn's agent, and
  is read from there. A container turn had the one inside its container, which
  nothing keeps, so one read after the move has none.

**To end the old shape**, once every Intelligence has the new one: put each
``rows`` into the query that asks ``source`` for it, ``_TURN_COLUMNS_IN_STATE``
into ``_BOT_TURN_SELECT_COLUMNS``, and delete this module with
``tests/test_intelligence_both_shapes.py`` and the "old" half of the fixtures in
``tests/test_intelligence_channels.py``.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class Move:
    """The new place of one old table."""

    #: A table and its column that only an Intelligence with the new place has.
    table: str
    column: str
    #: The new place as a FROM item, with the columns of the old table that the sync reads.
    rows: str


_RECEIPTS_IN_BLOBS = """
    SELECT run_id, host, name AS path, data->>'provider' AS provider, data->>'session_id' AS session_id,
           coalesce(data->>'client_session', '') AS client_session, bytes, created_at AS first_copied_at,
           stored_at AS copied_at
    FROM blobs WHERE kind = 'session_file'"""
#: ``blobs`` is there some releases before the receipts are in it, and the old table one release after. Whichever
#: has them: a row in ``blobs`` says that they moved, and with none in either it is all the same.
_RECEIPTS_IN_EITHER = f"""({_RECEIPTS_IN_BLOBS}
    UNION ALL
    SELECT run_id, host, path, provider, session_id, client_session, bytes, first_copied_at, copied_at
    FROM run_agent_transcripts WHERE NOT EXISTS (SELECT 1 FROM blobs WHERE kind = 'session_file'))"""

#: By the old table's name. A column that pages are asked for by is left as text: Postgres may look at it, and so cast
#: it, before it leaves out the other rows of a shared table.
MOVES: Mapping[str, Move] = {
    "bot_comms_settings": Move("settings", "scope", """(
        SELECT (value->>'paused')::boolean AS bot_comms_paused, updated_by, updated_at
        FROM settings WHERE scope = 'channels' AND key = 'bot_wakes')"""),
    "comms_channels": Move("threads", "channel", """(
        SELECT value->>'id' AS id, key AS slug, value->>'name' AS name,
               coalesce(value->>'description', '') AS description, updated_by AS created_by,
               (value->>'created_at')::timestamptz AS created_at, (value->>'archived_at')::timestamptz AS archived_at
        FROM settings WHERE scope = 'channel')"""),
    # A topic without its channel is not left out: _comms_topic_values refuses it.
    "comms_topics": Move("threads", "channel", """(
        SELECT t.id, c.value->>'id' AS channel_id, t.title, t.status, t.owner_bot_id, t.decision_summary,
               t.bot_turns_used, t.max_bot_turns, t.created_by, t.created_at, t.last_message_at, t.waiting_since,
               t.closed_at AS resolved_at
        FROM threads t LEFT JOIN settings c
          ON c.account_id = t.account_id AND c.scope = 'channel' AND c.key = t.channel
        WHERE t.kind = 'topic')"""),
    "comms_reactions": Move("comms_messages", "reactions", """(
        SELECT m.id AS message_id, CASE r.by WHEN 'owner' THEN 'owner' ELSE 'bot' END AS actor_type,
               CASE WHEN r.by NOT IN ('owner', 'bot') THEN r.by END AS actor_bot_id, r.emoji, r.at AS created_at
        FROM comms_messages m
        CROSS JOIN LATERAL jsonb_to_recordset(m.reactions) AS r(by text, emoji text, at timestamptz))"""),
    "comms_reads": Move("threads", "owner_read_at", """(
        SELECT id::text AS topic_id, 'owner' AS reader_type, NULL::text AS reader_bot_id,
               owner_read_id AS last_read_message_id, owner_read_at AS updated_at
        FROM threads WHERE kind = 'topic' AND owner_read_at IS NOT NULL
        UNION ALL
        SELECT split_part(key, '/', 1), 'bot', split_part(key, '/', 2), (state->>'read')::bigint, seen_at
        FROM cursors WHERE worker = 'topic_reader')"""),
    "transcripts": Move("agents", "transcript_epoch", """(
        SELECT host, id AS agent_id, transcript_synced_at AS synced_at FROM agents WHERE transcript_epoch <> '')"""),
    "run_agent_transcripts": Move("blobs", "kind", f"({_RECEIPTS_IN_BLOBS})"),
    # Renamed in place. session_state took from generation_kind the one word that is asked for: checkpoint.
    "gateway_requests": Move("gateway_requests", "session_state", """(
        SELECT run_id, provider, output_tokens, session_id AS client_session, session_state AS generation_kind
        FROM gateway_requests)"""),
}

_AGENTS_WORKSPACE = "SELECT a.workspace_id FROM agents a WHERE a.host = bot_turns.host AND a.id = bot_turns.agent_id"
#: Until ``agents`` keeps the agents that left their host, this has those of bots' turns.
_KEPT_AGENTS_WORKSPACE = ("SELECT k.workspace_id FROM bot_turn_agents k"
                          " WHERE k.host = bot_turns.host AND k.agent_id = bot_turns.agent_id")
_TOPIC_IN_THREAD = "CASE WHEN kind = 'comms' THEN thread_id::text END"
_TURN_COLUMNS_IN_STATE = """
    CASE WHEN container_id <> '' THEN '' ELSE coalesce({workspace}, '') END AS workspace_id,
    state ? 'reused_agent' AS reused_agent, coalesce(state->>'gate_summary', '') AS gate_summary"""


class UpstreamShape:
    """What one Intelligence has of both shapes, by ``information_schema.columns``."""

    #: The tables that tell.
    ASKED = tuple(dict.fromkeys(("bots", "bot_turns", "bot_turn_agents", "comms_messages",
                                 *(name for old, move in MOVES.items() for name in (old, move.table)))))

    def __init__(self, columns: Mapping[str, Collection[str]]) -> None:
        self._columns = columns

    @classmethod
    def of(cls, rows: Iterable[Mapping[str, object]]) -> UpstreamShape:
        found: dict[str, set[str]] = {}
        for row in rows:
            found.setdefault(str(row.get("table_name")), set()).add(str(row.get("column_name")))
        return cls(found)

    def has(self, table: str, column: str) -> bool:
        return column in self._columns.get(table, ())

    def source(self, name: str) -> str:
        """Where the rows of the old table ``name`` are, as a FROM item; "" where there is neither place."""
        old = name if name in self._columns else ""
        move = MOVES.get(name)
        if move is None or not self.has(move.table, move.column):
            return old
        return _RECEIPTS_IN_EITHER if old and name == "run_agent_transcripts" else move.rows

    def turn_topic(self) -> str:
        """The topic of a turn in ``bot_turns``; "" in an Intelligence from before Channels."""
        if self.has("bot_turns", "state"):
            return _TOPIC_IN_THREAD
        return "topic_id::text" if self.has("bot_turns", "topic_id") else ""

    def turn_columns(self) -> str:
        """For a SELECT list after others: the columns of ``bot_turns`` that move, under their old names."""
        if self.has("bot_turns", "state"):
            places = [_AGENTS_WORKSPACE, *([_KEPT_AGENTS_WORKSPACE] if "bot_turn_agents" in self._columns else [])]
            moved = _TURN_COLUMNS_IN_STATE.format(workspace=", ".join(f"({place})" for place in places))
        else:
            moved = "workspace_id, reused_agent, gate_summary"
        topic = self.turn_topic()
        return f", {moved}" + (f", {topic} AS topic_id" if topic else "")
