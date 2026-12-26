"""Contract C3, measured: how agents use PDW, from their own sessions."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from personal_data_warehouse.agent_sessions_drive_ingest import _codex_custom_tool_input, raw_json
from personal_data_warehouse.agent_usage import (
    AgentUsageCollector,
    AgentUsageSnapshot,
    analyze_search_calls,
    parse_search_call,
)
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.schema import AGENT_SESSION_EVENT_COLUMNS
from tests.local_test_runtime import provisions_template
from tests.test_postgres_warehouse import _default_row, warehouse  # noqa: F401 - fixture


def _codex_exec_input(script: str) -> str:
    """tool_input_json of a Codex custom `exec` call, as the ingest writes it."""
    return raw_json(_codex_custom_tool_input("exec", script))


def _event(session: str, seq: int, *, source: str = "claude_code", tool: str = "", inp: str = "",
           res: str = "", subtype: str = "message", raw: str = "{}", when: datetime | None = None,
           event_type: str = "assistant", text: str = "", cwd: str = "") -> dict:
    when = when or datetime.now(tz=UTC) - timedelta(hours=1)
    return _default_row(
        AGENT_SESSION_EVENT_COLUMNS,
        source=source, session_id=session, event_uuid=f"{session}-{seq}", account="z", device="porygon",
        seq=seq, occurred_at=when, role="assistant" if tool else "user", event_type=event_type,
        subtype=subtype, tool_name=tool, tool_input_json=inp, tool_result_json=res, raw_json=raw,
        ingested_at=when, text=text, cwd=cwd,
    )


@provisions_template
def _provision_agent_usage(wh: PostgresWarehouse) -> None:
    wh.ensure_agent_sessions_tables()
    wh.ensure_pipeline_health_tables()


def _seed(wh: PostgresWarehouse) -> None:
    _provision_agent_usage(wh)
    wh.insert_agent_session_events(
        [
            # Session A: schema first, then SQL against base_* that errors, then a search with priorities.
            _event("a", 1, tool="Bash", inp='{"command":"pdw schema"}'),
            _event("a", 2, res="ok"),
            _event("a", 3, tool="Bash", inp='{"command":"pdw sql -q x \"SELECT * FROM base_slack.messages WHERE text ILIKE \'%x%\'\""}'),
            _event("a", 4, res="pdw sql: ERROR: column x does not exist (SQLSTATE 42703)"),
            _event("a", 5, tool="Bash", inp='{"command":"pdw search --priority self,direct \"budget\""}'),
            _event(
                "a", 6,
                res='Search: "budget" — 3 results (hybrid)\nScope: self, direct\n'
                    'Returned priorities: self=1, direct=2',
            ),
            # Session B: search first via MCP, no priorities.
            _event("b", 1, tool="mcp__claude_ai_Personal_Data_Warehouse__search", inp='{"query":"lease"}'),
            _event(
                "b", 2,
                res='{"query":"lease","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{"noise":4,"direct":1},"hint_codes":["consider_attention_scope"],"suggested_priorities":["self","direct","cc"],"total_rows":5,"rows":[]}',
            ),
            # Session C: never touched PDW.
            _event("c", 1),
            # Session D (codex script mode): invented command first.
            _event("d", 1, source="codex", subtype="tool_use", tool="exec",
                   inp=_codex_exec_input('text(await tools.exec_command({cmd:"pdw query \\"SELECT 1\\""}));')),
            _event("d", 2, source="codex", subtype="tool_result", raw='{"output":"unknown command"}'),
            # Session E: the three letters "pdw" appear, but nothing ran the CLI.
            # Every one of these was counted as a PDW session by the substring
            # matcher this replaced -- 18 of 284 sessions on 2026-08-28.
            _event("e", 1, tool="Bash",
                   inp='{"command":"sk read personal-data-warehouse","description":"Read pdw skill"}'),
            _event("e", 2, tool="Bash", inp='{"command":"pgbackrest --stanza=pdw info"}'),
            _event("e", 3, tool="Bash", inp='{"command":"which pdw hcb"}'),
            # Session F: an uploader run and a version check, then a search. The
            # admin calls are not evidence about where an agent starts a QUESTION,
            # so the first READ call is what decides the opener.
            _event("f", 1, tool="Bash", inp='{"command":"pdw ingest voice-memos --mode incremental"}'),
            _event("f", 2, res="uploaded 3"),
            _event("f", 3, tool="Bash", inp='{"command":"pdw version"}'),
            _event("f", 4, res="pdw 1.2.3"),
            _event("f", 5, tool="Bash", inp='{"command":"pdw search --priority self \"lease\""}'),
            _event(
                "f", 6,
                res='Search: "lease" — 2 results (hybrid)\nScope: self\n'
                    'Returned priorities: self=2',
            ),
            # Session G: only ever ran an uploader. Not a question, so not part of
            # the denominator of a metric about how questions start.
            _event("g", 1, tool="Bash", inp='{"command":"pdw ingest apple-notes"}'),
            _event("g", 2, res="ok"),
            # Session H: a question to ANOTHER system reached through PDW's
            # proxy (316 Hack Club warehouse queries in the fortnight to
            # 2026-09-30), then a real search. The proxied call is not a PDW
            # question, so the search is the opener.
            _event("h", 1, tool="Bash",
                   inp='{"command":"pdw call hack_club_data_warehouse__query --data \'{\\"sql\\":\\"SELECT 1\\"}\'"}'),
            _event("h", 2, res="ok"),
            _event("h", 3, tool="Bash", inp='{"command":"pdw search \"lease\""}'),
            _event("h", 4, res='Search: "lease" — 1 results (hybrid)\nScope: all tiers\nReturned priorities: self=1'),
            # Session I: only proxied MCP calls -- a session about another
            # system, not a PDW session at all.
            _event("i", 1, tool="mcp__claude_ai_Personal_Data_Warehouse__connection_call",
                   inp='{"tool":"airtable__query","arguments":{}}'),
            _event("i", 2, res="ok"),
            _event("i", 3, tool="mcp__claude_ai_Personal_Data_Warehouse__hack_club_data_warehouse__query",
                   inp='{"sql":"SELECT 1"}'),
            _event("i", 4, res="ok"),
        ]
    )


def test_agent_usage_measures_first_call_priority_filter_and_base_only_sql(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)

    snapshots = {s.source: s for s in AgentUsageCollector(warehouse, window_days=14).run()}

    a = snapshots["all"]
    assert a.sessions == 9
    # Sessions A, B, D, F and H asked the warehouse something. C never touched
    # PDW, E only mentioned the three letters, G only ran an uploader, and I
    # only asked other systems through the proxy.
    assert a.pdw_sessions == 5
    assert (a.first_search, a.first_schema, a.first_sql, a.first_invented) == (3, 1, 0, 1)
    assert a.admin_calls == 3
    assert a.connection_calls == 3
    assert a.search_calls == 4
    assert a.search_with_priority == 2
    assert a.search_attention_only == 2
    assert a.search_including_lower_tiers == 0
    assert a.search_noop_priority == 0
    assert a.search_invalid_or_failed_priority == 0
    assert a.bulk_hints_shown == 1
    assert a.bulk_hint_scoped_retries == 0
    assert a.bulk_hint_improved_retries == 0
    assert a.sql_calls == 1
    assert a.sql_base_only == 1
    assert a.sql_error_sessions == 1
    assert a.invented_calls == 1
    assert snapshots["claude_code"].pdw_sessions == 4
    assert snapshots["codex"].first_invented == 1

    rows = {row["source"]: row for row in warehouse._query_dicts("SELECT * FROM @marts_agent_usage")}
    assert float(rows["all"]["priority_filter_rate"]) == round(2 / 4, 3)
    assert int(rows["all"]["connection_calls"]) == 3
    assert int(rows["all"]["search_attention_only"]) == 2
    assert int(rows["all"]["bulk_hints_shown"]) == 1
    assert float(rows["all"]["bulk_hint_retry_rate"]) == 0.0
    assert float(rows["all"]["sql_base_only_rate"]) == 1.0
    # Five PDW sessions is not a sample: the verdict withholds itself.
    assert rows["all"]["status"] == "no_data"


def test_codex_item_completed_pairs_its_input_and_output_from_the_same_row(
    warehouse: PostgresWarehouse,
) -> None:
    """Modern Codex stores command + aggregated output in item_completed.

    Treating the following transcript row as the result made the hint counters
    permanently zero for Codex and could associate an unrelated call's output.
    """

    _provision_agent_usage(warehouse)
    raw = (
        '{"payload":{"item":{'
        '"command":["/bin/zsh","-lc","pdw search budget"],'
        '"aggregated_output":"Search: \\"budget\\" — 5 results (hybrid)\\n'
        'Scope: all tiers\\nReturned priorities: noise=4, direct=1\\n'
        'Hint: Most of these hits are noise/background; retry with priorities."}}}'
    )
    warehouse.insert_agent_session_events(
        [
            _event(
                "codex-same-row",
                1,
                source="codex",
                subtype="item_completed",
                raw=raw,
            )
        ]
    )

    snapshot = {
        row.source: row for row in AgentUsageCollector(warehouse, window_days=14).run()
    }["codex"]
    assert snapshot.pdw_sessions == 1
    assert snapshot.first_search == 1
    assert snapshot.search_calls == 1
    assert snapshot.bulk_hints_shown == 1


def test_codex_item_completed_is_not_double_counted_with_its_call_row(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_agent_usage(warehouse)
    warehouse.insert_agent_session_events(
        [
            _event(
                "codex-pair",
                1,
                source="codex",
                subtype="tool_use",
                tool="exec",
                inp=_codex_exec_input('text(await tools.exec_command({cmd:"pdw search budget"}));'),
            ),
            _event(
                "codex-pair",
                2,
                source="codex",
                subtype="item_completed",
                tool="exec_command",
                raw=(
                    '{"payload":{"item":{"command":"pdw search budget",'
                    '"aggregated_output":"Search: budget — 1 result (hybrid)\\n'
                    'Scope: all tiers"}}}'
                ),
            ),
        ]
    )

    snapshot = {
        row.source: row for row in AgentUsageCollector(warehouse, window_days=14).run()
    }["codex"]
    assert snapshot.pdw_sessions == 1
    assert snapshot.first_search == 1
    assert snapshot.search_calls == 1


def test_codex_output_and_prose_that_name_pdw_are_not_pdw_calls(
    warehouse: PostgresWarehouse,
) -> None:
    """Only a Codex item's command is the call, never what it printed.

    A session that printed a skill or a README naming `pdw sql` / `pdw search`
    at a line start, or wrote a message naming a command in backticks, ran
    nothing.
    """

    _provision_agent_usage(warehouse)
    printed = (
        '{"payload":{"item":{'
        '"aggregated_output":"# Guide\\npdw sql -q x \\"SELECT 1\\"\\npdw readme full` is the long form",'
        '"command":["/bin/zsh","-lc","cat README.md"]}}}'
    )
    prose = '{"payload":{"item":{"type":"Text","text":"Next I will run `pdw sql` and `pdw query`."}}}'
    warehouse.insert_agent_session_events(
        [
            _event("codex-printed", 1, source="codex", subtype="item_completed", raw=printed),
            _event("codex-printed", 2, source="codex", subtype="item_completed", raw=prose),
        ]
    )

    snapshot = {
        row.source: row for row in AgentUsageCollector(warehouse, window_days=14).run()
    }["codex"]
    assert snapshot.pdw_sessions == 0
    assert snapshot.first_invented == 0
    assert snapshot.invented_calls == 0


def test_tool_discovery_and_actions_are_not_where_a_question_starts(
    warehouse: PostgresWarehouse,
) -> None:
    """`pdw list` / `pdw describe x__y` look up another system's tools, the
    same thing the MCP `connections` tool does; tool help, the MCP readme and
    reviewed writes act rather than ask. None of them is a session's opener."""

    _provision_agent_usage(warehouse)
    mcp = "mcp__claude_ai_Personal_Data_Warehouse__"
    warehouse.insert_agent_session_events(
        [
            _event("k", 1, tool="Bash", inp='{"command":"pdw list | grep file_share"}'),
            _event("k", 2, tool="Bash", inp='{"command":"pdw describe file_share__create_upload_url 2>&1 | head -30"}'),
            _event("k", 3, tool="Bash", inp='{"command":"pdw describe propose_mutation"}'),
            _event("k", 4, tool="Bash", inp='{"command":"pdw call --help"}'),
            _event("k", 5, tool="Bash", inp='{"command":"pdw call propose_mutation_help --data \'{}\'"}'),
            _event("k", 6, tool="Bash", inp='{"command":"pdw call propose_mutation < proposal.json"}'),
            _event("k", 7, tool="Bash", inp='{"command":"pdw sql -q x \\"SELECT status FROM marts_ops.agent_usage\\""}'),
            _event("m", 1, tool=mcp + "readme", inp="{}"),
            _event("m", 2, tool=mcp + "notify", inp='{"title":"x"}'),
            _event("m", 3, tool=mcp + "search", inp='{"query":"lease","priorities":["self"]}'),
        ]
    )

    snapshot = {
        row.source: row for row in AgentUsageCollector(warehouse, window_days=14).run()
    }["all"]
    assert snapshot.pdw_sessions == 2
    assert (snapshot.first_search, snapshot.first_sql) == (1, 1)
    assert snapshot.connection_calls == 2
    assert snapshot.admin_calls == 6


def test_feed_and_mutation_reads_stay_reads(warehouse: PostgresWarehouse) -> None:
    """Only writes and help leave the denominator. A session that opens by
    reading the Feed or a mutation's status asked PDW something, so it is a
    PDW session whose opener was not a search."""

    _provision_agent_usage(warehouse)
    mcp = "mcp__claude_ai_Personal_Data_Warehouse__"
    warehouse.insert_agent_session_events(
        [
            _event("r1", 1, tool="Bash", inp='{"command":"pdw feed stats --output json"}'),
            _event("r2", 1, tool="Bash", inp='{"command":"pdw call get_mutation --data \'{\\"id\\":\\"req_x\\"}\'"}'),
            _event("r3", 1, tool=mcp + "feed_list", inp='{"view":"feed"}'),
            _event("r4", 1, tool=mcp + "feed_history", inp='{"item_id":"x"}'),
            # Writes are admin: these sessions never asked a question.
            _event("w1", 1, tool="Bash", inp='{"command":"pdw feed push --source x < cards.json"}'),
            _event("w2", 1, tool=mcp + "feed_push", inp='{"items":[]}'),
            _event("w3", 1, tool=mcp + "withdraw_mutation", inp='{"request_id":"x"}'),
            _event("w4", 1, tool=mcp + "record_browser_change", inp='{"session_id":"x"}'),
        ]
    )

    snapshot = {
        row.source: row for row in AgentUsageCollector(warehouse, window_days=14).run()
    }["all"]
    assert snapshot.pdw_sessions == 4
    assert snapshot.first_search == 0
    assert snapshot.admin_calls == 4


def test_sql_over_the_timeline_is_a_timeline_start(warehouse: PostgresWarehouse) -> None:
    """C3: "the search tool or `timeline.events` in SQL first". SQL that opens
    on the event stream or its search functions counts with search; SQL that
    never names the timeline is still `first_sql`."""

    _provision_agent_usage(warehouse)
    mcp = "mcp__claude_ai_Personal_Data_Warehouse__query"
    warehouse.insert_agent_session_events(
        [
            _event("t1", 1, tool="Bash",
                   inp='{"command":"pdw sql -q x \\"SELECT occurred_at FROM timeline.events WHERE priority IN (\'self\') LIMIT 5\\""}'),
            _event("t2", 1, tool=mcp,
                   inp='{"queries":[{"sql":"SELECT * FROM timeline.search_text(\'lease\', 10, priorities => ARRAY[\'self\'])"}]}'),
            _event("t3", 1, tool="Bash",
                   inp='{"command":"pdw sql -q x \\"SELECT * FROM marts_ai_conversations.sessions LIMIT 5\\""}'),
            # A relation whose name merely starts with "events" in another schema is not the timeline.
            _event("t4", 1, tool="Bash",
                   inp='{"command":"pdw sql -q x \\"SELECT * FROM base_feed.events LIMIT 5\\""}'),
        ]
    )

    snapshot = {
        row.source: row for row in AgentUsageCollector(warehouse, window_days=14).run()
    }["all"]
    assert snapshot.pdw_sessions == 4
    assert (snapshot.first_search, snapshot.first_sql) == (2, 2)


_SQL_FIRST = '{"command":"pdw sql \\"SELECT subject FROM base_gmail.messages ORDER BY internal_date DESC LIMIT 5\\""}'
_SEARCH_FIRST = '{"command":"pdw search --priority self \\"lease\\""}'


def test_sessions_whose_first_need_is_an_aggregate_leave_the_search_first_denominator(
    warehouse: PostgresWarehouse,
) -> None:
    """start-here sends an aggregate (a count, a sum, a GROUP BY) to
    SQL first, so a session whose first question is one is not a missed
    search. It is counted in aggregate_first and left out of
    search_first_rate's denominator; the 0.60 target stays. A columns read
    before that SQL is the step the guide teaches, so it does not hide the
    aggregate. A lookup is still a SQL-first session, and an aggregate over
    the timeline is already a timeline start."""

    _provision_agent_usage(warehouse)
    mcp = "mcp__claude_ai_Personal_Data_Warehouse__query"
    sql = 'pdw sql -q x \\"{}\\"'
    warehouse.insert_agent_session_events(
        [
            _event("count", 1, tool="Bash",
                   inp='{"command":"' + sql.format("SELECT count(*) FROM base_gmail.messages") + '"}'),
            _event("grouped", 1, tool=mcp,
                   inp='{"queries":[{"sql":"SELECT label, sum(amount) FROM marts_finance.transactions GROUP BY 1"}]}'),
            _event("cols-then-avg", 1, tool="Bash", inp='{"command":"pdw columns marts_health.daily"}'),
            _event("cols-then-avg", 2, res="ok"),
            _event("cols-then-avg", 3, tool="Bash",
                   inp='{"command":"' + sql.format("SELECT AVG (strain) FROM marts_health.daily") + '"}'),
            # A lookup that merely names a column called count is not an aggregate.
            _event("lookup", 1, tool="Bash",
                   inp='{"command":"' + sql.format("SELECT t.count, discount_total FROM base_feed.items t LIMIT 5") + '"}'),
            _event("timeline-agg", 1, tool="Bash",
                   inp='{"command":"' + sql.format("SELECT source, count(*) FROM timeline.events GROUP BY 1") + '"}'),
            # Only the first statement counts: a lookup whose call goes on to
            # count something else, or runs a script that sums, is a lookup.
            _event("lookup-then-count", 1, tool="Bash",
                   inp='{"command":"pdw sql -q \\"how many?\\" \\"SELECT subject FROM base_gmail.messages LIMIT 5\\"'
                       '; pdw sql \\"SELECT count(*) FROM base_gmail.messages\\"; python3 -c \\"print(sum([1]))\\""}'),
            _event("mcp-lookup", 1, tool=mcp,
                   inp='{"question":"count(*) of what?","sql":"SELECT subject FROM base_gmail.messages LIMIT 5"}'),
            _event("search", 1, tool="Bash", inp=_SEARCH_FIRST),
            # The aggregate came after a search: the session is search-first.
            _event("search", 3, tool="Bash",
                   inp='{"command":"' + sql.format("SELECT count(*) FROM base_gmail.messages") + '"}'),
        ]
    )

    snapshot = {
        row.source: row for row in AgentUsageCollector(warehouse, window_days=14).run()
    }["all"]
    assert snapshot.pdw_sessions == 8
    assert (snapshot.first_search, snapshot.first_schema, snapshot.first_sql) == (2, 1, 5)
    assert snapshot.aggregate_first == 3

    row = {r["source"]: r for r in warehouse._query_dicts("SELECT * FROM @marts_agent_usage")}["all"]
    assert int(row["aggregate_first"]) == 3
    # 2 timeline starts over the 5 sessions whose first need was not an aggregate.
    assert float(row["search_first_rate"]) == 0.4
    # The graded right start is unchanged: (2 + 1) over all 8.
    assert float(row["right_start_rate"]) == round(3 / 8, 3)


def _session(name: str, opening: str, first_call: str, *, when: datetime, cwd: str = "/home/z/desk") -> list[dict]:
    return [
        _event(name, 0, text=opening, cwd=cwd, when=when),
        _event(name, 1, tool="Bash", inp=first_call, cwd=cwd, when=when + timedelta(seconds=5)),
        _event(name, 2, res="ok", cwd=cwd, when=when + timedelta(seconds=6)),
    ]


def test_scheduled_sweeps_are_left_out_of_the_first_move_counts_and_counted(
    warehouse: PostgresWarehouse,
) -> None:
    """A desk schedule's run starts at the mart it watches, by design: 155 of
    346 first reads in three days were one recurring `max(internal_date)`
    probe (2026-11-29). They are reported in scheduled_sessions and left out of
    the first-move counts the C3 rates divide, not graded as wrong starts."""
    _provision_agent_usage(warehouse)
    now = datetime.now(tz=UTC)
    watch = "Run one check for `work/2026-01-05-fictional-watch/` and stop when its rules say so."
    rows: list[dict] = []
    # A recurring desk task names itself.
    worktree = "/home/z/.paseo/worktrees/ab12cd34/fictional-slug"
    rows += _session("envelope", 'Recurring desk task "Fictional watch". Read the work item first.',
                     _SQL_FIRST, when=now - timedelta(hours=5), cwd=worktree)
    # A helper the run starts in its own linked worktree is part of the sweep,
    # whatever its brief says; a session there hours later is not.
    rows += _session("helper", "You are a research helper for one run of a fictional curation job.",
                     _SQL_FIRST, when=now - timedelta(hours=4, minutes=50), cwd=worktree)
    rows += _session("later", "what did the fictional watch find yesterday?", _SQL_FIRST,
                     when=now - timedelta(hours=1), cwd=worktree)
    # So does one run of a Paseo schedule.
    rows += _session("paseo", "Fictional review run. You are one run of the Paseo schedule for reviews.",
                     _SQL_FIRST, when=now - timedelta(hours=3))
    # An interval schedule repeats one prompt verbatim in one workspace; no
    # run says what it is, and it does not keep a clock time.
    for n, minutes in enumerate((40, 95, 170, 260)):
        rows += _session(f"interval-{n}", watch, _SQL_FIRST, when=now - timedelta(minutes=minutes))
    # The same prompt three times is not yet a schedule.
    for n, minutes in enumerate((50, 130, 210)):
        rows += _session(f"thrice-{n}", watch.replace("fictional-watch", "fictional-other"),
                         _SQL_FIRST, when=now - timedelta(minutes=minutes))
    # Zach's own questions, and an orchestrated worker with a unique brief:
    # both are graded.
    rows += _session("human", "how did the freight bill break down last month?", _SQL_FIRST,
                     when=now - timedelta(hours=5))
    rows += _session("worker", "You are a research helper. Find the fictional lease renewal date.",
                     _SEARCH_FIRST, when=now - timedelta(hours=6))
    warehouse.insert_agent_session_events(rows)

    [a] = [s for s in AgentUsageCollector(warehouse, window_days=14).run() if s.source == "all"]
    assert a.pdw_sessions == 13
    assert a.scheduled_sessions == 7
    assert (a.first_search, a.first_schema, a.first_sql, a.first_invented) == (1, 0, 5, 0)

    row = {r["source"]: r for r in warehouse._query_dicts("SELECT * FROM @marts_agent_usage")}["all"]
    assert int(row["scheduled_sessions"]) == 7
    assert float(row["search_first_rate"]) == round(1 / 6, 3)
    assert float(row["right_start_rate"]) == round(1 / 6, 3)


def test_intelligence_scheduled_task_runs_and_their_helpers_are_left_out_of_the_first_move_counts(
    warehouse: PostgresWarehouse,
) -> None:
    """Intelligence 'Scheduled task' workflow runs open with their own
    envelope in a fresh wf-scheduled-task-* worktree. Both the run and helpers
    started in that worktree within 3 hours are counted in scheduled_sessions
    and left out of the C3 first-move counts; a later session in the same
    worktree, a human question, and an orchestrated worker elsewhere stay graded."""
    _provision_agent_usage(warehouse)
    now = datetime.now(tz=UTC)
    worktree = "/home/z/.paseo/worktrees/ab12cd34/wf-scheduled-task-fictional-watch-0123456789ab"
    rows: list[dict] = []
    rows += _session(
        "intel-run",
        "You run a scheduled task: one step, started by an Intelligence schedule, unattended. "
        "Input: check the fictional watch.",
        _SQL_FIRST,
        when=now - timedelta(hours=5),
        cwd=worktree,
    )
    rows += _session(
        "intel-helper",
        "You are a research helper for one run of a fictional curation job.",
        _SQL_FIRST,
        when=now - timedelta(hours=4, minutes=50),
        cwd=worktree,
    )
    rows += _session(
        "intel-later",
        "what did the fictional watch find yesterday?",
        _SQL_FIRST,
        when=now - timedelta(hours=1),
        cwd=worktree,
    )
    rows += _session(
        "human",
        "how did the freight bill break down last month?",
        _SQL_FIRST,
        when=now - timedelta(hours=5),
    )
    rows += _session(
        "worker",
        "You are a research helper. Find the fictional lease renewal date.",
        _SEARCH_FIRST,
        when=now - timedelta(hours=6),
    )
    warehouse.insert_agent_session_events(rows)

    [a] = [s for s in AgentUsageCollector(warehouse, window_days=14).run() if s.source == "all"]
    assert a.pdw_sessions == 5
    assert a.scheduled_sessions == 2
    assert (a.first_search, a.first_schema, a.first_sql, a.first_invented) == (1, 0, 2, 0)

    row = {r["source"]: r for r in warehouse._query_dicts("SELECT * FROM @marts_agent_usage")}["all"]
    assert int(row["scheduled_sessions"]) == 2
    assert float(row["search_first_rate"]) == round(1 / 3, 3)
    assert float(row["right_start_rate"]) == round(1 / 3, 3)


def test_agent_usage_view_judges_against_the_targets(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_pipeline_health_tables()
    now = datetime.now(tz=UTC)

    def snap(source: str, **over) -> AgentUsageSnapshot:
        base = dict(source=source, window_days=14, sessions=100, pdw_sessions=40, scheduled_sessions=0,
                    aggregate_first=0, first_search=30,
                    first_schema=8, first_sql=2, first_invented=0,
                    no_search_schema_then_timeline=3, no_search_schema_only=5, no_search_pdw_state=1,
                    no_search_other_sql=1, no_search_other_read=0, no_search_invented=0, search_calls=50, search_with_priority=25,
                    search_attention_only=20, search_including_lower_tiers=5,
                    search_noop_priority=3, search_invalid_or_failed_priority=2,
                    bulk_hints_shown=8, bulk_hint_scoped_retries=5,
                    bulk_hint_improved_retries=4,
                    sql_calls=60, sql_base_only=10, sql_error_sessions=2, sql_corrected_sessions=0, sql_timeouts=0, invented_calls=0,
                    admin_calls=4, connection_calls=0, newest_session_at=now)
        base.update(over)
        return AgentUsageSnapshot(**base)

    warehouse.write_agent_usage(
        [snap("all"), snap("codex", first_search=5), snap("pi", sessions=3, pdw_sessions=3, first_search=3),
         snap("argon", first_search=16, first_schema=10),
         snap("argon_agg", first_search=16, first_schema=10, first_sql=14, aggregate_first=14)],
        collected_at=now,
    )
    rows = {row["source"]: row for row in warehouse._query_dicts("SELECT * FROM @marts_agent_usage")}
    assert rows["all"]["status"] == "ok"
    assert float(rows["all"]["search_first_rate"]) == 0.75
    # Reading a relation's columns first is the step the guide teaches, so it
    # is a right start: the graded share is search, timeline SQL or schema.
    assert float(rows["all"]["right_start_rate"]) == 0.95
    assert float(rows["argon"]["search_first_rate"]) == 0.4
    assert float(rows["argon"]["right_start_rate"]) == 0.65
    # The 0.60 search-first target is judged too: 16 of 40 is not
    # enough, even with a right start of 0.65 ...
    assert rows["argon"]["status"] == "attention"
    # ... until the 14 sessions whose first need was an aggregate leave the
    # denominator: 16 of 26.
    assert float(rows["argon_agg"]["search_first_rate"]) == round(16 / 26, 3)
    assert float(rows["argon_agg"]["right_start_rate"]) == 0.65
    assert rows["argon_agg"]["status"] == "ok"
    assert float(rows["all"]["attention_scope_rate"]) == 0.4
    assert float(rows["all"]["bulk_hint_retry_rate"]) == 0.625
    assert float(rows["all"]["bulk_hint_improvement_rate"]) == 0.8
    assert rows["codex"]["status"] == "attention"  # (5 + 8)/40 right starts
    assert rows["pi"]["status"] == "no_data"
    assert int(rows["all"]["scheduled_sessions"]) == 0

    # Scheduled sweeps leave the first-move denominator: 30 of 40 graded
    # sessions opened on a search when 20 more were schedule runs.
    warehouse.write_agent_usage(
        [snap("all", pdw_sessions=60, scheduled_sessions=20), snap("sweeps", pdw_sessions=15,
         scheduled_sessions=10, first_search=5, first_schema=0, first_sql=0)],
        collected_at=now + timedelta(seconds=1),
    )
    rows = {row["source"]: row for row in warehouse._query_dicts("SELECT * FROM @marts_agent_usage")}
    assert float(rows["all"]["search_first_rate"]) == 0.75
    assert float(rows["all"]["right_start_rate"]) == 0.95
    assert float(rows["all"]["sql_error_session_rate"]) == round(2 / 60, 3)
    # Five graded sessions is not a sample, however many sweeps ran.
    assert rows["sweeps"]["status"] == "no_data"

    # The snapshot upsert is version-guarded on collected_at (an older write
    # never overwrites a newer one), so age the row in place instead.
    warehouse._command("UPDATE @agent_usage SET collected_at = %s", (now - timedelta(days=3),))
    warehouse.write_agent_usage([snap("all", newest_session_at=now)], collected_at=now - timedelta(days=3))
    rows = {row["source"]: row for row in warehouse._query_dicts("SELECT * FROM @marts_agent_usage")}
    assert rows["all"]["status"] == "unknown"
    assert set(rows) == {"all"}


def _search_row(inp: str, result: str, *, seq: int = 1, session: str = "s") -> dict:
    return {
        "source": "codex",
        "session_id": session,
        "seq": seq,
        "occurred_at": datetime.now(tz=UTC) + timedelta(seconds=seq),
        "tool_name": "Bash",
        "inp": inp,
        "result": result,
        "is_mcp": False,
    }


def test_search_scope_measurement_requires_an_effective_successful_filter() -> None:
    attention = parse_search_call(
        _search_row(
            '{"command":"pdw search --priority self,direct budget"}',
            'Search: "budget" — 3 results (hybrid)\nScope: self, direct\n'
            'Returned priorities: self=1, direct=2',
        )
    )
    assert attention.explicit_filter and attention.success
    assert attention.priorities == ("self", "direct")
    assert attention.effective_filter and attention.attention_only
    assert not attention.includes_lower_tiers
    assert not attention.noop_filter
    assert not attention.invalid_or_failed_filter

    lower = parse_search_call(
        _search_row(
            '{"command":"pdw search --priority noise,background alerts"}',
            'Search: "alerts" — 2 results (hybrid)\nScope: noise, background\n'
            'Returned priorities: noise=1, background=1',
        )
    )
    assert lower.effective_filter and lower.includes_lower_tiers
    assert not lower.attention_only


def test_empty_all_five_invalid_and_failed_filters_are_not_successes() -> None:
    success = '{"query":"q","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{},"hint_codes":[],"suggested_priorities":[],"total_rows":0,"rows":[]}'
    empty = parse_search_call(
        {**_search_row('{"query":"q","priorities":[]}', success), "is_mcp": True}
    )
    assert empty.noop_filter and not empty.effective_filter

    all_five = parse_search_call(
        {**_search_row(
            '{"query":"q","priorities":["background","noise","cc","direct","self"]}',
            '{"query":"q","priority_scope":"selected","selected_priorities":["background","noise","cc","direct","self"],"returned_priority_counts":{},"hint_codes":[],"suggested_priorities":[],"total_rows":0,"rows":[]}',
        ), "is_mcp": True}
    )
    assert all_five.noop_filter and not all_five.effective_filter

    all_with_sentinel = parse_search_call(
        {**_search_row(
            '{"query":"q","priorities":["self","direct","cc","noise","background","unclassified"]}',
            '{"query":"q","priority_scope":"selected","selected_priorities":["self","direct","cc","noise","background","unclassified"],"returned_priority_counts":{},"hint_codes":[],"suggested_priorities":[],"total_rows":0,"rows":[]}',
        ), "is_mcp": True}
    )
    assert all_with_sentinel.noop_filter and not all_with_sentinel.effective_filter

    invalid = parse_search_call(
        {**_search_row(
            '{"query":"q","priorities":["urgent"]}',
            '{"query":"q","priority_scope":"invalid","selected_priorities":["urgent"],"returned_priority_counts":{},"hint_codes":[],"suggested_priorities":[],"total_rows":0,"error":"unknown priority"}',
        ), "is_mcp": True}
    )
    assert invalid.invalid_or_failed_filter and not invalid.effective_filter

    failed = parse_search_call(
        _search_row(
            '{"command":"pdw search --priority self q"}',
            'pdw search: connection reset',
        )
    )
    assert failed.invalid_or_failed_filter and not failed.effective_filter

    scope_mismatch = parse_search_call(
        {**_search_row(
            '{"query":"q","priorities":["self"]}',
            '{"query":"q","priority_scope":"all","selected_priorities":[],"returned_priority_counts":{},"hint_codes":[],"suggested_priorities":[],"total_rows":0,"rows":[]}',
        ), "is_mcp": True}
    )
    assert scope_mismatch.invalid_or_failed_filter
    assert not scope_mismatch.effective_filter


def test_bulk_hint_retry_is_counted_only_when_the_mix_improves() -> None:
    rows = [
        _search_row(
            '{"command":"pdw search budget"}',
            'Search: "budget" — 6 results (hybrid)\nScope: all tiers\n'
            'Returned priorities: direct=1, noise=4, background=1\n'
            'Hint: Most of these hits are noise/background; retry with priorities.',
            seq=1,
        ),
        _search_row(
            '{"command":"pdw search --priority self,direct,cc budget"}',
            'Search: "budget" — 3 results (hybrid)\nScope: self, direct, cc\n'
            'Returned priorities: self=1, direct=2',
            seq=2,
        ),
    ]
    metrics = analyze_search_calls(rows)
    assert metrics.search_calls == 2
    assert metrics.search_with_priority == 1
    assert metrics.bulk_hints_shown == 1
    assert metrics.bulk_hint_scoped_retries == 1
    assert metrics.bulk_hint_improved_retries == 1


# --- what counts as a PDW invocation (the C3 instrument's own contract) -------
#
# These are regex-level so the rules are readable without a database. Each case
# is a real shape taken from production transcripts on 2026-08-28.

import re

from personal_data_warehouse.agent_usage import (
    CLI_ADMIN_RE,
    CLI_INVENTED_RE,
    CLI_INVOKED_RE,
    CLI_SCHEMA_RE,
    CLI_SEARCH_RE,
)


def _pg_to_python(pattern: str) -> str:
    """The same pattern Postgres compiles, in Python's dialect."""
    return pattern.replace("[[:space:]]", r"[ \t\n]").replace("[^A-Za-z0-9_-]", r"[^A-Za-z0-9_-]")


def _matches(pattern: str, text: str) -> bool:
    return re.search(_pg_to_python(pattern), text) is not None


def test_mentioning_pdw_is_not_invoking_it():
    # The tool input is the tool's JSON, so the old bare `pdw ` substring matched
    # the description field, another program's flag, and a `which` probe.
    assert not _matches(CLI_INVOKED_RE, '{"command":"sk read x","description":"Read pdw skill"}')
    assert not _matches(CLI_INVOKED_RE, '{"command":"pgbackrest --stanza=pdw info"}')
    assert not _matches(CLI_INVOKED_RE, '{"command":"which pdw hcb"}')
    assert not _matches(CLI_INVOKED_RE, '{"command":"ls ~/dev/pdw-notes"}')


def test_a_real_invocation_is_recognised_wherever_the_shell_puts_it():
    assert _matches(CLI_SEARCH_RE, '{"command":"pdw search --priority self \'lease\'"}')
    assert _matches(CLI_SEARCH_RE, '{"command":"cd /tmp && pdw search x"}')
    assert _matches(CLI_SEARCH_RE, '{"command":"echo hi; pdw search x"}')
    # A JSON-encoded newline is a command separator too.
    assert _matches(CLI_SEARCH_RE, '{"command":"set -e\\npdw search x"}')
    assert _matches(CLI_SCHEMA_RE, '{"command":"/bin/bash -lc \'command -v pdw && pdw schema\'"}')
    assert _matches(CLI_ADMIN_RE, '{"command":"pdw ingest voice-memos --mode incremental"}')


def test_a_subcommand_the_cli_does_not_have_is_invented():
    # These are the shapes the CLI answers with `unknown command` or a redirect.
    assert _matches(CLI_INVENTED_RE, '{"command":"pdw query \\"SELECT 1\\""}')
    # `pdw --version` runs `pdw version` since 2026-09-09; it is an admin
    # call, not an invented one -- it was 302 of 623 invented calls before.
    assert not _matches(CLI_INVENTED_RE, '{"command":"pdw --version"}')
    assert _matches(CLI_ADMIN_RE, '{"command":"pdw --version"}')
    # `pdw call <tool>` is fenced by runCall (C9: one obvious way per surface).
    # The old classifier only knew about `call sql`/`call query`, so the 81
    # `pdw call search` invocations in the fortnight to 2026-08-28 were counted
    # as ordinary calls rather than as the redirect they receive.
    assert _matches(CLI_INVENTED_RE, "{\"command\":\"pdw call search --data '{}'\"}")
    # A real subcommand inside shell quotes is not invented: the token boundary
    # is any non-word character, not only whitespace.
    assert not _matches(CLI_INVENTED_RE, '{"command":"/bin/bash -lc \'pdw schema\'"}')
    assert not _matches(CLI_INVENTED_RE, '{"command":"pdw --help | head"}')
    # `pdw readme` is the agent guide (since 2026-09-09), not an invention.
    assert not _matches(CLI_INVENTED_RE, '{"command":"pdw readme search"}')
    # Prose capitalised after `pdw` is documentation, not a command attempt.
    assert not _matches(CLI_INVENTED_RE, '{"command":"cat <<EOF\\npdw CLI Full Disk Access\\nEOF"}')


def test_a_piped_cli_search_without_its_header_is_unknown_not_failed() -> None:
    # Agents pipe `pdw search` through grep/head/cut, which strips the
    # `Search:` header; and a parallel tool call's result may not be the row
    # this collector paired. Neither is a failed priority filter. Measured
    # 2026-09-22, treating them as failed put 29% of a fortnight's searches in
    # search_invalid_or_failed_priority.
    piped = parse_search_call(
        _search_row(
            '{"command":"pdw search --priority self,direct budget 2>&1 | grep -A3 2026-09"}',
            "2026-09-10 10:29 · self · me — budget approval\n   ref: gmail_email:a|b",
        )
    )
    assert piped.explicit_filter and piped.success
    assert not piped.invalid_or_failed_filter

    unknown_flag = parse_search_call(
        _search_row(
            '{"command":"pdw search --priority self budget --bogus"}',
            "pdw search: unknown flag --bogus (run `pdw search --help`)",
        )
    )
    assert unknown_flag.invalid_or_failed_filter

    unscoped_piped = parse_search_call(
        _search_row('{"command":"pdw search budget | head -5"}', "1. gmail · noise · 2026-09-10 · x — y")
    )
    assert not unscoped_piped.explicit_filter and unscoped_piped.success


def _go_dispatcher_commands() -> set[str]:
    """Every subcommand `pdw` dispatches, read from app/cmd/pdw-cli/run.go itself."""
    import re
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/cmd/pdw-cli/run.go").read_text()
    start = source.index("rest := rootFlags.Args()")
    end = source.index('pdw: unknown command %q', start)
    body = source[start:end]
    commands = set(re.findall(r'\bcmd == "([a-z][a-z-]*)"', body))
    switch = body[body.index("switch cmd {"):]
    commands |= set(re.findall(r'case "([a-z][a-z-]*)":', switch))
    return commands


def test_the_python_subcommand_lists_are_the_go_dispatchers_commands() -> None:
    """`pdw context` shipped on 2026-09-22 and was counted as an invented call
    for a week, because this list was hand-kept beside the dispatcher."""
    from personal_data_warehouse.pdw_cli_commands import (
        PDW_CLI_ADMIN_SUBCOMMANDS,
        PDW_CLI_READ_SUBCOMMANDS,
    )

    assert set(PDW_CLI_READ_SUBCOMMANDS) | set(PDW_CLI_ADMIN_SUBCOMMANDS) == _go_dispatcher_commands()
    assert not set(PDW_CLI_READ_SUBCOMMANDS) & set(PDW_CLI_ADMIN_SUBCOMMANDS)


def test_reading_the_conversation_around_a_hit_is_a_read_not_an_invention() -> None:
    from personal_data_warehouse.agent_usage import CLI_OTHER_READ_RE
    from personal_data_warehouse.agent_runner import pdw_cli_invocation

    command = '{"command":"pdw context \'gmail_email:z|abc\' --before 5"}'
    assert not _matches(CLI_INVENTED_RE, command)
    assert _matches(CLI_OTHER_READ_RE, command)
    assert not _matches(CLI_INVENTED_RE, '{"command":"pdw hn publish-session"}')
    assert _matches(CLI_ADMIN_RE, '{"command":"pdw heartbeat --pipeline x"}')
    assert pdw_cli_invocation("pdw context 'gmail_email:z|abc'") == "pdw context"


# --- failure shapes: how agents stumble -----------------------------------------


def test_a_failure_is_named_by_its_shape_not_its_instance() -> None:
    """The weekly top-failures view groups calls by what went wrong.

    Measured over the fortnight to 2026-10-27, a guessed `id` column was one
    shape across 30 sessions, spelled `id`, `i.id` and `m.id`. A shape names
    the SQLSTATE, the normalized message and, for a missing column or a
    timeout, the relations the statement read -- which is what a guide line or
    a hint has to name to fix it.
    """
    from personal_data_warehouse.agent_usage import failure_shape

    sql = '{"command":"pdw sql \\"select i.id, internal_date from base_gmail.messages i where internal_date > now()\\""}'
    err = 'pdw sql: ERROR: column i.id does not exist (SQLSTATE 42703) (hint: column names differ per source)'
    assert failure_shape("sql", sql, err) == ("sql_error", "42703", '42703 column "id" does not exist on base_gmail.messages')
    # The same mistake with Postgres' quoted spelling is the same shape.
    err2 = 'pdw sql: ERROR: column \\"id\\" does not exist (SQLSTATE 42703)'
    assert failure_shape("sql", sql, err2)[2] == '42703 column "id" does not exist on base_gmail.messages'

    timeout_sql = '{"command":"pdw sql \\"select count(*) from base_slack.messages m join timeline.events e on true where m.text ilike \'%x%\' and timeline.search_text(\'x\', 5) is not null\\""}'
    timeout = "pdw sql: ERROR: canceling statement due to statement timeout (SQLSTATE 57014)"
    assert failure_shape("sql", timeout_sql, timeout)[2] == (
        "57014 canceling statement due to statement timeout on base_slack.messages, timeline.events"
    )
    # A missing relation already names itself; the statement adds nothing.
    missing = 'pdw sql: ERROR: relation \\"mutations.requests\\" does not exist (SQLSTATE 42P01)'
    assert failure_shape("sql", sql, missing)[2] == '42P01 relation "mutations.requests" does not exist'
    # Numbers vary per call, the mistake does not.
    page = "pdw sql: ERROR: operator does not exist: timestamp with time zone > integer at character 112 (SQLSTATE 42883)"
    assert failure_shape("sql", sql, page)[2] == "42883 operator does not exist: timestamp with time zone > integer at character N"

    assert failure_shape("invented", '{"command":"pdw query --help 2>&1 | head -5"}', "") == ("invented", "", "pdw query")
    assert failure_shape("invented", "{\"command\":\"pdw call search --data '{}'\"}", "")[2] == "pdw call search"
    assert failure_shape("invented", '{"command":"cd /x; pdw tools 2>/dev/null"}', "")[2] == "pdw tools"
    # A SQL call whose result carries no error line is not a failure.
    assert failure_shape("sql", sql, "") is None


def test_a_sql_error_needs_a_sqlstate_not_the_digits(warehouse: PostgresWarehouse) -> None:
    """`42703` in a result row is data; `(SQLSTATE 42703)` is an error.

    The old predicate matched the bare digits, so an amount, an id or an agent
    grepping transcripts about SQL errors counted as an error session: 34 of
    the 371 flagged sessions in the fortnight to 2026-10-27 had no error line.
    42804 (`NOT is_deleted` on an integer flag) was 42 real error sessions the
    metric did not count at all.
    """
    _provision_agent_usage(warehouse)
    warehouse.insert_agent_session_events(
        [
            _event("data", 1, tool="Bash", inp='{"command":"pdw sql \\"SELECT amount FROM marts_finance.transactions\\""}'),
            _event("data", 2, res="amount\n42703.00\n57014"),
            _event("flag", 1, tool="Bash", inp='{"command":"pdw sql \\"SELECT 1 FROM base_feed.items WHERE NOT is_deleted\\""}'),
            _event("flag", 2, res="pdw sql: ERROR: argument of NOT must be type boolean, not type bigint (SQLSTATE 42804)"),
        ]
    )
    snapshots = {s.source: s for s in AgentUsageCollector(warehouse, window_days=14).run()}
    assert snapshots["all"].sql_error_sessions == 1
    assert snapshots["all"].sql_timeouts == 0


def test_top_failures_rank_each_week_and_flag_a_shape_left_unfixed(warehouse: PostgresWarehouse) -> None:
    """The aim: each week's top three failure shapes are fixed before the next.

    The collector writes one row per (ISO week, shape) for this week and last;
    the view ranks shapes by sessions within a week and marks a top-three shape
    that was also top three the week before -- the one thing that must not
    happen.
    """
    from personal_data_warehouse.agent_usage import AgentFailureShapeCollector

    _provision_agent_usage(warehouse)
    now = datetime.now(tz=UTC)
    this_monday = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    # Midday on this week's Monday is in the future on a Monday morning; any
    # instant from the week's start up to now is "this week".
    this_week = this_monday + (now - this_monday) / 2
    last_week = this_monday - timedelta(days=3)

    bad_id = '{"command":"pdw sql \\"select id from base_gmail.messages limit 1\\""}'
    bad_id_err = 'pdw sql: ERROR: column \\"id\\" does not exist (SQLSTATE 42703)'
    events = []
    # `pdw query`: three sessions last week, two this week -- top three both weeks.
    for n, when in [(1, last_week), (2, last_week), (3, last_week), (4, this_week), (5, this_week)]:
        events += [
            _event(f"q{n}", 1, tool="Bash", inp='{"command":"pdw query \\"SELECT 1\\""}', when=when),
            _event(f"q{n}", 2, res='pdw: there is no "query" command', when=when),
        ]
    # A guessed `id`: one session last week only.
    events += [
        _event("i1", 1, tool="Bash", inp=bad_id, when=last_week),
        _event("i1", 2, res=bad_id_err, when=last_week),
    ]
    # A data row with the digits is not a failure.
    events += [
        _event("ok", 1, tool="Bash", inp='{"command":"pdw sql \\"SELECT 42703\\""}', when=this_week),
        _event("ok", 2, res="?column?\n42703", when=this_week),
    ]
    warehouse.insert_agent_session_events(events)

    shapes = AgentFailureShapeCollector(warehouse).run(now=now)
    assert {(s.week_start, s.shape, s.sessions) for s in shapes} == {
        (last_week.date() - timedelta(days=last_week.weekday()), "pdw query", 3),
        (last_week.date() - timedelta(days=last_week.weekday()), '42703 column "id" does not exist on base_gmail.messages', 1),
        (this_monday.date(), "pdw query", 2),
    }

    rows = warehouse._query_dicts(
        "SELECT week_start, rank, shape, kind, sessions, failed_calls, in_previous_top3, status"
        " FROM @marts_agent_top_failures ORDER BY week_start, rank"
    )
    current = [r for r in rows if r["week_start"] == this_monday.date()]
    previous = [r for r in rows if r["week_start"] != this_monday.date()]
    assert [(r["rank"], r["shape"], r["status"]) for r in previous] == [
        (1, "pdw query", "attention"),
        (2, '42703 column "id" does not exist on base_gmail.messages', "attention"),
    ]
    assert [(r["shape"], r["kind"], r["in_previous_top3"], r["status"]) for r in current] == [
        ("pdw query", "invented", 1, "failing"),
    ]

    # The window is rewritten whole, so a re-run does not double count.
    AgentFailureShapeCollector(warehouse).run(now=now)
    assert len(warehouse._query_dicts("SELECT 1 FROM @marts_agent_top_failures")) == 3


def test_an_upstream_call_with_an_unknown_argument_is_a_ranked_failure_shape(warehouse: PostgresWarehouse) -> None:
    """The view ranks a connection call PDW refused for an argument the tool does not take.

    `pdw call <connection>__<tool>` and the MCP `connection_call` twin are
    checked against the tool's cached schema; an argument it does not list
    fails with `invalid_input (http 400): unknown field "<key>"`. In the week
    of 2026-11-30 one such shape was 100 sessions, invisible to a view that
    ranked only SQL errors and invented commands. It is kind `call_input`, and
    it is not a SQL error session.
    """
    import json

    from personal_data_warehouse.agent_usage import AgentFailureShapeCollector, failure_shape

    cli_error = (
        'Exit code 1\npdw call: invalid_input (http 400): unknown field "base_id"; '
        "airtable__list_schema takes: base (required), include_fields"
    )
    assert failure_shape("call_input", "", cli_error) == (
        "call_input", "", 'airtable__list_schema unknown field "base_id"'
    )

    _provision_agent_usage(warehouse)
    mcp_error = json.dumps({
        "isError": True,
        "content": [{"type": "text", "text": json.dumps({
            "error": 'unknown fields "body", "html_body"; zrl_bot_email_control__send_email takes: to (required)'
        }, indent=2)}],
    })
    warehouse.insert_agent_session_events([
        _event("cli", 1, tool="Bash",
               inp='{"command":"pdw call airtable__list_schema --data \'{\\"base_id\\":\\"app1\\"}\'"}'),
        _event("cli", 2, res=cli_error),
        _event("mcp", 1, tool="mcp__claude_ai_Personal_Data_Warehouse__connection_call",
               inp='{"tool":"zrl_bot_email_control__send_email","arguments":{"body":"x"}}'),
        _event("mcp", 2, res=mcp_error),
        # A skill whose text quotes the error is data, not this call's failure.
        _event("prose", 1, tool="Bash", inp='{"command":"pdw call skills__skill_read --data \'{}\'"}'),
        _event("prose", 2, res='{"body": "`pdw call: invalid_input (http 400): unknown field \\"sql\\"; '
                               'intelligence__query takes: query`"}'),
    ])

    shapes = AgentFailureShapeCollector(warehouse).run()
    assert {(s.shape, s.kind, s.sessions) for s in shapes} == {
        ('airtable__list_schema unknown field "base_id"', "call_input", 1),
        ('zrl_bot_email_control__send_email unknown fields "body", "html_body"', "call_input", 1),
    }
    ranked = warehouse._query_dicts("SELECT shape, kind, rank FROM @marts_agent_top_failures ORDER BY rank")
    assert [(r["kind"], r["rank"]) for r in ranked] == [("call_input", 1), ("call_input", 2)]
    assert {s.source: s for s in AgentUsageCollector(warehouse).collect()}["all"].sql_error_sessions == 0


def test_quoted_sql_errors_are_data(warehouse):
    from personal_data_warehouse.agent_usage import failure_shape
    wh = warehouse
    _provision_agent_usage(wh)
    error = "pdw sql: ERROR: invalid repetition count(s) (SQLSTATE 2201B)"
    assert failure_shape("sql", "pdw sql x", "shape,example\n2201B,"+error) is None
    assert failure_shape("sql", "pdw sql x", 'seq,text\n1,"quoted transcript\n'+error+'\nend"') is None
    own = 'pdw sql: ERROR: column x does not exist (SQLSTATE 42703)'
    assert failure_shape('sql', '', 'seq,text\n1,"quoted\n'+error+'\nend"\n'+own)[1] == '42703'
    assert failure_shape("sql", "pdw sql x", error)[1] == "2201B"
    wh.insert_agent_session_events([_event("quoted",1,tool="Bash",inp='{"command":"pdw sql x"}'), _event("quoted",2,res="shape,example\n2201B,"+error)])
    assert AgentUsageCollector(wh).collect()[0].sql_error_sessions == 0


def test_prose_is_not_an_invented_command():
    from personal_data_warehouse.agent_usage import failure_shape
    for word in ["sends", "design", "examples", "worktree", "read-only"]:
        for script in ["python -c \"print('pdw "+word+"')\"", "# pdw "+word, "cat <<EOF\npdw "+word+"\nEOF", "python -c \"x='safe; pdw "+word+"'\"", "cat <<EOF\n; pdw "+word+"\nEOF"]:
            assert failure_shape("invented", script, "") is None


def test_mcp_own_error_flag_not_a_quoted_result(warehouse):
    from personal_data_warehouse.agent_usage import failure_shape
    import json
    error = 'ERROR: invalid repetition count(s) (SQLSTATE 2201B)'
    payload = json.dumps({'isError': True, 'content': [{'type':'text','text':error}]})
    assert failure_shape('sql', '', payload)[1] == '2201B'
    quoted = json.dumps({'rows':[{'isError':True,'text':error}]})
    assert failure_shape('sql', '', quoted) is None
    _provision_agent_usage(warehouse)
    for session,result in [('real',payload),('quoted',quoted)]:
        warehouse.insert_agent_session_events([_event(session,1,tool='mcp__personal_data_warehouse__query',inp='{}'), _event(session,2,res=result)])
    assert {s.source:s for s in AgentUsageCollector(warehouse).collect()}['all'].sql_error_sessions == 1


def test_claude_result_envelope_preserves_real_errors(warehouse):
    import json
    _provision_agent_usage(warehouse)
    error = "Exit code 1\npdw sql: ERROR: invalid repetition count(s) (SQLSTATE 2201B)"
    warehouse.insert_agent_session_events([_event("wrapped",1,tool="Bash",inp='{"command":"pdw sql x"}'), _event("wrapped",2,res=json.dumps({"content":[{"content":error}]}))])
    assert {s.source:s for s in AgentUsageCollector(warehouse).collect()}["all"].sql_error_sessions == 1


def test_shell_opening_quote_is_a_command_position(warehouse):
    from personal_data_warehouse.agent_usage import failure_shape
    import json
    command = 'bash -c "pdw design"'
    assert failure_shape('invented', command, '')[2] == 'pdw design'
    _provision_agent_usage(warehouse)
    warehouse.insert_agent_session_events([_event('shell-quote',1,tool='Bash',inp=json.dumps({'command':command}))])
    assert {s.source:s for s in AgentUsageCollector(warehouse).collect()}['all'].invented_calls == 1


def _codex_item_completed(command: str, output: str) -> str:
    """raw_json of a modern Codex item_completed row, as the ingest stores it."""
    import json

    return json.dumps({
        "ordinal": 7.0,
        "payload": {"completed_at_ms": 1.0, "item": {
            "aggregated_output": output,
            "command": ["/usr/bin/zsh", "-lc", command],
            "exit_code": 1.0,
        }},
    })


def test_a_codex_sql_error_is_read_from_the_items_own_output(warehouse: PostgresWarehouse) -> None:
    """Codex nests the output at payload.item.aggregated_output.

    The calls CTE looked for item.aggregated_output at the top level, fell back
    to the whole row, and the quoted-cell stripper then erased every string in
    it: Codex read 0 SQL-error sessions until 2026-11-29 although some of its
    SQL calls carried a SQLSTATE.
    """
    _provision_agent_usage(warehouse)
    error = 'pdw sql: ERROR: column "start_time" does not exist (SQLSTATE 42703)\n'
    warehouse.insert_agent_session_events([
        _event("codex-err", 1, source="codex", subtype="item_completed", event_type="event_msg",
               raw=_codex_item_completed('pdw sql "SELECT start_time FROM marts_health.cycles"', error)),
    ])
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).collect()}["codex"]
    assert (snapshot.pdw_sessions, snapshot.first_sql, snapshot.sql_calls) == (1, 1, 1)
    assert snapshot.sql_error_sessions == 1


def test_a_codex_code_mode_wrapper_is_not_a_read_of_its_own(warehouse: PostgresWarehouse) -> None:
    """A code-mode `exec` whose commands come from an array has no `cmd` literal.

    Its tool_input_json carries `"commands": []`, so the parsed input was NULL
    and the call fell through to other_read -- ahead of the item_completed rows
    its commands produce, with a token_usage_record row between them. Codex read
    0 first-SQL sessions until 2026-11-29 because these empty wrappers came first.
    """
    _provision_agent_usage(warehouse)
    script = (
        'const cmds=["pdw sql \\"SELECT status FROM marts_ops.agent_usage\\""];\n'
        "for (const c of cmds) text(await tools.exec_command({cmd: c}));"
    )
    warehouse.insert_agent_session_events([
        _event("codex-wrap", 1, source="codex", subtype="tool_use", tool="exec", inp=_codex_exec_input(script)),
        _event("codex-wrap", 2, source="codex", subtype="", event_type="token_usage_record"),
        _event("codex-wrap", 3, source="codex", subtype="item_completed", event_type="event_msg",
               raw=_codex_item_completed('pdw sql "SELECT status FROM marts_ops.agent_usage"', "status\nok\n")),
    ])
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).collect()}["codex"]
    assert snapshot.pdw_sessions == 1
    assert (snapshot.first_search, snapshot.first_schema, snapshot.first_sql) == (0, 0, 1)
    assert snapshot.sql_calls == 1


def test_a_code_mode_wrapper_with_no_shell_rows_is_judged_by_its_script(warehouse: PostgresWarehouse) -> None:
    """With no item_completed rows after it, the script text is the only record."""
    _provision_agent_usage(warehouse)
    script = 'const cmds=["pdw search --priority self lease"];\nfor (const c of cmds) await tools.exec_command({cmd: c});'
    warehouse.insert_agent_session_events([
        _event("codex-alone", 1, source="codex", subtype="tool_use", tool="exec", inp=_codex_exec_input(script)),
    ])
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).collect()}["codex"]
    assert (snapshot.pdw_sessions, snapshot.first_search) == (1, 1)


def test_an_argon_sql_error_is_read_from_its_content_string(warehouse: PostgresWarehouse) -> None:
    """Argon (Antigravity) writes a run_command's output as {"content": "<text>"}.

    The CTE only unwrapped content as an array of parts, so the error stayed
    inside one JSON string that the quoted-cell stripper erased: Argon read 0
    SQL-error sessions until 2026-11-29.
    """
    import json

    _provision_agent_usage(warehouse)
    command = 'pdw sql "SELECT start_time FROM marts_health.cycles"'
    output = (
        "Created At: 2026-11-28T15:00:02-05:00\nCompleted At: 2026-11-28T15:00:04-05:00\n"
        "Command exited with code 1.\n\nCommand output:\n"
        'pdw sql: ERROR: column "start_time" does not exist (SQLSTATE 42703) (hint: run describe_table)\n'
    )
    warehouse.insert_agent_session_events([
        _event("argon-err", 1, source="argon", subtype="tool_use", tool="run_command",
               inp=json.dumps({"tool_calls": [{"args": {"CommandLine": command, "WaitMsBeforeAsync": 1000}}]})),
        _event("argon-err", 2, source="argon", subtype="tool_result", res=json.dumps({"content": output})),
    ])
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).collect()}["argon"]
    assert (snapshot.pdw_sessions, snapshot.first_sql, snapshot.sql_calls) == (1, 1, 1)
    assert snapshot.sql_error_sessions == 1


def test_pdw_named_outside_the_command_is_not_a_pdw_call(warehouse: PostgresWarehouse) -> None:
    """Invoking, not mentioning, makes a PDW call -- judged on the command.

    The candidate filter matched the whole tool input. An Argon batch whose
    commands were `intelligence workflow status ...` beside a sub-agent brief
    that names `pdw sql` on a line of its own, or a Claude Code Bash call
    whose description starts with "pdw", read as an other_read opener: most
    other_read first moves on 2026-12-02 were that shape.
    """
    import json

    _provision_agent_usage(warehouse)
    brief = "You are a checker.\npdw sql is the SQL entry point; search first."
    warehouse.insert_agent_session_events([
        _event("argon-brief", 1, source="argon", subtype="tool_use", tool="run_command",
               inp=json.dumps({"tool_calls": [
                   {"args": {"CommandLine": "intelligence workflow status --run r1 --now \"gate\""}},
                   {"args": {"Content": brief}, "name": "spawn_agent"},
               ]})),
        _event("argon-brief", 2, source="argon", subtype="tool_use", tool="run_command",
               inp=json.dumps({"tool_calls": [{"args": {"Content": brief}, "name": "spawn_agent"}]})),
        _event("argon-brief", 3, source="argon", subtype="tool_use", tool="run_command",
               inp=json.dumps({"tool_calls": [{"args": {"CommandLine": "pdw search --priority self lease"}}]})),
        _event("bash-desc", 1, tool="Bash",
               inp=json.dumps({"command": "git status", "description": "pdw search is next"})),
    ])
    snapshots = {s.source: s for s in AgentUsageCollector(warehouse).collect()}
    assert (snapshots["argon"].pdw_sessions, snapshots["argon"].first_search) == (1, 1)
    assert snapshots["claude_code"].pdw_sessions == 0


def test_timeouts_are_counted_apart_from_sql_error_sessions(warehouse: PostgresWarehouse) -> None:
    """A statement timeout is a cost, not a wrong guess: report it on its own.

    A guessed column costs one retry because the error lists the columns; a
    57014 costs 30-60 s and says the query shape was wrong. Folding both into
    one session rate hid which one was moving.
    """
    _provision_agent_usage(warehouse)
    timeout = "pdw sql: ERROR: canceling statement due to statement timeout (SQLSTATE 57014)"
    guessed = 'pdw sql: ERROR: column "id" does not exist (SQLSTATE 42703)'
    sql = '{"command":"pdw sql \\"SELECT 1 FROM marts_ops.agent_usage\\""}'
    warehouse.insert_agent_session_events([
        _event("only-timeout", 1, tool="Bash", inp=sql), _event("only-timeout", 2, res=timeout),
        _event("both", 1, tool="Bash", inp=sql), _event("both", 2, res=timeout),
        _event("both", 3, tool="Bash", inp=sql), _event("both", 4, res=guessed),
    ])
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).collect()}["all"]
    assert snapshot.sql_error_sessions == 1
    assert snapshot.sql_timeouts == 2


_KETTLE_ERROR = 'pdw sql: ERROR: column "kettle" does not exist (SQLSTATE 42703) (hint: read the columns)'


def _sql_error_sessions(warehouse: PostgresWarehouse, calls: dict[str, tuple[str, str]]) -> set[str]:
    """Which one-call sessions the collector and the failure shapes call failed SQL; they must agree."""
    from personal_data_warehouse.agent_usage import AGENT_FAILURE_CALLS_SQL, failure_shape

    _provision_agent_usage(warehouse)
    warehouse.insert_agent_session_events([
        event for name, (command, result) in calls.items()
        for event in (_event(name, 1, tool="Bash", inp=_bash(command)), _event(name, 2, res=result))
    ])
    rows = warehouse._query_dicts(AGENT_FAILURE_CALLS_SQL, {"days": 14, "since": datetime(2020, 1, 1, tzinfo=UTC)})
    failed = [row for row in rows if row["kind"] == "sql"]
    assert all(failure_shape("sql", row["inp"], row["error"]) for row in failed)
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).collect()}["all"]
    names = {row["session_id"] for row in failed}
    assert snapshot.pdw_sessions == len(calls)
    assert snapshot.sql_error_sessions == len(names)
    return names


def test_a_sql_error_counts_wherever_it_falls_among_a_calls_commands(warehouse: PostgresWarehouse) -> None:
    """A call with a search and SQL in it is one `search`; its SQL error still counts."""
    sql = "pdw sql 'SELECT kettle FROM base_feed.items'"
    hits = "Search: \"toaster\" - 1 hit\n1. A toaster note"
    calls = {
        "first": (f"{sql}; pdw search toaster; pdw columns base_feed.items", f"{_KETTLE_ERROR}\n{hits}\nslug text"),
        "middle": (f"pdw search toaster; {sql}; pdw columns base_feed.items", f"{hits}\n{_KETTLE_ERROR}\nslug text"),
        "last": (f"pdw columns base_feed.items; pdw search toaster; {sql}", f"slug text\n{hits}\n{_KETTLE_ERROR}"),
        "beside a guess": (f"pdw paints; {sql}", f'pdw: there is no "paints" command\n{_KETTLE_ERROR}'),
        "beside another tool": (f"pdw search toaster; pdw call shed__list; {sql}", f"{hits}\n[]\n{_KETTLE_ERROR}"),
        "second of two": (f"pdw sql 'SELECT slug FROM base_feed.items'; {sql}", f"slug\nshed\n{_KETTLE_ERROR}"),
    }
    # A call to another connection reads no PDW question, so give that session one.
    warehouse_calls = {name: call for name, call in calls.items() if name != "beside another tool"}
    assert _sql_error_sessions(warehouse, warehouse_calls) == set(warehouse_calls)
    command, result = calls["beside another tool"]
    warehouse.insert_agent_session_events([
        _event("beside another tool", 1, tool="Bash", inp=_bash("pdw search toaster")),
        _event("beside another tool", 2, res=hits),
        _event("beside another tool", 3, tool="Bash", inp=_bash(command)), _event("beside another tool", 4, res=result),
    ])
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).collect()}["all"]
    assert snapshot.sql_error_sessions == len(calls)


def test_a_sql_error_counts_behind_a_scripts_own_label_or_a_cut_cell(warehouse: PostgresWarehouse) -> None:
    relabel = 'q() { printf "%s => %s" "$1" "$(pdw sql "$1" 2>&1 | head -1)"; }\nq "SELECT kettle FROM base_feed.items"'
    calls = {
        "indented": (relabel, f"SELECT kettle\n   {_KETTLE_ERROR}"),
        "labelled": (relabel, f"1\n   => {_KETTLE_ERROR}"),
        "from a file": ("pdw sql --file a.sql > a.csv 2> a.err\necho \"a $(wc -l < a.csv) $(head -c 90 a.err)\"",
                        "a 0 pdw sql: ERROR: invalid input syntax for type date (SQLSTATE 22007)"),
        "cut cell": ("pdw sql 'SELECT text FROM base_feed.items' | cut -c1-20; pdw sql 'SELECT kettle FROM base_feed.items'",
                     f'text\n"the shed, painted\n{_KETTLE_ERROR}'),
    }
    assert _sql_error_sessions(warehouse, calls) == set(calls)


def test_error_words_in_a_successful_call_are_not_a_sql_error(warehouse: PostgresWarehouse) -> None:
    sql = "pdw sql 'SELECT text FROM base_feed.items'"
    doubled = _KETTLE_ERROR.replace('"', '""')
    calls = {
        "all succeed": (f"pdw search toaster; pdw columns base_feed.items; {sql}", "1. A toaster note\nslug text\ntext\nshed"),
        "search hit": (f"pdw search toaster; {sql}", f"1. A note\n   text: it said {_KETTLE_ERROR}\ntext\nshed"),
        "captured beside hits": (f"pdw search toaster; n=$({sql}); echo $n", f"1. A note\n   {_KETTLE_ERROR}\nshed"),
        "quoted cell": (f"pdw search toaster; {sql}", f'1. A note\ntext\n"a transcript:\n{doubled}\nend"'),
        "cut quoted cell": (f"{sql} | cut -c1-90", f'text\n"the shed\n1,"a transcript:\n{doubled}'),
        "plain cell": (f"n=$({sql}); echo \"$n\"", "id,text\n7,pdw sql: ERROR: canceled (SQLSTATE 57014)"),
        "printed words": (f"{sql}; echo done", "text\nshed\nnote: pdw sql: ERROR: was fixed (SQLSTATE 42703)"),
        "only a search": ("pdw search 'pdw sql ERROR'", f"1. A note\n{_KETTLE_ERROR}"),
        "columns only": ("pdw columns base_feed.kettles", "pdw columns: ERROR: no such relation (SQLSTATE 42P01)"),
    }
    assert _sql_error_sessions(warehouse, calls) == set()


def test_the_daily_figure_adds_up_to_the_window_and_keeps_older_days(warehouse: PostgresWarehouse) -> None:
    """One row per day a session started, from the same per-session grading, so
    a change shows the next day instead of after a whole window turns over."""
    _provision_agent_usage(warehouse)
    now = datetime.now(tz=UTC).replace(hour=12, minute=0, second=0, microsecond=0)
    yesterday, before = now - timedelta(days=1), now - timedelta(days=2)
    failed = "pdw sql: ERROR: column x does not exist (SQLSTATE 42703)"
    corrected = (
        "pdw sql: NOTE: your statement was corrected and run: ts -> message_datetime (base_slack.messages). "
        "The rows answer this SQL:\nSELECT message_datetime FROM base_slack.messages\nmessage_datetime\n2026-01-01"
    )
    warehouse.insert_agent_session_events(
        [
            _event("d1", 1, tool="Bash", inp='{"command":"pdw search lease"}', when=before),
            _event("d1", 2, res="Search: lease", when=before),
            # It fails the day after it started: the error belongs to its day.
            _event("d1", 3, tool="Bash", inp='{"command":"pdw sql \'SELECT x\'"}', when=yesterday),
            _event("d1", 4, res=failed, when=yesterday),
            _event("d2", 1, tool="Bash", inp='{"command":"pdw sql \'SELECT ts FROM base_slack.messages\'"}', when=yesterday),
            _event("d2", 2, res=corrected, when=yesterday),
            # A row that only quotes the note was not corrected.
            _event("d3", 1, source="argon", tool="Bash", inp='{"command":"pdw sql \'SELECT text FROM base_slack.messages\'"}', when=yesterday),
            _event("d3", 2, source="argon", res='text\n"a\n' + corrected + '"', when=yesterday),
            _event("d4", 1, source="argon", tool="mcp__claude_ai_Personal_Data_Warehouse__query", inp='{"queries":[]}', when=yesterday),
            _event("d4", 2, source="argon", res=r'{"content":[{"text":"{\"results\":[{\"corrections\":[\"ts -> message_datetime\"]}]}"}]}', when=yesterday),
            _event("quiet", 1, when=yesterday),
        ]
    )
    snapshots = {s.source: s for s in AgentUsageCollector(warehouse, window_days=14).run()}
    assert snapshots["all"].sessions == 5
    assert snapshots["all"].pdw_sessions == 4
    assert snapshots["all"].sql_error_sessions == 1
    assert snapshots["all"].sql_corrected_sessions == 2

    def daily() -> dict:
        rows = warehouse._query_dicts("SELECT * FROM @marts_agent_usage_daily")
        return {(row["day"], row["source"]): row for row in rows}

    rows = daily()
    first, second = before.date(), yesterday.date()
    assert set(rows) == {(first, "all"), (first, "claude_code"), (second, "all"), (second, "claude_code"), (second, "argon")}
    assert (rows[first, "all"]["pdw_sessions"], rows[first, "all"]["sql_error_sessions"]) == (1, 1)
    assert float(rows[first, "all"]["search_first_rate"]) == 1.0
    assert (rows[second, "all"]["pdw_sessions"], rows[second, "all"]["sql_error_sessions"]) == (3, 0)
    assert float(rows[second, "all"]["sql_error_session_rate"]) == 0.0
    assert rows[second, "all"]["sql_corrected_sessions"] == 2
    assert rows[second, "all"]["complete"] == 1
    for name in ("pdw_sessions", "first_search", "first_sql", "sql_calls", "sql_error_sessions", "sql_corrected_sessions"):
        assert sum(row[name] for (_, source), row in rows.items() if source == "all") == getattr(snapshots["all"], name)

    # A day that has left the window is history, not rewritten away; the
    # window's first day is cut by its edge, so it is never written.
    warehouse._command("UPDATE @agent_usage_daily SET day = day - 30 WHERE day = %s", (first,))
    AgentUsageCollector(warehouse, window_days=2).run()
    assert {day for day, _ in daily()} == {first - timedelta(days=30), second}


def test_the_correction_note_is_the_one_the_cli_prints() -> None:
    from pathlib import Path

    from personal_data_warehouse.agent_usage import SQL_CORRECTED_NOTES

    go = (Path(__file__).resolve().parents[1] / "app/cmd/pdw-cli/run.go").read_text()
    for note in SQL_CORRECTED_NOTES:
        assert f'"pdw sql: NOTE: {note}' in go


# --- commands that read nothing, and why a session did not search first ----------


def _bash(command: str) -> str:
    import json

    return json.dumps({"command": command})


def _one_call_sessions(warehouse: PostgresWarehouse, commands: dict[str, str]) -> AgentUsageSnapshot:
    _provision_agent_usage(warehouse)
    warehouse.insert_agent_session_events(
        [_event(name, 1, tool="Bash", inp=_bash(command)) for name, command in commands.items()]
    )
    return {s.source: s for s in AgentUsageCollector(warehouse).run()}["all"]


def test_tool_help_is_not_a_question_on_any_subcommand(warehouse: PostgresWarehouse) -> None:
    snapshot = _one_call_sessions(warehouse, {
        "sql": "pdw sql --help 2>&1 | head -30",
        "search": "cd /srv/app && pdw search --help",
        "late flag": "pdw search 'blue kettle' --help",
        "columns": "pdw columns -h",
        "context": "pdw context --help; echo done",
        "feed": "pdw feed list --help",
        "guess": "pdw query --help",
        "call": "pdw call search --help",
    })
    assert snapshot.pdw_sessions == 0
    assert snapshot.admin_calls == 8
    # Asking for the help of a command that does not exist is still a stumble.
    assert snapshot.invented_calls == 2


def test_a_constant_probe_is_not_a_question(warehouse: PostgresWarehouse) -> None:
    snapshot = _one_call_sessions(warehouse, {
        "one": 'pdw sql "select 1"',
        "alias": "pdw sql -q 'is it up' 'SELECT 1 AS ok;' | tail -1",
        "now": 'pdw sql --output json "SELECT now(), \'x\' AS label"',
        "nested": """ssh toaster 'zsh -lc "pdw sql \\"select 1\\" | tail -1"'""",
        # These read something.
        "nested column": """ssh toaster 'zsh -lc "pdw sql \\"SELECT kind FROM base_feed.items\\""'""",
        "relation": 'pdw sql "SELECT 1 FROM base_feed.items LIMIT 1"',
        "function": 'pdw sql "SELECT timeline.search_text(\'kettle\', 5)"',
        "literal first": 'pdw sql "SELECT title, raw_json->>\'kind\' AS kind FROM base_feed.items"',
        "shell-escaped literal": "pdw sql 'SELECT title, '\\''x'\\'' AS label FROM base_feed.items'",
        "quoted column": 'pdw sql "SELECT \\"window\\" FROM marts_ops.search_health"',
        "size": 'pdw sql "SELECT pg_database_size(current_database())"',
    })
    assert snapshot.pdw_sessions == 7
    assert snapshot.admin_calls == 4
    assert (snapshot.first_search, snapshot.first_sql) == (1, 6)

    mcp = "mcp__claude_ai_Personal_Data_Warehouse__query"
    warehouse.insert_agent_session_events([
        _event("mcp probe", 1, tool=mcp, inp='{"queries":[{"question":"up?","sql":"SELECT 1"}]}'),
        _event("mcp pair", 1, tool=mcp,
               inp='{"queries":[{"sql":"SELECT 1"},{"sql":"SELECT subject FROM base_gmail.messages LIMIT 1"}]}'),
    ])
    snapshot = {s.source: s for s in AgentUsageCollector(warehouse).run()}["all"]
    assert (snapshot.pdw_sessions, snapshot.admin_calls) == (8, 5)


def test_prose_heredoc_and_grep_text_that_name_pdw_are_not_calls(warehouse: PostgresWarehouse) -> None:
    snapshot = _one_call_sessions(warehouse, {
        "grep": "git log --oneline | grep -iE 'kettle|pdw cards|toaster' | head",
        "double quoted": 'grep -E "passed|pdw search runner" build.log',
        "message": 'notes post --summary "first line\npdw sql is slow; pdw paints the shed"',
        "heredoc": "cat > notes.md <<'END'\npdw search is the first step\npdw waters the plants\nEND\nwc -l notes.md",
        "python heredoc": "python3 - <<'E'\nrow = \"| 1 | the shed; pdw paints it |\"\nE",
        "comment": "ls # the next step; pdw search shed",
        "remote grep": "ssh toaster \"ls | grep -iE 'kettle|pdw|shed'\"",
        "remote grep, first": "ssh toaster 'ls | grep -iE \"pdw|shed\" | head'",
        "remote grep, last": "ssh toaster 'ls | grep -E \"/(shed|pdw)$\"; uptime'",
    })
    assert snapshot.pdw_sessions == 0
    assert snapshot.invented_calls == 0
    assert snapshot.admin_calls == 0


def test_pdw_with_no_subcommand_prints_the_guide_and_is_not_a_question(warehouse: PostgresWarehouse) -> None:
    from personal_data_warehouse.agent_usage import _command_text

    commands = {
        "alone": "pdw",
        "pipe": "pdw | head -40",
        "tight pipe": "pdw|head",
        "redirect": "pdw 2>&1 | head",
        "to a file": "pdw > guide.txt",
        "wrapped": "timeout 5 pdw 2>&1 | head",
        "wrapped alone": "timeout 5 pdw",
        "separator": "pdw; ls",
        "and": "cd /srv && pdw && ls",
        "or": "pdw || echo none",
        # The next line is a command of its own, not `pdw ls`.
        "next line": "pdw\nls -la",
        "substitution": "guide=$(pdw)",
    }
    snapshot = _one_call_sessions(warehouse, commands)
    assert (snapshot.pdw_sessions, snapshot.invented_calls) == (0, 0)
    assert snapshot.admin_calls == len(commands)
    assert all("pdw readme" in _command_text(_bash(command)) for command in commands.values())


def test_a_real_read_after_a_bare_pdw_still_counts(warehouse: PostgresWarehouse) -> None:
    snapshot = _one_call_sessions(warehouse, {
        "and": "pdw | head && pdw search 'widget'",
        "separator": "pdw; pdw search widget",
        "next line": "pdw\npdw search widget",
        "wrapped": "timeout 5 pdw 2>&1 | head; timeout 60 pdw search widget",
        "sql": "pdw 2>&1 | head -5; pdw sql 'SELECT subject FROM base_gmail.messages LIMIT 1'",
        "guess": "pdw | head; pdw paints",
    })
    assert snapshot.pdw_sessions == 6
    assert (snapshot.first_search, snapshot.first_sql, snapshot.first_invented) == (4, 1, 1)


def test_a_real_read_beside_a_misread_one_still_counts(warehouse: PostgresWarehouse) -> None:
    snapshot = _one_call_sessions(warehouse, {
        "help then search": "pdw search --help | head -5; pdw search --priority self 'blue kettle'",
        "guessed help then sql": "pdw query --help; pdw sql 'SELECT subject FROM base_gmail.messages LIMIT 1'",
        "probe then search": "pdw sql 'select 1' && pdw search kettle",
        "grep then search": "grep -E 'a|pdw cards' notes.md; pdw search kettle",
        # Two heredocs with one tag: the command between them ran.
        "between heredocs": "cat > a.md <<'E'\npdw paints\nE\npdw search kettle\ncat > b.md <<'E'\nx\nE",
        "heredoc line": "cat <<'E' > q.txt; pdw search kettle\npdw paints\nE",
        "sql from heredoc": "pdw sql -q why <<'E'\nSELECT subject FROM base_gmail.messages LIMIT 1\nE",
        "substitution": 'n="$(pdw search kettle | wc -l)"; echo "$n"',
        "remote shell": "ssh toaster 'zsh -s' <<'E'\npdw search kettle\nE",
        "script file": "cat > run.sh <<'E'\npdw search kettle\nE\nsh run.sh",
        "help then guess": "pdw --help | head -3; pdw tools | grep kettle",
        "continued line": "echo checking && \\\npdw search kettle",
        "script after tag": "cat <<'E' > \"$tmp/run.sh\"\npdw search kettle\nE\nsh $tmp/run.sh",
        "timed": "/usr/bin/time -f '%es' pdw search kettle",
        "timeout": "pdw sql --help | head -5; timeout 60 pdw search kettle",
        "timeout alone": "timeout -k 5 60 pdw search kettle | tail",
        "subshells": "(time pdw search kettle) > a.txt 2>&1 &\nwait",
        "loop": "for w in kettle toaster; do pdw search $w; done",
        "condition": "if ! pdw search kettle; then echo none; fi",
        "assignment": "cd /srv && TZ=UTC LABEL='two words' pdw search kettle",
        "script argument": "xargs -I{} sh -c \"pdw search '{}'\" < words.txt",
        "apostrophe": "echo it\\'s on; pdw search kettle; echo it\\'s off",
    })
    assert snapshot.pdw_sessions == 22
    assert (snapshot.first_search, snapshot.first_sql, snapshot.first_invented) == (19, 2, 1)
    assert snapshot.invented_calls == 2


def test_an_argon_command_and_a_codex_argv_are_read_as_the_command_they_ran(warehouse: PostgresWarehouse) -> None:
    """A lone Argon CommandLine and a Codex ["zsh", "-lc", "..."] argv carry the
    command one level down; the quotes around it are the transcript's."""
    import json

    _provision_agent_usage(warehouse)
    warehouse.insert_agent_session_events([
        _event("argon-real", 1, source="argon", tool="run_command",
               inp=json.dumps({"CommandLine": "pdw search kettle", "WaitMsBeforeAsync": 500})),
        _event("argon-grep", 1, source="argon", tool="run_command",
               inp=json.dumps({"CommandLine": "grep -E 'x|pdw cards' notes.md"})),
        _event("codex-real", 1, source="codex", subtype="item_completed",
               raw=_codex_item_completed("ls; pdw search 'blue kettle'", "")),
        _event("codex-grep", 1, source="codex", subtype="item_completed",
               raw=_codex_item_completed("grep -E 'x|pdw cards' notes.md", "")),
        _event("codex-help", 1, source="codex", subtype="item_completed",
               raw=_codex_item_completed("pdw sql --help | head", "")),
    ])
    snapshots = {s.source: s for s in AgentUsageCollector(warehouse).run()}
    assert (snapshots["argon"].pdw_sessions, snapshots["argon"].first_search) == (1, 1)
    assert (snapshots["codex"].pdw_sessions, snapshots["codex"].first_search) == (1, 1)
    assert snapshots["codex"].admin_calls == 1


def test_every_session_that_did_not_search_first_has_one_reason(warehouse: PostgresWarehouse) -> None:
    """The six reasons are read from the first question after any schema read,
    and add up to the sessions in search-first's denominator that missed it."""
    _provision_agent_usage(warehouse)
    calls = {
        "searched": ["pdw search kettle"],
        "timeline sql": ["pdw sql 'SELECT title FROM timeline.events LIMIT 1'"],
        "aggregate": ["pdw sql 'SELECT count(*) FROM marts_ops.pipeline_health'"],
        "columns then search": ["pdw columns base_gmail.messages", "pdw search kettle"],
        "columns then timeline": ["pdw columns timeline.events", "pdw sql 'SELECT title FROM timeline.events LIMIT 1'"],
        "columns only": ["pdw columns base_gmail.messages", "pdw schema marts_ops"],
        "state": ["pdw sql 'SELECT status FROM marts_ops.pipeline_health'"],
        "columns then state": ["pdw columns ops.sync_state", "pdw sql 'SELECT status FROM ops.sync_state'"],
        "state joined to data": ["pdw sql 'SELECT 1 FROM marts_ops.pipeline_health, base_gmail.messages'"],
        "catalog": ["pdw sql 'SELECT table_name FROM information_schema.tables'"],
        "context": ["pdw context 'gmail_email:inbox@example.invalid|1'"],
        "guess": ["pdw tools | grep kettle", "pdw search kettle"],
    }
    warehouse.insert_agent_session_events([
        _event(name, seq, tool="Bash", inp=_bash(command))
        for name, commands in calls.items() for seq, command in enumerate(commands, 1)
    ])
    AgentUsageCollector(warehouse).run()

    expected = {
        "no_search_schema_then_timeline": 2, "no_search_schema_only": 1, "no_search_pdw_state": 2,
        "no_search_other_sql": 2, "no_search_other_read": 1, "no_search_invented": 1,
    }
    for view in ("@marts_agent_usage", "@marts_agent_usage_daily"):
        row = {r["source"]: r for r in warehouse._query_dicts(f"SELECT * FROM {view}")}["all"]
        assert {name: row[name] for name in expected} == expected
        assert row["no_search_first"] == sum(expected.values()) == 9
        # The rate, its denominator and what counts as a search are unchanged.
        assert float(row["search_first_rate"]) == round(2 / 11, 3)


_REASONS = (
    "no_search_schema_then_timeline", "no_search_schema_only", "no_search_pdw_state",
    "no_search_other_sql", "no_search_other_read", "no_search_invented",
)
_USAGE_VIEWS = ("@marts_agent_usage", "@marts_agent_usage_daily")


def _insert_usage_rows(warehouse: PostgresWarehouse, rows: dict[str, tuple[int, ...]], *, reasons: bool = True) -> None:
    """One row per source in both tables: 20 graded sessions, 12 search first, so 8 misses."""
    now = datetime.now(tz=UTC)
    columns = ["source", "pdw_sessions", "first_search", "first_schema", "collected_at"]
    for source, counts in rows.items():
        values = [source, 20, 12, 5, now]
        names = [*columns, *(_REASONS if reasons else ())]
        values += list(counts) if reasons else []
        for table, extra, value in (("@agent_usage", "window_days", 14), ("@agent_usage_daily", "day", now.date())):
            warehouse._command(
                f"INSERT INTO {table} ({', '.join([*names, extra])}) VALUES ({', '.join(['%s'] * (len(names) + 1))})",
                (*values, value),
            )


def test_reasons_are_null_in_both_views_unless_they_add_up_to_the_misses(warehouse: PostgresWarehouse) -> None:
    """A row collected before the reasons were counted holds zeroes. Neither view
    may show them as "no such session"; no_search_first and the rate still read."""
    _provision_agent_usage(warehouse)
    rows = {
        "legacy": (0, 0, 0, 0, 0, 0),
        # Part of the row's sessions were counted by reason and part were not.
        "mixed": (1, 0, 2, 0, 0, 0),
        "counted": (1, 2, 2, 1, 1, 1),
    }
    _insert_usage_rows(warehouse, rows)
    for view in _USAGE_VIEWS:
        shown = {row["source"]: row for row in warehouse._query_dicts(f"SELECT * FROM {view}")}
        assert set(shown) == set(rows)
        for source, row in shown.items():
            expected = rows[source] if source == "counted" else (None,) * 6
            assert tuple(row[name] for name in _REASONS) == expected, (view, source)
            assert row["no_search_first"] == 8
            assert float(row["search_first_rate"]) == 0.6
        assert sum(shown["counted"][name] for name in _REASONS) == 8


#: Both views as they were before the reasons existed, for the upgrade test.
_VIEWS_BEFORE_REASONS = {
    "@marts_agent_usage": """
CREATE OR REPLACE VIEW @marts_agent_usage AS
WITH measured AS (
    SELECT *,
           NULLIF(newest_session_at, '1970-01-01 00:00:00+00'::timestamptz) AS newest_session,
           NULLIF(collected_at, '1970-01-01 00:00:00+00'::timestamptz) AS collected
    FROM @agent_usage
),
rated AS (
    SELECT source, window_days, sessions, pdw_sessions, scheduled_sessions,
           aggregate_first, first_search, first_schema, first_sql, first_invented,
           search_calls, search_with_priority, search_attention_only,
           search_including_lower_tiers, search_noop_priority,
           search_invalid_or_failed_priority, bulk_hints_shown,
           bulk_hint_scoped_retries, bulk_hint_improved_retries,
           sql_calls, sql_base_only,
           sql_error_sessions, sql_corrected_sessions, sql_timeouts, invented_calls,
           admin_calls, connection_calls,
           newest_session AS newest_session_at,
           collected AS collected_at,
           CASE WHEN pdw_sessions - scheduled_sessions - aggregate_first > 0 THEN round(first_search::numeric / (pdw_sessions - scheduled_sessions - aggregate_first), 3) END AS search_first_rate,
           CASE WHEN search_calls > 0 THEN round(search_with_priority::numeric / search_calls, 3) END AS priority_filter_rate,
           CASE WHEN search_calls > 0 THEN round(search_attention_only::numeric / search_calls, 3) END AS attention_scope_rate,
           CASE WHEN search_calls > 0 THEN round(search_including_lower_tiers::numeric / search_calls, 3) END AS lower_tier_scope_rate,
           CASE WHEN search_calls > 0 THEN round(search_noop_priority::numeric / search_calls, 3) END AS noop_priority_rate,
           CASE WHEN search_calls > 0 THEN round(search_invalid_or_failed_priority::numeric / search_calls, 3) END AS invalid_or_failed_priority_rate,
           CASE WHEN bulk_hints_shown > 0 THEN round(bulk_hint_scoped_retries::numeric / bulk_hints_shown, 3) END AS bulk_hint_retry_rate,
           CASE WHEN bulk_hint_scoped_retries > 0 THEN round(bulk_hint_improved_retries::numeric / bulk_hint_scoped_retries, 3) END AS bulk_hint_improvement_rate,
           CASE WHEN sql_calls > 0 THEN round(sql_base_only::numeric / sql_calls, 3) END AS sql_base_only_rate,
           CASE WHEN pdw_sessions > 0 THEN round(sql_error_sessions::numeric / pdw_sessions, 3) END AS sql_error_session_rate,
           CASE WHEN pdw_sessions - scheduled_sessions > 0 THEN round((first_search + first_schema)::numeric / (pdw_sessions - scheduled_sessions), 3) END AS right_start_rate
    FROM measured
)
SELECT *,
       CASE
           WHEN collected_at IS NULL OR now() - collected_at > interval '2 days' THEN 'unknown'
           WHEN pdw_sessions - scheduled_sessions < 10 THEN 'no_data'
           WHEN right_start_rate < 0.6
             OR search_first_rate < 0.6
             OR priority_filter_rate < 0.4
             OR sql_error_session_rate > 0.1 THEN 'attention'
           ELSE 'ok'
       END AS status,
       (EXTRACT(EPOCH FROM now() - collected_at))::bigint AS snapshot_age_seconds
FROM rated
""",
    "@marts_agent_usage_daily": """
CREATE OR REPLACE VIEW @marts_agent_usage_daily AS
SELECT day, source, pdw_sessions, scheduled_sessions, aggregate_first,
       first_search, first_schema, first_sql, first_invented,
       sql_calls, sql_error_sessions, sql_corrected_sessions, sql_timeouts, invented_calls,
       CASE WHEN pdw_sessions - scheduled_sessions - aggregate_first > 0 THEN round(first_search::numeric / (pdw_sessions - scheduled_sessions - aggregate_first), 3) END AS search_first_rate,
       CASE WHEN pdw_sessions - scheduled_sessions > 0 THEN round((first_search + first_schema)::numeric / (pdw_sessions - scheduled_sessions), 3) END AS right_start_rate,
       CASE WHEN pdw_sessions > 0 THEN round(sql_error_sessions::numeric / pdw_sessions, 3) END AS sql_error_session_rate,
       (CASE WHEN day < (collected_at AT TIME ZONE 'UTC')::date THEN 1 ELSE 0 END)::bigint AS complete,
       NULLIF(collected_at, '1970-01-01 00:00:00+00'::timestamptz) AS collected_at
FROM @agent_usage_daily
""",
}


def test_ensure_upgrades_both_views_from_before_the_reasons_and_keeps_them_readable(warehouse: PostgresWarehouse) -> None:
    """The reasons sit mid-view, which CREATE OR REPLACE refuses, so ensure drops
    and recreates both views. The query role must be able to read the new ones."""
    import psycopg2

    from tests.test_postgres_warehouse import _postgres_url

    def read_as_query_role() -> dict[str, list[dict]]:
        connection = psycopg2.connect(_postgres_url())
        try:
            with connection.cursor() as cursor:
                cursor.execute(f'SET LOCAL ROLE "{warehouse.query_role}"')
                read = {}
                for view in _USAGE_VIEWS:
                    cursor.execute(f"SELECT * FROM {warehouse.sql_relation(view.removeprefix('@'))}")
                    names = [column.name for column in cursor.description]
                    read[view] = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
                return read
        finally:
            connection.rollback()
            connection.close()

    _provision_agent_usage(warehouse)
    for view in _USAGE_VIEWS:
        warehouse._command(f"DROP VIEW {view}")
    for table in ("@agent_usage", "@agent_usage_daily"):
        warehouse._command(f"ALTER TABLE {table} " + ", ".join(f"DROP COLUMN {name}" for name in _REASONS))
    for definition in _VIEWS_BEFORE_REASONS.values():
        warehouse._command(definition)
    _insert_usage_rows(warehouse, {"all": ()}, reasons=False)
    before = read_as_query_role()
    assert all(len(rows) == 1 and "no_search_first" not in rows[0] for rows in before.values())

    # A deploy opens a new connection on the new code and runs its ensure path.
    upgraded = PostgresWarehouse(_postgres_url(), schema=warehouse.schema_namespace)
    try:
        upgraded.ensure_pipeline_health_tables()
        # And again: the ensure path runs on every tick.
        upgraded.ensure_pipeline_health_tables()
    finally:
        upgraded.close()

    after = read_as_query_role()
    for view in _USAGE_VIEWS:
        (old,), (new,) = before[view], after[view]
        assert set(new) - set(old) == {"no_search_first", *_REASONS}
        assert {name: new[name] for name in old if name != "snapshot_age_seconds"} == {
            name: value for name, value in old.items() if name != "snapshot_age_seconds"
        }
        assert new["no_search_first"] == 8
        assert {new[name] for name in _REASONS} == {None}

    # The next collection fills the reasons in, on the same rows.
    warehouse._command("UPDATE @agent_usage SET no_search_other_sql = 8")
    warehouse._command("UPDATE @agent_usage_daily SET no_search_other_sql = 8")
    assert all(rows[0]["no_search_other_sql"] == 8 for rows in read_as_query_role().values())
