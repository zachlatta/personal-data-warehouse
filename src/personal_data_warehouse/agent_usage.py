"""How agents actually use PDW, measured from their own transcripts.

Contract C3 says an agent starts at the timeline (the ``search`` tool or SQL
over ``timeline.events``) and scopes by priority tier. The surfaces honor it;
whether agents DO is only knowable from the sessions PDW already indexes.
Measured by hand on 2026-08-26 over 14 days: 27% of PDW sessions opened with a
search, 51% with schema discovery; the priorities filter was on 6% of search
calls; 1,034 SQL calls went straight to ``base_*`` with no timeline reference.
A one-off audit is a number that decays. This collector takes the same
measurement daily into ``ops.agent_usage`` so ``marts_ops.agent_usage`` and
``/pipelines`` show whether the guidance is landing.

A PDW call is an MCP tool named ``*Personal_Data_Warehouse*`` or a shell tool
whose input **invokes** ``pdw <subcommand>`` (codex script-mode calls carry
their argv in ``raw_json``); the first such READ call per session decides
``search`` / ``schema`` / ``sql`` / ``invented``.

Two things about that sentence are load-bearing, and the first version of this
collector got both wrong:

- **"Invokes" is not "mentions".** The tool input is the tool's JSON, so a bare
  ``pdw `` substring also matches Claude Code's ``description`` field, a
  pgBackRest ``--stanza=pdw info``, a ``which pdw hcb``, and a filename with
  ``pdw`` in it. Measured 2026-08-28, that counted 18 of 284 sessions that
  never ran the CLI, and it decided their opener from prose. ``pdw`` now has to
  sit at a shell command position and be followed by a real subcommand -- and
  a command-position ``pdw`` followed by anything else is ``invented``, which
  is exactly what the CLI itself answers with ``unknown command``.
- **Admin calls are not questions.** ``pdw ingest``, ``pdw version``,
  ``pdw login`` and the credential publishers say nothing about where an agent
  starts a *question*, so they are counted in ``admin_calls`` and excluded from
  the denominator and from the first-call decision. A session that only ran an
  uploader is not a session that failed to start at the timeline. Nor is a
  call that reads nothing: tool help (``--help`` on any subcommand, or ``pdw``
  alone, which prints the guide) and a constant probe (``pdw sql 'select 1'``).
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import asdict, dataclass, fields
from datetime import UTC, date, datetime, timedelta
from typing import Any

import psycopg2

from personal_data_warehouse.pdw_cli_commands import (
    PDW_CLI_ADMIN_SUBCOMMANDS,
    PDW_CLI_FLAG_SPELLINGS,
    PDW_CLI_READ_SUBCOMMANDS,
)
from personal_data_warehouse.timeline import agent_opening_prompt_sql, agent_schedule_run_sql
from personal_data_warehouse.warehouse_catalog import CATALOG

logger = logging.getLogger(__name__)

_REAL_PRIORITY_TIERS = tuple(tier.name for tier in CATALOG.timeline_priorities.tiers)
_ATTENTION_PRIORITY_TIERS = CATALOG.timeline_priorities.attention_priorities
_LOWER_PRIORITY_TIERS = tuple(
    priority for priority in _REAL_PRIORITY_TIERS if priority not in _ATTENTION_PRIORITY_TIERS
)
_ACCEPTED_PRIORITIES = {*_REAL_PRIORITY_TIERS, CATALOG.timeline_priorities.sentinel.name}

#: Window measured per row. Two weeks is enough sessions to make a rate mean
#: something and short enough that a guidance change shows within days.
AGENT_USAGE_WINDOW_DAYS = 14
AGENT_USAGE_STATEMENT_TIMEOUT_MS = 240_000

#: Targets the view judges against. Below any of them the row reads
#: ``attention``: the guidance is not landing and the skill/tool text needs work.
RIGHT_START_TARGET = 0.6
#: Contract C3's search-first target, kept at 0.60 by Zach on
#: 2026-12-02 with aggregate-first sessions out of the denominator.
SEARCH_FIRST_TARGET = 0.6
PRIORITY_FILTER_TARGET = 0.4
SQL_ERROR_SESSION_CEILING = 0.1
#: The aim: each week this many top failure shapes are fixed before the next.
AGENT_TOP_FAILURES = 3

#: Only the call's own CLI error line or MCP error flag qualifies. Quoted
#: CSV transcript cells are data, even when they contain apparent error lines.
SQL_ERROR_RE = r"(?:^|\n)(?:Exit code [0-9]+\n)?pdw (?:sql|columns|schema): ERROR:"
#: The same line, naming a relation or column in plain quotes. A quoted cell
#: doubles its quotes, so this is never one, and it still counts after output
#: cut in the middle of a cell (`| cut -c1-200`) left a quote open above it.
SQL_ERROR_NAMED_RE = r'(?:^|\n)pdw (?:sql|columns|schema): ERROR:[^"\n]*[[:space:]]"[^"\n]+"(?!")[^\n]*SQLSTATE'
#: The same line behind a short label of the script's own: `orders => pdw sql:
#: ERROR: ...`. Read only when the command captured the output it relabels
#: (SQL_CAPTURED_RE) and printed no search hits, whose snippets quote old errors.
SQL_ERROR_LABELLED_RE = r'(?:^|\n)[^\n",|]{0,80}[[:space:]]pdw sql: ERROR:'
#: `$(pdw sql ...)`, or stderr kept in a file beside some other `$(...)`.
SQL_CAPTURED_RE = (
    r"(?:`|[$][(])[^()`]*pdw[[:space:]]+sql[[:space:]]"
    r"|pdw[[:space:]]+sql[^\n]*[[:space:]]2>[[:space:]]*(?!/dev/)[^&[:space:]][^\n]*(?:\n[^\n]*)*[$][(]"
)
#: An error line from inside a cell whose opening quote was cut off or already
#: paired: a cell doubles the quotes around the name. Dropped before the rest.
SQL_ERROR_IN_CELL_RE = r'(?:^|\n)[^\n]*pdw (?:sql|columns|schema): ERROR:[^\n]*[[:space:]]""[A-Za-z_][^\n]*'
_OUTSIDE_CELLS = (
    "regexp_replace(regexp_replace(result, '{sql_error_in_cell}', '', 'g'), '\"([^\"]|\"\")*\"', '', 'g')"
)
#: Over `sql_ran`: a shell call that ran `pdw sql`, whatever else it ran, or
#: an MCP / script SQL read.
SQL_FAILED_PREDICATE = (
    "(CASE WHEN is_mcp THEN CASE WHEN pg_input_is_valid(result, 'jsonb') THEN result::jsonb->>'isError' = 'true' ELSE false END"
    " ELSE result ~ '{sql_error_named}' END"
    " OR " + _OUTSIDE_CELLS + " ~ '{sql_error}'"
    " OR (ran ~ '{sql_captured}' AND ran !~ '{prints_hits}'"
    " AND " + _OUTSIDE_CELLS + " ~ '{sql_error_labelled}'))"
)
#: What the CLI prints around the rows of a statement the server corrected
#: (app/cmd/pdw-cli/run.go; a test holds the two together). Such a session made
#: no SQL error, so it is counted on its own, and a falling error share can be
#: told apart from agents writing better SQL.
SQL_CORRECTED_NOTES = ("your statement was corrected and run", "the rows above answer a corrected statement")
SQL_CORRECTED_PREDICATE = (
    "(regexp_replace(result, '\"([^\"]|\"\")*\"', '', 'g') ~ '(^|\\n)pdw sql: NOTE: (" + "|".join(SQL_CORRECTED_NOTES) + ")'"
    " OR (is_mcp AND result ~ '\\\\*\"corrections\\\\*\":[[:space:]]*[[]'))"
)
# What a shell command RAN, as opposed to the text it carried. These patterns
# are shared by Postgres (the collector) and Python (failure_shape), so they
# keep to what both dialects read alike. Postgres takes the longest match at
# each position, so alternatives never depend on their order.
_SHELL_DQ = r'"(?:[^"\\]|\\.)*"'
_SHELL_SQ = r"'[^']*'"
_SHELL_PROGRAM = r"(?:ssh|sh|bash|zsh)(?![A-Za-z0-9_.-])"
#: A heredoc a shell reads -- `ssh host 'zsh -s' <<E`, `cat <<E | sh`, or the
#: body of a script file -- holds commands. Its `<<` is rewritten so that
#: HEREDOC_RE, which removes the ones that hold text, passes over it.
SHELL_HEREDOC_RE = (
    r'''((?:(?:^|[^A-Za-z0-9_./-])''' + _SHELL_PROGRAM
    + r'''|>[[:space:]]*["']?[^[:space:]"';|&]*[.](?:sh|bash|zsh)(?![A-Za-z0-9_]))[^\n;|&]*)<<'''
)
#: Tag, rest of the opening line (kept: it can hold a command), body, tag. The
#: first quantifier is lazy because Postgres gives a whole pattern the
#: greediness of its first one: greedy, two heredocs with one tag matched as a
#: single heredoc and took the commands between them too.
HEREDOC_RE = (
    r'''<<-??[ \t]*["']?([A-Za-z_][A-Za-z0-9_]*)(?![A-Za-z0-9_])["']?'''
    r'''(?![^\n]*(?:[|][[:space:]]*''' + _SHELL_PROGRAM + r'''|>[^\n]*[.](?:sh|bash|zsh)(?![A-Za-z0-9_])))([^\n]*)\n(?:.*?\n)??[ \t]*\1[ \t]*(?:\n|$)'''
)
#: Quoted text and comments, which a command carries and does not run. Group 1
#: is what stays: an escaped character, the script given to `sh -c` or `ssh`,
#: and a double-quoted string with a command substitution in it.
QUOTED_TEXT_RE = (
    r"(\\[^\n]|(?:sh|bash|zsh)(?:[[:space:]]+-[a-z]+)*[[:space:]]+-[a-z]*c[[:space:]]+(?:" + _SHELL_DQ + "|" + _SHELL_SQ + ")"
    r'''|ssh[[:space:]][^\n;|&"']*(?:''' + _SHELL_DQ + "|" + _SHELL_SQ + ")"
    r'''|"(?:[^"\\`$]|\\.|[$](?![(]))*(?:`|[$][(])(?:[^"\\]|\\.)*")'''
    "|" + _SHELL_DQ + "|" + _SHELL_SQ + r"|(?<![^[:space:];])#[^\n]*"
)
#: `timeout 60 pdw sql ...`, `for t in a b; do pdw columns $t`, `TZ=UTC pdw ...`:
#: pdw is the command run, behind a wrapper, a shell keyword or an assignment.
#: The wrapper goes, so pdw stands where a command does. Read on the raw JSON
#: input too, where a newline and a quote are still escaped.
_WRAPPER_VALUE = r"""(?:\\"[^"]*"|""" + _SHELL_DQ + "|" + _SHELL_SQ + r""")"""
_WRAPPER_WORD = (
    r"(?:(?:/usr)?(?:/bin/)?(?:timeout|time|env|nohup|nice|xargs|exec|do|then|else|if|while|until)|!"
    r"|[A-Za-z_][A-Za-z0-9_]*=(?:" + _WRAPPER_VALUE + r"""|[^[:space:];|&"'()`]*))"""
)
WRAPPED_CALL_RE = (
    r"""(^|["'`;|&({\n]|\\n)[[:space:]]*""" + _WRAPPER_WORD
    + r"(?:[[:space:]]+(?:" + _WRAPPER_WORD + "|" + _WRAPPER_VALUE
    + r"""|-[^[:space:];|&"'()`]*|[0-9.]+[smhd]?|[A-Z]+|[{][}]))*[[:space:]]+(?=pdw(?:[[:space:];|&)<>"\\]|$))"""
)
#: `--help` / `-h` anywhere in a pdw command: the CLI prints help and reads nothing.
HELP_CALL_RE = r"(?<![A-Za-z0-9_./-])pdw[[:space:]](?:[^\n;|&]*[[:space:]])?(?:--help|-help|-h)(?![A-Za-z0-9_-])"
#: `select 1`, `SELECT now(), 'x' AS label;`: numbers, strings and clock calls,
#: each with an optional alias. No relation, column or other function, so the
#: statement read nothing in the warehouse.
_CONSTANT = (
    r"(?:[0-9.]+|true|(?:now|version|clock_timestamp|current_database)[(][)]|current_timestamp|current_date{string})"
    r"(?:::[a-z]+)?(?:[[:space:]]+(?:as[[:space:]]+)?[a-z_][a-z0-9_]*)?"
)


def _constant_select(string: str = "") -> str:
    """A constant SELECT; ``string`` is how its quoting lets a literal be written."""
    item = _CONSTANT.replace("{string}", "|" + string if string else "")
    return (
        "[[:space:]]*select[[:space:]]+" + item
        + "(?:[[:space:]]*,[[:space:]]*" + item + ")*[[:space:]]*;?[[:space:]]*"
    )


CONSTANT_STATEMENT_RE = "^" + _constant_select("'[^']*'") + "$"

#: The pdw CLI's real subcommands, split by whether they are a question. The
#: lists live in pdw_cli_commands, which a test pins to the Go dispatcher.
#: `readme` is the agent guide: reading the manual is neither a question nor a
#: wrong first move, so it is admin like setup. The version flag spellings run
#: `pdw version` (they were 302 of the 623 "invented" calls before 2026-09-09).
PDW_READ_SUBCOMMANDS = PDW_CLI_READ_SUBCOMMANDS
PDW_ADMIN_SUBCOMMANDS = PDW_CLI_ADMIN_SUBCOMMANDS + PDW_CLI_FLAG_SPELLINGS

#: `pdw` as the invoked binary rather than the three letters. A command position
#: is the start of the string (which in a tool's JSON is right after
#: `"command":"`), a shell separator, or a JSON/quote boundary; a space is
#: deliberately NOT one, which is what excludes "Read pdw skill",
#: "--stanza=pdw info" and "which pdw hcb".
#: A real newline (a shell separator) and the two characters a JSON-encoded
#: command carries in its place are both command boundaries.
_BOUNDARY = '(^|["`;|&(' + chr(10) + ']|' + chr(92) + chr(92) + "n)"
_CLI_BEFORE = _BOUNDARY + '[[:space:]]*(sudo[[:space:]]+)?pdw[[:space:]]+'
#: The subcommand must end at a token boundary. Not just whitespace: a command
#: inside a shell quote ends at `'`, and inside JSON at `\\`, so a
#: whitespace-only boundary read `command -v pdw && pdw schema'` as an unknown
#: subcommand and reported it invented.
_CLI_AFTER = '([^A-Za-z0-9_-]|$)'


def _cli_re(alternation: str) -> str:
    return _CLI_BEFORE + "(" + alternation + ")" + _CLI_AFTER


#: A command-position `pdw` whose subcommand is not one the CLI has. This is the
#: `unknown command` path, plus `pdw --version` (the flag form that fails) and
#: the fenced `pdw call sql|query|search|...` redirects.
_KNOWN = "|".join(PDW_READ_SUBCOMMANDS + PDW_ADMIN_SUBCOMMANDS)
#: The typed token must also START like a subcommand -- lowercase or a flag.
#: That keeps out "pdw CLI Full Disk Access" where the transcript kept no
#: parsed command to read (a truncated input, a Codex script).
CLI_INVENTED_RE = (
    _CLI_BEFORE + r"(?!(" + _KNOWN + r")" + _CLI_AFTER + r")[-a-z]"
    + "|"
    + _cli_re("call") + r"(sql|query|search|context|schema_overview|describe_table|run)" + _CLI_AFTER
)
# Unknown commands require an invocation boundary, not an arbitrary quote in
# Python/prose. Keep the broader read matcher for historical tool encodings.
_INVENTED_BOUNDARY = r'''(^|[;|&]|\n|\$\(|"?(command|cmd)"?[[:space:]]*:[[:space:]]*"|(^|[^A-Za-z0-9_])(sh|bash|zsh)[[:space:]]+-c[[:space:]]+["'])'''
CLI_INVENTED_RE = CLI_INVENTED_RE.replace(_BOUNDARY, _INVENTED_BOUNDARY)
CLI_SEARCH_RE = _cli_re("search")
CLI_SQL_RE = _cli_re("sql")
CLI_SCHEMA_RE = _cli_re("schema|columns")
#: `list` and `describe` are connection discovery or help (below), not reads.
CLI_OTHER_READ_RE = _cli_re("context|call")
CLI_PRINTS_HITS_RE = _cli_re("search|context")
#: `pdw call <connection>__<tool>`: a question to ANOTHER system (the Hack Club
#: warehouse, Airtable, Orchard, ...) reached through PDW's MCP proxy. 316 of
#: the fortnight's calls to 2026-09-30 were Hack Club warehouse queries, and
#: counting them as PDW reads made sessions about other systems read as
#: sessions that failed to start at the timeline.
CLI_CONNECTION_RE = _CLI_BEFORE + r"call[[:space:]]+[A-Za-z0-9_-]+__[A-Za-z0-9_]"
#: The MCP spellings of the same: connection_call/connections, and the flat
#: `<pdw>__<connection>__<tool>` names older clients still list.
MCP_CONNECTION_TOOL_RE = r"personal_data_warehouse__(connection_call|connections)$|personal_data_warehouse__[A-Za-z0-9_]+__"
CLI_ADMIN_RE = _cli_re("|".join(PDW_ADMIN_SUBCOMMANDS))
#: Tool discovery for another system: `pdw list` is the CLI spelling of the MCP
#: `connections` tool (already a connection call), and `pdw describe
#: <connection>__<tool>` reads that system's tool schema. An agent checking
#: `file_share__create_upload_url` or `skills__skill_edit` arguments is not
#: starting a warehouse question anywhere.
CLI_CONNECTION_DISCOVERY_RE = (
    _cli_re("list")
    + "|" + _CLI_BEFORE + r"describe[[:space:]]+[A-Za-z0-9_-]+__[A-Za-z0-9_]"
)
#: Calls that write or read help, not ask: `pdw describe <pdw tool>`,
#: `pdw call --help` and `propose_mutation_help` (argument help, like
#: `pdw readme`), and the WRITE tools -- reviewed writes, notify, the CLI
#: bootstrap and Feed writes. Like an uploader run, they say nothing about where
#: a question starts, so they are admin calls outside the denominator. Reads
#: stay reads: `get_mutation` and the Feed reads (list, get, history, stats,
#: events) are other_read, so a session that opens on one does not count as
#: search-first.
_ACTION_TOOLS = (
    "propose_mutation|propose_mutation_help|withdraw_mutation|record_browser_change|notify|cli_authorize"
    "|feed_(push|update|remove|restore|rank|save)"
)
CLI_NON_QUESTION_RE = (
    _CLI_BEFORE + r"describe[[:space:]]"
    + "|" + _CLI_BEFORE + r"call[[:space:]]+(-h|--help)" + _CLI_AFTER
    + "|" + _CLI_BEFORE + r"call[[:space:]]+(" + _ACTION_TOOLS + ")" + _CLI_AFTER
)
MCP_NON_QUESTION_TOOL_RE = r"(__|[.])(readme|" + _ACTION_TOOLS + r")$"
#: `pdw feed` is an admin subcommand (its writes), but its reads are reads.
CLI_FEED_READ_RE = _CLI_BEFORE + r"feed[[:space:]]+(list|get|history|stats|events)" + _CLI_AFTER
#: SQL that starts at the timeline. C3's first sentence is "the search tool or
#: `timeline.events` in SQL first": a `pdw sql` / MCP `query` over the event
#: stream or its search functions is a timeline start, and counts with search
#: in `first_search` (the view's "search-first" share is the timeline-first
#: share). SQL that never names the timeline schema still counts as `first_sql`.
TIMELINE_SQL_RE = r"(^|[^A-Za-z0-9_])timeline[.](events|search_text|search_text_exact)([^A-Za-z0-9_]|$)"
#: SQL whose question is an aggregate: an aggregate function called (``count(``,
#: ``sum (``; not ``t.count`` or ``discount_total``) or a GROUP BY. start-here's
#: rule is "search first; SQL for aggregates, joins, drill-down", so a session
#: whose first need is one of these did not miss a search. Matched
#: case-insensitively against the call's command text, like TIMELINE_SQL_RE.
AGGREGATE_SQL_RE = (
    r"(^|[^A-Za-z0-9_.])(count|sum|avg|min|max|percentile_cont|percentile_disc|stddev|stddev_pop"
    r"|stddev_samp|variance|var_pop|var_samp|bool_and|bool_or|mode)[[:space:]]*[(]"
    r"|(^|[^A-Za-z0-9_])group[[:space:]]+by([^A-Za-z0-9_]|$)"
)
#: The statement a call's first ``pdw sql`` ran: its first quoted argument
#: after the flags (``-q``/``--question`` and ``--output`` take a value). A
#: shell call often holds more than its SQL -- a second ``pdw sql``, a Python
#: one-liner, an ``intelligence`` command -- and matching AGGREGATE_SQL_RE
#: against all of it counted lookups as aggregates on the 2026-12-02
#: production sample.
_SQL_FLAG = (
    r"[[:space:]]+(?:(?:-q|--question|-o|--output)(?:=|[[:space:]]+)(?:" + _SHELL_DQ + "|" + _SHELL_SQ
    + r"""|[^[:space:]"']+)|--(?!question|output)[a-z][-a-z]*)"""
)
CLI_SQL_STATEMENT_RE = r"pdw[[:space:]]+sql(?:" + _SQL_FLAG + r")*[[:space:]]+(" + _SHELL_DQ + "|" + _SHELL_SQ + ")"
#: A constant probe as a whole CLI call; removed before the call is read.
CONSTANT_PROBE_RE = (
    r"pdw[[:space:]]+sql(?:" + _SQL_FLAG + r")*[[:space:]]+(?:"
    + '"' + _constant_select("""'[^'"]*'""") + '"'
    # One shell inside another: ssh host 'zsh -lc "pdw sql \\"select 1\\""'.
    + r'|\\"' + _constant_select() + r'\\"'
    + "|'" + _constant_select() + "')"
)
#: That statement as a SQL expression over a call's ``inp``: the MCP ``query``
#: tool's ``sql`` (or first ``queries`` entry, never its ``question``), the CLI
#: statement above, and failing both (a heredoc, ``"$SQL"``) the text from the
#: first ``pdw sql`` on.
FIRST_SQL_STATEMENT_EXPR = (
    "CASE WHEN is_mcp AND pg_input_is_valid(inp, 'jsonb') THEN coalesce(inp::jsonb->>'sql', "
    "inp::jsonb#>>'{queries,0,sql}', inp) WHEN is_mcp THEN inp "
    "ELSE coalesce((regexp_match(inp, '{cli_sql_statement}'))[1], "
    "substring(inp from 'pdw[[:space:]]+sql.*'), inp) END"
)
#: An MCP ``query`` whose one statement is a constant probe.
CONSTANT_QUERY_EXPR = (
    "({first_sql_statement}) ~* '{constant_statement}' AND CASE WHEN pg_input_is_valid(inp, 'jsonb')"
    " THEN inp::jsonb#>'{queries,1}' IS NULL ELSE false END"
)
#: Why a graded session did not search first, by its first question after any
#: schema/columns read. One reason per session, so they add up to the misses in
#: search_first_rate. ``pdw_state`` is SQL over PDW's own state and nothing
#: else: ops.* and marts_ops.*, which the timeline does not hold.
NO_SEARCH_REASONS = (
    "no_search_schema_then_timeline", "no_search_schema_only", "no_search_pdw_state",
    "no_search_other_sql", "no_search_other_read", "no_search_invented",
)
STATE_RELATION_RE = r"(^|[^A-Za-z0-9_.])(marts_)?ops[.][a-z_]"
DATA_RELATION_RE = (
    r"(^|[^A-Za-z0-9_.])((base|derived)_[a-z0-9_]+|marts_(?!ops[.])[a-z0-9_]+"
    r"|timeline|information_schema|pg_catalog|private|internal)[.][a-z_]"
)
#: Judged on the first statement; on the whole call when that names no relation
#: (`cat > q.sql <<E ... E; pdw sql --file q.sql`).
READS_ONLY_STATE_EXPR = (
    "CASE WHEN ({first_sql_statement}) ~* '{state_relation}|{data_relation}'"
    " THEN ({first_sql_statement}) !~* '{data_relation}'"
    " ELSE inp ~* '{state_relation}' AND inp !~* '{data_relation}' END"
)
_NO_SEARCH_COUNTS = "\n".join(
    f"         count(*) FILTER (WHERE NOT sch.scheduled AND p.aggregate_first = 0"
    f" AND p.no_search_reason = '{name.removeprefix('no_search_')}') AS {name},"
    for name in NO_SEARCH_REASONS
)
#: Modern Codex writes a command and its whole output in one item_completed
#: row. Only the command is the call: matching the raw row also matched text
#: the command PRINTED -- `cat`-ing a skill or `pdw readme` puts `pdw sql` and
#: `pdw search` at line starts -- and every agent message and reasoning item
#: that named a command in backticks. None of those ran anything.
CODEX_COMMAND_RE = (
    r'"command":[[:space:]]*('
    r'\[[[:space:]]*"(?:[^"\\]|\\.)*"(?:[[:space:]]*,[[:space:]]*"(?:[^"\\]|\\.)*")*[[:space:]]*\]'
    r'|"(?:[^"\\]|\\.)*")'
)
#: Any real invocation at all -- what makes a session a PDW session.
CLI_INVOKED_RE = _CLI_BEFORE
#: `pdw` with no subcommand prints the guide, as `pdw readme` does: alone, or up
#: to a pipe, a redirect, a separator or the end of its line. It is read as
#: `pdw readme`, so a command on the next line is not taken for its subcommand.
#: After a quote or a bracket, or with a single `|` before it, the same letters
#: are as likely a pattern sent to a remote grep ("a|pdw|b"), so there a pipe
#: needs its space and a bracket its `$`.
_BARE_CALL = "[[:space:]]*(?:sudo[[:space:]]+)?pdw"
BARE_CALL_RE = (
    r"((?:^|[;&\n]|[|][|]|\\n)" + _BARE_CALL + r"(?=[ \t\r]*(?:$|[\n;|&)<>]|[0-9]+[<>]))"
    r'|["`({]' + _BARE_CALL + r"(?=[ \t\r]*(?:$|[\n;])|[ \t]+(?:[|&<>]|[0-9]+[<>]))"
    r"|[$][(]" + _BARE_CALL + r"(?=[ \t]*[)]))"
)
#: The same on the raw JSON input, where a quote or an escaped newline ends it.
BARE_CALL_RAW_RE = _BOUNDARY + _BARE_CALL + r"""(?:["\\;|&)<>]|$)"""


@dataclass(frozen=True)
class AgentUsageSnapshot:
    """One source's PDW usage over the window (``all`` is every source)."""

    source: str
    window_days: int
    sessions: int
    pdw_sessions: int
    #: PDW sessions a schedule started (``agent_schedule_run_sql``) and the
    #: helpers a run started in its own worktree. They count in pdw_sessions
    #: and the SQL-error rate, but not in the first_* counts: a sweep opens at
    #: the mart it watches by design.
    scheduled_sessions: int
    #: Graded sessions whose first question -- after any schema/columns read,
    #: the step the guide teaches -- was aggregate SQL off the timeline
    #: (``AGGREGATE_SQL_RE``). start-here sends a count, sum or GROUP BY to SQL
    #: first, so they leave search_first_rate's denominator (Zach
    #: 2026-12-02); right_start_rate still grades them.
    aggregate_first: int
    first_search: int
    first_schema: int
    first_sql: int
    first_invented: int
    #: The graded sessions, aggregates apart, that did not search first, by
    #: reason (NO_SEARCH_REASONS). They add up to the misses in search_first_rate.
    no_search_schema_then_timeline: int
    no_search_schema_only: int
    no_search_pdw_state: int
    no_search_other_sql: int
    no_search_other_read: int
    no_search_invented: int
    search_calls: int
    search_with_priority: int
    search_attention_only: int
    search_including_lower_tiers: int
    search_noop_priority: int
    search_invalid_or_failed_priority: int
    bulk_hints_shown: int
    bulk_hint_scoped_retries: int
    bulk_hint_improved_retries: int
    sql_calls: int
    sql_base_only: int
    sql_error_sessions: int
    #: Sessions given rows for a statement the server corrected and said so.
    sql_corrected_sessions: int
    sql_timeouts: int
    invented_calls: int
    admin_calls: int
    connection_calls: int
    newest_session_at: datetime | None


@dataclass(frozen=True)
class AgentUsageDay:
    """One source's PDW sessions that started on one UTC day."""

    day: date
    source: str
    pdw_sessions: int
    scheduled_sessions: int
    aggregate_first: int
    first_search: int
    first_schema: int
    first_sql: int
    first_invented: int
    no_search_schema_then_timeline: int
    no_search_schema_only: int
    no_search_pdw_state: int
    no_search_other_sql: int
    no_search_other_read: int
    no_search_invented: int
    sql_calls: int
    sql_error_sessions: int
    sql_corrected_sessions: int
    sql_timeouts: int
    invented_calls: int


@dataclass(frozen=True)
class SearchCallObservation:
    """The effective outcome of one search call, not merely its syntax."""

    source: str
    session_id: str
    seq: int
    occurred_at: datetime | None
    query: str
    explicit_filter: bool
    priorities: tuple[str, ...]
    success: bool
    returned_priority_counts: dict[str, int]
    bulk_hint_shown: bool

    @property
    def valid_filter(self) -> bool:
        return all(priority in _ACCEPTED_PRIORITIES for priority in self.priorities)

    @property
    def noop_filter(self) -> bool:
        """An explicitly empty or all-five scope that does not narrow real tiers."""
        if not self.explicit_filter or not self.valid_filter:
            return False
        return not self.priorities or set(_REAL_PRIORITY_TIERS) <= set(self.priorities)

    @property
    def effective_filter(self) -> bool:
        return (
            self.explicit_filter
            and self.success
            and self.valid_filter
            and bool(self.priorities)
            and not self.noop_filter
        )

    @property
    def attention_only(self) -> bool:
        return self.effective_filter and set(self.priorities) <= set(_ATTENTION_PRIORITY_TIERS)

    @property
    def includes_lower_tiers(self) -> bool:
        return self.effective_filter and bool(set(self.priorities) & set(_LOWER_PRIORITY_TIERS))

    @property
    def invalid_or_failed_filter(self) -> bool:
        return self.explicit_filter and (not self.valid_filter or not self.success)

    @property
    def lower_tier_share(self) -> float | None:
        total = sum(self.returned_priority_counts.values())
        if total <= 0:
            return None
        lower = sum(
            self.returned_priority_counts.get(name, 0) for name in _LOWER_PRIORITY_TIERS
        )
        return lower / total


@dataclass(frozen=True)
class SearchUsageMetrics:
    search_calls: int = 0
    search_with_priority: int = 0
    search_attention_only: int = 0
    search_including_lower_tiers: int = 0
    search_noop_priority: int = 0
    search_invalid_or_failed_priority: int = 0
    bulk_hints_shown: int = 0
    bulk_hint_scoped_retries: int = 0
    bulk_hint_improved_retries: int = 0


_CLI_PRIORITY_RE = re.compile(
    r"--priorit(?:y|ies)(?:=|\s+)(?:\"([^\"]*)\"|'([^']*)'|([^\s\"';&|]+))",
    re.IGNORECASE,
)
_CLI_SEARCH_QUERY_RE = re.compile(r'^Search:\s*["\'](.*?)["\']\s*[—-]', re.MULTILINE)
_CLI_PRIORITY_COUNTS_RE = re.compile(r"^Returned priorities:\s*(.*)$", re.MULTILINE)


def _walk_json(value: Any, *, depth: int = 0):
    """Yield nested JSON containers, decoding text envelopes along the way."""
    if depth > 8:
        return
    if isinstance(value, str):
        stripped = value.strip()
        if stripped and stripped[0] in "[{\"":
            try:
                decoded = json.loads(stripped)
            except (json.JSONDecodeError, TypeError):
                return
            if decoded != value:
                yield from _walk_json(decoded, depth=depth + 1)
        return
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _walk_json(child, depth=depth + 1)
    elif isinstance(value, list):
        yield value
        for child in value:
            yield from _walk_json(child, depth=depth + 1)


def _nested_strings(value: Any) -> list[str]:
    strings: list[str] = []
    if isinstance(value, str):
        strings.append(value)
        stripped = value.strip()
        if stripped and stripped[0] in "[{\"":
            try:
                decoded = json.loads(stripped)
            except (json.JSONDecodeError, TypeError):
                return strings
            if decoded != value:
                strings.extend(_nested_strings(decoded))
    elif isinstance(value, dict):
        for child in value.values():
            strings.extend(_nested_strings(child))
    elif isinstance(value, list):
        for child in value:
            strings.extend(_nested_strings(child))
    return strings


def _as_priorities(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    values = value if isinstance(value, list) else str(value).split(",")
    return tuple(str(item).strip().lower() for item in values if str(item).strip())


def _input_scope(raw: str, *, is_mcp: bool) -> tuple[bool, tuple[str, ...]]:
    if is_mcp:
        for value in _walk_json(raw):
            if isinstance(value, dict) and "priorities" in value:
                return True, _as_priorities(value.get("priorities"))
        return False, ()

    command_texts: list[str] = []
    for value in _walk_json(raw):
        if not isinstance(value, dict):
            continue
        for key in ("command", "cmd", "CommandLine"):
            if isinstance(value.get(key), str):
                command_texts.append(value[key])
    if not command_texts:
        command_texts = [raw]
    selected: list[str] = []
    explicit = False
    for command in command_texts:
        if not re.search(r"(?:^|[\"`;|&(\n])\s*pdw\s+search(?:\s|$)", command):
            continue
        for match in _CLI_PRIORITY_RE.finditer(command):
            explicit = True
            value = next((group for group in match.groups() if group is not None), "")
            selected.extend(_as_priorities(value))
        if explicit:
            break
    return explicit, tuple(selected)


def _response_dict(raw: str) -> dict[str, Any] | None:
    candidates: list[dict[str, Any]] = []
    for value in _walk_json(raw):
        if not isinstance(value, dict):
            continue
        if "priority_scope" in value or "returned_priority_counts" in value:
            return value
        if "query" in value and ("rows" in value or "total_rows" in value or "error" in value):
            candidates.append(value)
    return candidates[0] if candidates else None


def _response_counts(response: dict[str, Any] | None, text: str) -> dict[str, int]:
    if response is not None and isinstance(response.get("returned_priority_counts"), dict):
        return {
            str(name): int(count)
            for name, count in response["returned_priority_counts"].items()
            if isinstance(count, (int, float))
        }
    if response is not None and isinstance(response.get("rows"), list):
        counts: dict[str, int] = {}
        for row in response["rows"]:
            if isinstance(row, dict) and row.get("priority"):
                priority = str(row["priority"])
                counts[priority] = counts.get(priority, 0) + 1
        if counts:
            return counts
    match = _CLI_PRIORITY_COUNTS_RE.search(text)
    if not match:
        return {}
    counts = {}
    for name, count in re.findall(r"([A-Za-z_]+)\s*=\s*(\d+)", match.group(1)):
        counts[name.lower()] = int(count)
    return counts


def parse_search_call(row: dict[str, Any]) -> SearchCallObservation:
    """Parse request and result into the effective search-scope outcome."""
    raw_input = str(row.get("inp") or "")
    raw_result = str(row.get("result") or "")
    explicit, priorities = _input_scope(raw_input, is_mcp=bool(row.get("is_mcp")))
    response = _response_dict(raw_result)
    text = "\n".join(_nested_strings(raw_result))

    failed_envelope = any(
        isinstance(value, dict) and value.get("isError") is True
        for value in _walk_json(raw_result)
    )
    if response is not None:
        scope = str(response.get("priority_scope") or "")
        reported_priorities = _as_priorities(response.get("selected_priorities"))
        if not explicit and scope in {"selected", "invalid"}:
            explicit = True
            priorities = reported_priorities
        success = not failed_envelope and not response.get("error") and scope != "invalid"
        # New responses echo the scope that actually ran. When present, make
        # it part of success rather than crediting a syntactically scoped call
        # whose result quietly came from another scope. Older responses had no
        # echo and retain their historical success detection.
        if scope:
            if explicit and priorities:
                success = (
                    success
                    and scope == "selected"
                    and reported_priorities == priorities
                )
            elif explicit:
                success = success and scope == "all" and not reported_priorities
            else:
                success = success and scope == "all" and not reported_priorities
        query = str(response.get("query") or "").strip()
        codes = response.get("hint_codes")
        bulk_hint = isinstance(codes, list) and "consider_attention_scope" in codes
    else:
        # Older CLI results predate the explicit Scope line but the Search
        # header was already emitted only after a successful API response.
        # A result with no header AND no failure signal is one the agent
        # piped through grep/head/cut (or one this collector could not pair
        # with its call at all): it is unknown, not a failed filter. Counting
        # it as failed put 29% of a fortnight's searches in
        # search_invalid_or_failed_priority.
        header = bool(re.search(r"^Search:", text, re.MULTILINE))
        failed_cli = bool(re.search(r"^pdw search: |unknown flag|unknown priority|SQLSTATE|statement timeout", text, re.MULTILINE))
        success = header or (not failed_cli and not failed_envelope and bool(text.strip()) and not explicit)
        if not header and not failed_cli and not failed_envelope and explicit:
            # Scoped call whose echo we cannot read: credit the filter as
            # applied rather than as failed; the scope line was stripped, not
            # rejected.
            success = True
        query_match = _CLI_SEARCH_QUERY_RE.search(text)
        query = query_match.group(1).strip() if query_match else ""
        bulk_hint = False
    lowered = text.lower()
    bulk_hint = bulk_hint or "consider_attention_scope" in lowered or (
        "most of these hits" in lowered and "noise/background" in lowered
    )
    return SearchCallObservation(
        source=str(row.get("source") or ""),
        session_id=str(row.get("session_id") or ""),
        seq=int(row.get("seq") or 0),
        occurred_at=row.get("occurred_at"),
        query=query,
        explicit_filter=explicit,
        priorities=priorities,
        success=success,
        returned_priority_counts=_response_counts(response, text),
        bulk_hint_shown=bulk_hint,
    )


def analyze_search_calls(rows: list[dict[str, Any]]) -> SearchUsageMetrics:
    observations = [parse_search_call(row) for row in rows]
    hints = sum(observation.bulk_hint_shown for observation in observations)
    retries = 0
    improved = 0
    by_session: dict[tuple[str, str], list[SearchCallObservation]] = {}
    for observation in observations:
        by_session.setdefault((observation.source, observation.session_id), []).append(observation)
    for calls in by_session.values():
        calls.sort(key=lambda call: call.seq)
        for before, after in zip(calls, calls[1:], strict=False):
            if not before.bulk_hint_shown or not after.effective_filter:
                continue
            if before.query and after.query and before.query.casefold() != after.query.casefold():
                continue
            retries += 1
            old_share = before.lower_tier_share
            new_share = after.lower_tier_share
            if old_share is not None and new_share is not None and new_share < old_share:
                improved += 1
    return SearchUsageMetrics(
        search_calls=len(observations),
        search_with_priority=sum(observation.effective_filter for observation in observations),
        search_attention_only=sum(observation.attention_only for observation in observations),
        search_including_lower_tiers=sum(
            observation.includes_lower_tiers for observation in observations
        ),
        search_noop_priority=sum(observation.noop_filter for observation in observations),
        search_invalid_or_failed_priority=sum(
            observation.invalid_or_failed_filter for observation in observations
        ),
        bulk_hints_shown=hints,
        bulk_hint_scoped_retries=retries,
        bulk_hint_improved_retries=improved,
    )


_AGENT_USAGE_CALLS_CTE = """
WITH ev AS (
  SELECT source, session_id, seq, occurred_at, subtype, event_type, tool_name, turn_id,
         CASE WHEN source = 'codex' AND subtype = 'item_completed'
              THEN coalesce('{"command":' || substring(raw_json from '{codex_command}') || '}', '')
              ELSE tool_input_json END AS inp0,
         CASE WHEN source = 'codex' THEN raw_json ELSE tool_result_json END AS res0
  FROM @ai_conversation_events
  WHERE occurred_at >= now() - make_interval(days => %(days)s)
),
sessions AS (
  SELECT source, session_id, max(occurred_at) AS newest FROM ev GROUP BY source, session_id
),
-- A result answers a call by id when the transcript carries one (Claude
-- Code's tool_use id is on both rows since 2026-09-22). Adjacency is the
-- fallback: with parallel tool calls the result of call N is not the next
-- row, and pairing by lead() alone lost the result of a quarter of pdw search
-- calls and nearly every proxied MCP call in the fortnight measured.
results_by_id AS (
  SELECT source, session_id, turn_id, min(res0) AS res
  FROM ev
  WHERE subtype = 'tool_result' AND turn_id <> '' AND res0 <> ''
  GROUP BY source, session_id, turn_id
),
ev2 AS (
  SELECT e.*,
         r.res AS id_res,
         lead(e.res0) OVER (PARTITION BY e.source, e.session_id ORDER BY e.seq) AS next_res,
         lead(e.subtype) OVER (PARTITION BY e.source, e.session_id ORDER BY e.seq) AS next_subtype,
         lead(e.event_type) OVER (PARTITION BY e.source, e.session_id ORDER BY e.seq) AS next_event_type,
         lead(e.subtype, 2) OVER (PARTITION BY e.source, e.session_id ORDER BY e.seq) AS next2_subtype
  FROM ev e
  LEFT JOIN results_by_id r
    ON r.source = e.source AND r.session_id = e.session_id
   AND e.turn_id <> '' AND r.turn_id = e.turn_id AND e.subtype <> 'tool_result'
),
calls_raw AS (
  SELECT source, session_id, seq, occurred_at, tool_name, inp0 AS inp,
         CASE WHEN source = 'codex' AND subtype = 'item_completed' THEN res0
              ELSE coalesce(NULLIF(id_res, ''), NULLIF(next_res, ''), res0) END AS result,
         (tool_name ILIKE '%%personal_data_warehouse%%') AS is_mcp
  FROM ev2
  WHERE (
       tool_name ILIKE '%%personal_data_warehouse%%'
       OR (tool_name IN ('Bash', 'bash', 'shell', 'exec_command', 'container.exec', 'exec', 'run_command')
           AND (inp0 ~ '{invoked}' OR (inp0 LIKE '%%pdw%%' AND inp0 ~ '{bare_call_raw}|{wrapped_call}')))
       OR (source = 'codex' AND (inp0 ~ '{invoked}' OR (inp0 LIKE '%%pdw%%' AND inp0 ~ '{bare_call_raw}|{wrapped_call}')))
  )
    -- Modern Codex repeats the command beside aggregated_output in the
    -- item_completed row. Count that self-contained row, not both it and the
    -- preceding custom `exec` call, regardless of which candidate branch the
    -- latter matched. Older transcripts retain the id/lead()-based pairing.
    -- Codex writes a token_usage_record between a code-mode wrapper and its
    -- first command's item_completed; it is bookkeeping, not a result, so the
    -- wrapper is still the duplicate. Left in, a wrapper whose commands come
    -- from an array (`"commands": []`) read as an other_read opener, and
    -- Codex read 0 first-SQL sessions until 2026-11-29.
    -- coalesce: a session's last row has no lead(), and NOT (... NULL) would
    -- silently drop a final call instead of keeping it.
    AND NOT (
      source = 'codex' AND subtype = 'tool_use' AND tool_name = 'exec'
      AND (coalesce(next_subtype, '') = 'item_completed'
           OR (coalesce(next_event_type, '') = 'token_usage_record'
               AND coalesce(next2_subtype, '') = 'item_completed'))
    )
),
calls AS (
  SELECT source, session_id, seq, occurred_at, tool_name,
    -- The command text: a Codex script's extracted `cmd` literals (its
    -- script when it has none), Argon's run_command CommandLine(s), or a
    -- shell tool's command.
    CASE WHEN pg_input_is_valid(inp, 'jsonb') THEN coalesce(
      CASE WHEN jsonb_typeof(inp::jsonb->'commands') = 'array' THEN
        (SELECT string_agg(cmd, chr(10)) FROM jsonb_array_elements_text(inp::jsonb->'commands') AS cmd) END,
      -- A batch with no CommandLine (a sub-agent spawn, a file write) ran
      -- no command: '' rather than falling through to the raw input.
      CASE WHEN jsonb_typeof(inp::jsonb->'tool_calls') = 'array' THEN
        coalesce((SELECT string_agg(cmd #>> '{}', chr(10))
         FROM jsonb_path_query(inp::jsonb, '$.tool_calls[*].args.CommandLine') AS cmd), '') END,
      CASE WHEN jsonb_typeof(inp::jsonb->'command') = 'array' AND inp::jsonb->'command'->>1 ~ '^-[a-z]*c$'
        THEN inp::jsonb->'command'->>2 END,
      inp::jsonb->>'command', inp::jsonb->>'cmd', inp::jsonb->>'CommandLine', inp::jsonb->>'input', inp)
      ELSE inp END AS inp, is_mcp,
    -- Whether that is a shell's text, so its quotes are the shell's. A Codex
    -- script with no literal command, or an input cut short, is not.
    NOT is_mcp AND CASE WHEN pg_input_is_valid(inp, 'jsonb') THEN
      jsonb_typeof(inp::jsonb) = 'object' AND (inp::jsonb->'commands'->0 IS NOT NULL
        OR inp::jsonb ?| ARRAY['tool_calls','command','cmd','CommandLine'])
      ELSE false END AS is_shell,
    -- The call's own output. Modern Codex nests it at
    -- payload.item.aggregated_output and Argon writes {"content": "<text>"};
    -- anything left as raw JSON loses its error line to the quoted-cell
    -- stripper in the SQL-error predicate, which is why both providers read 0
    -- SQL-error sessions until 2026-11-29.
    CASE WHEN NOT is_mcp AND pg_input_is_valid(result, 'jsonb') THEN
      coalesce(result::jsonb #>> '{payload,item,aggregated_output}',
               result::jsonb #>> '{item,aggregated_output}',
               result::jsonb ->> 'aggregated_output', result::jsonb ->> 'output',
               result::jsonb #>> '{content,0,content}', result::jsonb #>> '{content,0,text}',
               CASE WHEN jsonb_typeof(result::jsonb->'content') = 'string' THEN result::jsonb->>'content' END,
               result)
      ELSE result END AS result
  FROM calls_raw
),
-- What the call ran. `inp` is the call without its constant probes, SQL and
-- quoted words included; `typed` also drops the heredocs, quoted text and
-- comments, which name commands without running them; `ran` drops tool help.
asked AS (
  SELECT source, session_id, seq, occurred_at, tool_name, is_mcp, is_shell, result,
         CASE WHEN is_shell THEN regexp_replace(inp, '{constant_probe}', 'pdw version', 'gi') ELSE inp END AS inp
  FROM calls
),
typed AS (
  SELECT asked.*,
         regexp_replace(CASE WHEN is_mcp THEN ''
              WHEN is_shell THEN regexp_replace(regexp_replace(regexp_replace(regexp_replace(
                  inp, '{shell_heredoc}', '\\1< <', 'g'), '{heredoc}', '\\2' || chr(10), 'g'),
                  '{wrapped_call}', '\\1; ', 'g'), '{quoted_text}', '\\1_', 'g')
              ELSE regexp_replace(inp, '{heredoc}', '\\2' || chr(10), 'g') END,
              '{bare_call}', '\\1 readme', 'g') AS typed
  FROM asked
),
ran AS (
  SELECT typed.*, regexp_replace(typed, '{help_call}', 'pdw help', 'g') AS ran FROM typed
),
classified AS (
  SELECT source, session_id, seq, occurred_at, tool_name, inp, result, is_mcp, typed, ran,
    -- A command the CLI does not have, its --help included: a stumble,
    -- counted in invented_calls whatever else the call did.
    NOT is_mcp AND typed ~ '{invented}' AS guessed,
    CASE
      WHEN NOT is_mcp AND ran ~ '{invented}' THEN 'invented'
      WHEN (is_mcp AND tool_name ~* '{mcp_connection}')
        OR (NOT is_mcp AND ran ~ '{connection}') THEN 'connection'
      WHEN is_mcp AND tool_name ~* '(__|[.])query$' AND {constant_query} THEN 'admin'
      WHEN tool_name ~* '(__|[.])run$'
        OR (NOT is_mcp AND ran ~ '{script}') THEN 'run'
      WHEN tool_name ILIKE '%%__search' OR tool_name ILIKE '%%.search'
        OR (NOT is_mcp AND ran ~ '{search}') THEN 'search'
      WHEN tool_name ILIKE '%%__query' OR tool_name ILIKE '%%.query'
        OR (NOT is_mcp AND ran ~ '{sql}') THEN 'sql'
      WHEN tool_name ILIKE '%%schema_overview' OR tool_name ILIKE '%%describe_table'
        OR (NOT is_mcp AND ran ~ '{schema}') THEN 'schema'
      WHEN NOT is_mcp AND ran ~ '{connection_discovery}' THEN 'connection'
      WHEN NOT is_mcp AND ran ~ '{feed_read}' THEN 'other_read'
      WHEN (is_mcp AND tool_name ~* '{mcp_non_question}')
        OR (NOT is_mcp AND (ran ~ '{admin}' OR ran ~ '{non_question}')) THEN 'admin'
      -- Every remaining MCP tool (get_object, context) and `pdw context|call`
      -- is a warehouse read that is not one of the three named entry points.
      ELSE 'other_read'
    END AS kind
  FROM ran
  -- The candidate filter above matched the whole tool input; a shell call
  -- is a PDW call only when its command invokes pdw. A sub-agent brief or a
  -- description that names `pdw sql` on a line of its own invokes nothing;
  -- on 2026-12-02 most other_read openers were Argon batches of that shape.
  WHERE is_mcp OR ran ~ '{invoked}'
),
script_calls AS (
  SELECT c.*, r.operations_json, r.outcome,
         r.run_id AS script_run_id
  FROM classified c
  JOIN @script_runs r ON r.run_id =
    (regexp_match(replace(c.result, chr(92), ''), '"run_id"[[:space:]]*:[[:space:]]*"([0-9a-f]{32})"'))[1]
  WHERE c.kind = 'run'
),
pdw AS (
  SELECT source, session_id, seq::numeric, occurred_at, tool_name, inp, result, is_mcp, typed, guessed, kind
  FROM classified WHERE kind <> 'run'
  UNION ALL
  -- The outer run is composition, not an extra read. Expand only telemetry
  -- operations, never execute or parse source text to guess what a script did.
  SELECT s.source, s.session_id, s.seq + o.ordinality::numeric / 100,
         s.occurred_at, 'personal_data_warehouse__' || (o.item->>'method'),
         jsonb_build_object('priorities', coalesce(o.item->'priorities','[]'::jsonb))::text,
         CASE WHEN o.item ? 'error' THEN jsonb_build_object('isError',true,'content',jsonb_build_array(
              jsonb_build_object('text','ERROR: script operation failed (' ||
              coalesce(nullif(o.item->'error'->>'message',''),o.item->'error'->>'code') || ')')))::text
              ELSE jsonb_build_object('priority_scope', CASE WHEN jsonb_array_length(coalesce(o.item->'priorities','[]'::jsonb)) > 0 THEN 'selected' ELSE 'all' END,
                   'selected_priorities',coalesce(o.item->'priorities','[]'::jsonb),
                   'returned_priority_counts',coalesce(o.item->'returned_priority_counts','{}'::jsonb))::text END,
         true, '', false, CASE WHEN o.item->>'method' IN ('columns','schema') THEN 'schema' ELSE o.item->>'method' END
  FROM script_calls s CROSS JOIN LATERAL jsonb_array_elements(s.operations_json::jsonb) WITH ORDINALITY o(item,ordinality)
  UNION ALL
  SELECT s.source,s.session_id,s.seq + 0.99,s.occurred_at,s.tool_name,'',s.outcome,true,'',false,'script_error'
  FROM script_calls s WHERE s.outcome <> 'ok'
  UNION ALL
  SELECT c.source,c.session_id,c.seq::numeric,c.occurred_at,c.tool_name,c.inp,c.result,c.is_mcp,c.typed,c.guessed,'other_read'
  FROM classified c WHERE c.kind='run' AND NOT EXISTS (SELECT 1 FROM script_calls s WHERE s.source=c.source AND s.session_id=c.session_id AND s.seq=c.seq)
),
-- Every call that ran SQL, by what it ran rather than by `kind`: a call that
-- searches and then runs SQL is one `search`, and its SQL can still fail.
sql_ran AS (
  SELECT source, session_id, seq::numeric, occurred_at, inp, result, is_mcp, ran
  FROM classified WHERE NOT is_mcp AND ran ~ '{sql}'
  UNION ALL
  SELECT source, session_id, seq, occurred_at, inp, result, is_mcp, ''
  FROM pdw WHERE is_mcp AND kind = 'sql'
),
sql_failures AS (
  SELECT source, session_id, seq, occurred_at, inp, result FROM sql_ran WHERE {sql_failed}
)
"""


AGENT_USAGE_SQL = _AGENT_USAGE_CALLS_CTE + """,
reads AS (
  SELECT *, row_number() OVER (PARTITION BY source, session_id ORDER BY seq) AS nth
  FROM pdw WHERE kind NOT IN ('admin', 'connection')
),
-- The first question once schema/columns reads are set aside: reading a
-- relation's columns before SQL does not change what was asked.
first_question AS (
  SELECT source, session_id, min(seq) AS seq
  FROM reads WHERE kind <> 'schema'
  GROUP BY source, session_id
),
-- A session whose only failures are statement timeouts is counted in
-- sql_timeouts, not sql_error_session: a guessed column costs one retry, a
-- 57014 costs 30-60 s, and one rate over both hid which was moving.
sql_outcomes AS (
  SELECT source, session_id,
         max(CASE WHEN result ~ 'SQLSTATE 57014' AND result !~ 'SQLSTATE (?!57014)[0-9A-Z]{5}'
                  THEN 0 ELSE 1 END) AS sql_error_session,
         count(*) FILTER (WHERE result ~ 'SQLSTATE 57014') AS sql_timeouts
  FROM sql_failures GROUP BY source, session_id
),
per_session AS (
  SELECT source, session_id,
         (min(occurred_at) AT TIME ZONE 'UTC')::date AS day,
         max(CASE WHEN nth = 1 AND (kind = 'search' OR (kind = 'sql' AND inp ~* '{timeline_sql}'))
                  THEN 1 ELSE 0 END) AS first_search,
         max(CASE WHEN nth = 1 AND kind = 'schema' THEN 1 ELSE 0 END) AS first_schema,
         max(CASE WHEN nth = 1 AND kind = 'sql' AND inp !~* '{timeline_sql}' THEN 1 ELSE 0 END) AS first_sql,
         max(CASE WHEN nth = 1 AND kind = 'invented' THEN 1 ELSE 0 END) AS first_invented,
         -- The first need was an aggregate: the first question after
         -- any schema reads is SQL off the timeline with an aggregate in it.
         -- A timeline aggregate is already a timeline start, so it is not one.
         max(CASE WHEN reads.seq = fq.seq AND kind = 'sql'
                       AND inp !~* '{timeline_sql}' AND ({first_sql_statement}) ~* '{aggregate_sql}'
                  THEN 1 ELSE 0 END) AS aggregate_first,
         -- Why a session did not search first, by that same question; NULL
         -- when it did. by_day leaves the aggregates out, as the rate does.
         CASE WHEN bool_or(nth = 1 AND (kind = 'search' OR (kind = 'sql' AND inp ~* '{timeline_sql}'))) THEN NULL
              WHEN bool_and(kind = 'schema') THEN 'schema_only'
              ELSE max(CASE WHEN reads.seq <> fq.seq THEN NULL
                            WHEN kind = 'search' OR (kind = 'sql' AND inp ~* '{timeline_sql}') THEN 'schema_then_timeline'
                            WHEN kind = 'sql' AND {reads_only_state} THEN 'pdw_state'
                            WHEN kind = 'sql' THEN 'other_sql'
                            WHEN kind = 'invented' THEN 'invented'
                            ELSE 'other_read' END) END AS no_search_reason,
         count(*) FILTER (WHERE kind = 'search') AS search_calls,
         count(*) FILTER (WHERE kind = 'sql') AS sql_calls,
         count(*) FILTER (WHERE kind = 'sql' AND inp ~* 'base_[a-z0-9_]+[.]'
                            AND inp !~* 'timeline[.]' AND inp !~* 'marts_') AS sql_base_only,
         coalesce(max(o.sql_error_session), 0) AS sql_error_session,
         max(CASE WHEN kind = 'sql' AND {sql_corrected} THEN 1 ELSE 0 END) AS sql_corrected_session,
         coalesce(max(o.sql_timeouts), 0) AS sql_timeouts
  FROM reads
  LEFT JOIN first_question fq USING (source, session_id)
  LEFT JOIN sql_outcomes o USING (source, session_id)
  GROUP BY source, session_id
),
-- A run a schedule started opens at the mart it watches by design (155 of
-- 346 first reads in three days to 2026-11-29 were one recurring desk
-- watch's `max(internal_date)` probe), so C3's first-move counts leave it
-- out and scheduled_sessions reports how many were left out.
schedule_runs AS (
  SELECT p.source, p.session_id, fp.cwd, fp.occurred_at, {scheduled_run} AS scheduled
  FROM per_session p
  {opening_prompt}
),
-- So are the helpers a run starts in its own linked worktree (a Paseo
-- worktree path is one run's), up to three hours after it began: their
-- briefs differ every run, but they work the same sweep. 29 of 43 feed-run
-- helpers in the week to 2026-12-01 opened this way, and one other session.
scheduled AS (
  SELECT r.source, r.session_id,
         r.scheduled OR (coalesce(r.cwd, '') ~ '/[.]paseo/worktrees/' AND EXISTS (
           SELECT 1 FROM schedule_runs run
           WHERE run.scheduled AND run.cwd = r.cwd
             AND run.occurred_at BETWEEN r.occurred_at - interval '3 hours' AND r.occurred_at
             AND (run.source, run.session_id) <> (r.source, r.session_id))) AS scheduled
  FROM schedule_runs r
),
-- Calls counted whether or not the session asked PDW anything.
other_calls AS (
  SELECT source, session_id,
         count(*) FILTER (WHERE kind = 'admin') AS admin_calls,
         count(*) FILTER (WHERE kind = 'connection') AS connection_calls,
         count(*) FILTER (WHERE guessed) AS invented_calls
  FROM pdw GROUP BY source, session_id
),
by_day AS (
  -- day is NULL for sessions that never read PDW: they count in `sessions`.
  SELECT s.source, p.day,
         count(*) AS sessions,
         count(p.session_id) AS pdw_sessions,
         count(*) FILTER (WHERE sch.scheduled) AS scheduled_sessions,
         coalesce(sum(p.aggregate_first) FILTER (WHERE NOT sch.scheduled), 0) AS aggregate_first,
         coalesce(sum(p.first_search) FILTER (WHERE NOT sch.scheduled), 0) AS first_search,
         coalesce(sum(p.first_schema) FILTER (WHERE NOT sch.scheduled), 0) AS first_schema,
         coalesce(sum(p.first_sql) FILTER (WHERE NOT sch.scheduled), 0) AS first_sql,
         coalesce(sum(p.first_invented) FILTER (WHERE NOT sch.scheduled), 0) AS first_invented,
{no_search_counts}
         coalesce(sum(p.search_calls), 0) AS search_calls,
         coalesce(sum(p.sql_calls), 0) AS sql_calls,
         coalesce(sum(p.sql_base_only), 0) AS sql_base_only,
         coalesce(sum(p.sql_error_session), 0) AS sql_error_sessions,
         coalesce(sum(p.sql_corrected_session), 0) AS sql_corrected_sessions,
         coalesce(sum(p.sql_timeouts), 0) AS sql_timeouts,
         coalesce(sum(a.invented_calls), 0) AS invented_calls,
         coalesce(sum(a.admin_calls), 0) AS admin_calls,
         coalesce(sum(a.connection_calls), 0) AS connection_calls,
         max(s.newest) AS newest_session_at
  FROM sessions s
  LEFT JOIN per_session p ON p.source = s.source AND p.session_id = s.session_id
  LEFT JOIN scheduled sch ON sch.source = s.source AND sch.session_id = s.session_id
  LEFT JOIN other_calls a ON a.source = s.source AND a.session_id = s.session_id
  GROUP BY s.source, p.day
)
SELECT * FROM by_day ORDER BY source, day
"""


# Use the exact same call classifier for the outcome-aware search pass. The
# aggregate above deliberately does not inspect priority syntax at all; only
# the request/result pair below can tell whether a scope was valid, successful,
# and actually narrower than the default.
AGENT_USAGE_SEARCH_CALLS_SQL = _AGENT_USAGE_CALLS_CTE + """
SELECT source, session_id, seq, occurred_at, tool_name, inp, result, is_mcp
FROM pdw
WHERE kind = 'search'
ORDER BY source, session_id, seq
"""


def _expand_agent_usage_regexes(statement: str) -> str:
    return (
        statement.replace("{sql_failed}", SQL_FAILED_PREDICATE).replace("{sql_corrected}", SQL_CORRECTED_PREDICATE).replace("{invoked}", CLI_INVOKED_RE)
        .replace("{call_input_error}", CALL_INPUT_ERROR_EXPR)
        .replace("{call_input_cli}", CLI_CALL_INPUT_ERROR_RE)
        .replace("{invented}", CLI_INVENTED_RE.replace("'", "''"))
        .replace("{shell_heredoc}", SHELL_HEREDOC_RE.replace("'", "''"))
        .replace("{heredoc}", HEREDOC_RE.replace("'", "''"))
        .replace("{bare_call}", BARE_CALL_RE)
        .replace("{bare_call_raw}", BARE_CALL_RAW_RE)
        .replace("{wrapped_call}", WRAPPED_CALL_RE.replace("'", "''"))
        .replace("{quoted_text}", QUOTED_TEXT_RE.replace("'", "''"))
        .replace("{help_call}", HELP_CALL_RE)
        .replace("{constant_probe}", CONSTANT_PROBE_RE.replace("'", "''"))
        .replace("{constant_query}", CONSTANT_QUERY_EXPR)
        .replace("{constant_statement}", CONSTANT_STATEMENT_RE.replace("'", "''"))
        .replace("{no_search_counts}", _NO_SEARCH_COUNTS)
        .replace("{reads_only_state}", READS_ONLY_STATE_EXPR)
        .replace("{state_relation}", STATE_RELATION_RE)
        .replace("{data_relation}", DATA_RELATION_RE)
        .replace("{script}", _cli_re("run"))
        .replace("{search}", CLI_SEARCH_RE)
        .replace("{sql}", CLI_SQL_RE)
        .replace("{schema}", CLI_SCHEMA_RE)
        .replace("{admin}", CLI_ADMIN_RE)
        .replace("{connection}", CLI_CONNECTION_RE)
        .replace("{mcp_connection}", MCP_CONNECTION_TOOL_RE)
        .replace("{sql_error}", SQL_ERROR_RE)
        .replace("{sql_error_named}", SQL_ERROR_NAMED_RE)
        .replace("{sql_error_labelled}", SQL_ERROR_LABELLED_RE)
        .replace("{sql_error_in_cell}", SQL_ERROR_IN_CELL_RE)
        .replace("{sql_captured}", SQL_CAPTURED_RE)
        .replace("{prints_hits}", CLI_PRINTS_HITS_RE)
        .replace("{connection_discovery}", CLI_CONNECTION_DISCOVERY_RE)
        .replace("{non_question}", CLI_NON_QUESTION_RE)
        .replace("{feed_read}", CLI_FEED_READ_RE)
        .replace("{mcp_non_question}", MCP_NON_QUESTION_TOOL_RE)
        .replace("{timeline_sql}", TIMELINE_SQL_RE)
        .replace("{aggregate_sql}", AGGREGATE_SQL_RE)
        .replace("{first_sql_statement}", FIRST_SQL_STATEMENT_EXPR)
        .replace("{cli_sql_statement}", CLI_SQL_STATEMENT_RE.replace("'", "''"))
        .replace("{codex_command}", CODEX_COMMAND_RE)
        .replace("{scheduled_run}", "coalesce(" + agent_schedule_run_sql("fp") + ", false)")
        .replace("{opening_prompt}", agent_opening_prompt_sql("p"))
    )


#: A connection call PDW refused before reaching the upstream, because an
#: argument is not in the tool's closed schema: the CLI's own stderr line, or
#: the error text of an MCP ``connection_call`` that came back ``isError``.
#: Only the call's own error line counts -- a skill or a transcript that QUOTES
#: the message comes back as a result body, mid-line. In the week of
#: 2026-11-30, `intelligence__query unknown field "sql"` alone was 100 sessions
#: and the view ranked none of it: it held only SQL errors and invented commands.
CLI_CALL_INPUT_ERROR_RE = r"(?:^|\n)(?:STDERR: )?pdw call: invalid_input \(http 400\): (unknown fields? [^\n]*)"
CALL_INPUT_ERROR_EXPR = (
    "coalesce(CASE WHEN NOT is_mcp THEN substring(result from '{call_input_cli}')"
    " WHEN pg_input_is_valid(result, 'jsonb') AND result::jsonb->>'isError' = 'true'"
    " THEN substring(result::jsonb #>> '{content,0,text}' from '\"error\": \"(unknown fields? .*)')"
    " END, '')"
)


# The failure shapes' evidence: every failed PDW call -- a SQL statement the
# server answered with a SQLSTATE, a command the CLI does not have, or a
# connection call refused for an unknown argument (`call_input`) -- since a
# given instant, with enough of the request and the error to name its shape.
AGENT_FAILURE_CALLS_SQL = _AGENT_USAGE_CALLS_CTE + """
-- One row per failure: a call can both guess a command and fail its SQL.
SELECT p.source, p.session_id, p.seq, p.occurred_at, f.kind, f.inp, f.error
FROM pdw p CROSS JOIN LATERAL (
  SELECT 'invented' AS kind, left(typed, 4000) AS inp, '' AS error WHERE guessed
  UNION ALL
  SELECT 'script_error', left(inp, 4000), result WHERE kind = 'script_error'
  UNION ALL
  SELECT 'call_input', left(inp, 4000), left({call_input_error}, 1000)
  WHERE kind = 'connection' AND NOT guessed AND {call_input_error} <> ''
) f
WHERE p.occurred_at >= %(since)s
UNION ALL
SELECT source, session_id, seq, occurred_at, 'sql', left(inp, 20000), left(result, 100000)
FROM sql_failures WHERE occurred_at >= %(since)s
ORDER BY 4, 1, 2, 3
"""


AGENT_USAGE_SQL = _expand_agent_usage_regexes(AGENT_USAGE_SQL)
AGENT_USAGE_SEARCH_CALLS_SQL = _expand_agent_usage_regexes(AGENT_USAGE_SEARCH_CALLS_SQL)
AGENT_FAILURE_CALLS_SQL = _expand_agent_usage_regexes(AGENT_FAILURE_CALLS_SQL)


def _python_re(pattern: str) -> str:
    return pattern.replace("[:space:]", r"\s")


_PY_INVENTED_RE = re.compile(_python_re(CLI_INVENTED_RE))
#: The refusal itself: which fields, and the `<connection>__<tool>` that does not take them.
_CALL_INPUT_RE = re.compile(
    r'(unknown fields? "[^"]*"(?:, "[^"]*")*); ([A-Za-z0-9_-]+__[A-Za-z0-9_]+) takes:'
)
_SQL_ERROR_LINE_RE = re.compile(SQL_ERROR_RE + r"\s*([^\n]*?)\s*\(SQLSTATE ([0-9A-Z]{5})\)")
_SQL_ERROR_LABELLED_LINE_RE = re.compile(
    _python_re(SQL_ERROR_LABELLED_RE) + r"\s*([^\n]*?)\s*\(SQLSTATE ([0-9A-Z]{5})\)"
)
_MISSING_COLUMN_RE = re.compile(r'^column "?(?:[A-Za-z_][A-Za-z0-9_]*\.)?([A-Za-z_][A-Za-z0-9_]*)"? does not exist$')
_STATEMENT_RELATION_RE = re.compile(
    r"(?<![A-Za-z0-9_.])((?:base|derived|marts)_[a-z0-9_]+|timeline|ops)\.([a-z_][a-z0-9_]*)\b(?!\s*\()"
)
#: SQLSTATEs whose shape names the relations the statement read: a missing
#: column is only fixable once you know which relation it was guessed on, and
#: a timeout once you know what was scanned. Any other error names its object.
_SHAPE_NAMES_RELATIONS = ("42703", "57014")
_MAX_SHAPE_RELATIONS = 3


def _unescape(text: str) -> str:
    """Undo the JSON string escaping a transcript wraps a command or result in."""
    for _ in range(4):
        unescaped = text.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")
        if unescaped == text:
            break
        text = unescaped
    return text


def failure_shape(kind: str, inp: str, error: str) -> tuple[str, str, str] | None:
    """Name what went wrong in one failed call: (kind, sqlstate, shape).

    Instances differ (the alias, the literal, the character offset); the shape
    is what a guide line, a hint or a CLI message has to name to fix all of
    them. None when the call did not actually fail.
    """
    if kind == "script_error":
        return "script_error", "", "script " + re.sub(r"[^a-z_]", "", error)[:60]
    if kind == "call_input":
        refused = _CALL_INPUT_RE.search(_unescape(error))
        if not refused:
            return None
        fields, tool = refused.groups()
        return "call_input", "", f"{tool} {fields}"
    if kind == "invented":
        inp = _command_text(inp)
        match = _PY_INVENTED_RE.search(inp)
        if not match:
            return None
        after = re.sub(r"^.*?pdw\s+", "", inp[match.start():], count=1, flags=re.S)
        call = re.match(r"call\s+([A-Za-z0-9_-]+)", after)
        if call:
            return "invented", "", f"pdw call {call.group(1)}"
        token = re.match(r"[-A-Za-z0-9_]+", after)
        return "invented", "", f"pdw {token.group(0) if token else after[:20].strip()}"
    match = _own_sql_error(error, inp)
    if not match:
        return None
    message, sqlstate = match.group(1).strip(), match.group(2)
    column = _MISSING_COLUMN_RE.match(message)
    if column:
        message = f'column "{column.group(1)}" does not exist'
    message = re.sub(r"\d+", "N", message)[:160]
    shape = f"{sqlstate} {message}"
    if sqlstate in _SHAPE_NAMES_RELATIONS:
        relations = sorted({f"{schema}.{name}" for schema, name in _STATEMENT_RELATION_RE.findall(_unescape(inp))})
        if relations:
            shape += " on " + ", ".join(relations[:_MAX_SHAPE_RELATIONS])
    return "sql_error", sqlstate, shape


def _command_text(inp: str) -> str:
    """The commands a call typed: the collector's `typed` column, in Python."""
    try:
        parsed = json.loads(inp)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict):
        inp = next((parsed[key] for key in ("command", "cmd") if isinstance(parsed.get(key), str)), inp)
    text = re.sub(_python_re(SHELL_HEREDOC_RE), r"\1< <", _unescape(inp))
    text = re.sub(_python_re(HEREDOC_RE), "\\2\n", text, flags=re.S)
    text = re.sub(_python_re(WRAPPED_CALL_RE), r"\1; ", text)
    text = re.sub(_python_re(QUOTED_TEXT_RE), lambda match: (match.group(1) or "") + "_", text)
    return re.sub(_python_re(BARE_CALL_RE), r"\1 readme", text)


def _own_sql_error(error: str, inp: str = ""):
    """The call's own error line: SQL_FAILED_PREDICATE, in Python."""
    try:
        body = json.loads(error)
    except (ValueError, TypeError):
        body = None
    if isinstance(body, dict) and body.get('isError') is True:
        for content in body.get('content', []):
            text = content.get('text', '')
            match = _SQL_ERROR_LINE_RE.search('pdw sql: ' + text)
            if match:
                return match
    decoded = re.sub(_python_re(SQL_ERROR_IN_CELL_RE), "", _unescape(error))
    # CSV cells can contain whole transcripts with apparent error lines.
    # Only a line outside a quoted result cell is the call's own error.
    cells = list(re.finditer(r'"([^"]|"")*"', decoded))
    for match in _SQL_ERROR_LINE_RE.finditer(decoded):
        if not any(cell.start() <= match.start() < cell.end() for cell in cells):
            return match
    named = re.search(_python_re(SQL_ERROR_NAMED_RE), decoded)
    if named:
        return _SQL_ERROR_LINE_RE.search(decoded, named.start())
    ran = _command_text(inp)
    if re.search(_python_re(SQL_CAPTURED_RE), ran) and not re.search(_python_re(CLI_PRINTS_HITS_RE), ran):
        for match in _SQL_ERROR_LABELLED_LINE_RE.finditer(decoded):
            if not any(cell.start() <= match.start(1) < cell.end() for cell in cells):
                return match
    return None


def _failure_example(kind: str, inp: str, error: str) -> str:
    if kind == "call_input":
        return _unescape(error)[:240].strip()
    if kind == "invented":
        inp = _command_text(inp)
        match = _PY_INVENTED_RE.search(inp)
        return _unescape(inp[match.start():] if match else inp)[:160].strip()
    match = _own_sql_error(error, inp)
    return (match.group(0) if match else "")[:240]


@dataclass(frozen=True)
class AgentFailureShape:
    """One failure shape's calls in one ISO week (Monday, UTC)."""

    week_start: date
    shape: str
    kind: str
    sqlstate: str
    sessions: int
    failed_calls: int
    sources: str
    example: str
    first_failed_at: datetime
    last_failed_at: datetime


def week_start(when: datetime) -> date:
    day = when.astimezone(UTC).date()
    return day - timedelta(days=day.weekday())


def aggregate_failure_shapes(rows: list[dict[str, Any]]) -> list[AgentFailureShape]:
    groups: dict[tuple[date, str], dict[str, Any]] = {}
    for row in rows:
        inp, error = str(row.get("inp") or ""), str(row.get("error") or "")
        named = failure_shape(str(row["kind"]), inp, error)
        if named is None:
            continue
        kind, sqlstate, shape = named
        when = row["occurred_at"]
        group = groups.setdefault(
            (week_start(when), shape),
            {"kind": kind, "sqlstate": sqlstate, "sessions": set(), "calls": 0, "sources": set(),
             "example": _failure_example(str(row["kind"]), inp, error), "first": when, "last": when},
        )
        group["sessions"].add((row["source"], row["session_id"]))
        group["sources"].add(str(row["source"]))
        group["calls"] += 1
        group["first"] = min(group["first"], when)
        group["last"] = max(group["last"], when)
    return [
        AgentFailureShape(
            week_start=week, shape=shape, kind=g["kind"], sqlstate=g["sqlstate"],
            sessions=len(g["sessions"]), failed_calls=g["calls"], sources=",".join(sorted(g["sources"])),
            example=g["example"], first_failed_at=g["first"], last_failed_at=g["last"],
        )
        for (week, shape), g in sorted(groups.items())
    ]


class AgentFailureShapeCollector:
    """This week's and last week's failed PDW calls, by shape.

    Each run rewrites both weeks whole from the transcripts, so a late-ingested
    session lands in its week; older weeks stay as history for the view's
    week-over-week comparison.
    """

    def __init__(self, warehouse: Any) -> None:
        self._warehouse = warehouse

    def run(self, *, now: datetime | None = None) -> list[AgentFailureShape]:
        now = now or datetime.now(tz=UTC)
        since_day = week_start(now) - timedelta(days=7)
        since = datetime.combine(since_day, datetime.min.time(), tzinfo=UTC)
        days = (now - since).days + 1
        self._warehouse._raw_command(f"SET statement_timeout = {AGENT_USAGE_STATEMENT_TIMEOUT_MS}")
        try:
            rows = self._warehouse._query_dicts(AGENT_FAILURE_CALLS_SQL, {"days": days, "since": since})
        finally:
            self._warehouse._raw_command("SET statement_timeout = DEFAULT")
        shapes = aggregate_failure_shapes(rows)
        self._warehouse.write_agent_failure_shapes(shapes, since=since_day, collected_at=now)
        return shapes


#: The counts AGENT_USAGE_SQL returns per (source, day); a window total is their sum.
_SUMMED = (
    "sessions", "pdw_sessions", "scheduled_sessions", "aggregate_first", "first_search", "first_schema",
    "first_sql", "first_invented", *NO_SEARCH_REASONS, "sql_calls", "sql_base_only", "sql_error_sessions",
    "sql_corrected_sessions", "sql_timeouts", "invented_calls", "admin_calls", "connection_calls",
)


def _totals(rows: list[dict[str, Any]]) -> dict[str, int]:
    return {name: sum(int(row[name] or 0) for row in rows) for name in _SUMMED}


class AgentUsageCollector:
    def __init__(self, warehouse: Any, *, window_days: int = AGENT_USAGE_WINDOW_DAYS) -> None:
        self._warehouse = warehouse
        self._window_days = int(window_days)

    def collect(self) -> list[AgentUsageSnapshot]:
        return self._measure()[0]

    def _measure(self) -> tuple[list[AgentUsageSnapshot], list[AgentUsageDay]]:
        """The window's snapshot per source, and the same sessions by start day."""
        self._warehouse._raw_command(f"SET statement_timeout = {AGENT_USAGE_STATEMENT_TIMEOUT_MS}")
        try:
            rows = self._warehouse._query_dicts(AGENT_USAGE_SQL, {"days": self._window_days})
            search_rows = self._warehouse._query_dicts(
                AGENT_USAGE_SEARCH_CALLS_SQL, {"days": self._window_days}
            )
        finally:
            self._warehouse._raw_command("SET statement_timeout = DEFAULT")
        if not rows:
            return [], []
        snapshots: list[AgentUsageSnapshot] = []
        days: list[AgentUsageDay] = []
        for source in [*sorted({str(row["source"]) for row in rows}), "all"]:
            own = [row for row in rows if source == "all" or str(row["source"]) == source]
            search = analyze_search_calls(
                [row for row in search_rows if source == "all" or str(row["source"]) == source]
            )
            snapshots.append(
                AgentUsageSnapshot(
                    source=source,
                    window_days=self._window_days,
                    **_totals(own),
                    **asdict(search),
                    newest_session_at=max(
                        (row["newest_session_at"] for row in own if row["newest_session_at"]), default=None
                    ),
                )
            )
            for day in sorted({row["day"] for row in own if row["day"]}):
                totals = _totals([row for row in own if row["day"] == day])
                days.append(
                    AgentUsageDay(
                        day=day,
                        source=source,
                        **{f.name: totals[f.name] for f in fields(AgentUsageDay) if f.name in totals},
                    )
                )
        return snapshots, days

    def run(self) -> list[AgentUsageSnapshot]:
        try:
            snapshots, days = self._measure()
        except psycopg2.Error as error:
            logger.warning("agent usage aggregate failed: %s", error)
            raise
        now = self._warehouse_now()
        self._warehouse.write_agent_usage(snapshots, collected_at=now)
        # The window opens part-way through its first day: write whole days only.
        since = (now.astimezone(UTC) - timedelta(days=self._window_days)).date() + timedelta(days=1)
        self._warehouse.write_agent_usage_daily(
            [day for day in days if day.day >= since], since=since, collected_at=now
        )
        return snapshots

    def _warehouse_now(self) -> datetime:
        return datetime.now(tz=UTC)
