"""Which transcript events marts_ops.browser_change_health counts as browser calls.

It counts calls, not mentions: porygon_cua__<tool> followed by its arguments in a shell
command, the same call as an argument list in a script, or the MCP tool itself. Code that
only quotes such a call counts too: a script is often written in one step and run in the next.

Three of those shapes open no browser and are left out: listing the Mac's apps, the turn-end
notice (PDW refuses it from an agent) and a Markdown file written with a call in its text. An
agent the file is for has a transcript of its own, where its calls count.

Anything that could be more than that stays in, because a hidden call is worse than an extra
row: a command naming any other porygon_cua tool or only the connection, or any tool of a
native browser server, a shell command that writes the file, and a file that is not Markdown.
A batch is one event, {"tool_calls": [...]}, named after its first call only, so neither that
name nor a Markdown path in it says what the rest did.
"""

from __future__ import annotations

_LOOKS_LIKE_A_CALL_SQL = """
    tool_name ~ '(porygon_cua|openai-cua|openai-computer-use)__'
    OR (strpos(tool_input_json, 'porygon_cua__') > 0
        AND (tool_name ~ 'connection_call$'
             OR tool_input_json ~ 'porygon_cua__[a-z_]+([[:space:]]|\\\\+n?)+(--?[a-z]|<)'
             OR tool_input_json ~ 'call[\\\\"'', ]+porygon_cua__[a-z_]+[\\\\"'' ]+,'))
"""

_OPENS_NO_BROWSER_SQL = """
    (tool_name ~ '(porygon_cua|openai-cua|openai-computer-use)__(list_apps|turn_ended)$'
     AND strpos(tool_input_json, '"tool_calls"') = 0)
    OR (tool_name !~ '(porygon_cua|openai-cua|openai-computer-use)__'
        AND tool_input_json !~ 'porygon_cua(?!__(list_apps|turn_ended)\\M)'
        AND tool_input_json !~ 'openai[-_](cua|computer[-_]use)__')
    OR (tool_name IN ('Write', 'Edit', 'write_file', 'edit_file')
        AND strpos(tool_input_json, '"tool_calls"') = 0
        AND tool_input_json ~ '"(file_path|Path)": ?"[^"\\\\]*[.]md"')
"""


def browser_calls_sql(table: str) -> str:
    """One AI-conversation event table's browser calls of the last seven days.

    CASE, not AND: Postgres would otherwise test every event for the exemptions first.
    """
    return f"""
        SELECT source, session_id, occurred_at FROM @{table}
        WHERE occurred_at >= now() - interval '7 days' AND tool_name <> ''
          AND CASE WHEN {_LOOKS_LIKE_A_CALL_SQL} THEN NOT ({_OPENS_NO_BROWSER_SQL}) END"""
