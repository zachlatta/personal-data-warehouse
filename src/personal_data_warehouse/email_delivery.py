"""Shared SQL for the agent turns that deliver an email Zach wrote.

Zach mails his agents from a mailbox PDW does not sync. The email dispatcher
hands each message to an agent as a user turn, and that turn is the only record
PDW has of his act, so the timeline counts it as his (``timeline.py``) and the
daily audit checks that it did (``agent_email_audit.py``).

What a sender typed proves nothing, and most of a turn is text a sender typed.
The dispatcher writes each email as one block, and only its own parts are read::

    What started it:                    <- or "A new email in this run's thread, from ...:"

    <subject, one line>

    From: <sender>                      <- the header after the subject, never the subject
    To: ...

    <body>

    ---
    This email is from <sender>, not from Zach: ...    <- absent when it verified his address
    Gmail message <id> in thread <id> in <mailbox> ...

* The label that opens the turn's first block stands before any sender's text.
* The footer follows the body, so the block's last footer is the real one and
  an earlier one is a quotation.
* A turn can carry several blocks, with the dispatcher's instructions between
  them. What looks like a new one before any footer is still the body. A block
  counts only while every block before it is his: after a stranger's body the
  next "block" may be the stranger's writing.
* A name is not an identity. The sender's address must have started Zach's own
  workflow, which the dispatcher starts for his mail alone. A follow-up inside
  such a run can come from anyone on the thread and vouches for nobody.
"""

from __future__ import annotations

#: Mail from a mailbox PDW syncs is already a ``gmail_email`` event of his.
ZACH_SYNCED_MAIL_DOMAINS = ("zachlatta.com", "hackclub.com")

# The workflow the dispatcher starts for Zach's own mail and nobody else's.
_OWNER_WORKFLOW = "This is run [0-9a-f-]{36} of the workflow .Zach Email Task"
_STARTED = "What started it:"
_LABEL = f"{_STARTED}|A new email in this run.s thread, from [^\\n]+:"
_NOT_HIS = "This email is from [^\\n]*, not from Zach: "
_SENDER_HEADER = "^[^\\n]*\\n\\nFrom: ([^\\n]*)\\n"

# How a turn's first block is found, as [text before it, label, the rest], and
# what opens a later one. The timeline takes the dispatcher's labels.
# The audit takes any lead-in to a complete set of headers, so a reworded label
# is a miss it can report.
_MAIL_HEADERS = "[^\\n]*\\n\\nFrom: [^\\n]*\\n(?:To|Date|Attachments): "
_LABELLED = (f"^(.*?)(?:^|\\n)({_LABEL})\\n\\n(.*)$", f"\\n\\n(?:{_LABEL})\\n\\n(?={_MAIL_HEADERS})")
_ANY_LEAD_IN = (f"^(.*?)(^|\\n)({_MAIL_HEADERS}.*)$", f"\\n\\n[^\\n]*:\\n\\n(?={_MAIL_HEADERS})")


def _column(alias: str, name: str) -> str:
    return f"{alias}.{name}" if alias else name


def mentions_gmail_message(alias: str) -> str:
    """The partial-index predicate: a user turn that names a Gmail message."""
    return (
        f"({_column(alias, 'role')} = 'user' "
        f"AND {_column(alias, 'text')} ~ 'Gmail message [0-9a-f]+ in thread [0-9a-f]+')"
    )


def footer_message_ids(alias: str) -> str:
    """Every Gmail id a turn names in a footer, quoted footers included: the
    index key that finds the turns worth parsing, not a verdict."""
    return (
        f"string_to_array(btrim(regexp_replace({_column(alias, 'text')}, "
        f"'.*?(?:\\n---\\n(?:{_NOT_HIS}[^\\n]*\\n)?Gmail message ([0-9a-f]+) in thread |$)', "
        "'\\1 ', 'g')), ' ')"
    )


def _address(expression: str) -> str:
    return f"lower(substring({expression} FROM '([^\\s<>]+@[^\\s<>]+)>?\\s*$'))"


def workflow_starter(alias: str) -> str:
    """The address whose email started Zach's own workflow in this turn, or NULL.

    Only the initial delivery says so, and only when the dispatcher did not
    disown the sender.
    """
    text = _column(alias, "text")
    opening = f"(regexp_match({text}, '{_LABELLED[0]}'))"
    return (
        f"(CASE WHEN {opening}[2] = '{_STARTED}' AND {opening}[1] ~ '{_OWNER_WORKFLOW}' "
        f"AND {text} !~ '\\n{_NOT_HIS}' "
        f"THEN {_address(f'substring({opening}[3] FROM {_quoted(_SENDER_HEADER)})')} END)"
    )


def _quoted(pattern: str) -> str:
    return f"'{pattern}'"


def is_synced_address(expression: str) -> str:
    domains = "|".join(domain.replace(".", "[.]") for domain in ZACH_SYNCED_MAIL_DOMAINS)
    return f"{expression} ~* '@({domains})$'"


def sent_by_dispatcher(alias: str) -> str:
    """Not a turn another agent sent, such as a brief quoting the request. The
    provider's own marks for a subagent are the caller's to check."""
    return (
        f"({mentions_gmail_message(alias)} "
        f"AND {alias}.entrypoint NOT IN ('intelligence_run', 'subagent') "
        f"AND {alias}.is_sidechain = 0 "
        f"AND NOT ({alias}.source = 'claude_code' AND {alias}.session_id LIKE 'agent-%%') "
        f"AND {alias}.text NOT LIKE '%%<paseo-message kind=\"agent-message\"%%')"
    )


def opens_with_delivery(alias: str) -> str:
    """The dispatcher wrote this turn, whoever wrote the email in it."""
    return (
        f"({mentions_gmail_message(alias)} "
        f"AND {_column(alias, 'text')} ~ '^(?:{_LABEL})\\n\\n{_MAIL_HEADERS}')"
    )


def email_blocks(alias: str, *, where: str, any_lead_in: bool = False) -> str:
    """A subquery: one row (``ord``, ``message_id``, ``sender``, ``disowned``)
    for each email block of a turn for which ``where`` holds."""
    opening, boundary = _ANY_LEAD_IN if any_lead_in else _LABELLED
    return f"""(
        SELECT min(piece.ord) AS ord, max(piece.footer[2]) AS message_id,
               bool_or(piece.footer[1] IS NOT NULL) AS disowned,
               (array_agg({_address('piece.sender')} ORDER BY piece.ord))[1] AS sender
        FROM (
            SELECT part.*, count(part.footer) OVER (
                       ORDER BY part.ord ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                   ) AS block
            FROM (
                SELECT split.ord, substring(split.body FROM '{_SENDER_HEADER}') AS sender,
                       regexp_match(split.body, '^.*\\n---\\n({_NOT_HIS}[^\\n]*\\n)?Gmail message ([0-9a-f]+) in thread [0-9a-f]+,? in ') AS footer
                FROM (
                    SELECT regexp_match(replace({alias}.text, chr(1), ''), '{opening}') AS parts WHERE {where}
                ) opened
                CROSS JOIN LATERAL string_to_table(
                    regexp_replace(opened.parts[3], '{boundary}', chr(1), 'g'), chr(1)
                ) WITH ORDINALITY AS split(body, ord)
            ) part
        ) piece GROUP BY piece.block
    )"""


# Did this address start Zach's own workflow? The second form asks the same
# question one address at a time through the starter index; the planner answers
# the first by parsing every turn that names a Gmail message.
_STARTER_OF_BLOCK = (
    f"FROM @ai_conversation_events starter "
    f"WHERE {workflow_starter('starter')} = block.sender AND {sent_by_dispatcher('starter')}"
)
VOUCHED_SENDER = f"EXISTS (SELECT 1 {_STARTER_OF_BLOCK})"
VOUCHED_SENDER_BY_INDEX = f"COALESCE((SELECT true {_STARTER_OF_BLOCK} LIMIT 1), false)"


def his_deliveries(alias: str, *, where: str) -> str:
    """A subquery: the ``message_id`` of each email from Zach a turn delivers."""
    return f"""(
        SELECT DISTINCT chain.message_id FROM (
            SELECT block.message_id, bool_and(
                       block.message_id IS NOT NULL AND block.sender IS NOT NULL AND NOT block.disowned
                       AND NOT {is_synced_address('block.sender')} AND {VOUCHED_SENDER}
                   ) OVER (ORDER BY block.ord) AS his
            FROM {email_blocks(alias, where=f"{sent_by_dispatcher(alias)} AND {where}")} block
        ) chain WHERE chain.his
    )"""


def email_delivery_index_sql(table: str) -> str:
    """Every delivery of one Gmail message, without reading other transcripts."""
    return (
        f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {table}_email_delivery_idx "
        f"ON @{table} USING gin (({footer_message_ids('')})) "
        f"WHERE {mentions_gmail_message('')}"
    )


def email_starter_index_sql(table: str) -> str:
    """The turns that vouch for one address."""
    return (
        f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {table}_email_starter_idx "
        f"ON @{table} (({workflow_starter('')})) "
        f"WHERE {mentions_gmail_message('')}"
    )
