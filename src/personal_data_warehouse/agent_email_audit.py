"""Zach's emails to his agents versus `self`: is each one there exactly once?

He writes to his agents from a mailbox PDW does not sync, so no source row says
"he sent this". The timeline has to recognize the agent turn that delivered the
email (``email_delivery.his_deliveries``), and when that rule goes wrong the
emails vanish from `self` without an error anywhere. Screenshots cannot catch it:
most of these emails are sent with no screen capture around them.

This audit finds the emails a second way and never asks the timeline's rule:

* **Whose address it is** comes from routing, not from a name in the text. The
  dispatcher starts Zach's own email workflow for his mail alone, so the sender
  whose email started it, over the last ``TRUST_DAYS``, is an address of his. A
  follow-up inside such a run can come from anyone and vouches for nobody.
* **Which emails arrived** is every message with a dispatcher footer under one of
  those addresses, both of them when a turn carries two, whatever words led in to
  it. A new wrapper the timeline's rule does not know still shows up here, as an
  email missing from `self`.

Each email found must be credited to exactly one `self` turn. None is a miss, two
are a duplicate, and an email a `self` turn claims that was not found here is
unverified.
"""

from __future__ import annotations

from personal_data_warehouse.email_delivery import (
    email_blocks,
    is_synced_address,
    mentions_gmail_message,
    sent_by_dispatcher,
    workflow_starter,
)

CHANNEL = "agent_email"
ADAPTER = "agent_session_turn"
#: How far back an address may have been vouched for. Longer than the window, so
#: a change to the dispatcher's wording does not also blind the audit to it.
TRUST_DAYS = 28


def agent_email_sql() -> str:
    """One row of counts for the emails first delivered in
    ``[%(window_start)s, %(window_end)s)``."""
    return f"""
        WITH turns AS MATERIALIZED (
            SELECT concat_ws('|', e.source, e.session_id, e.seq::text) AS event_id,
                   e.occurred_at, e.text,
                   CASE WHEN {sent_by_dispatcher('e')} THEN {workflow_starter('e')} END AS starter
            FROM @ai_conversation_events e
            WHERE {mentions_gmail_message('e')}
              AND e.occurred_at >= %(window_start)s - interval '{TRUST_DAYS} days'
              -- A copied Intelligence transcript is the guest agent's account.
              AND e.entrypoint <> 'intelligence_run'
        ), his_addresses AS MATERIALIZED (
            SELECT DISTINCT starter AS address FROM turns
            WHERE starter IS NOT NULL AND NOT {is_synced_address('starter')}
        ), his_emails AS MATERIALIZED (
            SELECT chain.message_id, min(chain.occurred_at) AS delivered_at FROM (
                SELECT block.message_id, t.occurred_at, bool_and(
                           block.message_id IS NOT NULL AND NOT block.disowned
                           AND COALESCE(block.sender IN (SELECT address FROM his_addresses), false)
                       ) OVER (PARTITION BY t.event_id ORDER BY block.ord) AS his
                FROM turns t
                CROSS JOIN LATERAL {email_blocks('t', where='true', any_lead_in=True)} block
            ) chain WHERE chain.his GROUP BY 1
        ), credited AS MATERIALIZED (
            SELECT t.event_id, t.occurred_at, credit.message_id
            FROM turns t
            JOIN @timeline_events tl ON tl.adapter = '{ADAPTER}' AND tl.event_id = t.event_id
            LEFT JOIN LATERAL jsonb_array_elements_text(tl.metadata->'zach_email_ids') credit(message_id) ON true
            WHERE tl.priority = 'self' AND tl.metadata->>'zach_email' = 'true'
        ), outcomes AS (
            SELECT (SELECT count(*) FROM credited c WHERE c.message_id = h.message_id) AS turns
            FROM his_emails h
            WHERE h.delivered_at >= %(window_start)s AND h.delivered_at < %(window_end)s
        )
        SELECT (SELECT count(*) FROM outcomes)::bigint AS delivered_emails,
               (SELECT count(*) FROM outcomes WHERE turns > 0)::bigint AS delivered_emails_in_self,
               (SELECT count(*) FROM outcomes WHERE turns > 1)::bigint AS delivered_emails_duplicated,
               (SELECT count(*) FROM credited c
                 WHERE c.occurred_at >= %(window_start)s AND c.occurred_at < %(window_end)s
                   AND NOT EXISTS (SELECT 1 FROM his_emails h WHERE h.message_id = c.message_id)
               )::bigint AS self_emails_unverified
    """


def measure_agent_email(warehouse, params: dict) -> dict:
    """This run's ``agent_email`` row for ``ops.screen_self_audit``."""
    [counts] = warehouse._query_dicts(agent_email_sql(), params)
    return {"channel": CHANNEL, "adapters": ADAPTER, **counts}
