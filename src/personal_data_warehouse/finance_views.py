"""The finance views: what ``marts_finance`` says, and the two provider health views in ``marts_ops``.

``PostgresWarehouse`` (``postgres.py``) inherits ``FinanceViews``, so the methods
here are its own. ``ensure_plaid_tables``, ``ensure_finance_tables`` and
``ensure_receipt_tables`` there still decide when each runs: they create the tables
these views read, then the views. A method belongs here when all it does is publish
a finance view. One that also creates tables or decides whether a view can be built
stays with the ensure paths.

This module never imports ``postgres.py``, not even for a type: that would be a
cycle. ``tests/test_finance_views.py`` checks it.
"""

from __future__ import annotations

from collections.abc import Callable

from personal_data_warehouse.pipeline_health import (
    ACCOUNT_BASELINE_GAPS,
    ACCOUNT_BASELINE_MAX_DAYS,
    ACCOUNT_BASELINE_PERCENTILE,
    ACCOUNT_LATE_MULTIPLIER,
    ACCOUNT_MIN_BASELINE_GAPS,
    ACCOUNT_MIN_EXPECTED_GAP_SECONDS,
    ACCOUNT_STALE_MULTIPLIER,
)


def _newest_posted_day_sql(source: str, account_id_expr: str, day_expr: str) -> str:
    """The newest day ``source`` has POSTED a movement on for a ledger account.

    Read from the provider's own rows through the ledger's account links, so
    it is what that provider has seen -- a merged ledger row carries only the
    precedence source's date. Days are UTC: Plaid stamps a posted date at
    midnight UTC and the bridge at noon, and a session-local cast would put
    the Plaid one on the previous day west of UTC.
    """
    table = {"plaid": "@plaid_transactions", "simplefin": "@simplefin_transactions"}[source]
    return f"""(
        SELECT max((t.posted_at AT TIME ZONE 'UTC')::date)
        FROM @finance_account_links AS fl
        JOIN {table} AS t
          ON t.account = fl.account AND t.account_id = fl.source_account_key
        WHERE fl.source = '{source}' AND fl.account_id = {account_id_expr}
          AND t.pending = 0 AND t.is_removed = 0
          AND t.posted_at > '1970-01-01 00:00:00+00'::timestamptz
          AND (t.posted_at AT TIME ZONE 'UTC')::date <= {day_expr}
    )"""


# A bridge that holds NO flows for an account is behind Plaid only for a
# posting this recent. The bridge reads ~90 days, so a quiet card whose last
# movement fell just outside that window (Capital One Savor: one cash-back
# credit on 06-30, read 2026-09-27) has no bridge flows at all while Plaid
# keeps the old one -- silence there is not a missed movement.
BRIDGE_SILENT_ACCOUNT_RECENT_DAYS = 30


def _bridge_balance_is_behind_plaid_sql(account_id_expr: str, day_expr: str) -> str:
    """True when Plaid has posted a movement for the account on a later day
    than anything the SimpleFIN Bridge has, as of ``day_expr``."""
    plaid = _newest_posted_day_sql("plaid", account_id_expr, day_expr)
    bridge = _newest_posted_day_sql("simplefin", account_id_expr, day_expr)
    floor = f"({day_expr} - {BRIDGE_SILENT_ACCOUNT_RECENT_DAYS})"
    return f"COALESCE({plaid} > COALESCE({bridge}, {floor}), FALSE)"


class FinanceViews:
    """The part of ``PostgresWarehouse`` that publishes the finance views."""

    #: What these methods need from the warehouse that inherits them.
    _ensure_view: Callable[..., bool]

    def _ensure_plaid_finance_mart_views(self) -> None:
        # marts_finance.accounts / marts_finance.transactions are ledger views
        # now (see _ensure_finance_ledger_mart_views); only the plaid-specific
        # investment/liability passthroughs remain here.
        view_sql = [
            ("marts_finance_investment_holdings", """
            CREATE OR REPLACE VIEW @marts_finance_investment_holdings AS
            SELECT
                h.account,
                h.item_id,
                h.account_id,
                h.security_id,
                s.ticker_symbol,
                s.name AS security_name,
                s.type AS security_type,
                h.quantity,
                h.institution_value,
                h.institution_price,
                h.institution_price_as_of,
                h.cost_basis,
                h.iso_currency_code,
                h.unofficial_currency_code,
                h.synced_at
            FROM @plaid_investment_holdings AS h
            LEFT JOIN @plaid_investment_securities AS s
              ON s.account = h.account
             AND s.security_id = h.security_id
            """),
            ("marts_finance_investment_transactions", """
            CREATE OR REPLACE VIEW @marts_finance_investment_transactions AS
            SELECT
                t.account,
                t.item_id,
                t.account_id,
                t.investment_transaction_id,
                t.security_id,
                s.ticker_symbol,
                s.name AS security_name,
                t.transaction_at,
                t.name,
                t.quantity,
                t.amount,
                t.price,
                t.fees,
                t.type,
                t.subtype,
                t.iso_currency_code,
                t.unofficial_currency_code,
                t.synced_at
            FROM @plaid_investment_transactions AS t
            LEFT JOIN @plaid_investment_securities AS s
              ON s.account = t.account
             AND s.security_id = t.security_id
            """),
            ("marts_finance_liabilities", """
            CREATE OR REPLACE VIEW @marts_finance_liabilities AS
            SELECT
                account,
                item_id,
                account_id,
                liability_type,
                last_payment_amount,
                last_statement_balance,
                minimum_payment_amount,
                NULLIF(next_payment_due_at, '1970-01-01 00:00:00+00'::timestamptz) AS next_payment_due_at,
                origination_principal_amount,
                outstanding_interest_amount,
                is_overdue,
                iso_currency_code,
                unofficial_currency_code,
                synced_at
            FROM @plaid_liabilities
            """),
            # Plaid records a broken Item by writing the API's error payload to
            # base_plaid.items.error_json — and until this view, nothing in the
            # warehouse ever read that column back. The Capital One Item sat in
            # ITEM_ERROR / NO_ACCOUNTS with its transactions frozen while the
            # only visible trace was a count of 'action_required' rows rolled
            # up in marts_ops.pipeline_health, which says how many Items need
            # attention but never which ones. Naming the Item, its institution,
            # and the accounts that stop updating with it is the whole point.
            #
            # The run deliberately stays green when this fires (see the note in
            # plaid_sync.py: failing the asset on a broken Item once produced
            # 262 consecutive failed runs over five days and buried every other
            # signal), so a readable row here is the compensating control.
            ("marts_ops_plaid_item_health", """
            CREATE OR REPLACE VIEW @marts_ops_plaid_item_health AS
            SELECT
                i.account,
                i.item_id,
                i.institution_name,
                i.linked_at,
                i.synced_at,
                COALESCE(i.error_json->>'error_code', '') AS error_code,
                COALESCE(i.error_json->>'error_type', '') AS error_type,
                COALESCE(i.error_json->>'error_message', '') AS error_message,
                CASE
                    WHEN COALESCE(i.error_json->>'error_code', '') <> '' THEN 'action_required'
                    WHEN COALESCE(array_length(dup.item_ids, 1), 0) > 0 THEN 'duplicate'
                    ELSE 'ok'
                END AS status,
                COALESCE(dup.item_ids, ARRAY[]::text[]) AS duplicate_item_ids,
                linked.account_count,
                COALESCE(linked.account_names, '') AS account_names,
                linked.newest_transaction_at,
                (EXTRACT(EPOCH FROM now() - linked.newest_transaction_at))::bigint
                    AS transaction_age_seconds
            FROM @plaid_items AS i
            LEFT JOIN LATERAL (
                SELECT
                    count(*)::bigint AS account_count,
                    string_agg(a.name, ', ' ORDER BY a.name) AS account_names,
                    max(t.newest_transaction_at) AS newest_transaction_at
                FROM @plaid_accounts AS a
                LEFT JOIN LATERAL (
                    SELECT max(posted_at) AS newest_transaction_at
                    FROM @plaid_transactions AS p
                    WHERE p.account = a.account
                      AND p.account_id = a.account_id
                ) AS t ON TRUE
                WHERE a.account = i.account
                  AND a.item_id = i.item_id
            ) AS linked ON TRUE
            -- A re-link can mint a SECOND live Item for the same real
            -- accounts (2026-07-25, and again 2026-08-28). Both then sync
            -- and every balance is counted twice while each row reads ok,
            -- so an Item is only ok when no OTHER live Item at the same
            -- institution carries a live account with the same mask, type
            -- and subtype.
            LEFT JOIN LATERAL (
                SELECT array_agg(DISTINCT o.item_id ORDER BY o.item_id) AS item_ids
                FROM @plaid_accounts AS mine
                JOIN @plaid_accounts AS theirs
                  ON theirs.account = mine.account
                 AND theirs.item_id <> mine.item_id
                 AND theirs.mask = mine.mask
                 AND theirs.type = mine.type
                 AND theirs.subtype = mine.subtype
                 AND theirs.is_removed = 0
                JOIN @plaid_items AS o
                  ON o.account = theirs.account
                 AND o.item_id = theirs.item_id
                 AND o.institution_id = i.institution_id
                WHERE mine.account = i.account
                  AND mine.item_id = i.item_id
                  AND mine.is_removed = 0
                  AND mine.mask <> ''
            ) AS dup ON TRUE
            """),
        ]
        for logical, sql in view_sql:
            self._ensure_view(logical, sql)

    def _ensure_simplefin_health_view(self) -> None:
        # The reconciliation surface for the second provider. Plaid and
        # SimpleFIN both report the SAME real accounts, and the ledger's whole
        # job is to land them on one logical account each; this is where that
        # is a row rather than a hunch. It lives with the finance views (not
        # with the SimpleFIN tables) because it reads the ledger's links.
        self._ensure_view(
            "marts_ops_simplefin_account_health",
            """
            CREATE OR REPLACE VIEW @marts_ops_simplefin_account_health AS
            SELECT
                a.account,
                a.account_id,
                a.org_name,
                a.name,
                a.currency,
                a.balance,
                NULLIF(a.balance_at, '1970-01-01 00:00:00+00'::timestamptz) AS balance_at,
                (EXTRACT(EPOCH FROM now() - a.balance_at))::bigint AS balance_age_seconds,
                a.synced_at,
                CASE
                    WHEN conn.status = 'action_required' THEN 'action_required'
                    WHEN conn.status = 'failed' THEN 'failing'
                    WHEN COALESCE(s.status, '') IN ('attention', 'action_required', 'failed') THEN 'attention'
                    WHEN conn.status = 'attention' AND conn_applies.applies THEN 'attention'
                    WHEN s.status IS NULL THEN 'unknown'
                    ELSE 'ok'
                END AS status,
                COALESCE(
                    NULLIF(s.error, ''),
                    CASE WHEN conn.status <> 'attention' OR conn_applies.applies THEN conn.error END,
                    ''
                ) AS error,
                NULLIF(s.last_synced_at, '1970-01-01 00:00:00+00'::timestamptz) AS last_synced_at,
                tx.newest_transaction_at,
                tx.transactions_30d,
                l.account_id AS ledger_account_id,
                l.match_method,
                CASE WHEN plaid_link.account_id IS NOT NULL THEN 1 ELSE 0 END::bigint AS shared_with_plaid,
                -- Appended: what net worth actually quotes for the ledger
                -- account, and from which provider, beside the newest movement
                -- Plaid has posted. A bridge balance that lost the day to
                -- Plaid shows here as net_worth_source = 'plaid' with a
                -- plaid_newest_transaction_at later than newest_transaction_at.
                nw.value AS net_worth_value,
                nw.source AS net_worth_source,
                plaid_tx.newest_transaction_at AS plaid_newest_transaction_at
            FROM @simplefin_accounts AS a
            LEFT JOIN @simplefin_sync_state AS s
              ON s.account = a.account AND s.account_id = a.account_id
            LEFT JOIN @simplefin_sync_state AS conn
              ON conn.account = a.account AND conn.account_id = ''
            -- The bridge's per-connection message names one institution
            -- ("Connection to <org> may need attention"). It colours that
            -- institution's accounts only; a message naming none of the
            -- linked institutions still colours every account. On 2026-10-03
            -- the mortgage servicer's re-login request read `attention` on
            -- both credit cards, which were current to the hour.
            LEFT JOIN LATERAL (
                SELECT
                    position(lower(a.org_name) IN lower(COALESCE(conn.error, ''))) > 0
                    OR NOT EXISTS (
                        SELECT 1 FROM @simplefin_accounts AS other
                        WHERE other.account = a.account AND other.is_removed = 0
                          AND other.org_name <> ''
                          AND position(lower(other.org_name) IN lower(COALESCE(conn.error, ''))) > 0
                    ) AS applies
            ) AS conn_applies ON TRUE
            LEFT JOIN LATERAL (
                SELECT
                    NULLIF(max(t.posted_at), '1970-01-01 00:00:00+00'::timestamptz) AS newest_transaction_at,
                    count(*) FILTER (WHERE t.posted_at >= now() - interval '30 days')::bigint AS transactions_30d
                FROM @simplefin_transactions AS t
                WHERE t.account = a.account AND t.account_id = a.account_id AND t.is_removed = 0
            ) AS tx ON TRUE
            LEFT JOIN @finance_account_links AS l
              ON l.source = 'simplefin' AND l.account = a.account AND l.source_account_key = a.account_id
            LEFT JOIN LATERAL (
                SELECT p.account_id
                FROM @finance_account_links AS p
                JOIN @plaid_accounts AS pa
                  ON pa.account = p.account AND pa.account_id = p.source_account_key AND pa.is_removed = 0
                WHERE p.source = 'plaid' AND p.account_id = l.account_id
                LIMIT 1
            ) AS plaid_link ON TRUE
            LEFT JOIN @marts_finance_net_worth AS nw
              ON nw.account_id = l.account_id
            LEFT JOIN LATERAL (
                SELECT NULLIF(max(pt.posted_at), '1970-01-01 00:00:00+00'::timestamptz) AS newest_transaction_at
                FROM @finance_account_links AS p
                JOIN @plaid_transactions AS pt
                  ON pt.account = p.account AND pt.account_id = p.source_account_key
                WHERE p.source = 'plaid' AND p.account_id = l.account_id
                  AND pt.pending = 0 AND pt.is_removed = 0
            ) AS plaid_tx ON TRUE
            WHERE a.is_removed = 0
            """,
        )

    def _ensure_finance_ledger_mart_views(self) -> None:
        # Each account contributes its single latest observation. Same-day
        # ties resolve by kind: balance (institution-authoritative) beats
        # principal beats valuation.
        kind_rank = "CASE o.kind WHEN 'balance' THEN 0 WHEN 'principal' THEN 1 ELSE 2 END"
        # Same day, same kind, two providers: the one whose stamp is the
        # INSTITUTION's beats the one whose stamp is a poll. A SimpleFIN
        # balance carries the bridge's `balance-date`; a Plaid balance carries
        # only the moment Plaid was asked, and Plaid polls every 30 minutes,
        # so on observed_at alone Plaid would win every same-day tie while
        # its number lagged. Measured 2026-09-27 on Capital One: Plaid 10.00
        # at 13:30, the bridge 50.00 at 12:56 -- and 50.00 is 10.00 plus the
        # two purchases Plaid had not posted yet. A newer DAY still wins
        # outright; this only breaks the same-day tie.
        #
        # The preference is a claim that the bridge is fresher, and the flows
        # say whether it is: the bridge refreshes about once a day, Plaid
        # through the day. Measured 2026-09-29: the bridge's 01:00 balance
        # read 50.00 with nothing posted after 09-26 while Plaid had posted
        # nine purchases dated 09-28 and read 200.00, and net worth quoted
        # 50.00 all day. So a bridge balance that has not seen the newest
        # movement Plaid has POSTED for the account by that day ranks behind
        # Plaid's; with no such evidence the bridge still wins the day.
        source_rank = (
            "CASE WHEN o.source <> 'simplefin' THEN 1 "
            f"WHEN {_bridge_balance_is_behind_plaid_sql('o.account_id', 'o.as_of')} THEN 2 "
            "ELSE 0 END"
        )
        # Observation kinds that are facts about an account but NOT what it is
        # worth today. They are stored in the same table on purpose — the
        # ledger holds facts, and status is derived at read time — so every
        # reader of a VALUE must filter them out explicitly. Two of them are
        # incidents: a Schedule K-1's tax-basis capital sat in net worth beside
        # the same fund's NAV (double-counted, on two incompatible measures),
        # and an unfunded capital commitment had nowhere to live at all.
        # Mirrors NON_VALUE_OBSERVATION_KINDS in finance_ledger.py; the test
        # named there fails if the two lists drift.
        value_kinds = "o.kind NOT IN ('tax_basis', 'commitment', 'called_capital', 'unfunded_commitment')"
        self._ensure_view(
            "marts_finance_net_worth",
            f"""
            CREATE OR REPLACE VIEW @marts_finance_net_worth AS
            SELECT
                a.account_id,
                a.account,
                a.name,
                a.kind,
                a.side,
                a.currency,
                a.institution,
                a.mask,
                o.kind AS observation_kind,
                o.as_of,
                o.value,
                o.source,
                o.observed_at,
                CASE WHEN a.side = 'liability' THEN -o.value ELSE o.value END AS signed_value,
                -- Appended, never inserted: CREATE OR REPLACE VIEW only
                -- tolerates new columns at the end.
                --
                -- A net worth is only as current as its stalest input, and the
                -- manual sources have no pipeline SLA (the upload is `manual`
                -- on /pipelines). Measured 2026-08-26 the private-fund
                -- valuation was 4.5 months old and the mortgage 8 weeks, with
                -- nothing flagging either. Each account kind carries the
                -- refresh its source can honestly promise: Plaid balances land
                -- daily; a mortgage statement is monthly; property, vehicle and
                -- fund valuations are quarterly documents. `late` is past the
                -- interval, `stale` past three of them.
                (CURRENT_DATE - o.as_of)::bigint AS age_days,
                CASE a.kind
                    WHEN 'mortgage' THEN 35
                    WHEN 'property' THEN 120
                    WHEN 'vehicle' THEN 120
                    WHEN 'private_fund' THEN 120
                    WHEN 'receivable' THEN 120
                    WHEN 'other' THEN 120
                    ELSE 3
                END::bigint AS expected_refresh_days,
                CASE
                    WHEN (CURRENT_DATE - o.as_of) > 3 * CASE a.kind
                        WHEN 'mortgage' THEN 35
                        WHEN 'property' THEN 120
                        WHEN 'vehicle' THEN 120
                        WHEN 'private_fund' THEN 120
                        WHEN 'receivable' THEN 120
                        WHEN 'other' THEN 120
                        ELSE 3 END THEN 'stale'
                    WHEN (CURRENT_DATE - o.as_of) > CASE a.kind
                        WHEN 'mortgage' THEN 35
                        WHEN 'property' THEN 120
                        WHEN 'vehicle' THEN 120
                        WHEN 'private_fund' THEN 120
                        WHEN 'receivable' THEN 120
                        WHEN 'other' THEN 120
                        ELSE 3 END THEN 'late'
                    ELSE 'ok'
                END AS staleness
            FROM @finance_accounts AS a
            JOIN LATERAL (
                SELECT o.kind, o.as_of, o.value, o.source, o.observed_at
                FROM @finance_observations AS o
                WHERE o.account_id = a.account_id AND {value_kinds}
                ORDER BY o.as_of DESC, {kind_rank}, {source_rank}, o.observed_at DESC
                LIMIT 1
            ) AS o ON TRUE
            """,
        )
        self._ensure_view(
            "marts_finance_net_worth_history",
            f"""
            CREATE OR REPLACE VIEW @marts_finance_net_worth_history AS
            WITH days AS (
                SELECT generate_series(
                    (SELECT min(as_of) FROM @finance_observations),
                    CURRENT_DATE,
                    interval '1 day'
                )::date AS day
            ),
            account_days AS (
                SELECT d.day, a.side, o.value
                FROM days AS d
                CROSS JOIN @finance_accounts AS a
                LEFT JOIN LATERAL (
                    SELECT o.value
                    FROM @finance_observations AS o
                    WHERE o.account_id = a.account_id AND o.as_of <= d.day AND {value_kinds}
                    ORDER BY o.as_of DESC, {kind_rank}, {source_rank}, o.observed_at DESC
                    LIMIT 1
                ) AS o ON TRUE
            )
            SELECT
                day,
                SUM(CASE WHEN side = 'asset' THEN value ELSE 0 END) AS assets,
                SUM(CASE WHEN side = 'liability' THEN value ELSE 0 END) AS liabilities,
                SUM(CASE WHEN side = 'liability' THEN -value ELSE value END) AS net_worth
            FROM account_days
            WHERE value IS NOT NULL
            GROUP BY day
            """,
        )
        # The ledger read surface REPLACES the old plaid passthrough views of
        # the same names (different columns — _ensure_view drops and recreates
        # when CREATE OR REPLACE refuses).
        self._ensure_view(
            "marts_finance_accounts",
            f"""
            CREATE OR REPLACE VIEW @marts_finance_accounts AS
            SELECT
                a.account_id,
                a.account,
                a.name,
                a.kind,
                a.side,
                a.currency,
                a.institution,
                a.mask,
                o.value AS latest_value,
                o.as_of AS latest_as_of,
                o.kind AS latest_observation_kind,
                o.source AS latest_observation_source,
                a.created_at,
                a.updated_at
            FROM @finance_accounts AS a
            LEFT JOIN LATERAL (
                SELECT o.kind, o.as_of, o.value, o.source
                FROM @finance_observations AS o
                WHERE o.account_id = a.account_id AND {value_kinds}
                ORDER BY o.as_of DESC, {kind_rank}, {source_rank}, o.observed_at DESC
                LIMIT 1
            ) AS o ON TRUE
            """,
        )
        # Unfunded capital is a real future cash obligation, and until 2026-08-27
        # it appeared nowhere in the model: a five-figure uncalled commitment to
        # a private fund was invisible in every finance surface, even though the
        # capital call notices stating it were in the corpus. It is deliberately NOT a
        # liability in net worth -- a commitment is contingent on the fund
        # calling it, and booking it as debt would make net worth disagree with
        # every statement -- so it gets its own read surface instead.
        self._ensure_view(
            "marts_finance_commitments",
            """
            CREATE OR REPLACE VIEW @marts_finance_commitments AS
            SELECT
                a.account_id,
                a.account,
                a.name,
                a.kind,
                a.institution,
                a.currency,
                c.as_of,
                c.committed,
                c.called,
                -- The document's own figure, NULL when it did not print one.
                c.unfunded AS unfunded_stated,
                -- What is actually still owed. A NULL `unfunded` read as "no
                -- obligation" is backwards -- it means the document was silent,
                -- not that the commitment is discharged -- so fall back to
                -- committed - called. Floored at zero because an SPV routinely
                -- calls slightly MORE than the subscription (fees), and a
                -- negative "still owed" is not a refund. Written as a CASE and
                -- not COALESCE(..., GREATEST(...)): GREATEST IGNORES its NULL
                -- arguments, so a subscription that states committed with no
                -- call yet would derive GREATEST(NULL, 0) = 0 and publish the
                -- whole obligation as "nothing owed" -- the exact reading this
                -- column exists to stop. Underivable stays NULL.
                CASE
                    WHEN c.unfunded IS NOT NULL THEN c.unfunded
                    WHEN c.committed IS NOT NULL AND c.called IS NOT NULL
                        THEN GREATEST(c.committed - c.called, 0)
                END AS unfunded,
                CASE
                    WHEN c.unfunded IS NOT NULL THEN 'stated'
                    WHEN c.committed IS NOT NULL AND c.called IS NOT NULL THEN 'derived'
                    ELSE 'unknown'
                END AS unfunded_basis,
                (CURRENT_DATE - c.as_of)::bigint AS age_days
            FROM @finance_accounts AS a
            JOIN LATERAL (
                SELECT
                    o.as_of,
                    max(o.value) FILTER (WHERE o.kind = 'commitment') AS committed,
                    max(o.value) FILTER (WHERE o.kind = 'called_capital') AS called,
                    max(o.value) FILTER (WHERE o.kind = 'unfunded_commitment') AS unfunded
                FROM @finance_observations AS o
                WHERE o.account_id = a.account_id
                  AND o.kind IN ('commitment', 'called_capital', 'unfunded_commitment')
                GROUP BY o.as_of
                ORDER BY o.as_of DESC
                LIMIT 1
            ) AS c ON TRUE
            """,
        )
        self._ensure_view(
            "marts_finance_transactions",
            f"""
            CREATE OR REPLACE VIEW @marts_finance_transactions AS
            SELECT
                t.transaction_id,
                t.account_id,
                a.account,
                a.name AS account_name,
                a.kind AS account_kind,
                a.side,
                a.institution,
                a.mask,
                t.posted_at,
                -- Signed: positive = inflow to the account (Plaid's
                -- positive-out amounts were negated at ledger ingest).
                t.amount,
                t.currency,
                t.description,
                t.merchant,
                t.pending,
                t.source,
                CASE WHEN t.source = 'capital_one_alert' THEN
                    COALESCE(alert.match_method, 'needs_review')
                    WHEN t.pending = 1 THEN 'pending'
                    ELSE 'posted' END AS reconciliation_status,
                CASE WHEN t.pending = 0 THEN t.amount ELSE 0::numeric END AS settled_amount,
                -- Retired/unconfirmed/review-needed email evidence is retained
                -- for audit but is neither settled nor active pending spending.
                CASE WHEN t.pending = 1 AND (
                    t.source <> 'capital_one_alert' OR alert.match_method = 'provisional'
                ) THEN t.amount ELSE 0::numeric END AS active_pending_amount
            FROM @finance_transactions AS t
            JOIN @finance_accounts AS a ON a.account_id = t.account_id
            LEFT JOIN LATERAL (
                SELECT l.match_method FROM @finance_transaction_links l
                WHERE t.source = 'capital_one_alert' AND l.source = 'capital_one_alert'
                  AND l.transaction_id = t.transaction_id LIMIT 1
            ) AS alert ON TRUE
            """,
        )
        # Cross-source security trades. The plaid-only passthrough at
        # marts_finance.investment_transactions stays for Plaid drill-down;
        # this is the one that reaches back past Plaid's 730-day window.
        self._ensure_view(
            "marts_finance_security_transactions",
            """
            CREATE OR REPLACE VIEW @marts_finance_security_transactions AS
            SELECT
                t.transaction_id,
                t.account_id,
                a.account,
                a.name AS account_name,
                a.kind AS account_kind,
                a.institution,
                a.mask,
                t.security_key,
                t.ticker,
                t.cusip,
                t.security_name,
                t.asset_class,
                t.trade_date,
                t.side,
                t.quantity,
                -- Per quantity unit: per share for equities, per contract for
                -- options (statement option premiums are normalized by 100).
                -- 0 is the NOT NULL sentinel for "the document printed none";
                -- no real trade has a zero price or a zero amount.
                NULLIF(t.price, 0) AS price,
                NULLIF(t.amount, 0) AS amount,
                t.fees,
                t.currency,
                -- 1 when the price was computed from amount/quantity because
                -- the document did not print one.
                t.price_is_derived,
                t.source
            FROM @finance_security_transactions AS t
            JOIN @finance_accounts AS a ON a.account_id = t.account_id
            """,
        )
        # Lots joined to the latest price we have, so an open lot carries an
        # unrealized gain. Price comes from Plaid's current holding for the
        # same ticker; a lot in a security Plaid does not report keeps a NULL
        # market value rather than borrowing a stale one.
        self._ensure_view(
            "marts_finance_tax_lots",
            """
            CREATE OR REPLACE VIEW @marts_finance_tax_lots AS
            WITH latest_price AS (
                SELECT DISTINCT ON (upper(s.ticker_symbol))
                       upper(s.ticker_symbol) AS ticker,
                       h.institution_price AS price,
                       h.institution_price_as_of AS price_as_of
                FROM @plaid_investment_holdings AS h
                JOIN @plaid_investment_securities AS s
                  ON s.account = h.account AND s.security_id = h.security_id
                WHERE s.ticker_symbol <> '' AND s.ticker_symbol IS NOT NULL
                ORDER BY upper(s.ticker_symbol),
                         h.institution_price_as_of DESC,
                         h.synced_at DESC,
                         h.account,
                         h.security_id
            )
            SELECT
                l.lot_id,
                l.account_id,
                a.account,
                a.name AS account_name,
                a.kind AS account_kind,
                a.institution,
                a.mask,
                l.security_key,
                t.ticker,
                t.security_name,
                t.asset_class,
                -- Absence is written as a sentinel in the NOT NULL fact table
                -- and restored to NULL here, so no reader sees 1970 as a date
                -- or a 0 basis it could mistake for a free acquisition.
                NULLIF(l.acquired_on, '1970-01-01'::date) AS acquired_on,
                NULLIF(l.disposed_on, '1970-01-01'::date) AS disposed_on,
                l.status,
                l.term,
                l.method,
                l.basis_known,
                l.quantity,
                l.quantity_remaining,
                CASE WHEN l.basis_known = 1 THEN l.cost_per_unit END AS cost_per_unit,
                CASE WHEN l.basis_known = 1 THEN l.cost_basis END AS cost_basis,
                CASE WHEN l.basis_known = 1 THEN l.cost_basis_remaining END AS cost_basis_remaining,
                l.proceeds,
                CASE WHEN l.basis_known = 1 THEN l.realized_gain END AS realized_gain,
                p.price AS latest_price,
                p.price_as_of AS latest_price_as_of,
                CASE WHEN p.price IS NOT NULL
                     THEN round((l.quantity_remaining * p.price)::numeric, 2) END AS market_value,
                CASE WHEN p.price IS NOT NULL AND l.basis_known = 1
                     THEN round((l.quantity_remaining * p.price - l.cost_basis_remaining)::numeric, 2)
                     END AS unrealized_gain,
                l.acquired_source,
                l.opening_transaction_id
            FROM @finance_tax_lots AS l
            JOIN @finance_accounts AS a ON a.account_id = l.account_id
            LEFT JOIN LATERAL (
                SELECT st.ticker, st.security_name, st.asset_class
                FROM @finance_security_transactions AS st
                WHERE st.security_key = l.security_key
                ORDER BY st.ticker DESC, st.trade_date DESC
                LIMIT 1
            ) AS t ON TRUE
            -- Only equities are priced from Plaid holdings: an option contract
            -- shares the underlying's ticker and would otherwise be valued as
            -- though it were 100x-cheaper stock.
            LEFT JOIN latest_price AS p
              ON p.ticker = upper(t.ticker) AND t.asset_class = 'spot'
            """,
        )
        # How much of each position actually has a reconstructed lot history.
        # An agent asking "what are my returns since I bought in" must be able
        # to see that a position is 0% reconstructed instead of silently
        # trusting an aggregate cost basis with no acquisition date behind it.
        self._ensure_view(
            "marts_finance_position_coverage",
            """
            CREATE OR REPLACE VIEW @marts_finance_position_coverage AS
            WITH held AS (
                SELECT a.account_id,
                       upper(s.ticker_symbol) AS ticker,
                       sum(h.quantity::numeric) AS quantity_held,
                       sum(h.cost_basis::numeric) AS reported_cost_basis
                FROM @plaid_investment_holdings AS h
                JOIN @plaid_investment_securities AS s
                  ON s.account = h.account AND s.security_id = h.security_id
                JOIN @finance_account_links AS fl
                  ON fl.source = 'plaid' AND fl.account = h.account
                 AND fl.source_account_key = h.account_id
                JOIN @finance_accounts AS a ON a.account_id = fl.account_id
                WHERE h.quantity > 0
                  AND s.ticker_symbol <> '' AND s.ticker_symbol IS NOT NULL
                  AND upper(s.ticker_symbol) NOT LIKE 'CUR:%'
                  -- Money-market sweep vehicles (SPAXX and friends) are cash:
                  -- their basis IS their value and their "trades" are sweeps
                  -- no statement prints, so coverage against them is pure
                  -- basis_mismatch noise.
                  AND lower(coalesce(s.type, '')) <> 'cash'
                GROUP BY 1, 2
            ), reconstructed AS (
                SELECT l.account_id,
                       upper(t.ticker) AS ticker,
                       sum(l.quantity_remaining) AS quantity_with_lots,
                       sum(CASE WHEN l.basis_known = 1 THEN l.quantity_remaining ELSE 0 END)
                           AS quantity_with_known_basis,
                       sum(CASE WHEN l.basis_known = 1 THEN l.cost_basis_remaining ELSE 0 END)
                           AS reconstructed_cost_basis,
                       min(NULLIF(l.acquired_on, '1970-01-01'::date)) AS earliest_acquisition
                FROM @finance_tax_lots AS l
                LEFT JOIN LATERAL (
                    SELECT st.ticker, st.asset_class
                    FROM @finance_security_transactions AS st
                    WHERE st.security_key = l.security_key
                    ORDER BY st.ticker DESC, st.trade_date DESC
                    LIMIT 1
                ) AS t ON TRUE
                -- Same ticker gate the held side applies: a lot whose
                -- security never printed a symbol has nothing to compare
                -- against and would report as a nameless phantom position.
                WHERE l.status = 'open' AND t.asset_class = 'spot'
                  AND COALESCE(t.ticker, '') <> ''
                GROUP BY 1, 2
            ), covered_accounts AS (
                -- Accounts whose holdings plaid actually reports. Only for
                -- these does "no holding" mean something: a statement-only
                -- account has no holdings feed to disagree with, and judging
                -- its lots against silence would make every reconstructed
                -- position look broken.
                SELECT DISTINCT account_id FROM held
            ), positions AS (
                -- FULL join, not held-driven: open lots for a security the
                -- account does NOT hold produced no row at all, so the one
                -- signature of cross-account double-booking was invisible
                -- here. A brokerage's crypto statements were booked against
                -- its cash-brokerage account for six weeks, carrying open lots
                -- against a position that account never held, and this view
                -- reported the real crypto account 'complete' throughout.
                SELECT
                    COALESCE(held.account_id, r.account_id) AS account_id,
                    COALESCE(held.ticker, r.ticker) AS ticker,
                    COALESCE(held.quantity_held, 0) AS quantity_held,
                    COALESCE(held.reported_cost_basis, 0) AS reported_cost_basis,
                    held.account_id IS NOT NULL AS is_held,
                    r.quantity_with_lots,
                    r.quantity_with_known_basis,
                    r.reconstructed_cost_basis,
                    r.earliest_acquisition
                FROM held
                FULL OUTER JOIN reconstructed AS r
                  ON r.account_id = held.account_id AND r.ticker = held.ticker
            )
            SELECT
                p.account_id,
                a.name AS account_name,
                a.institution,
                a.mask,
                p.ticker,
                p.quantity_held,
                COALESCE(p.quantity_with_lots, 0) AS quantity_with_lots,
                COALESCE(p.quantity_with_known_basis, 0) AS quantity_with_known_basis,
                p.reported_cost_basis,
                p.reconstructed_cost_basis,
                CASE WHEN p.reconstructed_cost_basis IS NOT NULL
                     THEN p.reconstructed_cost_basis - p.reported_cost_basis
                     END AS basis_difference,
                p.earliest_acquisition,
                CASE WHEN p.quantity_held > 0
                     THEN round(
                         least(COALESCE(p.quantity_with_known_basis, 0), p.quantity_held)
                         / p.quantity_held * 100, 1)
                     END AS pct_quantity_with_basis,
                -- The percentage alone can only understate a problem: it is
                -- capped at 100, so a position holding MORE open lots than
                -- shares (a disposal we have no record of, e.g. shares sold in
                -- a month whose statement was never uploaded) would read as a
                -- clean 100%. That case gets its own status instead.
                CASE
                    WHEN NOT p.is_held THEN 'no_holding'
                    WHEN COALESCE(p.quantity_with_lots, 0) = 0 THEN 'none'
                    WHEN p.quantity_with_lots > p.quantity_held * 1.001
                        THEN 'lots_exceed_holding'
                    WHEN COALESCE(p.quantity_with_known_basis, 0) >= p.quantity_held * 0.999
                         AND abs(p.reconstructed_cost_basis - p.reported_cost_basis)
                             > greatest(0.02::numeric, abs(p.reported_cost_basis) * 0.001)
                        THEN 'basis_mismatch'
                    WHEN COALESCE(p.quantity_with_known_basis, 0) >= p.quantity_held * 0.999
                        THEN 'complete'
                    ELSE 'partial'
                END AS coverage_status
            FROM positions AS p
            JOIN @finance_accounts AS a ON a.account_id = p.account_id
            WHERE p.is_held OR p.account_id IN (SELECT account_id FROM covered_accounts)
            """,
        )
        self._ensure_account_freshness_mart_view()

    def _ensure_account_freshness_mart_view(self) -> None:
        """Per-account transaction recency, judged against the account's own cadence.

        ``marts_ops.table_freshness`` answers "is this table still being
        written to"; nothing answered "is this *account* still being written
        to", and the difference hid a four-month gap on one credit card inside
        a table that never stopped looking current. See the rationale block in
        ``pipeline_health.py`` for the incident and how the thresholds were
        chosen.

        Status is derived here rather than stored, for the same reason the
        pipeline health views derive theirs: a stored verdict keeps asserting
        itself long after whatever produced it stopped running. Every input is
        measured live off the ledger, which is small (~15k transactions) and
        indexed on ``(account_id, posted_at DESC)``, so the whole view is an
        index-only pass rather than something needing a collector.
        """
        baseline = f"make_interval(days => {ACCOUNT_BASELINE_MAX_DAYS})"
        self._ensure_view(
            "marts_finance_account_freshness",
            f"""
            CREATE OR REPLACE VIEW @marts_finance_account_freshness AS
            WITH last_txn AS (
                SELECT
                    account_id,
                    max(posted_at) AS last_transaction_at,
                    count(*)::bigint AS transaction_count
                FROM @finance_transactions
                GROUP BY account_id
            ),
            -- Intervals between consecutive transactions, ending at the
            -- account's last one. Anchoring to the last transaction rather than
            -- now() is what stops a long silence from diluting the very
            -- baseline it should be measured against.
            all_gaps AS (
                SELECT
                    t.account_id,
                    t.posted_at,
                    EXTRACT(EPOCH FROM t.posted_at - lag(t.posted_at) OVER (
                        PARTITION BY t.account_id ORDER BY t.posted_at
                    )) AS gap_seconds
                FROM @finance_transactions AS t
                JOIN last_txn AS l ON l.account_id = t.account_id
                WHERE t.posted_at > l.last_transaction_at - {baseline}
                  AND t.posted_at <= l.last_transaction_at
            ),
            -- Most recent N intervals, counted in intervals rather than days:
            -- a fixed span of days holds hundreds for a daily-use card and a
            -- handful for a monthly one, which would leave every slow account
            -- below the minimum and permanently unjudged.
            recent_gaps AS (
                SELECT
                    account_id,
                    gap_seconds,
                    row_number() OVER (
                        PARTITION BY account_id ORDER BY posted_at DESC
                    ) AS recency
                FROM all_gaps
                WHERE gap_seconds IS NOT NULL
            ),
            cadence AS (
                SELECT
                    account_id,
                    count(*)::bigint AS baseline_gaps,
                    percentile_cont({ACCOUNT_BASELINE_PERCENTILE})
                        WITHIN GROUP (ORDER BY gap_seconds) AS typical_gap_seconds
                FROM recent_gaps
                WHERE recency <= {ACCOUNT_BASELINE_GAPS}
                GROUP BY account_id
            ),
            measured AS (
                SELECT
                    a.account_id,
                    a.account,
                    a.name,
                    a.kind,
                    a.side,
                    a.institution,
                    a.mask,
                    l.last_transaction_at,
                    COALESCE(l.transaction_count, 0)::bigint AS transaction_count,
                    COALESCE(c.baseline_gaps, 0)::bigint AS baseline_gaps,
                    GREATEST(
                        c.typical_gap_seconds,
                        {ACCOUNT_MIN_EXPECTED_GAP_SECONDS}
                    ) AS expected_gap_seconds,
                    EXTRACT(EPOCH FROM now() - l.last_transaction_at) AS quiet_seconds
                FROM @finance_accounts AS a
                LEFT JOIN last_txn AS l ON l.account_id = a.account_id
                LEFT JOIN cadence AS c ON c.account_id = a.account_id
            )
            SELECT
                account_id,
                account,
                name,
                kind,
                side,
                institution,
                mask,
                last_transaction_at,
                transaction_count,
                baseline_gaps,
                expected_gap_seconds::bigint AS expected_gap_seconds,
                quiet_seconds::bigint AS quiet_seconds,
                round((quiet_seconds / expected_gap_seconds)::numeric, 2) AS quiet_ratio,
                CASE
                    -- Valuation-only accounts (a house, a car, a private fund)
                    -- have observations but never transactions. Silence is
                    -- their normal state, not a fault.
                    WHEN last_transaction_at IS NULL THEN 'no_transactions'
                    -- Too few measured intervals for a percentile to mean
                    -- anything. Reported, not judged.
                    WHEN baseline_gaps < {ACCOUNT_MIN_BASELINE_GAPS} THEN 'sparse'
                    WHEN quiet_seconds
                        > expected_gap_seconds * {ACCOUNT_STALE_MULTIPLIER} THEN 'stale'
                    WHEN quiet_seconds
                        > expected_gap_seconds * {ACCOUNT_LATE_MULTIPLIER} THEN 'late'
                    ELSE 'ok'
                END AS status
            FROM measured
            """,
        )

    def _ensure_receipt_mart_views(self) -> None:
        # Every ledger transaction stays visible. The joined row contains the
        # durable search decision and, only for a verified high-confidence
        # match, receipt facts produced by that same agent operation.
        self._ensure_view(
            "marts_transaction_receipts",
            """
            CREATE OR REPLACE VIEW @marts_transaction_receipts AS
            SELECT
                t.transaction_id,
                t.account_id,
                t.posted_at,
                t.amount,
                t.currency AS transaction_currency,
                t.merchant,
                t.description,
                NULLIF(r.record_id, '') AS record_id,
                NULLIF(r.summary, '') AS receipt_summary,
                CASE WHEN r.decision = 'receipt_found' THEN r.line_items_json END AS line_items_json,
                NULLIF(r.merchant_name, '') AS receipt_merchant,
                NULLIF(r.merchant_location, '') AS merchant_location,
                NULLIF(r.purchased_at, '1970-01-01'::date) AS purchased_at,
                NULLIF(r.currency, '') AS receipt_currency,
                NULLIF(r.total, 0) AS receipt_total,
                NULLIF(r.tax, 0) AS receipt_tax,
                NULLIF(r.tip, 0) AS receipt_tip,
                NULLIF(r.order_id, '') AS order_id,
                NULLIF(r.card_last4, '') AS card_last4,
                NULLIF(r.primary_source, '') AS receipt_source,
                NULLIF(r.primary_native_id, '') AS receipt_native_id,
                NULLIF(r.match_confidence, '') AS link_confidence,
                NULLIF(r.match_reason, '') AS link_reason,
                r.decision AS receipt_decision,
                r.reasoning AS receipt_reasoning,
                r.sources_searched_json,
                r.evidence_json,
                r.attempt_count,
                r.last_attempt_at,
                r.settled,
                r.ai_model,
                r.ai_processed_at
            FROM @finance_transactions AS t
            LEFT JOIN @receipt_transaction_receipts AS r
                ON r.transaction_id = t.transaction_id
            """,
        )
