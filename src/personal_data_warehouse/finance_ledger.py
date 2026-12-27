"""Finance ledger: the derived stocks-and-flows layer over the finance sources.

Every finance source is a witness to one of two fact types: a **flow** (money
moved: a transaction) or a **stock** (something was worth X at time T: a
balance, valuation, or principal). This runner resolves raw source rows into
logical `derived_finance.accounts` (via `derived_finance.account_links`, the photos-identity
pattern: raw rows never learn about identity), appends per-day
`derived_finance.observations`, and builds the unified deduped `derived_finance.transactions`
ledger (via `derived_finance.transaction_links`). Net worth is the latest observation
per account summed by side — read through `marts_finance.net_worth` /
`marts_finance.net_worth_history`; transactions through
`marts_finance.transactions`.

Sign convention: ledger amounts are signed NUMERIC, **positive = inflow to
the account**. Plaid reports positive-out (in both the transactions and the
investments products), so Plaid amounts are negated at ingest; document
transactions carry an explicit in/out direction.

Plaid contributes two flow feeds: `plaid_transactions` (depository/credit
accounts) and `plaid_investment_transactions` (brokerage/IRA accounts, whose
entire activity — cash movements and trades — arrives via the investments
product). Each account's movements arrive via exactly one feed.

The ledger stores facts only. Categories and other opinions belong to future
enrichment layers, never to these tables.

Replayability contract: this runner never mutates raw source rows. Accounts and
links are append-or-update; manual observations, transactions, and their links
are reconciled to the current source rows every run (a Plaid pending row's
ledger row disappears when its posted successor arrives). Plaid observations
remain the irreplaceable daily balance history. Deleting every `finance.*` row
and re-running rebuilds the derivable state identically (ids are deterministic
from source provenance) — pinned by tests/test_finance_ledger.py.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from personal_data_warehouse.capital_one_alerts import (
    REVIEW_NOT_POSTED,
    REVIEW_SETTLED_BY,
    reconcile_alerts,
)
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.securities_ledger import (
    SecurityIdentity,
    SecurityResolver,
    build_tax_lots,
    dedupe_security_trades,
    ASSET_CLASS_OPTION,
    classify_asset_class,
    document_trade_entry,
    option_identity,
    plaid_trade_side,
)


LEDGER_SOURCE_PLAID = "plaid"
LEDGER_SOURCE_SIMPLEFIN = "simplefin"
LEDGER_SOURCE_MANUAL = "manual_finance"

# SimpleFIN prints no account mask; when its account name carries none, the
# account is matched to a Plaid-linked ledger account at the same institution
# by the transactions the two feeds share: this many exact (amount, day ±3)
# pairs, and a unique candidate, or nothing merges.
SIMPLEFIN_OVERLAP_MIN_MATCHES = 3

OBSERVATION_KIND_BALANCE = "balance"
OBSERVATION_KIND_VALUATION = "valuation"
OBSERVATION_KIND_PRINCIPAL = "principal"
# Facts that are NOT this account's current worth, stored beside the ones that
# are. Every reader of a VALUE must exclude them explicitly, because the ledger
# holds facts and derives status at read time -- so the same list appears as
# `value_kinds` in `_ensure_finance_ledger_mart_views` (finance_views.py), which is
# what keeps them out of net worth, and
# `test_every_non_value_observation_kind_is_excluded_from_net_worth` pins the
# two together.
OBSERVATION_KIND_TAX_BASIS = "tax_basis"
OBSERVATION_KIND_COMMITMENT = "commitment"
OBSERVATION_KIND_CALLED_CAPITAL = "called_capital"
OBSERVATION_KIND_UNFUNDED_COMMITMENT = "unfunded_commitment"
# Commitment kinds are per-VEHICLE facts, so two of them on one account-day are
# two different obligations rather than one restated. That makes a
# within-document repeat a conflict here where it is normal for a balance.
COMMITMENT_OBSERVATION_KINDS = (
    OBSERVATION_KIND_COMMITMENT,
    OBSERVATION_KIND_CALLED_CAPITAL,
    OBSERVATION_KIND_UNFUNDED_COMMITMENT,
)
NON_VALUE_OBSERVATION_KINDS = (
    OBSERVATION_KIND_TAX_BASIS,
    OBSERVATION_KIND_COMMITMENT,
    OBSERVATION_KIND_CALLED_CAPITAL,
    OBSERVATION_KIND_UNFUNDED_COMMITMENT,
)

# Whose money a manual document reports, and on what basis. These mirror the
# extraction contract's `reporting_scope` / `value_basis` enums; they are
# repeated rather than imported to keep the ledger free of the extraction
# runner's agent/Docker dependencies, and
# `test_ledger_and_extraction_contract_agree_on_scope_tokens` fails if the two
# ever drift.
REPORTING_SCOPE_ENTITY = "entity"
VALUE_BASIS_TAX = "tax"

# A document group whose key carries no account identifier at all. An
# institution name is a PARTY, not an account: keyed on it alone, every
# document that institution ever sent collapses into one catch-all ledger
# account, and whatever the biggest number in the pile is becomes the owner's
# balance. A fund administrator's `<institution>|` key did exactly that on
# 2026-08-27 -- it swallowed a partnership's own financial statements, three
# unrelated investment vehicles, a tax notice and the owner's real capital
# account statements, then reported the FUND's members' equity as his.
UNIDENTIFIED_ACCOUNT_KEY = ""

# Valuation `measure` (mirrors the extraction contract; pinned by
# `test_ledger_and_extraction_contract_agree_on_scope_tokens`).
VALUATION_MEASURE_POSITION = "position_value"
VALUATION_MEASURE_COST_BASIS = "cost_basis"
VALUATION_MEASURE_REFERENCE = "reference"
VALUATION_MEASURE_UNKNOWN = "unknown"

# Two DOCUMENTS disagreeing about one account-day is a conflict the ledger
# cannot resolve, so it books neither and says so. These bound "disagree":
# below them the two claims are the same fact rounded differently.
OBSERVATION_CONFLICT_ABSOLUTE_TOLERANCE = Decimal("1")
OBSERVATION_CONFLICT_RELATIVE_TOLERANCE = Decimal("0.01")

ACCOUNT_SIDE_ASSET = "asset"
ACCOUNT_SIDE_LIABILITY = "liability"

# Logical account kinds. Plaid covers the linked-institution kinds; manual
# documents introduce property / vehicle / private_fund / receivable accounts.
ACCOUNT_KINDS = (
    "checking",
    "savings",
    "credit",
    "brokerage",
    "ira",
    "mortgage",
    "property",
    "vehicle",
    "private_fund",
    "receivable",
    "other",
)

# Cross-source transaction dedup: a statement transaction merges into a Plaid
# ledger row when the account and amount match exactly and the dates are
# within this many days (posted-vs-statement date drift).
FUZZY_MATCH_MAX_DAYS = 3

# Absence sentinel for NOT NULL day columns (the receipts precedent).
# The marts views NULLIF it back out, so no reader sees 1970 as a date.
_SENTINEL_DATE = date(1970, 1, 1)

_SAVINGS_SUBTYPES = {"savings", "hsa", "cd", "money market"}
_IRA_SUBTYPES = {"ira", "roth", "roth ira", "401k", "403b", "457b", "sep ira", "simple ira", "pension"}
_INVESTMENT_TYPES = {"investment", "brokerage"}


def stable_finance_account_id(source: str, account: str, source_account_key: str) -> str:
    """Deterministic ledger account id from the founding source row's provenance."""
    digest = hashlib.sha256(f"{source}|{account}|{source_account_key}".encode()).hexdigest()
    return f"fa_{digest[:24]}"


def stable_finance_transaction_id(source: str, source_row_key: str) -> str:
    """Deterministic ledger transaction id from the founding source row."""
    digest = hashlib.sha256(f"{source}|{source_row_key}".encode()).hexdigest()
    return f"ft_{digest[:24]}"


def plaid_account_kind_side(type_: str, subtype: str) -> tuple[str, str]:
    t = (type_ or "").strip().lower()
    s = (subtype or "").strip().lower()
    if t == "depository":
        if s == "checking":
            return ("checking", ACCOUNT_SIDE_ASSET)
        if s in _SAVINGS_SUBTYPES:
            return ("savings", ACCOUNT_SIDE_ASSET)
        return ("other", ACCOUNT_SIDE_ASSET)
    if t == "credit":
        return ("credit", ACCOUNT_SIDE_LIABILITY)
    if t == "loan":
        if s == "mortgage":
            return ("mortgage", ACCOUNT_SIDE_LIABILITY)
        return ("other", ACCOUNT_SIDE_LIABILITY)
    if t in _INVESTMENT_TYPES:
        if s in _IRA_SUBTYPES:
            return ("ira", ACCOUNT_SIDE_ASSET)
        return ("brokerage", ACCOUNT_SIDE_ASSET)
    return ("other", ACCOUNT_SIDE_ASSET)


_SIMPLEFIN_MASK_PATTERNS = (
    re.compile(r"\((\d{4})\)\s*$"),
    re.compile(r"(?:[x*•·#…]|\.\.\.|ending(?: in)?|-)\s*(\d{4})\s*$", re.IGNORECASE),
    re.compile(r"\b(\d{4})\s*$"),
)


def simplefin_account_mask(name: str, extra: Mapping[str, Any] | None = None) -> str:
    """The last four digits SimpleFIN's account name (or ``extra``) reveals.

    The bridge reports no mask column, but nearly every institution names an
    account by its last four digits ("Venture X (1002)", "Checking ...1003").
    That is the only identity evidence that can land a SimpleFIN account on
    the ledger account Plaid founded, so it is read here rather than trusted
    to a human map. ``extra`` keys are tried first because a bridge that does
    report a number is more reliable than a name.
    """

    for key in ("mask", "last4", "last-4", "account-number-last4", "account_number_last4"):
        value = str((extra or {}).get(key) or "").strip()
        if value and value[-4:].isdigit():
            return value[-4:]
    text = (name or "").strip()
    for pattern in _SIMPLEFIN_MASK_PATTERNS:
        match = pattern.search(text)
        if match:
            return match.group(1)
    return ""


def simplefin_liability_value(bridge_balance: Decimal, *, plaid_balance: Decimal | None) -> Decimal:
    """The amount owed on a liability, from the bridge's balance.

    The bridge signs from the customer's side (owed = negative), so the owed
    amount is ``-balance`` -- except that it reports a card IN CREDIT as
    negative too: Capital One Savor carried a 12.00 cash-back credit that
    Plaid reported as -12.00 while the bridge also said -12.00, and booking
    it as owed turned an asset into a debt. The bridge's magnitude is right
    and its direction is not evidence, so where Plaid reports the same
    account (Plaid: positive = owed, negative = credit) Plaid's sign decides.
    """
    if plaid_balance is not None and plaid_balance != 0 and bridge_balance != 0:
        return abs(bridge_balance) if plaid_balance > 0 else -abs(bridge_balance)
    return -bridge_balance


def simplefin_account_kind_side(name: str, *, balance: float = 0.0, has_holdings: bool = False) -> tuple[str, str]:
    """Kind/side for a SimpleFIN account, which reports neither.

    The name is the evidence, the balance sign the tiebreak: the bridge signs
    balances from the customer's side, so a negative balance on an account
    whose name says nothing is money owed, not an overdrawn asset.
    """

    lowered = (name or "").lower()
    if any(word in lowered for word in ("mortgage",)):
        return ("mortgage", ACCOUNT_SIDE_LIABILITY)
    if any(word in lowered for word in ("credit", "card", "visa", "mastercard", "amex", "discover", "savor", "venture")):
        return ("credit", ACCOUNT_SIDE_LIABILITY)
    if any(word in lowered for word in ("loan", "line of credit", "heloc")):
        return ("other", ACCOUNT_SIDE_LIABILITY)
    if any(word in lowered for word in ("ira", "roth", "401", "403", "pension", "sep ", "simple ira")):
        return ("ira", ACCOUNT_SIDE_ASSET)
    if has_holdings or any(word in lowered for word in ("brokerage", "investment", "individual", "trading", "crypto")):
        return ("brokerage", ACCOUNT_SIDE_ASSET)
    if "checking" in lowered:
        return ("checking", ACCOUNT_SIDE_ASSET)
    if any(word in lowered for word in ("savings", "money market", "cash management", "hsa", " cd")):
        return ("savings", ACCOUNT_SIDE_ASSET)
    if balance < 0:
        return ("credit", ACCOUNT_SIDE_LIABILITY)
    return ("other", ACCOUNT_SIDE_ASSET)


def document_kind_side(document_type: str, *, name_hint: str = "", account_folder: str = "") -> tuple[str, str]:
    """Kind/side for an account founded by a document (no Plaid counterpart)."""
    doc_type = (document_type or "").strip().lower()
    hint = f"{name_hint} {account_folder}".lower()
    if "vehicle" in doc_type or "vehicle" in hint:
        return ("vehicle", ACCOUNT_SIDE_ASSET)
    if "mortgage" in doc_type or "mortgage" in hint:
        return ("mortgage", ACCOUNT_SIDE_LIABILITY)
    if "property" in doc_type or "real-estate" in hint or "real estate" in hint:
        return ("property", ACCOUNT_SIDE_ASSET)
    if "fund" in doc_type or doc_type == "positions":
        return ("private_fund", ACCOUNT_SIDE_ASSET)
    if "credit" in doc_type:
        return ("credit", ACCOUNT_SIDE_LIABILITY)
    if "brokerage" in doc_type or "investment" in doc_type:
        return ("brokerage", ACCOUNT_SIDE_ASSET)
    if "bank" in doc_type or "checking" in hint:
        if "savings" in hint:
            return ("savings", ACCOUNT_SIDE_ASSET)
        return ("checking", ACCOUNT_SIDE_ASSET)
    if "savings" in hint:
        return ("savings", ACCOUNT_SIDE_ASSET)
    # Money owed TO the owner (personal loans, debt records). Keyed on the
    # explicit "receivable" wording only — a bare "debt"/"loan" doesn't say
    # which side of it the owner is on.
    if "receivable" in doc_type or "receivable" in hint:
        return ("receivable", ACCOUNT_SIDE_ASSET)
    return ("other", ACCOUNT_SIDE_ASSET)


def document_account_folder(original_path: str) -> str:
    """The upload folder segment, or ``""`` when the document was uploaded bare.

    Separate from ``document_account_key`` because only this is evidence a
    HUMAN named the account: the key falls back to ``institution|mask``, and
    that mask came from the agent, so letting the key corroborate a mask lets
    the agent vouch for itself. See ``mask_is_corroborated``.
    """
    parts = [part for part in original_path.split("/") if part]
    return parts[0].strip().lower() if len(parts) > 1 else ""


def document_account_key(*, original_path: str, institution: str, mask: str, filename: str) -> str:
    """Stable per-account key for document-derived accounts.

    The uploader's folder-per-account organization is the most stable
    identity (agent-extracted institution/mask can vary between statements of
    the same account); fall back to institution|mask, then the filename stem.

    Returns ``UNIDENTIFIED_ACCOUNT_KEY`` when the evidence names an
    institution but no account within it. Every other branch identifies ONE
    account -- a folder is one account by the uploader's contract, a mask is
    an account number, a filename is one document. ``institution|`` alone
    identifies a counterparty, and using it as an account key makes a bucket
    that grows to hold every unrelated thing that party ever sent. A caller
    must not book anything against this key; see the entity-scope guard in
    ``FinanceLedgerRunner.sync``.
    """
    parts = [part for part in original_path.split("/") if part]
    if len(parts) > 1:
        return parts[0].strip().lower()
    if mask.strip():
        return f"{_slug(institution)}|{mask.strip()}"
    if institution.strip():
        return UNIDENTIFIED_ACCOUNT_KEY
    return _slug(filename.rsplit(".", 1)[0])


def document_reports_an_entity(extraction: Mapping[str, Any]) -> bool:
    """True when the document reports an ENTITY's own books, not the owner's.

    A fund's unaudited financial statements and its investor's capital account
    statement are the same shape in every other extracted field: both name the
    fund, both print a closing balance, both list transactions. Only
    ``reporting_scope`` tells them apart, and a pre-v3 extraction has none --
    which is read as "not established", not as "entity", because the
    conservative direction here is to keep booking the corpus the ledger
    already depends on. The key guard above is what protects an un-re-extracted
    corpus; this is what protects a document that DOES sit in a real account
    folder.
    """
    return str(extraction.get("reporting_scope") or "").strip().lower() == REPORTING_SCOPE_ENTITY


def document_reports_a_tax_basis(extraction: Mapping[str, Any]) -> bool:
    """True when the document's amounts are a TAX basis, not a market value.

    A Schedule K-1's partner capital account is the motivating case: its
    tax-basis capital sat in net worth beside the same fund's NAV, so one
    position was counted twice AND on two incompatible measures.
    """
    return str(extraction.get("value_basis") or "").strip().lower() == VALUE_BASIS_TAX


def normalize_description(text: str) -> str:
    return re.sub(r"[^a-z0-9 ]+", " ", text.lower()).strip()


def description_similarity(a: str, b: str) -> float:
    tokens_a = set(normalize_description(a).split())
    tokens_b = set(normalize_description(b).split())
    if not tokens_a or not tokens_b:
        return 0.0
    return len(tokens_a & tokens_b) / len(tokens_a | tokens_b)


@dataclass(frozen=True)
class FinanceLedgerSummary:
    accounts_seen: int
    accounts_created: int
    links_created: int
    observations_upserted: int
    transactions_upserted: int = 0
    transactions_merged: int = 0
    transactions_skipped: int = 0
    transactions_removed: int = 0
    alerts_withheld: int = 0
    alerts_needing_review: int = 0
    accounts_merged: int = 0
    accounts_pruned: int = 0
    masks_cleared: int = 0
    links_relinked: int = 0
    links_removed: int = 0
    observations_removed: int = 0
    # Documents the ledger refused to book, and why. Both are expected to be
    # small and stable; a jump means either a new institution is uploading to
    # the corpus root or an entity's books arrived where an investor's
    # statement used to.
    documents_withheld_evidence: int = 0
    documents_withheld_entity: int = 0
    documents_withheld_unidentified: int = 0
    observation_conflicts: int = 0
    # Valuation account-days a multi-account document could not attribute:
    # its lines named OTHER ledger accounts but never this folder's own, so
    # its total is somebody's portfolio, not this account's value.
    valuations_withheld_unattributed: int = 0
    security_trades_upserted: int = 0
    security_trades_merged: int = 0
    security_trades_removed: int = 0
    tax_lots_built: int = 0


class FinanceLedgerRunner:
    def __init__(
        self,
        *,
        warehouse: PostgresWarehouse,
        logger: logging.Logger | None = None,
        now: datetime | None = None,
    ) -> None:
        self._warehouse = warehouse
        self._logger = logger or logging.getLogger(__name__)
        self._now = now
        # Account-days two documents disagreed about, so the ledger booked
        # neither. Nonzero means a source document needs a human.
        self._observation_conflicts = 0
        self._valuations_withheld_unattributed = 0

    def sync(self) -> FinanceLedgerSummary:
        self._observation_conflicts = 0
        self._valuations_withheld_unattributed = 0
        self._warehouse.ensure_finance_tables()
        # The ledger consumes manual_finance extractions; ensure that source's
        # tables so a fresh schema (or a deploy where the extraction asset has
        # not run yet) doesn't fail the scan.
        self._warehouse.ensure_manual_finance_tables()
        now = self._now or datetime.now(tz=UTC)
        sync_version = int(now.timestamp() * 1_000_000)

        existing_created_at = self._load_account_created_at()
        accounts_created = 0
        links_created = 0
        links_relinked = 0
        observation_rows: list[dict[str, Any]] = []

        # --- plaid accounts + daily balance observations -----------------------
        plaid_accounts = self._load_plaid_accounts()
        # A dead Item (action_required: login expired, NO_ACCOUNTS, ...) stops
        # updating base_plaid.accounts, but the last-known balances stay in
        # place. Re-stamping them as fresh daily observations would present
        # week-old numbers as current in net worth — so a dead item's accounts
        # stop accruing observations until the re-link, leaving the last honest
        # as_of visible.
        frozen_items = self._load_action_required_item_ids()
        plaid_links = self._load_links(LEDGER_SOURCE_PLAID)
        account_rows: list[dict[str, Any]] = []
        link_rows: list[dict[str, Any]] = []
        resolutions = self._resolve_plaid_accounts(
            plaid_accounts, links=plaid_links, index=self._load_account_index()
        )
        accounts_merged = 0
        plaid_account_map: dict[tuple[str, str], str] = {}
        # Plaid's own signed balance per ledger account, for the direction
        # of a SimpleFIN card balance (see below).
        plaid_balance_by_account: dict[str, Decimal] = {}
        for row in plaid_accounts:
            link_key = (row["account"], row["account_id"])
            account_id, match_method = resolutions[link_key]
            if match_method:
                # A new source account, or one whose link now points at the
                # account it merged into: (re)write the audit row.
                link_rows.append(
                    self._link_row(
                        source=LEDGER_SOURCE_PLAID,
                        account=row["account"],
                        source_account_key=row["account_id"],
                        account_id=account_id,
                        match_method=match_method,
                        match_score=1.0,
                        now=now,
                        sync_version=sync_version,
                    )
                )
                if link_key in plaid_links:
                    accounts_merged += 1
                else:
                    links_created += 1
            plaid_account_map[link_key] = account_id

            kind, side = plaid_account_kind_side(row["type"], row["subtype"])
            created_at = existing_created_at.get(account_id)
            if created_at is None:
                accounts_created += 1
            account_rows.append(
                {
                    "account_id": account_id,
                    "account": row["account"],
                    "name": row["name"] or row["official_name"],
                    "kind": kind,
                    "side": side,
                    "currency": row["iso_currency_code"],
                    "institution": row["institution_name"],
                    "mask": row["mask"],
                    "created_at": created_at or now,
                    "updated_at": now,
                    "sync_version": sync_version,
                }
            )
            if (row["account"], row["item_id"]) in frozen_items:
                self._logger.warning(
                    "Skipping daily balance for %s (%s ****%s): its Plaid item is "
                    "action_required, so the source balance is frozen at its last "
                    "pre-failure value",
                    account_id,
                    row["institution_name"],
                    row["mask"],
                )
                continue
            plaid_balance_by_account[account_id] = _as_decimal(row["current_balance"])
            observation_rows.append(
                {
                    "account_id": account_id,
                    "as_of": now.date(),
                    "kind": OBSERVATION_KIND_BALANCE,
                    "value": row["current_balance"],
                    "currency": row["iso_currency_code"],
                    "source": LEDGER_SOURCE_PLAID,
                    # Plaid's own sync stamp, not this run's. Net worth breaks
                    # a same-day tie between providers on observed_at, and a
                    # ledger run every five minutes would otherwise re-stamp
                    # a balance Plaid last refreshed hours ago as the freshest
                    # reading there is: measured 2026-09-27, Plaid's Capital
                    # One balance was still missing the previous day's
                    # purchases while the SimpleFIN Bridge had them.
                    "observed_at": _ensure_utc_datetime(row["synced_at"], fallback=now),
                    "sync_version": sync_version,
                }
            )

        self._warehouse.insert_finance_accounts(account_rows)
        self._warehouse.insert_finance_account_links(link_rows)

        # --- simplefin accounts: the second provider, onto the SAME accounts --
        # SimpleFIN and Plaid describe the same real accounts. A SimpleFIN
        # row resolves the way a Plaid row does -- owner + institution + mask +
        # side -- against an index that now holds the Plaid-founded accounts,
        # and founds its own only when nothing matches. Where the bridge
        # prints no mask, the transactions the two feeds share are the
        # evidence (see _resolve_simplefin_accounts).
        simplefin_accounts = self._load_simplefin_accounts()
        simplefin_frozen = self._simplefin_connection_is_action_required()
        simplefin_links = self._load_links(LEDGER_SOURCE_SIMPLEFIN)
        provider_index = self._load_account_index()
        simplefin_resolutions = self._resolve_simplefin_accounts(
            simplefin_accounts,
            links=simplefin_links,
            index=provider_index,
            plaid_account_map=plaid_account_map,
        )
        simplefin_account_rows: list[dict[str, Any]] = []
        simplefin_link_rows: list[dict[str, Any]] = []
        simplefin_account_map: dict[tuple[str, str], str] = {}
        existing_created_at = self._load_account_created_at()
        for row in simplefin_accounts:
            link_key = (row["account"], row["account_id"])
            account_id, match_method = simplefin_resolutions[link_key]
            if match_method:
                simplefin_link_rows.append(
                    self._link_row(
                        source=LEDGER_SOURCE_SIMPLEFIN,
                        account=row["account"],
                        source_account_key=row["account_id"],
                        account_id=account_id,
                        match_method=match_method,
                        match_score=1.0,
                        now=now,
                        sync_version=sync_version,
                    )
                )
                if link_key in simplefin_links:
                    accounts_merged += 1
                else:
                    links_created += 1
            simplefin_account_map[link_key] = account_id
            kind, side = simplefin_account_kind_side(
                row["name"], balance=float(row["balance"]), has_holdings=bool(row["has_holdings"])
            )
            created_at = existing_created_at.get(account_id)
            if created_at is None:
                # Only a SimpleFIN-founded account is described by SimpleFIN;
                # an account Plaid founded keeps Plaid's name, kind and mask.
                accounts_created += 1
                simplefin_account_rows.append(
                    {
                        "account_id": account_id,
                        "account": row["account"],
                        "name": row["name"],
                        "kind": kind,
                        "side": side,
                        "currency": row["currency"],
                        "institution": row["org_name"],
                        "mask": row["mask"],
                        "created_at": now,
                        "updated_at": now,
                        "sync_version": sync_version,
                    }
                )
                existing_created_at[account_id] = now
            else:
                side = self._account_side(account_id, index=provider_index, fallback=side)
            if simplefin_frozen:
                self._logger.warning(
                    "Skipping SimpleFIN balance for %s (%s): the access URL is action_required, "
                    "so the bridge balance is frozen at its last pre-failure value",
                    account_id,
                    row["org_name"],
                )
                continue
            balance_at = row["balance_at"]
            if not isinstance(balance_at, datetime) or balance_at.timestamp() <= 0:
                continue
            value = _as_decimal(row["balance"])
            if side == ACCOUNT_SIDE_LIABILITY:
                value = simplefin_liability_value(value, plaid_balance=plaid_balance_by_account.get(account_id))
            observation_rows.append(
                {
                    "account_id": account_id,
                    "as_of": balance_at.date(),
                    "kind": OBSERVATION_KIND_BALANCE,
                    "value": value,
                    "currency": row["currency"],
                    "source": LEDGER_SOURCE_SIMPLEFIN,
                    # The bridge's own stamp, not this run's: net worth picks
                    # the freshest observation and a re-read of an unchanged
                    # balance must not out-rank a newer Plaid reading.
                    "observed_at": balance_at,
                    "sync_version": sync_version,
                }
            )
        self._warehouse.insert_finance_accounts(simplefin_account_rows)
        self._warehouse.insert_finance_account_links(simplefin_link_rows)

        # --- document accounts, observations, and the unified transactions -----
        # Masks a PROVIDER vouches for. A document-extracted mask is only
        # identity when this set or the upload folder corroborates it; see
        # `mask_is_corroborated`.
        provider_masks = {
            str(row["mask"]).strip() for row in plaid_accounts if str(row["mask"]).strip()
        } | {str(row["mask"]).strip() for row in simplefin_accounts if str(row["mask"]).strip()}
        extractions = self._load_latest_extractions()
        manual_links = self._load_links(LEDGER_SOURCE_MANUAL)
        account_index = self._load_account_index()
        doc_account_rows: list[dict[str, Any]] = []
        corroborated_masks: set[tuple[str, str]] = set()
        doc_link_rows: list[dict[str, Any]] = []
        doc_accounts: dict[str, str] = {}  # extraction sha -> ledger account id
        doc_account_kinds: dict[str, str] = {}
        doc_account_keys: dict[str, str] = {}  # extraction sha -> the group's account key
        # Group extractions per logical account key first: one folder can span
        # an account-number change (Robinhood's Apex-era statements carry a
        # different mask than its later ones), so resolution must consider
        # EVERY mask the group's documents report — not whichever document
        # happened to process first.
        #
        # Two guards run before grouping, and both refuse rather than guess.
        # A refused document keeps its extraction row -- the fact of record is
        # untouched -- it simply never becomes one of the owner's stocks or
        # flows.
        groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
        withheld_evidence: list[dict[str, Any]] = []
        withheld_entity: list[dict[str, Any]] = []
        withheld_unidentified: list[dict[str, Any]] = []
        for extraction in extractions:
            if extraction.get("evidence_only", False):
                withheld_evidence.append(extraction)
                continue
            if document_reports_an_entity(extraction):
                withheld_entity.append(extraction)
                continue
            key = document_account_key(
                original_path=str(extraction["original_path"]),
                institution=str(extraction["institution"]),
                mask=str(extraction["account_mask"]),
                filename=str(extraction["filename"]),
            )
            if key == UNIDENTIFIED_ACCOUNT_KEY:
                withheld_unidentified.append(extraction)
                continue
            groups.setdefault((str(extraction["account"]), key), []).append(extraction)
        for extraction in withheld_entity:
            self._logger.warning(
                "Withholding %s from the ledger: it reports an ENTITY's own books "
                "(%s), not the account holder's position",
                extraction["original_path"],
                extraction["institution"] or extraction["account_name_hint"],
            )
        for extraction in withheld_unidentified:
            self._logger.warning(
                "Withholding %s from the ledger: %s names no account (no upload "
                "folder and no account mask), so booking it would need a "
                "catch-all account keyed on the institution alone",
                extraction["original_path"],
                extraction["institution"],
            )
        extractions_seen = len(extractions)
        booked_shas = {
            str(extraction["content_sha256"])
            for group in groups.values()
            for extraction in group
        }
        extractions = [
            extraction
            for extraction in extractions
            if str(extraction["content_sha256"]) in booked_shas
        ]

        for (owner, key), group in sorted(groups.items()):
            group.sort(key=lambda e: str(e["content_sha256"]))
            # One folder per group by construction: a foldered document keys on
            # its folder, a bare one keys on institution|mask or its filename,
            # so the two shapes can never share a group.
            folder = document_account_folder(str(group[0]["original_path"]))
            group_mask = _group_primary_mask(
                group, account_folder=folder, provider_masks=provider_masks
            )
            link_key = (owner, key)
            linked_account_id = manual_links.get(link_key)
            # A link is a derived decision, not a fact, so it is re-resolved
            # every run rather than consulted and trusted. A link founded on
            # thinner evidence — fewer statements extracted, a plaid account
            # not yet linked, a superseded resolver — otherwise freezes: the
            # Robinhood crypto folder linked to the BROKERAGE account because
            # the one statement extracted at the time printed the brokerage
            # number in its header, and every later statement naming the
            # crypto account was ignored. The crypto trades then sat in an
            # account where nothing could dedupe them against the plaid rows
            # describing the same trades, double-booking the position.
            account_id, match_method, match_score = self._resolve_document_account_group(
                group,
                account_index=account_index,
                account_folder=folder,
                provider_masks=provider_masks,
            )
            if match_method == "new" and linked_account_id is not None:
                # Nothing in the index claims any of this group's masks, which
                # is not a reason to abandon the account its own documents
                # founded on an earlier run.
                account_id, match_method = linked_account_id, ""
            elif match_method == "new":
                founding = group[0]
                kind, side = document_kind_side(
                    str(founding["document_type"]),
                    name_hint=str(founding["account_name_hint"]),
                    account_folder=key,
                )
                account_id = stable_finance_account_id(LEDGER_SOURCE_MANUAL, owner, key)
                doc_account_rows.append(
                    {
                        "account_id": account_id,
                        "account": owner,
                        "name": str(founding["account_name_hint"]) or key,
                        "kind": kind,
                        "side": side,
                        "currency": str(founding["currency"]),
                        "institution": str(founding["institution"]),
                        "mask": group_mask,
                        "created_at": now,
                        "updated_at": now,
                        "sync_version": sync_version,
                    }
                )
                account_index.append(
                    {
                        "account_id": account_id,
                        "mask": group_mask,
                        "institution": str(founding["institution"]),
                        "kind": kind,
                        "side": side,
                    }
                )
                accounts_created += 1
                match_method = "document_new"
                match_score = 1.0
            # What THIS run can vouch for, for the mask reconciliation below.
            # Recorded for a matched account too, not only a newly founded one:
            # the point is that a stored mask has to keep earning its place.
            if group_mask:
                corroborated_masks.add((account_id, group_mask))
            # Only write when the decision actually changed, so an unchanged
            # link keeps the timestamp of the run that first made it.
            if match_method and account_id != linked_account_id:
                doc_link_rows.append(
                    self._link_row(
                        source=LEDGER_SOURCE_MANUAL,
                        account=owner,
                        source_account_key=key,
                        account_id=account_id,
                        match_method=match_method,
                        match_score=match_score,
                        now=now,
                        sync_version=sync_version,
                    )
                )
                manual_links[link_key] = account_id
                if linked_account_id is None:
                    links_created += 1
                else:
                    links_relinked += 1
            account_kind = next(
                (
                    str(entry.get("kind", ""))
                    for entry in account_index
                    if str(entry.get("account_id", "")) == account_id
                ),
                "",
            )
            for extraction in group:
                doc_accounts[str(extraction["content_sha256"])] = account_id
                doc_account_kinds[str(extraction["content_sha256"])] = account_kind
                doc_account_keys[str(extraction["content_sha256"])] = key

        self._warehouse.insert_finance_accounts(doc_account_rows)
        self._warehouse.insert_finance_account_links(doc_link_rows)
        # A link whose group no longer exists is residue that re-resolution
        # cannot reach, because re-resolution only walks groups that still
        # exist. Without this the account it founded never loses its last link
        # and so is never pruned.
        # An empty corpus is not evidence that every link is residue: on a
        # deploy where the extraction asset has not run, deleting them all
        # would erase the whole document ledger. An empty GROUP set with a
        # non-empty corpus is real (every document withheld) and does delete.
        links_removed = (
            self._warehouse.delete_missing_document_account_links(
                [f"{owner}|{key}" for (owner, key) in sorted(groups)]
            )
            if extractions_seen
            else 0
        )

        document_observations = self._document_observation_rows(
            extractions,
            doc_accounts=doc_accounts,
            doc_account_kinds=doc_account_kinds,
            doc_account_keys=doc_account_keys,
            now=now,
            sync_version=sync_version,
        )
        observation_rows.extend(document_observations)
        # Statement observations are rebuilt from the corpus every run, so a
        # row the corpus no longer produces is residue — most sharply after a
        # group re-resolves to a different account, which leaves its old
        # account holding balances no document claims any more.
        observations_removed = self._warehouse.delete_missing_document_observations(
            [
                f"{row['account_id']}|{row['as_of']}|{row['kind']}"
                for row in document_observations
            ]
        )
        # Manual documents are immutable source facts. Rebuilding the ledger
        # used to re-upsert every historical observation with ``observed_at =
        # now()``, making old statements look freshly written and sending all
        # of them through timeline incremental sync again. Plaid's same-day
        # balance is a real live re-observation and still advances each run;
        # unchanged manual facts do not.
        observation_rows = self._changed_observation_rows(observation_rows)
        self._warehouse.insert_finance_observations(observation_rows)

        transactions = self._build_transactions(
            plaid_account_map=plaid_account_map,
            simplefin_account_map=simplefin_account_map,
            extractions=extractions,
            doc_accounts=doc_accounts,
            now=now,
            sync_version=sync_version,
        )

        # Security-level trades and the lots they imply. Runs off the same
        # loaded sources as the cash pass, but is an independent fact table:
        # a brokerage buy is one cash flow AND one share movement.
        securities = self._build_security_trades(
            plaid_account_map=plaid_account_map,
            extractions=extractions,
            doc_accounts=doc_accounts,
            now=now,
            sync_version=sync_version,
        )

        # Merge residue: an account every source has stopped linking to is not
        # a fact, it is the leftover half of a merge. Nothing else empties an
        # account's links (they are only ever added or re-pointed), so this
        # cannot reach an account a live source still claims.
        accounts_pruned = self._warehouse.prune_unlinked_finance_accounts()
        # A mask is a derived decision like a link, so it is re-resolved every
        # run rather than frozen at founding. Clears only, and never an account
        # a provider also links, so the failure direction is a missing mask
        # rather than somebody else's.
        masks_cleared = self._warehouse.clear_uncorroborated_finance_account_masks(
            corroborated_masks, document_source=LEDGER_SOURCE_MANUAL
        )

        summary = FinanceLedgerSummary(
            accounts_seen=len(plaid_accounts) + len(simplefin_accounts) + extractions_seen,
            accounts_created=accounts_created,
            links_created=links_created,
            observations_upserted=len(observation_rows),
            transactions_upserted=transactions["upserted"],
            transactions_merged=transactions["merged"],
            transactions_skipped=transactions["skipped"],
            transactions_removed=transactions["removed"],
            alerts_withheld=transactions["alerts_withheld"],
            alerts_needing_review=transactions["alerts_needing_review"],
            accounts_merged=accounts_merged,
            accounts_pruned=accounts_pruned,
            masks_cleared=masks_cleared,
            links_relinked=links_relinked,
            links_removed=links_removed,
            observations_removed=observations_removed,
            documents_withheld_evidence=len(withheld_evidence),
            documents_withheld_entity=len(withheld_entity),
            documents_withheld_unidentified=len(withheld_unidentified),
            observation_conflicts=self._observation_conflicts,
            valuations_withheld_unattributed=self._valuations_withheld_unattributed,
            security_trades_upserted=securities["upserted"],
            security_trades_merged=securities["merged"],
            security_trades_removed=securities["removed"],
            tax_lots_built=securities["lots"],
        )
        self._logger.info(
            "Finance ledger: accounts_seen=%s accounts_created=%s links_created=%s observations=%s "
            "transactions=%s merged=%s skipped=%s removed=%s accounts_merged=%s accounts_pruned=%s "
            "masks_cleared=%s links_relinked=%s links_removed=%s observations_removed=%s "
            "withheld_entity=%s withheld_unidentified=%s observation_conflicts=%s "
            "security_trades=%s security_merged=%s security_removed=%s tax_lots=%s",
            summary.accounts_seen,
            summary.accounts_created,
            summary.links_created,
            summary.observations_upserted,
            summary.transactions_upserted,
            summary.transactions_merged,
            summary.transactions_skipped,
            summary.transactions_removed,
            summary.accounts_merged,
            summary.accounts_pruned,
            summary.masks_cleared,
            summary.links_relinked,
            summary.links_removed,
            summary.observations_removed,
            summary.documents_withheld_entity,
            summary.documents_withheld_unidentified,
            summary.observation_conflicts,
            summary.security_trades_upserted,
            summary.security_trades_merged,
            summary.security_trades_removed,
            summary.tax_lots_built,
        )
        return summary

    # --- security trades + tax lots ---------------------------------------------

    def _build_security_trades(
        self,
        *,
        plaid_account_map: dict[tuple[str, str], str],
        extractions: list[dict[str, Any]],
        doc_accounts: dict[str, str],
        now: datetime,
        sync_version: int,
    ) -> dict[str, int]:
        """Unify Plaid and statement share movements, then reduce them to lots.

        Plaid only reaches back 730 days; the statement corpus reaches 2018.
        Their ~20-month overlap is deduped so a trade described by both sources
        is one fact, not two — a doubled trade yields a confidently wrong lot.
        """
        resolver = SecurityResolver()
        plaid_trades: list[dict[str, Any]] = []
        for row in self._load_plaid_investment_transactions():
            owner = str(row["account"])
            account_id = plaid_account_map.get((owner, str(row["account_id"])))
            if account_id is None:
                continue
            quantity = _as_decimal(row["quantity"])
            side = plaid_trade_side(row["type"], row["subtype"], quantity)
            if side is None:
                continue
            asset_class = classify_asset_class(
                name=str(row["security_name"] or ""),
                description=str(row["name"] or ""),
                plaid_type=str(row["security_type"] or ""),
            )
            if asset_class == ASSET_CLASS_OPTION:
                # Plaid names the security after the UNDERLYING ("IonQ Inc")
                # and puts the strike only in the transaction text, so the
                # contract identity has to be read out of that text.
                identity = option_identity(
                    ticker=str(row["ticker_symbol"]), text=str(row["name"] or "")
                )
            else:
                identity = SecurityIdentity(
                    ticker=str(row["ticker_symbol"]),
                    cusip="",
                    name=str(row["security_name"] or row["name"]),
                )
            if identity.is_empty or quantity == 0:
                continue
            plaid_trades.append(
                {
                    "account_id": account_id,
                    "identity": identity,
                    "trade_date": _as_date(row["transaction_at"]),
                    "side": side,
                    "quantity": abs(quantity),
                    "price": _as_decimal(row["price"]) or None,
                    "amount": abs(_as_decimal(row["amount"])),
                    "fees": _as_decimal(row["fees"]),
                    "currency": str(row["iso_currency_code"] or ""),
                    "source": LEDGER_SOURCE_PLAID,
                    "source_row_key": f"{owner}|investment|{row['investment_transaction_id']}",
                }
            )

        document_trades: list[dict[str, Any]] = []
        for extraction in sorted(extractions, key=lambda e: str(e["content_sha256"])):
            sha = str(extraction["content_sha256"])
            account_id = doc_accounts.get(sha)
            if account_id is None:
                continue
            if document_reports_a_tax_basis(extraction):
                # A Schedule K-1's line items are allocated shares of the
                # partnership's income, loss and deductions -- tax facts, not
                # money that moved through the partner's account. Booking them
                # as flows puts allocations that never touched a bank account
                # into the transaction ledger, and as share movements into
                # tax lots.
                continue
            currency = str(extraction["currency"])
            for index, entry in enumerate(extraction["transactions_json"] or []):
                trade = document_trade_entry(entry)
                if trade is None:
                    continue
                trade_date = _parse_iso_date(str(entry.get("date", "")))
                if trade_date is None:
                    continue
                document_trades.append(
                    {
                        "account_id": account_id,
                        "identity": trade["identity"],
                        "trade_date": trade_date,
                        "side": trade["side"],
                        "quantity": trade["quantity"],
                        "price": trade["price"],
                        "price_is_derived": trade["price_is_derived"],
                        "amount": trade["amount"],
                        "fees": trade["fees"],
                        "currency": currency,
                        "source": LEDGER_SOURCE_MANUAL,
                        "source_row_key": f"{sha}|{index}",
                    }
                )

        trade_rows, link_rows, merged = dedupe_security_trades(
            plaid_trades, document_trades, resolver=resolver
        )
        # Warehouse columns are NOT NULL with defaults (the house convention),
        # so absence is written as a sentinel and restored to NULL by the marts
        # views — never as a bare 0 a reader could mistake for a real price.
        for row in trade_rows:
            row["price"] = row["price"] if row["price"] is not None else Decimal("0")
            row["amount"] = row["amount"] if row["amount"] is not None else Decimal("0")
            row["created_at"] = now
            row["sync_version"] = sync_version
        for row in link_rows:
            row["created_at"] = now
            row["sync_version"] = sync_version

        self._warehouse.insert_finance_security_transactions(trade_rows)
        self._warehouse.insert_finance_security_transaction_links(link_rows)
        removed = self._warehouse.delete_missing_finance_security_transactions(
            [str(row["transaction_id"]) for row in trade_rows]
        )

        lots = build_tax_lots(
            [
                {**row, "source_row_key": row["transaction_id"]}
                for row in trade_rows
            ],
            as_of=_as_date(now),
        )
        for lot in lots:
            lot["basis_known"] = 1 if lot["basis_known"] else 0
            lot["acquired_on"] = lot["acquired_on"] or _SENTINEL_DATE
            lot["disposed_on"] = lot["disposed_on"] or _SENTINEL_DATE
            for money in ("cost_per_unit", "cost_basis", "cost_basis_remaining", "realized_gain"):
                if lot[money] is None:
                    lot[money] = Decimal("0")
            lot["created_at"] = now
            lot["sync_version"] = sync_version
        self._warehouse.replace_finance_tax_lots(lots)

        return {
            "upserted": len(trade_rows),
            "merged": merged,
            "removed": removed,
            "lots": len(lots),
        }

    # --- plaid account identity -------------------------------------------------

    def _resolve_plaid_accounts(
        self,
        rows: list[dict[str, Any]],
        *,
        links: dict[tuple[str, str], str],
        index: list[dict[str, Any]],
    ) -> dict[tuple[str, str], tuple[str, str]]:
        """Resolve each live plaid account to a logical account.

        Plaid account ids are **item-scoped**: re-linking an institution mints
        a new item_id AND new account_ids for the same real accounts. Keying
        ledger identity on the plaid id alone therefore forks every account on
        every re-link and double-counts net worth, which is exactly what a
        re-linked card issuer did in production. So a plaid account resolves the
        way a statement document already does — by institution+mask — and only
        founds a new logical account when nothing matches.

        Returns ``{(owner, plaid_account_id): (account_id, match_method)}``;
        an empty match_method means the existing link already said this and
        needs no new audit row.
        """

        by_id = {str(entry["account_id"]): entry for entry in index}
        ordered = sorted(rows, key=lambda row: (str(row["account"]), str(row["account_id"])))
        resolved: dict[tuple[str, str], tuple[str, str]] = {}
        # One logical account per live source account: claiming keeps two live
        # plaid accounts (a re-link the operator has not retired yet) from
        # racing each other's daily balance observation.
        claimed: set[str] = set()

        # An existing link is a decision already made; it wins.
        for row in ordered:
            key = (str(row["account"]), str(row["account_id"]))
            linked = links.get(key)
            if linked is not None:
                resolved[key] = (linked, "")
                claimed.add(linked)

        for row in ordered:
            key = (str(row["account"]), str(row["account_id"]))
            _, side = plaid_account_kind_side(str(row["type"]), str(row["subtype"]))
            candidate = _best_identity_match(
                index,
                owner=str(row["account"]),
                institution=str(row["institution_name"]),
                mask=str(row["mask"]),
                side=side,
                exclude=claimed,
            )
            current = resolved.get(key, (None, ""))[0]
            if current is None:
                account_id = candidate or stable_finance_account_id(
                    LEDGER_SOURCE_PLAID, str(row["account"]), str(row["account_id"])
                )
                resolved[key] = (account_id, "institution_mask" if candidate else "source_id")
                claimed.add(account_id)
                continue
            # A fork left over from a re-link: this account's link points at a
            # duplicate of an older account nothing live claims. Re-point it.
            # Strictly older only — on a tie there is no evidence which one is
            # the established account, so keep both rather than guess.
            if candidate is not None and _created_before(by_id.get(candidate), by_id.get(current)):
                resolved[key] = (candidate, "institution_mask")
                claimed.discard(current)
                claimed.add(candidate)
        return resolved

    # --- simplefin account identity ---------------------------------------------

    def _resolve_simplefin_accounts(
        self,
        rows: list[dict[str, Any]],
        *,
        links: dict[tuple[str, str], str],
        index: list[dict[str, Any]],
        plaid_account_map: dict[tuple[str, str], str],
    ) -> dict[tuple[str, str], tuple[str, str]]:
        """Resolve each live SimpleFIN account to a logical account.

        Same evidence as Plaid -- owner + institution + mask + side, against
        an index that already holds the Plaid-founded accounts -- so a card
        both providers report lands on ONE ledger account, and the daily
        balance and every transaction are counted once. A SimpleFIN account
        whose name prints no mask is matched by the transactions the two feeds
        share instead (``transaction_overlap``): at least
        SIMPLEFIN_OVERLAP_MIN_MATCHES exact (amount, day ±3) pairs with a
        Plaid-linked account at the same institution and side, and no second
        candidate as good. Anything less founds its own account, which is the
        recoverable direction: an under-merged account reads as two lines,
        an over-merged one silently halves a balance.

        Two live SimpleFIN accounts never share a ledger account; a SimpleFIN
        account and a Plaid account are expected to.
        """

        by_id = {str(entry["account_id"]): entry for entry in index}
        ordered = sorted(rows, key=lambda row: (str(row["account"]), str(row["account_id"])))
        resolved: dict[tuple[str, str], tuple[str, str]] = {}
        claimed: set[str] = set()
        for row in ordered:
            key = (str(row["account"]), str(row["account_id"]))
            linked = links.get(key)
            if linked is not None:
                resolved[key] = (linked, "")
                claimed.add(linked)

        overlap_index: dict[tuple[str, str], set[tuple[Decimal, date]]] | None = None
        for row in ordered:
            key = (str(row["account"]), str(row["account_id"]))
            owner = str(row["account"])
            _, side = simplefin_account_kind_side(
                str(row["name"]), balance=float(row["balance"]), has_holdings=bool(row["has_holdings"])
            )
            candidate = _best_identity_match(
                index,
                owner=owner,
                institution=str(row["org_name"]),
                mask=str(row["mask"]),
                side=side,
                exclude=claimed,
            )
            method = "institution_mask"
            if candidate is None and not str(row["mask"]).strip():
                if overlap_index is None:
                    overlap_index = self._plaid_transaction_fingerprints()
                candidate = self._overlap_candidate(
                    row, side=side, index=index, plaid_account_map=plaid_account_map,
                    fingerprints=overlap_index, exclude=claimed,
                )
                method = "transaction_overlap"
            current = resolved.get(key, (None, ""))[0]
            if current is None:
                account_id = candidate or stable_finance_account_id(
                    LEDGER_SOURCE_SIMPLEFIN, owner, str(row["account_id"])
                )
                resolved[key] = (account_id, method if candidate else "source_id")
                claimed.add(account_id)
                continue
            if candidate is not None and candidate != current and _created_before(by_id.get(candidate), by_id.get(current)):
                # The link was made before the Plaid account existed (or from
                # thinner evidence) and now points at a SimpleFIN-founded twin
                # of an older account: re-point it, the same rule Plaid's
                # re-link repair follows.
                resolved[key] = (candidate, method)
                claimed.discard(current)
                claimed.add(candidate)
        return resolved

    def _plaid_transaction_fingerprints(self) -> dict[tuple[str, str], set[tuple[Decimal, date]]]:
        """(owner, plaid account_id) -> the (ledger-signed amount, day) pairs it holds."""
        out: dict[tuple[str, str], set[tuple[Decimal, date]]] = {}
        for row in self._load_plaid_transactions():
            if row["is_removed"] or int(row["pending"]) == 1:
                continue
            out.setdefault((str(row["account"]), str(row["account_id"])), set()).add(
                (-_as_decimal(row["amount"]), _as_date(row["posted_at"]))
            )
        return out

    def _overlap_candidate(
        self,
        row: dict[str, Any],
        *,
        side: str,
        index: list[dict[str, Any]],
        plaid_account_map: dict[tuple[str, str], str],
        fingerprints: dict[tuple[str, str], set[tuple[Decimal, date]]],
        exclude: set[str],
    ) -> str | None:
        owner = str(row["account"])
        mine = [
            (_as_decimal(t["amount"]), _as_date(t["posted_at"]))
            for t in self._load_simplefin_transactions(account_id=str(row["account_id"]))
            if not t["is_removed"] and int(t["pending"]) == 0
        ]
        if len(mine) < SIMPLEFIN_OVERLAP_MIN_MATCHES:
            return None
        by_id = {str(entry["account_id"]): entry for entry in index}
        scores: dict[str, int] = {}
        for (plaid_owner, plaid_account_id), theirs in fingerprints.items():
            if plaid_owner != owner:
                continue
            ledger_id = plaid_account_map.get((plaid_owner, plaid_account_id))
            entry = by_id.get(ledger_id or "")
            if ledger_id is None or entry is None or ledger_id in exclude:
                continue
            if str(entry.get("side", "")) != side:
                continue
            if not _institution_matches(str(row["org_name"]), str(entry.get("institution", ""))):
                continue
            their_by_amount: dict[Decimal, list[date]] = {}
            for amount, day in theirs:
                their_by_amount.setdefault(amount, []).append(day)
            matches = 0
            for amount, day in mine:
                if any(abs((other - day).days) <= FUZZY_MATCH_MAX_DAYS for other in their_by_amount.get(amount, [])):
                    matches += 1
            if matches >= SIMPLEFIN_OVERLAP_MIN_MATCHES:
                scores[ledger_id] = max(scores.get(ledger_id, 0), matches)
        if not scores:
            return None
        ranked = sorted(scores.items(), key=lambda item: (-item[1], item[0]))
        if len(ranked) > 1 and ranked[0][1] == ranked[1][1]:
            return None
        return ranked[0][0]

    @staticmethod
    def _account_side(account_id: str, *, index: list[dict[str, Any]], fallback: str) -> str:
        for entry in index:
            if str(entry.get("account_id", "")) == account_id:
                return str(entry.get("side") or fallback)
        return fallback

    # --- transactions ---------------------------------------------------------

    def _build_transactions(
        self,
        *,
        plaid_account_map: dict[tuple[str, str], str],
        extractions: list[dict[str, Any]],
        simplefin_account_map: dict[tuple[str, str], str] | None = None,
        doc_accounts: dict[str, str],
        now: datetime,
        sync_version: int,
    ) -> dict[str, int]:
        transaction_rows: dict[str, dict[str, Any]] = {}
        link_rows: list[dict[str, Any]] = []
        merged = 0
        skipped = 0

        # Plaid flows first (they win field precedence and found the pool the
        # fuzzy dedup matches against). Deterministic order so replay
        # reproduces founding ids.
        all_plaid_rows = self._load_plaid_transactions()
        plaid_rows = [row for row in all_plaid_rows if not row["is_removed"]]
        posted_by_pending_id = {
            str(row["pending_transaction_id"]): row
            for row in plaid_rows
            if row["pending_transaction_id"]
        }
        # Per-account pool for cross-source dedup: (account_id, amount) -> entries.
        pool: dict[tuple[str, Decimal], list[dict[str, Any]]] = {}
        for row in plaid_rows:
            owner = str(row["account"])
            source_row_key = f"{owner}|{row['transaction_id']}"
            account_id = plaid_account_map.get((owner, str(row["account_id"])))
            if account_id is None:
                skipped += 1
                continue
            posted_successor = (
                int(row["pending"]) == 1 and str(row["transaction_id"]) in posted_by_pending_id
            )
            if posted_successor:
                # A live pending row whose posted successor is already in the
                # set: the posted row is the ledger transaction; the pending
                # row just links to it.
                successor = posted_by_pending_id[str(row["transaction_id"])]
                link_rows.append(
                    self._link_row(
                        source=LEDGER_SOURCE_PLAID,
                        account="",
                        source_account_key="",
                        account_id="",
                        match_method="pending_id",
                        match_score=1.0,
                        now=now,
                        sync_version=sync_version,
                        as_transaction=True,
                        source_row_key=source_row_key,
                        transaction_id=stable_finance_transaction_id(
                            LEDGER_SOURCE_PLAID, f"{successor['account']}|{successor['transaction_id']}"
                        ),
                    )
                )
                merged += 1
                continue
            transaction_id = stable_finance_transaction_id(LEDGER_SOURCE_PLAID, source_row_key)
            amount = -_as_decimal(row["amount"])
            transaction_rows[transaction_id] = {
                "transaction_id": transaction_id,
                "account_id": account_id,
                "posted_at": row["posted_at"],
                # Plaid reports positive-out; the ledger is positive-in.
                "amount": amount,
                "currency": str(row["iso_currency_code"]),
                "description": str(row["name"]),
                "merchant": str(row["merchant_name"]),
                "pending": int(row["pending"]),
                "source": LEDGER_SOURCE_PLAID,
                "created_at": now,
                "sync_version": sync_version,
            }
            link_rows.append(
                self._link_row(
                    source=LEDGER_SOURCE_PLAID,
                    account="",
                    source_account_key="",
                    account_id="",
                    match_method="source_id",
                    match_score=1.0,
                    now=now,
                    sync_version=sync_version,
                    as_transaction=True,
                    source_row_key=source_row_key,
                    transaction_id=transaction_id,
                )
            )
            pool.setdefault((account_id, amount), []).append(
                {
                    "transaction_id": transaction_id,
                    "posted_on": _as_date(row["posted_at"]),
                    "description": str(row["name"]),
                    "used": False,
                }
            )

        # Investment-product flows: brokerage accounts (cash-management
        # brokerages et al.) report ALL their activity — deposits,
        # withdrawals, interest, dividends, and trades — through the
        # investments product, never the transactions product, so these ARE
        # those accounts' flow facts. Same positive-out sign convention as
        # transactions. The two Plaid feeds are assumed disjoint per account
        # (an account's movements arrive via exactly one feed); there is no
        # cross-feed dedup.
        for row in self._load_plaid_investment_transactions():
            owner = str(row["account"])
            source_row_key = f"{owner}|investment|{row['investment_transaction_id']}"
            account_id = plaid_account_map.get((owner, str(row["account_id"])))
            if account_id is None:
                skipped += 1
                continue
            transaction_id = stable_finance_transaction_id(LEDGER_SOURCE_PLAID, source_row_key)
            amount = -_as_decimal(row["amount"])
            transaction_rows[transaction_id] = {
                "transaction_id": transaction_id,
                "account_id": account_id,
                "posted_at": row["transaction_at"],
                "amount": amount,
                "currency": str(row["iso_currency_code"]),
                "description": str(row["name"]),
                "merchant": "",
                "pending": 0,
                "source": LEDGER_SOURCE_PLAID,
                "created_at": now,
                "sync_version": sync_version,
            }
            link_rows.append(
                self._link_row(
                    source=LEDGER_SOURCE_PLAID,
                    account="",
                    source_account_key="",
                    account_id="",
                    match_method="source_id",
                    match_score=1.0,
                    now=now,
                    sync_version=sync_version,
                    as_transaction=True,
                    source_row_key=source_row_key,
                    transaction_id=transaction_id,
                )
            )
            pool.setdefault((account_id, amount), []).append(
                {
                    "transaction_id": transaction_id,
                    "posted_on": _as_date(row["transaction_at"]),
                    "description": str(row["name"]),
                    "used": False,
                }
            )

        # SimpleFIN flows: the second provider over the SAME accounts. Where
        # the ledger account already carries the Plaid row for a movement,
        # the SimpleFIN row is a second witness and merges into it (exact
        # amount, posting day within ±3 -- the two feeds stamp a card
        # purchase one to two days apart); otherwise it founds the row, so an
        # institution only SimpleFIN reaches is covered by exactly the same
        # code. Plaid goes first and wins field precedence because its rows
        # are the ones the alert reconciliation and receipts already cite.
        for row in self._load_simplefin_transactions() if simplefin_account_map else []:
            owner = str(row["account"])
            source_row_key = f"{owner}|{row['account_id']}|{row['transaction_id']}"
            account_id = simplefin_account_map.get((owner, str(row["account_id"])))
            if account_id is None:
                skipped += 1
                continue
            # SimpleFIN is already positive-in.
            amount = _as_decimal(row["amount"])
            posted_on = _as_date(row["posted_at"])
            description = str(row["payee"] or row["description"] or row["memo"])
            match = self._best_pool_match(
                pool,
                account_id=account_id,
                amount=amount,
                posted_on=posted_on,
                description=description,
            )
            if match is not None:
                match["used"] = True
                link_rows.append(
                    self._link_row(
                        source=LEDGER_SOURCE_SIMPLEFIN,
                        account="",
                        source_account_key="",
                        account_id="",
                        match_method="fuzzy_amount_date",
                        match_score=match["score"],
                        now=now,
                        sync_version=sync_version,
                        as_transaction=True,
                        source_row_key=source_row_key,
                        transaction_id=match["transaction_id"],
                    )
                )
                merged += 1
                continue
            transaction_id = stable_finance_transaction_id(LEDGER_SOURCE_SIMPLEFIN, source_row_key)
            transaction_rows[transaction_id] = {
                "transaction_id": transaction_id,
                "account_id": account_id,
                "posted_at": row["posted_at"],
                "amount": amount,
                "currency": str(row["currency"]),
                "description": str(row["description"] or row["memo"] or row["payee"]),
                "merchant": str(row["payee"]),
                "pending": int(row["pending"]),
                "source": LEDGER_SOURCE_SIMPLEFIN,
                "created_at": now,
                "sync_version": sync_version,
            }
            link_rows.append(
                self._link_row(
                    source=LEDGER_SOURCE_SIMPLEFIN,
                    account="",
                    source_account_key="",
                    account_id="",
                    match_method="source_id",
                    match_score=1.0,
                    now=now,
                    sync_version=sync_version,
                    as_transaction=True,
                    source_row_key=source_row_key,
                    transaction_id=transaction_id,
                )
            )
            pool.setdefault((account_id, amount), []).append(
                {
                    "transaction_id": transaction_id,
                    "posted_on": posted_on,
                    "description": description,
                    "used": False,
                }
            )

        # Document flows: merge into the Plaid pool where possible (the
        # statement/Plaid overlap seam), otherwise found new ledger rows.
        for extraction in sorted(extractions, key=lambda e: str(e["content_sha256"])):
            sha = str(extraction["content_sha256"])
            account_id = doc_accounts.get(sha)
            if account_id is None:
                continue
            if document_reports_a_tax_basis(extraction):
                # A Schedule K-1's line items are allocated shares of the
                # partnership's income, loss and deductions -- tax facts, not
                # money that moved through the partner's account. Booking them
                # as flows puts allocations that never touched a bank account
                # into the transaction ledger, and as share movements into
                # tax lots.
                continue
            currency = str(extraction["currency"])
            for index, entry in enumerate(extraction["transactions_json"] or []):
                source_row_key = f"{sha}|{index}"
                posted_on = _parse_iso_date(str(entry.get("date", "")))
                amount = _parse_money(str(entry.get("amount", "")))
                direction = str(entry.get("direction", "")).strip().lower()
                if posted_on is None or amount is None or direction not in {"in", "out"}:
                    skipped += 1
                    continue
                signed = amount if direction == "in" else -amount
                match = self._best_pool_match(
                    pool,
                    account_id=account_id,
                    amount=signed,
                    posted_on=posted_on,
                    description=str(entry.get("description", "")),
                )
                if match is not None:
                    match["used"] = True
                    link_rows.append(
                        self._link_row(
                            source=LEDGER_SOURCE_MANUAL,
                            account="",
                            source_account_key="",
                            account_id="",
                            match_method="fuzzy_amount_date",
                            match_score=match["score"],
                            now=now,
                            sync_version=sync_version,
                            as_transaction=True,
                            source_row_key=source_row_key,
                            transaction_id=match["transaction_id"],
                        )
                    )
                    merged += 1
                    continue
                transaction_id = stable_finance_transaction_id(LEDGER_SOURCE_MANUAL, source_row_key)
                transaction_rows[transaction_id] = {
                    "transaction_id": transaction_id,
                    "account_id": account_id,
                    "posted_at": datetime(posted_on.year, posted_on.month, posted_on.day, tzinfo=UTC),
                    "amount": signed,
                    "currency": currency,
                    "description": str(entry.get("description", "")),
                    "merchant": "",
                    "pending": 0,
                    "source": LEDGER_SOURCE_MANUAL,
                    "created_at": now,
                    "sync_version": sync_version,
                }
                link_rows.append(
                    self._link_row(
                        source=LEDGER_SOURCE_MANUAL,
                        account="",
                        source_account_key="",
                        account_id="",
                        match_method="source_id",
                        match_score=1.0,
                        now=now,
                        sync_version=sync_version,
                        as_transaction=True,
                        source_row_key=source_row_key,
                        transaction_id=transaction_id,
                    )
                )

        # Alerts are provisional witnesses, after BOTH authoritative sources
        # have deduped. Replaying drops their old provisional row as soon as a
        # unique bank/statement match arrives and retains the Gmail drill-down.
        alert_emails = self._load_capital_one_alerts()
        alert_rows, alert_links = reconcile_alerts(
            alert_emails, self._load_account_index(),
            list(transaction_rows.values()), now, sync_version,
            authorizations=self._alert_authorizations(all_plaid_rows, plaid_account_map),
            reviews=self._load_alert_reviews(),
        )
        transaction_rows.update({row["transaction_id"]: row for row in alert_rows})
        link_rows.extend(alert_links)
        merged += len(alert_links) - len(alert_rows)
        alerts_withheld = len(alert_emails) - len(alert_links)
        alerts_needing_review = sum(link["match_method"] in {"needs_review", "expired_unconfirmed"} for link in alert_links)
        if alerts_withheld or alerts_needing_review:
            self._logger.warning(
                "Capital One alerts: %s withheld (template/authentication/account identity); "
                "%s require reconciliation review", alerts_withheld, alerts_needing_review,
            )

        # The ledger is replayed from all source rows, but a replay is not a
        # new write. Filter against the current derived facts before the
        # upsert so 17k unchanged transactions and 18k resolution links do not
        # acquire a new timestamp/version every run. A semantic source change
        # still writes the row with ``created_at = now`` so timeline's
        # watermark sees it.
        existing_transactions = self._load_existing_transactions()
        changed_transactions = [
            row
            for row in transaction_rows.values()
            if not _row_matches(
                existing_transactions.get(str(row["transaction_id"])),
                row,
                _TRANSACTION_SEMANTIC_COLUMNS,
            )
        ]
        desired_links = {
            (str(row["source"]), str(row["source_row_key"])): row for row in link_rows
        }
        existing_links = self._load_existing_transaction_links()
        changed_links = [
            row
            for key, row in desired_links.items()
            if not _row_matches(
                existing_links.get(key), row, _TRANSACTION_LINK_SEMANTIC_COLUMNS
            )
        ]
        self._warehouse.insert_finance_transactions(changed_transactions)
        self._warehouse.insert_finance_transaction_links(changed_links)
        removed = self._warehouse.reconcile_finance_transactions(
            transaction_ids=list(transaction_rows.keys()),
            link_keys=[f"{source}|{source_row_key}" for source, source_row_key in desired_links],
        )
        return {
            "upserted": len(changed_transactions),
            "merged": merged,
            "skipped": skipped,
            "removed": removed,
            "alerts_withheld": alerts_withheld,
            "alerts_needing_review": alerts_needing_review,
        }

    def _best_pool_match(
        self,
        pool: dict[tuple[str, Decimal], list[dict[str, Any]]],
        *,
        account_id: str,
        amount: Decimal,
        posted_on: date,
        description: str,
    ) -> dict[str, Any] | None:
        candidates = pool.get((account_id, amount), [])
        best: dict[str, Any] | None = None
        best_rank: tuple[int, float, str] | None = None
        for candidate in candidates:
            if candidate["used"]:
                continue
            day_diff = abs((candidate["posted_on"] - posted_on).days)
            if day_diff > FUZZY_MATCH_MAX_DAYS:
                continue
            similarity = description_similarity(candidate["description"], description)
            rank = (day_diff, -similarity, candidate["transaction_id"])
            if best_rank is None or rank < best_rank:
                best_rank = rank
                best = candidate
        if best is None:
            return None
        day_diff = abs((best["posted_on"] - posted_on).days)
        return {**best, "score": round(1.0 - day_diff / (FUZZY_MATCH_MAX_DAYS + 1), 3)}

    # --- documents -> accounts/observations ------------------------------------

    def _resolve_document_account_group(
        self,
        group: list[dict[str, Any]],
        *,
        account_index: list[dict[str, Any]],
        account_folder: str = "",
        provider_masks: set[str] | None = None,
    ) -> tuple[str, str, float]:
        """Match a document group to an existing ledger account by any of the
        masks its documents report (most common first, institution tiebreak).
        Returns (account_id, match_method, match_score); method 'new' means
        the caller must create the account.

        Only CORROBORATED masks may match: an uncorroborated one is a number
        the agent read off a page and may belong to a payee, so letting it
        match would merge the owner's account with a counterparty's.
        """
        known = provider_masks or set()
        for mask in _group_masks_by_frequency(group):
            if not mask_is_corroborated(mask, account_folder=account_folder, provider_masks=known):
                continue
            institutions = {
                str(extraction["institution"]).strip().lower()
                for extraction in group
                if str(extraction["account_mask"]).strip() == mask
            }
            matches = [entry for entry in account_index if str(entry.get("mask", "")).strip() == mask]
            if len(matches) > 1 and institutions:
                narrowed = [
                    entry
                    for entry in matches
                    if any(
                        institution
                        and (
                            institution in str(entry.get("institution", "")).lower()
                            or str(entry.get("institution", "")).lower() in institution
                        )
                        for institution in institutions
                    )
                ]
                matches = narrowed or matches
            if len(matches) == 1:
                return (str(matches[0]["account_id"]), "mask", 0.9)
        return ("", "new", 1.0)

    def _document_observation_rows(
        self,
        extractions: list[dict[str, Any]],
        *,
        doc_accounts: dict[str, str],
        doc_account_kinds: dict[str, str],
        doc_account_keys: dict[str, str] | None = None,
        now: datetime,
        sync_version: int,
    ) -> list[dict[str, Any]]:
        doc_account_keys = doc_account_keys or {}
        # Every account key the corpus knows, so a document's lines can be
        # recognised as naming a DIFFERENT account rather than restating this one.
        known_account_keys = set(doc_account_keys.values())
        rows: dict[tuple[str, date, str], dict[str, Any]] = {}
        sources: dict[tuple[str, date, str], str] = {}
        conflicted: set[tuple[str, date, str]] = set()

        def put(account_id: str, as_of: date, kind: str, value: Decimal, currency: str, sha: str) -> None:
            # Two DIFFERENT documents claiming one account-day is a conflict the
            # ledger cannot resolve, so it books NEITHER and says which two
            # documents to look at. Silent last-writer-wins is the mechanism
            # behind both incidents this guard exists for: it replaced the
            # owner's own capital balance with the FUND's members' equity, and
            # it was about to replace an angel position with that SAFE's own
            # valuation cap, four orders of magnitude larger -- both times
            # because the wrong document happened to sort later by content
            # sha. Refusing
            # understates by one day, which the account's other observations
            # and net_worth_history's forward fill absorb; guessing does not.
            #
            # Scoped to CROSS-document only. One document restating a running
            # balance several times for one day (a credit-card statement does
            # this constantly -- five entries on one day in this corpus) is the
            # document restating itself, not two sources disagreeing, so the
            # last entry still wins there.
            key = (account_id, as_of, kind)
            previous = rows.get(key)
            # Within ONE document, a repeated balance is that document
            # restating itself and the last entry wins. A repeated COMMITMENT
            # is not: `commitments[]` is one entry per vehicle, so three
            # entries for one day are three different obligations competing
            # for one key, and sort order picks the winner. A fund-portfolio
            # positions report did exactly that and published one vehicle's
            # committed/called under another vehicle's name.
            same_document = previous is not None and sources[key] == sha
            conflicting_documents = previous is not None and not same_document
            conflicting_within_document = same_document and kind in COMMITMENT_OBSERVATION_KINDS
            if (
                previous is not None
                and (conflicting_documents or conflicting_within_document)
                and not _values_agree(previous["value"], value)
            ):
                conflicted.add(key)
                self._logger.warning(
                    "Refusing %s %s %s: %s says %s and %s says %s. Nothing here can "
                    "say which claim is this account's, and the ledger will not pick "
                    "one -- resolve the source documents.",
                    account_id,
                    as_of,
                    kind,
                    ("this document" if same_document else f"document {sources[key]}"),
                    previous["value"],
                    ("a later entry in it" if same_document else f"document {sha}"),
                    value,
                )
                return
            rows[key] = {
                "account_id": account_id,
                "as_of": as_of,
                "kind": kind,
                "value": value,
                "currency": currency,
                "source": LEDGER_SOURCE_MANUAL,
                "observed_at": now,
                "sync_version": sync_version,
            }
            sources[key] = sha

        for extraction in extractions:
            sha = str(extraction["content_sha256"])
            account_id = doc_accounts.get(sha)
            if account_id is None:
                continue
            currency = str(extraction["currency"])
            # A mortgage statement's balance is its outstanding principal; a
            # tax form's is a TAX basis, which is not what the account is
            # worth and must not be summed beside a NAV.
            tax_basis = document_reports_a_tax_basis(extraction)
            if tax_basis:
                balance_kind = OBSERVATION_KIND_TAX_BASIS
            elif doc_account_kinds.get(sha) == "mortgage":
                balance_kind = OBSERVATION_KIND_PRINCIPAL
            else:
                balance_kind = OBSERVATION_KIND_BALANCE
            for entry in extraction["balances_json"] or []:
                as_of = _parse_iso_date(str(entry.get("date", "")))
                value = _parse_money(str(entry.get("balance", "")))
                if as_of is None or value is None:
                    continue
                put(account_id, as_of, balance_kind, value, currency, sha)
            # A valuation document may report several positions for one day.
            # A brokerage statement's holdings plus a totals row are one
            # account, and the total is its value. A fund administrator's
            # positions report lists several VEHICLES plus a total, and the
            # total is the owner's whole portfolio: booked to the folder's
            # account it published $16,401 as a $6,401 fund interest
            # (2026-04-11). The folder's own key decides which line is this
            # account's; lines naming other ledger accounts are theirs.
            valuation_kind = OBSERVATION_KIND_TAX_BASIS if tax_basis else OBSERVATION_KIND_VALUATION
            own_key = doc_account_keys.get(sha, "")
            other_keys = known_account_keys - {own_key}
            daily, unattributed = _daily_valuations(
                extraction["valuations_json"] or [],
                account_key=own_key,
                other_account_keys=other_keys,
            )
            for (as_of, value) in daily:
                put(account_id, as_of, valuation_kind, value, currency, sha)
            for as_of in unattributed:
                self._valuations_withheld_unattributed += 1
                self._logger.warning(
                    "Withholding the %s valuation for %s: document %s lists positions "
                    "in other ledger accounts but no line for this one, so its total "
                    "is a portfolio, not this account's value.",
                    as_of,
                    account_id,
                    sha,
                )
            # Capital commitments are stocks too — "this obligation was $X on
            # this day" — but they are not what the account is WORTH, so they
            # get their own kinds and stay out of net worth. Unfunded capital
            # is a real future cash obligation that appeared nowhere in the
            # model before v3.
            for entry in extraction["commitments_json"] or []:
                as_of = _parse_iso_date(str(entry.get("date", "")))
                if as_of is None:
                    continue
                # `commitments[]` is one entry per vehicle. An entry that names
                # ANOTHER ledger account is that account's obligation, and
                # booking it here is exactly the cross-vehicle collision the
                # in-document conflict guard below exists to refuse.
                description = str(entry.get("description", ""))
                if not _description_names_account_key(description, own_key) and any(
                    _description_names_account_key(description, other) for other in other_keys
                ):
                    continue
                for field, kind in (
                    ("committed", OBSERVATION_KIND_COMMITMENT),
                    ("called", OBSERVATION_KIND_CALLED_CAPITAL),
                    ("unfunded", OBSERVATION_KIND_UNFUNDED_COMMITMENT),
                ):
                    value = _parse_money(str(entry.get(field, "")))
                    if value is None:
                        continue
                    put(account_id, as_of, kind, value, currency, sha)
        # A conflicted key keeps neither claim. Dropping it here rather than in
        # `put` means the FIRST document's row is withdrawn too -- otherwise
        # whichever document was read first would silently win, which is the
        # same coin-flip by a different name.
        for key in conflicted:
            rows.pop(key, None)
            self._observation_conflicts += 1
        # committed / called / unfunded are ONE fact about one vehicle, so an
        # ambiguous day poisons the whole triple rather than the one kind that
        # happened to collide. A multi-vehicle positions report states
        # `unfunded` for only some of its vehicles, so without this the two
        # colliding kinds are refused and the lone surviving `unfunded` is
        # published on its own -- a commitment row with no commitment, from a
        # set the ledger just said it could not attribute.
        poisoned_days = {
            (account_id, as_of)
            for (account_id, as_of, kind) in conflicted
            if kind in COMMITMENT_OBSERVATION_KINDS
        }
        for key in list(rows):
            account_id, as_of, kind = key
            if kind in COMMITMENT_OBSERVATION_KINDS and (account_id, as_of) in poisoned_days:
                rows.pop(key, None)
        return list(rows.values())

    # --- loading -------------------------------------------------------------

    def _load_plaid_accounts(self) -> list[dict[str, Any]]:
        return self._warehouse._query_dicts(
            """
            SELECT a.account, a.item_id, a.account_id, a.name, a.official_name,
                   a.mask, a.type, a.subtype, a.current_balance, a.iso_currency_code,
                   a.synced_at,
                   COALESCE(i.institution_name, '') AS institution_name
            FROM @plaid_accounts a
            LEFT JOIN @plaid_items i
              ON i.account = a.account AND i.item_id = a.item_id
            WHERE a.is_removed = 0
            ORDER BY a.account, a.account_id
            """
        )

    def _load_action_required_item_ids(self) -> set[tuple[str, str]]:
        rows = self._warehouse._query(
            """
            SELECT DISTINCT account, item_id
            FROM @plaid_sync_state
            WHERE status = 'action_required'
            """
        )
        return {(str(row[0]), str(row[1])) for row in rows}

    def _load_simplefin_accounts(self) -> list[dict[str, Any]]:
        rows = self._warehouse._query_dicts(
            """
            SELECT a.account, a.account_id, a.org_name, a.name, a.currency, a.balance,
                   a.balance_at, a.extra_json,
                   EXISTS (
                       SELECT 1 FROM @simplefin_holdings h
                       WHERE h.account = a.account AND h.account_id = a.account_id
                   ) AS has_holdings
            FROM @simplefin_accounts a
            WHERE a.is_removed = 0
            ORDER BY a.account, a.account_id
            """
        )
        for row in rows:
            extra = row.get("extra_json") if isinstance(row.get("extra_json"), Mapping) else {}
            row["mask"] = simplefin_account_mask(str(row["name"]), extra)
        return rows

    def _simplefin_connection_is_action_required(self) -> bool:
        rows = self._warehouse._query(
            "SELECT 1 FROM @simplefin_sync_state WHERE account_id = '' AND status = 'action_required' LIMIT 1"
        )
        return bool(rows)

    def _load_simplefin_transactions(self, *, account_id: str | None = None) -> list[dict[str, Any]]:
        where = "WHERE is_removed = 0"
        params: tuple[Any, ...] = ()
        if account_id is not None:
            where = "WHERE account_id = %s"
            params = (account_id,)
        return self._warehouse._query_dicts(
            f"""
            SELECT account, account_id, transaction_id, posted_at, amount, currency_of_row.currency,
                   description, payee, memo, pending, is_removed
            FROM @simplefin_transactions t
            JOIN LATERAL (
                SELECT a.currency FROM @simplefin_accounts a
                WHERE a.account = t.account AND a.account_id = t.account_id
            ) AS currency_of_row ON TRUE
            {where}
            ORDER BY posted_at, account_id, transaction_id
            """,
            params,
        )

    def _load_plaid_transactions(self) -> list[dict[str, Any]]:
        return self._warehouse._query_dicts(
            """
            SELECT account, account_id, transaction_id, posted_at, name,
                   merchant_name, amount, iso_currency_code, pending,
                   pending_transaction_id, is_removed
            FROM @plaid_transactions
            ORDER BY posted_at, transaction_id
            """
        )

    def _load_plaid_investment_transactions(self) -> list[dict[str, Any]]:
        # security_id/quantity/price/type/subtype feed the SECURITY ledger; the
        # cash ledger only needs the amount. Joined to the security so a trade
        # carries the ticker Plaid knows it by (Plaid reports no CUSIP).
        return self._warehouse._query_dicts(
            """
            SELECT t.account, t.account_id, t.investment_transaction_id,
                   t.transaction_at, t.name, t.amount, t.iso_currency_code,
                   t.security_id, t.quantity, t.price, t.fees, t.type, t.subtype,
                   COALESCE(s.ticker_symbol, '') AS ticker_symbol,
                   COALESCE(s.name, '') AS security_name,
                   COALESCE(s.type, '') AS security_type
            FROM @plaid_investment_transactions AS t
            LEFT JOIN @plaid_investment_securities AS s
              ON s.account = t.account AND s.security_id = t.security_id
            ORDER BY t.transaction_at, t.investment_transaction_id
            """
        )

    def _load_latest_extractions(self) -> list[dict[str, Any]]:
        """The latest completed-ok extraction per document, with its document's
        provenance (owner account + original_path)."""
        return self._warehouse._query_dicts(
            """
            SELECT DISTINCT ON (e.content_sha256)
                   e.content_sha256, e.document_type, e.institution,
                   e.account_name_hint, e.account_mask, e.currency,
                   e.reporting_scope, e.account_holder, e.value_basis,
                   e.transactions_json, e.balances_json, e.valuations_json,
                   e.positions_json, e.commitments_json, e.period_end,
                   d.account, d.original_path, d.filename,
                   EXISTS (
                       SELECT 1 FROM @manual_finance_documents evidence
                       WHERE evidence.content_sha256 = e.content_sha256
                         AND evidence.source = 'manual_evidence'
                         AND evidence.is_deleted = 0
                   ) AS evidence_only
            FROM @manual_finance_extractions e
            JOIN @manual_finance_documents d
              ON d.content_sha256 = e.content_sha256 AND d.is_deleted = 0
            WHERE e.status = 'ok'
            ORDER BY e.content_sha256, e.created_at DESC
            """
        )

    def _changed_observation_rows(
        self, rows: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        existing = {
            (str(row["account_id"]), row["as_of"], str(row["kind"]), str(row["source"])): row
            for row in self._warehouse._query_dicts(
                """
                SELECT account_id, as_of, kind, value, currency, source
                FROM @finance_observations
                WHERE source = ANY(%s)
                """,
                ([LEDGER_SOURCE_MANUAL, LEDGER_SOURCE_SIMPLEFIN],),
            )
        }
        changed: list[dict[str, Any]] = []
        for row in rows:
            # A SimpleFIN balance carries the bridge's own stamp, so an
            # unchanged re-read is not a new observation either.
            if str(row["source"]) not in (LEDGER_SOURCE_MANUAL, LEDGER_SOURCE_SIMPLEFIN):
                changed.append(row)
                continue
            key = (
                str(row["account_id"]),
                row["as_of"],
                str(row["kind"]),
                str(row["source"]),
            )
            if not _row_matches(existing.get(key), row, _OBSERVATION_SEMANTIC_COLUMNS):
                changed.append(row)
        return changed

    @staticmethod
    def _alert_authorizations(
        rows: list[dict[str, Any]], account_map: dict[tuple[str, str], str],
    ) -> list[dict[str, Any]]:
        successor_candidates: dict[tuple[str, str, str], set[str]] = {}
        for row in rows:
            if not row["is_removed"] and not row["pending"] and row["pending_transaction_id"]:
                key = (row["account"], row["account_id"], row["pending_transaction_id"])
                successor_candidates.setdefault(key, set()).add(stable_finance_transaction_id(
                    LEDGER_SOURCE_PLAID, f"{row['account']}|{row['transaction_id']}"))
        successors = {key: next(iter(ids)) for key, ids in successor_candidates.items() if len(ids) == 1}
        return [
            dict(
                transaction_id=stable_finance_transaction_id(
                    LEDGER_SOURCE_PLAID, f"{row['account']}|{row['transaction_id']}"),
                account_id=account_map[(row["account"], row["account_id"])],
                posted_at=row["posted_at"], amount=-_as_decimal(row["amount"]),
                currency=row["iso_currency_code"], description=row["name"], merchant=row["merchant_name"],
                removed=bool(row["is_removed"]),
                successor_transaction_id=successors.get((row["account"], row["account_id"], row["transaction_id"]), ""),
            )
            for row in rows if row["pending"] and (row["account"], row["account_id"]) in account_map
        ]

    def _load_alert_reviews(self) -> dict[str, dict[str, Any]]:
        # Only decisive, high-confidence agent decisions; reconcile_alerts
        # still checks each is possible before applying it.
        rows = self._warehouse._query_dicts(
            """
            SELECT source_row_key, decision, transaction_id
            FROM @finance_alert_reviews
            WHERE decision IN (%s, %s) AND decision_confidence = 'high'
            """,
            (REVIEW_SETTLED_BY, REVIEW_NOT_POSTED),
        )
        return {str(row["source_row_key"]): row for row in rows}

    def _load_capital_one_alerts(self) -> list[dict[str, Any]]:
        # Gmail is optional on a fresh finance-only warehouse. Do not provision
        # its entire source pipeline from the finance runner.
        if not self._warehouse._relation_exists("gmail_messages"):
            return []
        return self._warehouse._query_dicts(
            """
            SELECT account, message_id, from_address, subject, body_text, payload_json
            FROM @gmail_messages
            WHERE from_address ILIKE '%capitalone@notification.capitalone.com%'
              AND subject = 'A new transaction was charged to your account'
            ORDER BY account, message_id
            """
        )

    def _load_existing_transactions(self) -> dict[str, dict[str, Any]]:
        rows = self._warehouse._query_dicts(
            """
            SELECT transaction_id, account_id, posted_at, amount, currency,
                   description, merchant, pending, source
            FROM @finance_transactions
            """
        )
        return {str(row["transaction_id"]): row for row in rows}

    def _load_existing_transaction_links(
        self,
    ) -> dict[tuple[str, str], dict[str, Any]]:
        rows = self._warehouse._query_dicts(
            """
            SELECT source, source_row_key, transaction_id, match_method, match_score
            FROM @finance_transaction_links
            """
        )
        return {(str(row["source"]), str(row["source_row_key"])): row for row in rows}

    def _load_links(self, source: str) -> dict[tuple[str, str], str]:
        rows = self._warehouse._query(
            """
            SELECT account, source_account_key, account_id
            FROM @finance_account_links
            WHERE source = %s
            """,
            (source,),
        )
        return {(str(account), str(key)): str(account_id) for account, key, account_id in rows}

    def _load_account_created_at(self) -> dict[str, datetime]:
        rows = self._warehouse._query("SELECT account_id, created_at FROM @finance_accounts")
        return {str(account_id): created_at for account_id, created_at in rows}

    def _load_account_index(self) -> list[dict[str, Any]]:
        return self._warehouse._query_dicts(
            "SELECT account_id, account, mask, institution, kind, side, created_at FROM @finance_accounts"
        )

    def _link_row(
        self,
        *,
        source: str,
        account: str,
        source_account_key: str,
        account_id: str,
        match_method: str,
        match_score: float,
        now: datetime,
        sync_version: int,
        as_transaction: bool = False,
        source_row_key: str = "",
        transaction_id: str = "",
    ) -> dict[str, Any]:
        if as_transaction:
            return {
                "source": source,
                "source_row_key": source_row_key,
                "transaction_id": transaction_id,
                "match_method": match_method,
                "match_score": match_score,
                "created_at": now,
                "sync_version": sync_version,
            }
        return {
            "source": source,
            "account": account,
            "source_account_key": source_account_key,
            "account_id": account_id,
            "match_method": match_method,
            "match_score": match_score,
            "created_at": now,
            "sync_version": sync_version,
        }


def _ensure_utc_datetime(value: Any, *, fallback: datetime) -> datetime:
    """A provider's own timestamp, or the run time when it has none."""
    if not isinstance(value, datetime) or value.timestamp() <= 0:
        return fallback
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _institution_matches(left: str, right: str) -> bool:
    """Loose institution equality: agent-extracted and Plaid-reported names for
    one institution differ in decoration ("Example Bank" / "Example Bank NA")."""
    left = left.strip().lower()
    right = right.strip().lower()
    if not left or not right:
        return False
    return left == right or left in right or right in left


def _best_identity_match(
    index: list[dict[str, Any]],
    *,
    owner: str,
    institution: str,
    mask: str,
    side: str,
    exclude: set[str],
) -> str | None:
    """The oldest existing logical account that is the same real account.

    Identity evidence is owner + institution + account mask + side. Without a
    mask or an institution there is no evidence at all (Venmo and the
    valuation-founded accounts report neither), so those never merge.
    """

    if not mask.strip() or not institution.strip():
        return None
    matches = [
        entry
        for entry in index
        if str(entry.get("account_id", "")) not in exclude
        and str(entry.get("account", "")) == owner
        and str(entry.get("mask", "")).strip() == mask.strip()
        and str(entry.get("side", "")) == side
        and _institution_matches(institution, str(entry.get("institution", "")))
    ]
    if not matches:
        return None
    matches.sort(key=lambda entry: (entry["created_at"], str(entry["account_id"])))
    return str(matches[0]["account_id"])


def _created_before(candidate: dict[str, Any] | None, current: dict[str, Any] | None) -> bool:
    if candidate is None:
        return False
    if current is None:
        return True
    return candidate["created_at"] < current["created_at"]


def has_pending_finance_observations(warehouse: PostgresWarehouse) -> bool:
    """True when a live plaid account is missing its link or today's observation."""
    rows = warehouse._query(
        """
        SELECT 1
        FROM @plaid_accounts a
        LEFT JOIN @finance_account_links l
          ON l.source = %s AND l.account = a.account AND l.source_account_key = a.account_id
        LEFT JOIN @finance_observations o
          ON o.account_id = l.account_id
         AND o.source = %s
         AND o.kind = %s
         AND o.as_of = CURRENT_DATE
        WHERE a.is_removed = 0
          AND NOT EXISTS (
              SELECT 1
              FROM @plaid_sync_state s
              WHERE s.account = a.account
                AND s.item_id = a.item_id
                AND s.status = 'action_required'
          )
          AND (l.account_id IS NULL OR o.account_id IS NULL)
        LIMIT 1
        """,
        (LEDGER_SOURCE_PLAID, LEDGER_SOURCE_PLAID, OBSERVATION_KIND_BALANCE),
    )
    if rows:
        return True
    if not warehouse._relation_exists("simplefin_accounts"):
        return False
    # A SimpleFIN account nothing has resolved yet is a balance net worth is
    # missing; once linked, the bridge's own stamp decides whether there is a
    # new observation, so a link is the only backlog signal here.
    rows = warehouse._query(
        """
        SELECT 1
        FROM @simplefin_accounts a
        LEFT JOIN @finance_account_links l
          ON l.source = %s AND l.account = a.account AND l.source_account_key = a.account_id
        WHERE a.is_removed = 0 AND l.account_id IS NULL
        LIMIT 1
        """,
        (LEDGER_SOURCE_SIMPLEFIN,),
    )
    return bool(rows)


_OBSERVATION_SEMANTIC_COLUMNS = ("value", "currency")
_TRANSACTION_SEMANTIC_COLUMNS = (
    "account_id",
    "posted_at",
    "amount",
    "currency",
    "description",
    "merchant",
    "pending",
    "source",
)
_TRANSACTION_LINK_SEMANTIC_COLUMNS = (
    "transaction_id",
    "match_method",
    "match_score",
)


def _row_matches(
    existing: dict[str, Any] | None,
    desired: dict[str, Any],
    columns: tuple[str, ...],
) -> bool:
    return existing is not None and all(existing.get(column) == desired.get(column) for column in columns)


def _group_masks_by_frequency(group: list[dict[str, Any]]) -> list[str]:
    counts: dict[str, int] = {}
    for extraction in group:
        mask = str(extraction["account_mask"]).strip()
        if mask:
            counts[mask] = counts.get(mask, 0) + 1
    return sorted(counts, key=lambda mask: (-counts[mask], mask))


def mask_is_corroborated(mask: str, *, account_folder: str, provider_masks: set[str]) -> bool:
    """Whether a document-reported mask really identifies the OWNER's account.

    An extracted mask is whatever four digits the agent found most
    account-number-shaped on the page, and a document routinely prints numbers
    belonging to somebody else: a wire-instruction sheet prints the PAYEE's
    bank account, a vehicle purchase order prints the dealer's stock number.
    Stamping one of those on a ledger account makes a counterparty's account
    number the owner's identity -- which is what put a company's bank mask on a
    personal angel position, on all three documents in its folder, because the
    agent carried it across from the wire sheet.

    Two independent corroborations, and the mask needs either:

    * **the upload folder names it.** The uploader's contract is
      ``<institution>-<name>-<mask>/``, so a mask in the folder is one Zach
      typed, not one an agent read off a page. It must be the FOLDER and not
      the account key: the key falls back to ``institution|mask`` for a
      document uploaded bare, which contains the agent's own mask by
      construction, so keying on it would let the agent corroborate itself --
      and a bare upload is exactly the case with no human-typed evidence at
      all.
    * **a provider reports it.** If Plaid lists an account with that mask, it is
      an account of his by definition.

    Measured over the whole corpus 2026-08-28, this keeps every real mask and
    drops exactly the two counterparty numbers. It has to be BOTH tests, not
    just the folder: one brokerage folder here is named for the account number
    it had before a clearing-firm migration, while the live mask differs,
    so folder-only corroboration would strip a mask Plaid confirms, and
    provider-only would strip every statement-only account's mask.
    """
    mask = mask.strip()
    if not mask:
        return False
    if mask in provider_masks:
        return True
    return mask.lower() in account_folder.lower()


def _group_primary_mask(
    group: list[dict[str, Any]], *, account_folder: str = "", provider_masks: set[str] | None = None
) -> str:
    """The group's mask, or empty when nothing corroborates it.

    Default arguments corroborate nothing, so a caller that has not been
    taught about provenance gets the conservative answer rather than the old
    trusting one.
    """
    known = provider_masks or set()
    for mask in _group_masks_by_frequency(group):
        if mask_is_corroborated(mask, account_folder=account_folder, provider_masks=known):
            return mask
    return ""


def _description_names_account_key(description: str, account_key: str) -> bool:
    """Whether a document line names the account an upload folder identifies.

    Only a FOLDER key is a human-given name (`example-fund-i-lp`); an
    `institution|mask` key and a filename stem are not names anything on a
    page would spell out, so they never match. Every folder token must appear
    as a whole word: `example-fund-i-lp` names "Example Fund I LP — Net Asset Value"
    and not "Example Fund I GP LLC".
    """
    if not account_key or "|" in account_key:
        return False
    tokens = [token for token in account_key.split("-") if token]
    if not tokens:
        return False
    words = set(re.sub(r"[^a-z0-9]+", " ", description.lower()).split())
    return all(token in words for token in tokens)


def _daily_valuations(
    entries: list[Any],
    *,
    account_key: str = "",
    other_account_keys: Iterable[str] = (),
) -> tuple[list[tuple[date, Decimal]], list[date]]:
    """Collapse a document's valuation entries to one value per day.

    Returns ``(values, unattributed_days)``: the account's value for each day it
    could decide, and the days it refused.

    **A `reference` entry is never a value.** A SAFE prints a post-money
    valuation CAP — a contractual ceiling on the ISSUER's valuation — and it is
    the biggest, most prominent number on the page, so every "primary figure
    first" heuristic picks it. On one live angel position the cap was 12,500x
    the cost basis, and the document is unambiguously the investor's own, so
    `reporting_scope` cannot help: only the entry's own `measure` can.
    `position_value` is preferred, `cost_basis` is the fallback (an angel SAFE
    IS carried at cost), and `reference` is dropped outright.

    **A line naming this account wins over any total.** A fund administrator's
    positions report lists every vehicle the owner holds plus a totals row,
    and it is uploaded into ONE vehicle's folder. Its total is the owner's
    whole portfolio: booked as the folder's value it published a $16,401 fund
    interest that was really $6,401 (2026-04-11). So the entry whose
    description names the folder's account is that account's value, and when
    the entries name OTHER ledger accounts but never this one the day is
    refused rather than guessed.

    Otherwise an entry described as a total wins (a brokerage statement's
    holdings plus a totals row are one account). Otherwise the FIRST entry of
    the day wins: valuation documents usually restate the same asset several
    ways (point estimate, low/high bounds, rental estimates, assessed-value
    variants) with the primary figure listed first, and summing alternative
    measures of one asset inflates it catastrophically.

    Pre-v3 entries carry no `measure` and are treated as `unknown`, which keeps
    the whole existing corpus behaving exactly as before: the ONLY entries this
    drops are ones an agent explicitly labelled `reference`.
    """
    entries = _preferred_measure_entries(entries)
    other_keys = [key for key in other_account_keys if key]
    by_day: dict[date, dict[str, Any]] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        as_of = _parse_iso_date(str(entry.get("date", "")))
        value = _parse_money(str(entry.get("value", "")))
        if as_of is None or value is None:
            continue
        # Negative "valuations" are deltas, not asset values (an Edmunds
        # appraisal's "total depreciation over five years: -12,345" both went
        # negative AND matched the totals heuristic). Assets are worth >= 0.
        if value < 0:
            continue
        day = by_day.setdefault(
            as_of, {"first": value, "total": None, "own": None, "names_other": False}
        )
        description = str(entry.get("description", ""))
        if day["own"] is None and _description_names_account_key(description, account_key):
            day["own"] = value
        elif any(_description_names_account_key(description, other) for other in other_keys):
            day["names_other"] = True
        is_total = "total" in description.lower()
        if is_total and day["total"] is None:
            day["total"] = value
    values: list[tuple[date, Decimal]] = []
    unattributed: list[date] = []
    for as_of, day in sorted(by_day.items()):
        if day["own"] is not None:
            values.append((as_of, day["own"]))
        elif day["names_other"]:
            unattributed.append(as_of)
        elif day["total"] is not None:
            values.append((as_of, day["total"]))
        else:
            values.append((as_of, day["first"]))
    return values, unattributed


def _preferred_measure_entries(entries: list[Any]) -> list[Any]:
    """Keep only the entries that measure the holder's own position.

    Ranked, not filtered to one label: a document that states only a cost basis
    (an angel investment record) must still produce a value, and one that
    states both a carrying value and a cost basis must use the carrying value.
    Entries an agent labelled `reference` are dropped at every rank, so a
    valuation cap can never become a position value even when it is the only
    number on the page — in that case the document contributes NO valuation,
    which is the correct answer rather than a 12,500x wrong one.
    """
    ranked: dict[str, list[Any]] = {
        VALUATION_MEASURE_POSITION: [],
        VALUATION_MEASURE_COST_BASIS: [],
        VALUATION_MEASURE_UNKNOWN: [],
    }
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        measure = str(entry.get("measure") or "").strip().lower()
        if measure == VALUATION_MEASURE_REFERENCE:
            continue
        ranked.get(measure, ranked[VALUATION_MEASURE_UNKNOWN]).append(entry)
    for measure in (
        VALUATION_MEASURE_POSITION,
        VALUATION_MEASURE_COST_BASIS,
        VALUATION_MEASURE_UNKNOWN,
    ):
        if ranked[measure]:
            return ranked[measure]
    return []


def _values_agree(a: Decimal, b: Decimal) -> bool:
    """Whether two documents' claims about one account-day are the same fact.

    Measured over the whole production corpus 2026-08-28: 904 document claims,
    17 account-days claimed by more than one document, and after the
    unidentified-key guard exactly TWO genuine cross-document disagreements —
    a $0.00-vs-$0.50 rounding difference on a 2018 brokerage statement, and the
    12,500x SAFE valuation cap. The tolerance is set to keep the first and
    catch the second, so refusing a conflict costs one 2018 half-dollar.
    """
    if a == b:
        return True
    if abs(a - b) <= OBSERVATION_CONFLICT_ABSOLUTE_TOLERANCE:
        return True
    larger = max(abs(a), abs(b))
    if larger == 0:
        return True
    return abs(a - b) / larger <= OBSERVATION_CONFLICT_RELATIVE_TOLERANCE


def _parse_iso_date(value: str) -> date | None:
    value = value.strip()
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


def _parse_money(value: str) -> Decimal | None:
    cleaned = value.strip().replace(",", "").replace("$", "")
    if not cleaned:
        return None
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        return None


def _as_decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    parsed = _parse_iso_date(str(value))
    return parsed or date(1970, 1, 1)


def _slug(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", value.strip().lower()).strip("-")
