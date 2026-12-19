"""Close stale ``executing`` contact-write claims from evidence, never by replaying them.

A worker claims a mutation (``status = 'executing'``) and then writes upstream. If the
worker dies between the claim and recording the outcome, the row stays ``executing``
forever: a create or a merge is deliberately never reclaimed, because replaying it makes a
second card or deletes cards that are already gone. This module is the way such a claim
is closed. It reads only the warehouse (the mutation ledger and the synced address-book
rows), decides per mutation what the evidence shows, and on ``--apply`` records that
decision. It never calls Google or Contacts.app and has no executor to call.

Verdicts, per mutation (a batch mutation takes the worst of its operations):

``superseded``
    The write did not land, and a later reviewed write that succeeded delivered the same
    card, which the warehouse holds today. Closed as ``failed_terminal``.
``not_applied``
    The write did not land and nothing replaced it. Closed as ``failed_terminal`` with the
    evidence; whether it is still wanted is a person's decision.
``outcome_unknown``
    The evidence cannot settle it: a write is not ruled out (an unattributed matching card
    changed after the claim, a merged card is gone, the source has not synced since the
    claim, ...), or a later write may or may not be the replacement (same name, different
    phones or emails; its card changed since). Closed as ``failed_terminal`` saying a
    person must review the address book, so nobody re-proposes it blind.
``unsupported``
    No evidence model for this operation (or the worker reclaims it on its own). Never
    touched.

Nothing here writes ``succeeded``: a success the worker did not record is not one this
tool can prove. Each close is a compare-and-set on the exact claim (``claimed_by``,
``claimed_at``, ``attempt_count``) of a row still ``executing``, so a worker that finishes
first wins and an outcome already recorded is never overwritten. Every close writes a
``stale_claim_closed`` mutation event and a ``stale_claims_reconciled`` request event
naming the operator, the reason and the evidence.

Usage (dry run is the default; ``--apply`` needs ``--actor`` and ``--reason``)::

    python -m personal_data_warehouse.stale_mutation_reconciliation --request-id req_...
    python -m personal_data_warehouse.stale_mutation_reconciliation --request-id req_... \\
        --apply --actor zach --reason "worker died after claiming; see evidence"
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import json
import os
import re
import sys
from typing import Any

GOOGLE_PEOPLE_PROVIDER = "google_people"
GOOGLE_CONTACTS_BATCH_OPERATION = "contacts.batch_mutation"
APPLE_CONTACTS_PROVIDER = "apple_contacts"
APPLE_CREATE_OPERATION = "apple_contacts.create_contact"
APPLE_UPDATE_OPERATION = "apple_contacts.update_contact"
APPLE_MERGE_OPERATION = "apple_contacts.merge_contacts"

SUPERSEDED = "superseded"
NOT_APPLIED = "not_applied"
OUTCOME_UNKNOWN = "outcome_unknown"
UNSUPPORTED = "unsupported"
# Worst first: a batch mutation takes the first of these any operation has.
_VERDICT_ORDER = (UNSUPPORTED, OUTCOME_UNKNOWN, NOT_APPLIED, SUPERSEDED)
CLOSABLE_VERDICTS = frozenset({SUPERSEDED, NOT_APPLIED, OUTCOME_UNKNOWN})

# A claim younger than this may belong to a worker that is still writing.
DEFAULT_STALE_AFTER = timedelta(hours=24)
_SUCCESS_STATUSES = ("succeeded", "observed")

Query = Callable[[str, Sequence[Any]], list[dict[str, Any]]]


@dataclass(frozen=True)
class OperationVerdict:
    index: int
    op: str
    verdict: str
    reasons: tuple[str, ...]
    evidence: Mapping[str, Any] = field(default_factory=dict)

    def as_json(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "op": self.op,
            "verdict": self.verdict,
            "reasons": list(self.reasons),
            "evidence": dict(self.evidence),
        }


@dataclass(frozen=True)
class ClaimVerdict:
    mutation_id: str
    request_id: str
    provider: str
    operation: str
    account: str
    claimed_by: str
    claimed_at: datetime
    attempt_count: int
    verdict: str
    reasons: tuple[str, ...]
    operations: tuple[OperationVerdict, ...] = ()

    @property
    def closable(self) -> bool:
        return self.verdict in CLOSABLE_VERDICTS

    def error_text(self) -> str:
        head = {
            SUPERSEDED: "stale claim closed: not applied; a later reviewed write delivered the same card",
            NOT_APPLIED: "stale claim closed: not applied; nothing replaced it — propose again only if still wanted",
            OUTCOME_UNKNOWN: (
                "stale claim closed: outcome unknown, the evidence cannot settle whether it applied "
                "or what replaced it — needs human review of the address book before proposing again"
            ),
        }[self.verdict]
        return f"{head} ({'; '.join(self.reasons)})" if self.reasons else head

    def as_json(self) -> dict[str, Any]:
        return {
            "mutation_id": self.mutation_id,
            "request_id": self.request_id,
            "provider": self.provider,
            "operation": self.operation,
            "claimed_by": self.claimed_by,
            "claimed_at": self.claimed_at.isoformat(),
            "attempt_count": self.attempt_count,
            "verdict": self.verdict,
            "reasons": list(self.reasons),
            "operations": [operation.as_json() for operation in self.operations],
        }


@dataclass(frozen=True)
class ReconciliationSummary:
    closed: tuple[str, ...]
    lost_race: tuple[str, ...]
    left_open: tuple[str, ...]


# --------------------------------------------------------------------------- identity


def _phone(value: Any) -> str:
    """One phone number as a whole, country code included, never a suffix.

    ``+44 7700 900123`` and ``+1 770 090 0123`` share their last ten digits and are
    different numbers, so nothing is truncated. A number written with ``+`` or ``00``
    keeps its own country code; a bare ten-digit number, or eleven starting with 1, is
    read as North American (``+1``). Any other bare number has no country to compare
    and only matches the same digits written the same bare way.
    """
    text = str(value or "").strip()
    digits = re.sub(r"\D", "", text)
    if len(digits) < 7:
        return ""
    if text.startswith("+"):
        return "+" + digits
    if digits.startswith("00"):
        return "+" + digits[2:]
    if len(digits) == 10:
        return "+1" + digits
    if len(digits) == 11 and digits.startswith("1"):
        return "+" + digits
    return "local:" + digits


def _phones(items: Any) -> frozenset[str]:
    """Every number in a phone list; Google's E.164 ``canonicalForm`` wins when present."""
    out: set[str] = set()
    for item in items if isinstance(items, list) else []:
        if isinstance(item, Mapping):
            out.add(_phone(item.get("canonicalForm") or item.get("value")))
        else:
            out.add(_phone(item))
    return frozenset(p for p in out if p)


def _text(value: Any) -> str:
    return " ".join(str(value or "").split()).casefold()


@dataclass(frozen=True)
class Identity:
    """What a contact write is about, normalized the same way for payloads and cards."""

    name: str
    phones: frozenset[str]
    emails: frozenset[str]

    def overlaps(self, other: Identity) -> bool:
        return bool(
            (self.name and self.name == other.name)
            or (self.phones & other.phones)
            or (self.emails & other.emails)
        )

    def delivered_by(self, other: Identity) -> bool:
        """``other`` creates the card this one would have: same name, same phones, and
        at least every email this one carried (a later pass may add an email). A name
        alone is never enough: there must be a phone or an email to compare."""
        return (
            bool(self.name)
            and bool(self.phones or self.emails)
            and self.name == other.name
            and self.phones == other.phones
            and self.emails <= other.emails
        )

    def carried_by(self, card: Identity) -> bool:
        """The card holds this name and every one of these phones and emails."""
        return bool(self.name) and self.name == card.name and self.phones <= card.phones and self.emails <= card.emails


def _name(given: Any, family: Any, fallback: Any = "") -> str:
    joined = " ".join(part for part in (_text(given), _text(family)) if part)
    return joined or _text(fallback)


def _values(items: Any, key: str = "value") -> list[Any]:
    if not isinstance(items, list):
        return []
    return [item.get(key) if isinstance(item, Mapping) else item for item in items]


def google_person_identity(person: Mapping[str, Any]) -> Identity:
    names = person.get("names") if isinstance(person.get("names"), list) else []
    first = names[0] if names and isinstance(names[0], Mapping) else {}
    return Identity(
        name=_name(first.get("givenName"), first.get("familyName"), first.get("displayName")),
        phones=_phones(person.get("phoneNumbers")),
        emails=frozenset(e for e in map(_text, _values(person.get("emailAddresses"))) if e),
    )


def apple_contact_identity(contact: Mapping[str, Any]) -> Identity:
    return Identity(
        name=_name(contact.get("given_name"), contact.get("family_name"), contact.get("organization")),
        phones=_phones(contact.get("phones")),
        emails=frozenset(e for e in map(_text, _values(contact.get("emails"))) if e),
    )


def card_identity(card: Mapping[str, Any]) -> Identity:
    phones = {_phone(card.get("primary_phone")), *_phones(card.get("phones"))}
    emails = {_text(card.get("primary_email")), *map(_text, _values(card.get("emails")))}
    return Identity(
        name=_name(card.get("given_name"), card.get("family_name"), card.get("display_name")),
        phones=frozenset(p for p in phones if p),
        emails=frozenset(e for e in emails if e),
    )


# --------------------------------------------------------------------------- evidence


def _json(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def _mapping(value: Any) -> dict[str, Any]:
    value = _json(value)
    return dict(value) if isinstance(value, Mapping) else {}


def _list(value: Any) -> list[Any]:
    value = _json(value)
    return list(value) if isinstance(value, list) else []


def _ts(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    text = str(value or "").replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text) if text else datetime(1970, 1, 1, tzinfo=UTC)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


@dataclass(frozen=True)
class Successor:
    mutation_id: str
    request_id: str
    card_id: str
    identity: Identity
    executed_at: datetime


@dataclass
class AddressBook:
    """One account's synced cards plus the successful writes that explain them."""

    cards: list[dict[str, Any]]
    successors: list[Successor]
    observed_through: datetime

    def attributed(self, card_id: str, *, excluding: str) -> list[Successor]:
        return [s for s in self.successors if s.card_id == card_id and s.mutation_id != excluding]


_GOOGLE_CARDS_SQL = """
    SELECT card_id, etag, display_name, given_name, family_name, primary_email, primary_phone,
           emails, phones, is_deleted, source_updated_at, synced_at
    FROM @contact_cards
    WHERE source = 'google_people' AND source_kind = 'google_contacts' AND account = %s
"""
_APPLE_CARDS_SQL = """
    SELECT card_id, etag, display_name, given_name, family_name, primary_email, primary_phone,
           emails, phones, is_deleted, source_updated_at, synced_at
    FROM @apple_contact_cards
    WHERE account = %s
"""
_SUCCESSFUL_WRITES_SQL = """
    SELECT id, request_id, operation, payload_json, result_json, executed_at
    FROM @upstream_mutations
    WHERE provider = %s AND account = %s AND status = ANY(%s)
"""


def _load_address_book(query: Query, *, provider: str, account: str) -> AddressBook:
    cards = query(_GOOGLE_CARDS_SQL if provider == GOOGLE_PEOPLE_PROVIDER else _APPLE_CARDS_SQL, (account,))
    for card in cards:
        card["emails"] = _list(card.get("emails"))
        card["phones"] = _list(card.get("phones"))
    successors: list[Successor] = []
    for row in query(_SUCCESSFUL_WRITES_SQL, (provider, account, list(_SUCCESS_STATUSES))):
        payload, result = _mapping(row.get("payload_json")), _mapping(row.get("result_json"))
        executed_at = _ts(row.get("executed_at"))
        if provider == GOOGLE_PEOPLE_PROVIDER:
            created = {
                str(item.get("client_op_id") or ""): str(item.get("resource_name") or "")
                for item in map(_mapping, _list(result.get("operation_results")))
                if item.get("op") == "create_contact"
            }
            for op in map(_mapping, _list(payload.get("operations"))):
                card_id = created.get(str(op.get("client_op_id") or ""), "")
                if op.get("op") == "create_contact" and card_id:
                    successors.append(
                        Successor(str(row["id"]), str(row["request_id"]), card_id,
                                  google_person_identity(_mapping(op.get("person"))), executed_at)
                    )
        elif row.get("operation") == APPLE_CREATE_OPERATION and result.get("card_id"):
            successors.append(
                Successor(str(row["id"]), str(row["request_id"]), str(result["card_id"]),
                          apple_contact_identity(_mapping(payload.get("contact"))), executed_at)
            )
    observed_through = max((_ts(card.get("synced_at")) for card in cards), default=datetime(1970, 1, 1, tzinfo=UTC))
    return AddressBook(cards=cards, successors=successors, observed_through=observed_through)


def _merged_by(query: Query, *, account: str, card_ids: Iterable[str], excluding: str) -> dict[str, list[dict[str, str]]]:
    """For each card id, the other succeeded merges that deleted it and the card they kept."""

    wanted = set(card_ids)
    out: dict[str, list[dict[str, str]]] = {card_id: [] for card_id in wanted}
    rows = query(
        """
        SELECT id, request_id, result_json, payload_json
        FROM @upstream_mutations
        WHERE provider = %s AND account = %s AND operation = %s AND status = ANY(%s) AND id <> %s
        """,
        (APPLE_CONTACTS_PROVIDER, account, APPLE_MERGE_OPERATION, list(_SUCCESS_STATUSES), excluding),
    )
    for row in rows:
        result, payload = _mapping(row.get("result_json")), _mapping(row.get("payload_json"))
        kept = str(result.get("card_id") or payload.get("keep_card_id") or "")
        for deleted in map(str, _list(result.get("deleted_card_ids"))):
            if deleted in wanted:
                out[deleted].append({"mutation_id": str(row["id"]), "request_id": str(row["request_id"]), "kept": kept})
    return out


# --------------------------------------------------------------------------- verdicts


def _create_verdict(
    *, index: int, op: str, identity: Identity, book: AddressBook, mutation_id: str, claimed_at: datetime
) -> OperationVerdict:
    if book.observed_through <= claimed_at:
        return OperationVerdict(index, op, OUTCOME_UNKNOWN, ("the address book has not synced since the claim",),
                                {"observed_through": book.observed_through.isoformat()})
    if not (identity.name or identity.phones or identity.emails):
        return OperationVerdict(index, op, OUTCOME_UNKNOWN, ("the payload names nobody to look for",))
    matching = [card for card in book.cards if identity.overlaps(card_identity(card))]
    unexplained: list[str] = []
    preexisting: list[str] = []
    for card in matching:
        card_id = str(card["card_id"])
        if book.attributed(card_id, excluding=mutation_id):
            continue
        # The provider's own change time; a card that never reported one is judged by
        # when the warehouse first saw it, which can only be later.
        changed_at = _ts(card.get("source_updated_at"))
        if changed_at.year == 1970:
            changed_at = _ts(card.get("synced_at"))
        if changed_at < claimed_at:
            preexisting.append(card_id)
        else:
            unexplained.append(card_id)
    evidence: dict[str, Any] = {
        "matching_cards": len(matching),
        "observed_through": book.observed_through.isoformat(),
    }
    if preexisting:
        evidence["preexisting_card_ids"] = sorted(preexisting)
    if unexplained:
        evidence["unexplained_card_ids"] = sorted(unexplained)
        return OperationVerdict(
            index, op, OUTCOME_UNKNOWN,
            (f"{len(unexplained)} matching card(s) changed after the claim and no recorded write explains them",),
            evidence,
        )
    proposing = [s for s in book.successors if s.mutation_id != mutation_id and identity.delivered_by(s.identity)]
    # A write that ran before this claim cannot have replaced it.
    earlier = [s for s in proposing if s.executed_at <= claimed_at]
    later = [s for s in proposing if s.executed_at > claimed_at]
    if earlier:
        evidence["earlier_write_card_ids"] = sorted({s.card_id for s in earlier})
    later_cards = sorted({s.card_id for s in later})
    if len(later_cards) > 1:
        evidence["successor_card_ids"] = later_cards
        return OperationVerdict(index, op, OUTCOME_UNKNOWN,
                                (f"{len(later_cards)} later writes each deliver this card",), evidence)
    if later:
        successor = later[0]
        evidence.update(successor_mutation_id=successor.mutation_id, successor_request_id=successor.request_id,
                        successor_card_id=successor.card_id, successor_executed_at=successor.executed_at.isoformat())
        card = _card(book, successor.card_id)
        # The later write's payload is not enough: the card it made must still hold
        # this name and every phone and email this create proposed, today.
        if card is None or int(card.get("is_deleted") or 0):
            return OperationVerdict(index, op, OUTCOME_UNKNOWN,
                                    ("the later write's card is no longer in the address book",), evidence)
        current = card_identity(card)
        if not identity.carried_by(current):
            evidence["successor_card_missing"] = {
                "name": identity.name != current.name,
                "phones": len(identity.phones - current.phones),
                "emails": len(identity.emails - current.emails),
            }
            return OperationVerdict(index, op, OUTCOME_UNKNOWN,
                                    ("the later write's card no longer carries every proposed contact point",), evidence)
        return OperationVerdict(
            index, op, SUPERSEDED,
            ("no card from this claim exists",
             "a write after the claim made a card that still carries every proposed phone and email"),
            evidence,
        )
    # A later write under the same name whose phones or emails differ may or may not be
    # the replacement (a number written another way, a detail corrected): a person compares.
    near = sorted({
        s.card_id for s in book.successors
        if s.mutation_id != mutation_id and s.executed_at > claimed_at and identity.name and s.identity.name == identity.name
    })
    if near:
        evidence["same_name_later_card_ids"] = near
        reasons = ["no card from this claim exists",
                   f"{len(near)} later write(s) made a card under the same name whose phones or emails differ; "
                   "a person must compare them"]
        if preexisting:
            reasons.append(f"{len(preexisting)} matching card(s) predate the claim")
        return OperationVerdict(index, op, OUTCOME_UNKNOWN, tuple(reasons), evidence)
    reasons = ["no card from this claim exists", "no later write delivered the same card"]
    if earlier:
        reasons.append(f"{len(evidence['earlier_write_card_ids'])} matching card(s) came from a write before the claim")
    if preexisting:
        reasons.append(f"{len(preexisting)} matching card(s) predate the claim")
    return OperationVerdict(index, op, NOT_APPLIED, tuple(reasons), evidence)


def _card(book: AddressBook, card_id: str) -> dict[str, Any] | None:
    for card in book.cards:
        if str(card["card_id"]) == card_id:
            return card
    return None


def _google_update_or_delete_verdict(*, index: int, op: Mapping[str, Any], book: AddressBook, claimed_at: datetime) -> OperationVerdict:
    kind = str(op.get("op") or "")
    resource = str(op.get("resource_name") or "")
    person = _mapping(op.get("person"))
    expected = str(op.get("expected_etag") or op.get("etag") or person.get("etag") or "")
    card = _card(book, resource)
    evidence = {"card_id": resource, "observed_through": book.observed_through.isoformat()}
    if book.observed_through <= claimed_at:
        return OperationVerdict(index, kind, OUTCOME_UNKNOWN, ("the address book has not synced since the claim",), evidence)
    # Google changes a card's etag on every write, so the reviewed etag still being
    # there means neither this update nor this delete reached the card.
    if card is not None and int(card.get("is_deleted") or 0) == 0 and expected and str(card.get("etag")) == expected:
        return OperationVerdict(index, kind, NOT_APPLIED, ("the card still carries the reviewed etag",), evidence)
    return OperationVerdict(index, kind, OUTCOME_UNKNOWN, ("the card changed or is gone; it may have been this write",), evidence)


def _apple_merge_verdict(*, mutation: Mapping[str, Any], book: AddressBook, query: Query, claimed_at: datetime) -> OperationVerdict:
    payload = _mapping(mutation.get("payload_json"))
    keep = str(payload.get("keep_card_id") or "")
    merged = [str(card_id) for card_id in _list(payload.get("merge_card_ids"))]
    evidence: dict[str, Any] = {
        "keep_card_id": keep,
        "merge_card_ids": merged,
        "observed_through": book.observed_through.isoformat(),
    }
    if not keep or not merged:
        return OperationVerdict(0, "merge_contacts", OUTCOME_UNKNOWN, ("the payload names no cards",), evidence)
    if book.observed_through <= claimed_at:
        return OperationVerdict(0, "merge_contacts", OUTCOME_UNKNOWN, ("the address book has not synced since the claim",), evidence)
    kept = _card(book, keep)
    cards = {card_id: _card(book, card_id) for card_id in merged}
    present = [cid for cid, card in cards.items() if card is not None and int(card.get("is_deleted") or 0) == 0]
    if kept is None or int(kept.get("is_deleted") or 0):
        return OperationVerdict(0, "merge_contacts", OUTCOME_UNKNOWN, ("the kept card is not in the address book",), evidence)
    if len(present) == len(merged):
        # The executor edits the kept card before it deletes the merged ones, so a
        # kept card that changed after the claim could be a merge that stopped halfway.
        if _ts(kept.get("synced_at")) >= claimed_at or _ts(kept.get("source_updated_at")) >= claimed_at:
            return OperationVerdict(0, "merge_contacts", OUTCOME_UNKNOWN,
                                    ("the kept card changed after the claim; the merge may have stopped halfway",), evidence)
        return OperationVerdict(
            0, "merge_contacts", NOT_APPLIED,
            ("every merged card is still in the address book", "the kept card has not changed since before the claim"),
            evidence,
        )
    gone = [cid for cid in merged if cid not in present]
    by_other = _merged_by(query, account=str(mutation.get("account") or ""), card_ids=gone, excluding=str(mutation["id"]))
    if not present and all(any(m["kept"] == keep for m in by_other.get(cid, [])) for cid in gone):
        evidence["merged_by"] = {cid: by_other[cid] for cid in gone}
        return OperationVerdict(0, "merge_contacts", SUPERSEDED,
                                ("another recorded merge already folded these cards into the same card",), evidence)
    evidence["missing_card_ids"] = gone
    return OperationVerdict(0, "merge_contacts", OUTCOME_UNKNOWN,
                            ("a merged card is gone and no recorded merge explains it; this merge may have applied",), evidence)


def _worst(verdicts: Sequence[OperationVerdict]) -> str:
    present = {v.verdict for v in verdicts}
    for verdict in _VERDICT_ORDER:
        if verdict in present:
            return verdict
    return OUTCOME_UNKNOWN


_STALE_CLAIMS_SQL = """
    SELECT id, request_id, provider, operation, account, payload_json, claimed_by, claimed_at, attempt_count
    FROM @upstream_mutations
    WHERE status = 'executing' AND claimed_at < %s
"""


def plan_reconciliation(
    query: Query,
    *,
    now: datetime | None = None,
    stale_after: timedelta = DEFAULT_STALE_AFTER,
    request_ids: Sequence[str] = (),
    mutation_ids: Sequence[str] = (),
) -> list[ClaimVerdict]:
    """Decide every stale ``executing`` claim in scope. Reads only; writes nothing."""

    now = now or datetime.now(tz=UTC)
    sql, params = _STALE_CLAIMS_SQL, [now - stale_after]
    if request_ids:
        sql += " AND request_id = ANY(%s)"
        params.append(list(request_ids))
    if mutation_ids:
        sql += " AND id = ANY(%s)"
        params.append(list(mutation_ids))
    sql += " ORDER BY request_id, request_index, id"
    claims = query(sql, params)
    books: dict[tuple[str, str], AddressBook] = {}

    def book_for(provider: str, account: str) -> AddressBook:
        key = (provider, account)
        if key not in books:
            books[key] = _load_address_book(query, provider=provider, account=account)
        return books[key]

    verdicts: list[ClaimVerdict] = []
    for claim in claims:
        provider, operation = str(claim["provider"]), str(claim["operation"])
        account, mutation_id = str(claim.get("account") or ""), str(claim["id"])
        claimed_at = _ts(claim["claimed_at"])
        operations: list[OperationVerdict] = []
        reasons: tuple[str, ...] = ()
        if provider == GOOGLE_PEOPLE_PROVIDER and operation == GOOGLE_CONTACTS_BATCH_OPERATION:
            book = book_for(provider, account)
            ops = [_mapping(op) for op in _list(_mapping(claim.get("payload_json")).get("operations"))]
            for index, op in enumerate(ops):
                kind = str(op.get("op") or "")
                if kind == "create_contact":
                    operations.append(_create_verdict(index=index, op=kind, identity=google_person_identity(_mapping(op.get("person"))),
                                                      book=book, mutation_id=mutation_id, claimed_at=claimed_at))
                elif kind in {"update_contact", "delete_contact"}:
                    operations.append(_google_update_or_delete_verdict(index=index, op=op, book=book, claimed_at=claimed_at))
                else:
                    operations.append(OperationVerdict(index, kind, OUTCOME_UNKNOWN, (f"unknown contact op {kind!r}",)))
            if not operations:
                operations.append(OperationVerdict(0, "", OUTCOME_UNKNOWN, ("the batch has no operations",)))
        elif provider == APPLE_CONTACTS_PROVIDER and operation == APPLE_CREATE_OPERATION:
            contact = _mapping(_mapping(claim.get("payload_json")).get("contact"))
            operations.append(_create_verdict(index=0, op="create_contact", identity=apple_contact_identity(contact),
                                              book=book_for(provider, account), mutation_id=mutation_id, claimed_at=claimed_at))
        elif provider == APPLE_CONTACTS_PROVIDER and operation == APPLE_MERGE_OPERATION:
            operations.append(_apple_merge_verdict(mutation=claim, book=book_for(provider, account), query=query, claimed_at=claimed_at))
        elif provider == APPLE_CONTACTS_PROVIDER and operation == APPLE_UPDATE_OPERATION:
            reasons = ("the Apple Contacts worker reclaims a stale update on its own",)
        else:
            reasons = (f"no evidence model for {provider}.{operation}",)
        verdict = _worst(operations) if operations else UNSUPPORTED
        if operations:
            counts: dict[str, int] = {}
            for op_verdict in operations:
                counts[op_verdict.verdict] = counts.get(op_verdict.verdict, 0) + 1
            if len(operations) == 1:
                reasons = operations[0].reasons
            else:
                reasons = tuple(f"{n} of {len(operations)} operations {v}" for v, n in sorted(counts.items()))
        verdicts.append(
            ClaimVerdict(
                mutation_id=mutation_id,
                request_id=str(claim.get("request_id") or ""),
                provider=provider,
                operation=operation,
                account=account,
                claimed_by=str(claim.get("claimed_by") or ""),
                claimed_at=claimed_at,
                attempt_count=int(claim.get("attempt_count") or 0),
                verdict=verdict,
                reasons=reasons,
                operations=tuple(operations),
            )
        )
    return verdicts


def apply_reconciliation(warehouse, verdicts: Sequence[ClaimVerdict], *, actor: str, reason: str) -> ReconciliationSummary:
    """Record each closable verdict through the warehouse's compare-and-set close."""

    actor, reason = actor.strip(), reason.strip()
    if not actor or not reason:
        raise ValueError("closing a stale claim needs the operator (--actor) and why (--reason)")
    closed: list[str] = []
    lost: list[str] = []
    left = [v.mutation_id for v in verdicts if not v.closable]
    by_request: dict[str, list[ClaimVerdict]] = {}
    for verdict in verdicts:
        if verdict.closable:
            by_request.setdefault(verdict.request_id, []).append(verdict)
    for request_id, group in sorted(by_request.items()):
        done = warehouse.close_stale_executing_mutations(
            request_id=request_id,
            closures=[
                {
                    "mutation_id": v.mutation_id,
                    "claimed_by": v.claimed_by,
                    "claimed_at": v.claimed_at,
                    "attempt_count": v.attempt_count,
                    "verdict": v.verdict,
                    "error": v.error_text(),
                    "reconciliation": v.as_json(),
                }
                for v in group
            ],
            actor=actor,
            reason=reason,
        )
        closed.extend(done)
        lost.extend(v.mutation_id for v in group if v.mutation_id not in set(done))
    return ReconciliationSummary(closed=tuple(closed), lost_race=tuple(lost), left_open=tuple(left))


def render_report(verdicts: Sequence[ClaimVerdict]) -> str:
    lines = [f"{len(verdicts)} stale executing claim(s) in scope"]
    counts: dict[str, int] = {}
    for v in verdicts:
        counts[v.verdict] = counts.get(v.verdict, 0) + 1
    for verdict, n in sorted(counts.items()):
        lines.append(f"  {verdict}: {n}")
    for v in verdicts:
        lines.append(f"{v.mutation_id} {v.request_id} {v.provider}.{v.operation} claimed {v.claimed_at.isoformat()} "
                     f"by {v.claimed_by} -> {v.verdict}: {'; '.join(v.reasons)}")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Close stale executing contact-write claims from evidence (dry run unless --apply).")
    parser.add_argument("--request-id", action="append", default=[], help="limit to this request (repeatable)")
    parser.add_argument("--mutation-id", action="append", default=[], help="limit to this mutation (repeatable)")
    parser.add_argument("--stale-after-hours", type=float, default=DEFAULT_STALE_AFTER.total_seconds() / 3600)
    parser.add_argument("--apply", action="store_true", help="record the verdicts; without it nothing is written")
    parser.add_argument("--actor", default="", help="who is closing the claims (required with --apply)")
    parser.add_argument("--reason", default="", help="why (required with --apply)")
    parser.add_argument("--json", action="store_true", help="print the verdicts as JSON")
    return parser


def main(argv: Sequence[str] | None = None, *, out=None) -> int:
    out = out or sys.stdout
    args = build_parser().parse_args(argv)
    if args.stale_after_hours < 1:
        raise SystemExit("--stale-after-hours must be at least 1: a younger claim may still be writing")
    if args.apply and (not args.actor.strip() or not args.reason.strip()):
        raise SystemExit("--apply needs --actor and --reason")
    from personal_data_warehouse.postgres import PostgresWarehouse

    url = os.environ.get("POSTGRES_DATABASE_URL", "").strip()
    if not url:
        raise SystemExit("POSTGRES_DATABASE_URL must be set")
    warehouse = PostgresWarehouse(url, initialize=False)
    try:
        return _run(warehouse, args, out)
    finally:
        warehouse.close()


def _run(warehouse, args: argparse.Namespace, out) -> int:
    verdicts = plan_reconciliation(
        warehouse.read_only_query,
        stale_after=timedelta(hours=args.stale_after_hours),
        request_ids=args.request_id,
        mutation_ids=args.mutation_id,
    )
    print(json.dumps([v.as_json() for v in verdicts], indent=2) if args.json else render_report(verdicts), file=out)
    if not args.apply:
        print("dry run: nothing written (pass --apply --actor ... --reason ... to record these verdicts)", file=out)
        return 0
    summary = apply_reconciliation(warehouse, verdicts, actor=args.actor, reason=args.reason)
    print(
        f"closed {len(summary.closed)}; left open {len(summary.left_open)}; "
        f"skipped {len(summary.lost_race)} whose claim changed before the close",
        file=out,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
