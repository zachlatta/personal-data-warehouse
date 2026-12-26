"""Closing stale ``executing`` contact-write claims from evidence (synthetic data only).

The shape under test is the 2026-09 incident: a worker claimed a batch of contact
creates and died before recording an outcome, a later reviewed batch created the same
cards, and one Apple merge was claimed by a worker that never came back. The reconciler
must close those claims without replaying them, without overwriting an outcome a worker
recorded, and without ever calling an unverified write a success.
"""

from __future__ import annotations

import ast
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
import io
from pathlib import Path
from typing import Any

import pytest

from tests.test_upstream_mutations_postgres import (
    ACCOUNT,
    _contact_card_row,
    _mutation_events,
    _request_status,
    _seed_mutation_request,
    warehouse,  # noqa: F401 - the fixture
)

from personal_data_warehouse import stale_mutation_reconciliation as reconcile
from personal_data_warehouse.postgres import GOOGLE_CONTACTS_BATCH_MUTATION_OPERATION, PostgresWarehouse

NOW = datetime.now(tz=UTC)
CLAIMED_AT = NOW - timedelta(days=90)
BEFORE_CLAIM = CLAIMED_AT - timedelta(days=200)
AFTER_CLAIM = CLAIMED_AT + timedelta(days=8)
GONE_WORKER = "resident:dead:upstream_mutation_worker"


def _person(given: str, family: str, *, phone: str = "", email: str = "") -> dict[str, Any]:
    person: dict[str, Any] = {"names": [{"givenName": given, "familyName": family}]}
    if phone:
        person["phoneNumbers"] = [{"value": phone}]
    if email:
        person["emailAddresses"] = [{"value": email}]
    return person


def _create(client_op_id: str, person: Mapping[str, Any]) -> dict[str, Any]:
    return {"op": "create_contact", "client_op_id": client_op_id, "person": dict(person)}


def _google_batch(*operations: Mapping[str, Any], status: str | None = None) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "provider": "google_people",
        "operation": GOOGLE_CONTACTS_BATCH_MUTATION_OPERATION,
        "payload": {"operations": [dict(op) for op in operations]},
    }
    if status:
        spec["status"] = status
    return spec


def _mark_stale_claim(
    warehouse: PostgresWarehouse, mutation_ids: Sequence[str], *, claimed_at: datetime = CLAIMED_AT, attempts: int = 1
) -> None:
    for mutation_id in mutation_ids:
        warehouse._command(
            """
            UPDATE @upstream_mutations
               SET status = 'executing', claimed_by = %s, claimed_at = %s, attempt_count = %s
             WHERE id = %s
            """,
            (GONE_WORKER, claimed_at, attempts, mutation_id),
        )
        warehouse._append_upstream_mutation_event(
            mutation_id, event_type="claimed", actor_type="dagster", actor_id=GONE_WORKER,
            event_json={"attempt_count": attempts},
        )


def _record_success(warehouse: PostgresWarehouse, mutation_id: str, result: Mapping[str, Any], *,
                    status: str = "observed", executed_at: datetime = AFTER_CLAIM) -> None:
    warehouse._command(
        "UPDATE @upstream_mutations SET status = %s, result_json = %s::jsonb, executed_at = %s WHERE id = %s",
        (status, reconcile.json.dumps(dict(result)), executed_at, mutation_id),
    )


def _google_card(card_id: str, given: str, family: str, *, phone: str = "", emails: Sequence[str] = (),
                 updated: datetime = AFTER_CLAIM, synced: datetime | None = None, etag: str = "etag", is_deleted: int = 0):
    return _contact_card_row(
        card_id=card_id,
        etag=etag,
        display_name=f"{given} {family}",
        given_name=given,
        family_name=family,
        primary_email=emails[0] if emails else "",
        emails=[{"value": e} for e in emails],
        primary_phone=phone,
        phones=[{"value": phone}] if phone else [],
        source_updated_at=updated,
        synced_at=synced or max(updated, AFTER_CLAIM),
        is_deleted=is_deleted,
    )


def _apple_card(card_id: str, given: str, family: str, *, updated: datetime = BEFORE_CLAIM,
                synced: datetime | None = None, is_deleted: int = 0, phone: str = ""):
    return _contact_card_row(
        card_id=card_id,
        etag="",
        display_name=f"{given} {family}",
        given_name=given,
        family_name=family,
        source="apple_contacts",
        source_kind="apple_contacts",
        address_book_id="book-1",
        primary_phone=phone,
        phones=[{"value": phone}] if phone else [],
        source_updated_at=updated,
        synced_at=synced or updated,
        is_deleted=is_deleted,
    )


def _status(warehouse: PostgresWarehouse, mutation_id: str) -> dict[str, Any]:
    return warehouse._query_dicts("SELECT * FROM @upstream_mutations WHERE id = %s", (mutation_id,))[0]


def _snapshot(warehouse: PostgresWarehouse) -> dict[str, list[dict[str, Any]]]:
    return {
        table: warehouse._query_dicts(f"SELECT * FROM @{table} ORDER BY 1, 2")
        for table in (
            "upstream_mutations",
            "upstream_mutation_requests",
            "upstream_mutation_events",
            "upstream_mutation_request_events",
            "contact_cards",
            "apple_contact_cards",
        )
    }


def _plan(warehouse: PostgresWarehouse, **kwargs) -> dict[str, reconcile.ClaimVerdict]:
    return {v.mutation_id: v for v in reconcile.plan_reconciliation(warehouse.read_only_query, now=NOW, **kwargs)}


def _seed_incident(warehouse: PostgresWarehouse) -> dict[str, str]:
    """The September shape: three single-create mutations claimed by a worker that died,
    and a later reviewed batch that created two of the same people."""
    warehouse.ensure_contacts_tables()
    stuck = _seed_mutation_request(
        warehouse,
        request_id="req_stuck",
        title="create cards",
        mutations=[
            _google_batch(_create("a", _person("Alex", "Sample", phone="+1 (555) 010-0001"))),
            _google_batch(_create("b", _person("Blair", "Sample", phone="555-010-0002", email="blair@example.test"))),
            _google_batch(_create("c", _person("Casey", "Sample", phone="555 010 0003"))),
        ],
    )
    later = _seed_mutation_request(
        warehouse,
        request_id="req_later",
        title="create cards again",
        mutations=[
            _google_batch(
                _create("x", _person("Alex", "Sample", phone="5550100001")),
                # A later pass may add an email; it still delivers the same card.
                {**_create("y", _person("Blair", "Sample", phone="5550100002", email="blair@example.test")),
                 "person": {**_person("Blair", "Sample", phone="5550100002"),
                            "emailAddresses": [{"value": "blair@example.test"}, {"value": "b2@example.test"}]}},
            )
        ],
    )
    _record_success(
        warehouse,
        later["mutations"][0]["id"],
        {"operation_results": [
            {"op": "create_contact", "client_op_id": "x", "resource_name": "people/later-alex"},
            {"op": "create_contact", "client_op_id": "y", "resource_name": "people/later-blair"},
        ]},
    )
    warehouse.insert_contact_cards(
        [
            _google_card("people/later-alex", "Alex", "Sample", phone="5550100001"),
            _google_card("people/later-blair", "Blair", "Sample", phone="5550100002",
                         emails=["blair@example.test", "b2@example.test"]),
            # Casey already had a card before the claim; the create would have duplicated it.
            _google_card("people/old-casey", "Casey", "Sample", phone="5550100003", updated=BEFORE_CLAIM),
            _google_card("people/unrelated", "Unrelated", "Sample", phone="5550199999"),
        ]
    )
    ids = [m["id"] for m in stuck["mutations"]]
    _mark_stale_claim(warehouse, ids)
    return {"alex": ids[0], "blair": ids[1], "casey": ids[2]}


def test_a_claim_that_never_wrote_is_superseded_or_not_applied_and_nothing_is_a_success(warehouse):
    ids = _seed_incident(warehouse)
    plan = _plan(warehouse)
    assert set(plan) == set(ids.values())
    assert plan[ids["alex"]].verdict == reconcile.SUPERSEDED
    assert plan[ids["alex"]].operations[0].evidence["successor_card_id"] == "people/later-alex"
    assert plan[ids["alex"]].operations[0].evidence["successor_request_id"] == "req_later"
    assert plan[ids["blair"]].verdict == reconcile.SUPERSEDED
    assert plan[ids["casey"]].verdict == reconcile.NOT_APPLIED
    assert plan[ids["casey"]].operations[0].evidence["preexisting_card_ids"] == ["people/old-casey"]

    cards_before = _snapshot(warehouse)["contact_cards"]
    summary = reconcile.apply_reconciliation(warehouse, list(plan.values()), actor="operator-test", reason="worker died")
    assert sorted(summary.closed) == sorted(ids.values())
    assert summary.lost_race == () and summary.left_open == ()

    for name, mutation_id in ids.items():
        row = _status(warehouse, mutation_id)
        assert row["status"] == "failed_terminal", name
        assert row["error"].startswith("stale claim closed: not applied")
        assert row["result_json"]["reconciliation"]["verdict"] == plan[mutation_id].verdict
        assert row["result_json"]["reconciliation"]["closed_by"] == "operator-test"
        assert row["result_json"]["reconciliation"]["reason"] == "worker died"
        assert "outcome" not in row["result_json"], name  # it certainly did not apply
        assert row["claimed_by"] == GONE_WORKER  # the claim it closed stays on the row
        event = _mutation_events(warehouse, mutation_id)[-1]
        assert event["event_type"] == "stale_claim_closed"
        assert (event["actor_type"], event["actor_id"]) == ("operator", "operator-test")
        assert event["event_json"]["previous_claimed_by"] == GONE_WORKER
    assert _request_status(warehouse, "req_stuck") == "failed_terminal"
    request_event = warehouse._query_dicts(
        "SELECT * FROM @upstream_mutation_request_events WHERE request_id = 'req_stuck' ORDER BY event_index DESC LIMIT 1"
    )[0]
    assert request_event["event_type"] == "stale_claims_reconciled"
    assert request_event["event_json"]["counts"] == {"not_applied": 1, "superseded": 2}
    # No address book row moved, and the later request is untouched.
    assert _snapshot(warehouse)["contact_cards"] == cards_before
    assert _status(warehouse, "req_later_m0")["status"] == "observed"

    # Running it again finds nothing: closed claims are not stale claims.
    assert reconcile.plan_reconciliation(warehouse.read_only_query, now=NOW) == []


def test_a_card_nobody_explains_that_changed_after_the_claim_is_an_unknown_outcome(warehouse):
    ids = _seed_incident(warehouse)
    # A card for Casey appears after the claim and no recorded write created it:
    # it may be this very create, so the outcome is unknown, not "not applied".
    warehouse.insert_contact_cards([_google_card("people/mystery-casey", "Casey", "Sample", phone="5550100003")])
    verdict = _plan(warehouse)[ids["casey"]]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert verdict.operations[0].evidence["unexplained_card_ids"] == ["people/mystery-casey"]

    reconcile.apply_reconciliation(warehouse, [verdict], actor="operator-test", reason="review")
    row = _status(warehouse, ids["casey"])
    assert row["status"] == "failed_terminal"
    assert "outcome unknown, the evidence cannot settle whether it applied" in row["error"]
    assert row["result_json"]["outcome"] == "unknown"  # what the review reads
    assert "needs human review" in row["error"]


def test_a_deleted_card_from_after_the_claim_is_also_unexplained(warehouse):
    ids = _seed_incident(warehouse)
    warehouse.insert_contact_cards([_google_card("people/gone-alex", "Alex", "Sample", phone="5550100001", is_deleted=1)])
    assert _plan(warehouse)[ids["alex"]].verdict == reconcile.OUTCOME_UNKNOWN


def test_a_partial_batch_takes_the_worst_verdict_of_its_operations(warehouse):
    warehouse.ensure_contacts_tables()
    seeded = _seed_mutation_request(
        warehouse,
        request_id="req_partial",
        title="two creates in one batch",
        mutations=[_google_batch(_create("a", _person("Alex", "Sample", phone="5550100001")),
                                 _create("b", _person("Drew", "Sample", phone="5550100004")))],
    )
    later = _seed_mutation_request(
        warehouse, request_id="req_later", title="later",
        mutations=[_google_batch(_create("x", _person("Alex", "Sample", phone="5550100001")))],
    )
    _record_success(warehouse, later["mutations"][0]["id"],
                    {"operation_results": [{"op": "create_contact", "client_op_id": "x", "resource_name": "people/later-alex"}]})
    warehouse.insert_contact_cards([
        _google_card("people/later-alex", "Alex", "Sample", phone="5550100001"),
        # The batch's second create may have landed before the worker died.
        _google_card("people/maybe-drew", "Drew", "Sample", phone="5550100004"),
    ])
    mutation_id = seeded["mutations"][0]["id"]
    _mark_stale_claim(warehouse, [mutation_id])
    verdict = _plan(warehouse)[mutation_id]
    assert [op.verdict for op in verdict.operations] == [reconcile.SUPERSEDED, reconcile.OUTCOME_UNKNOWN]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert verdict.reasons == ("1 of 2 operations outcome_unknown", "1 of 2 operations superseded")


def test_a_fresh_claim_is_out_of_scope(warehouse):
    ids = _seed_incident(warehouse)
    _mark_stale_claim(warehouse, [ids["alex"]], claimed_at=NOW - timedelta(hours=2))
    assert ids["alex"] not in _plan(warehouse)
    assert ids["alex"] in _plan(warehouse, stale_after=timedelta(hours=1))


def test_scope_by_request_and_mutation(warehouse):
    ids = _seed_incident(warehouse)
    assert set(_plan(warehouse, request_ids=["req_other"])) == set()
    assert set(_plan(warehouse, mutation_ids=[ids["blair"]])) == {ids["blair"]}


def test_an_outcome_a_worker_recorded_first_is_never_overwritten(warehouse):
    ids = _seed_incident(warehouse)
    plan = list(_plan(warehouse).values())
    # Between the plan and the close: the worker that held one claim reports success,
    # and another claim is taken again by a new attempt.
    warehouse.complete_upstream_mutation(
        ids["alex"], result_json={"operation_results": [{"op": "create_contact", "client_op_id": "a",
                                                        "resource_name": "people/late-alex"}]},
        actor_id=GONE_WORKER,
    )
    warehouse._command(
        "UPDATE @upstream_mutations SET claimed_at = %s, attempt_count = attempt_count + 1 WHERE id = %s",
        (NOW, ids["blair"]),
    )
    summary = reconcile.apply_reconciliation(warehouse, plan, actor="operator-test", reason="worker died")
    assert summary.closed == (ids["casey"],)
    assert sorted(summary.lost_race) == sorted([ids["alex"], ids["blair"]])
    alex = _status(warehouse, ids["alex"])
    assert alex["status"] == "succeeded"
    assert "reconciliation" not in alex["result_json"]
    assert alex["result_json"]["operation_results"][0]["resource_name"] == "people/late-alex"
    assert _status(warehouse, ids["blair"])["status"] == "executing"
    assert all(e["event_type"] != "stale_claim_closed" for e in _mutation_events(warehouse, ids["alex"]))


def test_an_address_book_not_synced_since_the_claim_proves_nothing(warehouse):
    warehouse.ensure_contacts_tables()
    seeded = _seed_mutation_request(warehouse, request_id="req_unsynced", title="create",
                                    mutations=[_google_batch(_create("a", _person("Alex", "Sample")))])
    warehouse.insert_contact_cards([_google_card("people/old", "Unrelated", "Sample", updated=BEFORE_CLAIM,
                                                 synced=BEFORE_CLAIM)])
    mutation_id = seeded["mutations"][0]["id"]
    _mark_stale_claim(warehouse, [mutation_id])
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert verdict.reasons == ("the address book has not synced since the claim",)


def test_two_later_writes_that_each_deliver_the_card_are_ambiguous(warehouse):
    ids = _seed_incident(warehouse)
    dup = _seed_mutation_request(warehouse, request_id="req_dup", title="dup",
                                 mutations=[_google_batch(_create("z", _person("Alex", "Sample", phone="5550100001")))])
    _record_success(warehouse, dup["mutations"][0]["id"],
                    {"operation_results": [{"op": "create_contact", "client_op_id": "z", "resource_name": "people/dup-alex"}]})
    warehouse.insert_contact_cards([_google_card("people/dup-alex", "Alex", "Sample", phone="5550100001")])
    verdict = _plan(warehouse)[ids["alex"]]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert verdict.operations[0].evidence["successor_card_ids"] == ["people/dup-alex", "people/later-alex"]


def test_google_update_and_delete_are_not_applied_only_while_the_reviewed_etag_holds(warehouse):
    warehouse.ensure_contacts_tables()
    seeded = _seed_mutation_request(
        warehouse, request_id="req_edits", title="edits",
        mutations=[
            _google_batch({"op": "update_contact", "resource_name": "people/same", "expected_etag": "e1",
                           "person": {"names": [{"givenName": "X"}]}, "update_person_fields": ["names"]}),
            _google_batch({"op": "delete_contact", "resource_name": "people/moved", "expected_etag": "e1"}),
        ],
    )
    warehouse.insert_contact_cards([
        _google_card("people/same", "Same", "Card", etag="e1", updated=BEFORE_CLAIM),
        _google_card("people/moved", "Moved", "Card", etag="e2"),
    ])
    ids = [m["id"] for m in seeded["mutations"]]
    _mark_stale_claim(warehouse, ids)
    plan = _plan(warehouse)
    assert plan[ids[0]].verdict == reconcile.NOT_APPLIED
    assert plan[ids[1]].verdict == reconcile.OUTCOME_UNKNOWN


def _seed_apple_merge(warehouse: PostgresWarehouse, *, request_id: str = "req_merge") -> str:
    warehouse.ensure_apple_contacts_tables()
    seeded = _seed_mutation_request(
        warehouse, request_id=request_id, title="merge",
        mutations=[{"provider": "apple_contacts", "operation": "apple_contacts.merge_contacts",
                    "payload": {"keep_card_id": "KEEP:ABPerson", "merge_card_ids": ["DUP:ABPerson"], "contact": {}}}],
    )
    mutation_id = seeded["mutations"][0]["id"]
    _mark_stale_claim(warehouse, [mutation_id], attempts=7)
    # Another card synced after the claim shows the uploader kept observing the book.
    warehouse.insert_apple_contact_cards([_apple_card("OTHER:ABPerson", "Other", "Sample", updated=AFTER_CLAIM)])
    return mutation_id


def test_an_apple_merge_whose_cards_are_all_still_there_was_not_applied(warehouse):
    mutation_id = _seed_apple_merge(warehouse)
    warehouse.insert_apple_contact_cards([
        _apple_card("KEEP:ABPerson", "Alex", "Sample"),
        _apple_card("DUP:ABPerson", "Alex", "Sample", updated=BEFORE_CLAIM + timedelta(days=1)),
    ])
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict == reconcile.NOT_APPLIED
    assert verdict.attempt_count == 7
    summary = reconcile.apply_reconciliation(warehouse, [verdict], actor="operator-test", reason="worker died")
    assert summary.closed == (mutation_id,)
    assert _status(warehouse, mutation_id)["status"] == "failed_terminal"
    assert _request_status(warehouse, "req_merge") == "failed_terminal"


def test_an_apple_merge_whose_kept_card_changed_after_the_claim_may_have_stopped_halfway(warehouse):
    mutation_id = _seed_apple_merge(warehouse)
    warehouse.insert_apple_contact_cards([
        _apple_card("KEEP:ABPerson", "Alex", "Sample", updated=AFTER_CLAIM),
        _apple_card("DUP:ABPerson", "Alex", "Sample"),
    ])
    assert _plan(warehouse)[mutation_id].verdict == reconcile.OUTCOME_UNKNOWN


def test_an_apple_merge_whose_merged_card_is_gone_may_have_applied(warehouse):
    mutation_id = _seed_apple_merge(warehouse)
    warehouse.insert_apple_contact_cards([
        _apple_card("KEEP:ABPerson", "Alex", "Sample"),
        _apple_card("DUP:ABPerson", "Alex", "Sample", is_deleted=1, updated=AFTER_CLAIM),
    ])
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert verdict.operations[0].evidence["missing_card_ids"] == ["DUP:ABPerson"]


def test_an_apple_merge_another_recorded_merge_already_did_is_superseded(warehouse):
    mutation_id = _seed_apple_merge(warehouse)
    other = _seed_mutation_request(
        warehouse, request_id="req_other_merge", title="merge again",
        mutations=[{"provider": "apple_contacts", "operation": "apple_contacts.merge_contacts",
                    "payload": {"keep_card_id": "KEEP:ABPerson", "merge_card_ids": ["DUP:ABPerson"]}}],
    )
    _record_success(warehouse, other["mutations"][0]["id"],
                    {"card_id": "KEEP:ABPerson", "deleted_card_ids": ["DUP:ABPerson"]}, status="succeeded")
    warehouse.insert_apple_contact_cards([
        _apple_card("KEEP:ABPerson", "Alex", "Sample", updated=AFTER_CLAIM),
        _apple_card("DUP:ABPerson", "Alex", "Sample", is_deleted=1, updated=AFTER_CLAIM),
    ])
    assert _plan(warehouse)[mutation_id].verdict == reconcile.SUPERSEDED


def test_an_apple_create_delivered_by_a_later_create_is_superseded(warehouse):
    warehouse.ensure_apple_contacts_tables()
    stuck = _seed_mutation_request(
        warehouse, request_id="req_apple_create", title="create",
        mutations=[{"provider": "apple_contacts", "operation": "apple_contacts.create_contact",
                    "payload": {"contact": {"given_name": "Alex", "family_name": "Sample",
                                            "phones": [{"label": "mobile", "value": "555-010-0001"}]}}}],
    )
    later = _seed_mutation_request(
        warehouse, request_id="req_apple_later", title="create again",
        mutations=[{"provider": "apple_contacts", "operation": "apple_contacts.create_contact",
                    "payload": {"contact": {"given_name": "Alex", "family_name": "Sample",
                                            "phones": [{"value": "+1 555 010 0001"}]}}}],
    )
    _record_success(warehouse, later["mutations"][0]["id"], {"card_id": "NEW:ABPerson", "action": "create"}, status="succeeded")
    warehouse.insert_apple_contact_cards([_apple_card("NEW:ABPerson", "Alex", "Sample", updated=AFTER_CLAIM,
                                                      phone="5550100001")])
    mutation_id = stuck["mutations"][0]["id"]
    _mark_stale_claim(warehouse, [mutation_id])
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict == reconcile.SUPERSEDED
    assert verdict.operations[0].evidence["successor_card_id"] == "NEW:ABPerson"


def test_claims_without_an_evidence_model_are_reported_and_never_touched(warehouse):
    warehouse.ensure_apple_contacts_tables()
    seeded = _seed_mutation_request(
        warehouse, request_id="req_misc", title="misc",
        mutations=[
            {"provider": "gmail", "operation": "gmail.send_email", "payload": {"message": {}}},
            {"provider": "apple_contacts", "operation": "apple_contacts.update_contact", "payload": {"card_id": "A"}},
        ],
    )
    ids = [m["id"] for m in seeded["mutations"]]
    _mark_stale_claim(warehouse, ids)
    plan = _plan(warehouse)
    assert {plan[i].verdict for i in ids} == {reconcile.UNSUPPORTED}
    before = _snapshot(warehouse)
    summary = reconcile.apply_reconciliation(warehouse, list(plan.values()), actor="operator-test", reason="r")
    assert summary.closed == () and sorted(summary.left_open) == sorted(ids)
    assert _snapshot(warehouse) == before


def test_the_dry_run_writes_nothing_and_apply_needs_an_operator_and_a_reason(warehouse, monkeypatch):
    _seed_incident(warehouse)
    before = _snapshot(warehouse)
    out = io.StringIO()
    closes: list[bool] = []

    class _Borrowed:
        """The fixture's warehouse, whose connection main() closes when it is done."""

        def __getattr__(self, name: str) -> Any:
            return getattr(warehouse, name)

        def close(self) -> None:
            closes.append(True)

    monkeypatch.setattr("personal_data_warehouse.postgres.PostgresWarehouse", lambda *a, **k: _Borrowed())
    monkeypatch.delenv("POSTGRES_DATABASE_URL", raising=False)
    with pytest.raises(SystemExit, match="POSTGRES_DATABASE_URL must be set"):
        reconcile.main(["--request-id", "req_stuck"], out=io.StringIO())
    monkeypatch.setenv("POSTGRES_DATABASE_URL", "postgresql://unused")
    assert reconcile.main(["--request-id", "req_stuck"], out=out) == 0
    report = out.getvalue()
    assert "3 stale executing claim(s) in scope" in report
    assert "superseded: 2" in report and "not_applied: 1" in report
    assert "dry run: nothing written" in report
    assert _snapshot(warehouse) == before
    assert closes == [True]

    with pytest.raises(SystemExit, match="--actor and --reason"):
        reconcile.main(["--apply", "--actor", "operator-test"], out=io.StringIO())
    with pytest.raises(SystemExit, match="at least 1"):
        reconcile.main(["--stale-after-hours", "0.1"], out=io.StringIO())
    with pytest.raises(ValueError, match="operator"):
        reconcile.apply_reconciliation(warehouse, [], actor=" ", reason="r")
    assert _snapshot(warehouse) == before

    out = io.StringIO()
    assert reconcile.main(["--request-id", "req_stuck", "--apply", "--actor", "operator-test",
                           "--reason", "worker died"], out=out) == 0
    assert "closed 3; left open 0" in out.getvalue()
    assert _request_status(warehouse, "req_stuck") == "failed_terminal"


def test_the_read_path_refuses_writes(warehouse):
    warehouse.ensure_upstream_mutation_tables()
    with pytest.raises(Exception, match="read-only transaction"):
        warehouse.read_only_query("UPDATE @upstream_mutations SET status = 'succeeded' RETURNING id")
    # The connection is usable afterwards (the failed transaction was rolled back).
    assert warehouse.read_only_query("SELECT 1 AS one") == [{"one": 1}]


def test_the_reconciler_cannot_reach_an_address_book():
    """It decides from the warehouse alone: no executor, no Google client, no osascript."""
    source = Path(reconcile.__file__).read_text(encoding="utf-8")
    imported: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")
    forbidden = {"subprocess", "googleapiclient", "personal_data_warehouse.contact_mutations",
                 "personal_data_warehouse.upstream_mutation_worker", "personal_data_warehouse.defs.upstream_mutations"}
    assert not {name for name in imported if any(name == f or name.startswith(f + ".") for f in forbidden)}
    assert "'succeeded'" not in source and '"succeeded"' not in source.replace('("succeeded", "observed")', "")


def test_the_close_never_writes_success():
    source = Path(reconcile.__file__).parent.joinpath("postgres.py").read_text(encoding="utf-8")
    body = source.split("def close_stale_executing_mutations", 1)[1].split("\n    def ", 1)[0]
    assert "SET status = 'failed_terminal'" in body
    assert "succeeded" not in body.replace("Never writes ``succeeded``", "")
    assert "AND status = 'executing'" in body and "AND attempt_count = %s" in body


# --------------------------------------------------------------------------- counterexamples
# A replacement is claimed only for a write that ran after the claim, whose card still
# holds every proposed contact point, matched on whole numbers. Everything else stays
# open to a person (outcome_unknown) or says plainly that nothing replaced it.


def _seed_stuck_and_later(
    warehouse: PostgresWarehouse,
    *,
    stuck: Mapping[str, Any],
    later: Mapping[str, Any],
    card: Mapping[str, Any],
    executed_at: datetime = AFTER_CLAIM,
) -> str:
    warehouse.ensure_contacts_tables()
    seeded = _seed_mutation_request(warehouse, request_id="req_stuck", title="create",
                                    mutations=[_google_batch(_create("a", stuck))])
    other = _seed_mutation_request(warehouse, request_id="req_other", title="create too",
                                   mutations=[_google_batch(_create("x", later))])
    _record_success(warehouse, other["mutations"][0]["id"],
                    {"operation_results": [{"op": "create_contact", "client_op_id": "x",
                                            "resource_name": "people/other"}]},
                    executed_at=executed_at)
    warehouse.insert_contact_cards([dict(card)])
    mutation_id = seeded["mutations"][0]["id"]
    _mark_stale_claim(warehouse, [mutation_id])
    return mutation_id


def test_a_matching_write_from_before_the_claim_is_not_a_replacement(warehouse):
    person = _person("Alex", "Sample", phone="+1 555 010 0001", email="alex@example.test")
    mutation_id = _seed_stuck_and_later(
        warehouse, stuck=person, later=person, executed_at=CLAIMED_AT - timedelta(days=1),
        card=_google_card("people/other", "Alex", "Sample", phone="+15550100001", emails=["alex@example.test"],
                          updated=CLAIMED_AT - timedelta(days=1)),
    )
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict != reconcile.SUPERSEDED
    assert verdict.verdict == reconcile.NOT_APPLIED
    assert verdict.operations[0].evidence["earlier_write_card_ids"] == ["people/other"]
    assert "successor_card_id" not in verdict.operations[0].evidence


@pytest.mark.parametrize(
    "card_phone, card_emails, missing",
    [
        ("+15550100099", ["alex@example.test"], {"name": False, "phones": 1, "emails": 0}),  # phone changed
        ("+15550100001", ["new@example.test"], {"name": False, "phones": 0, "emails": 1}),  # email changed
    ],
)
def test_a_later_card_whose_contact_points_changed_is_left_for_a_person(warehouse, card_phone, card_emails, missing):
    person = _person("Alex", "Sample", phone="+1 555 010 0001", email="alex@example.test")
    mutation_id = _seed_stuck_and_later(
        warehouse, stuck=person, later=person,
        card=_google_card("people/other", "Alex", "Sample", phone=card_phone, emails=card_emails),
    )
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert verdict.operations[0].evidence["successor_card_missing"] == missing

    cards_before = _snapshot(warehouse)["contact_cards"]
    reconcile.apply_reconciliation(warehouse, [verdict], actor="operator-test", reason="review")
    row = _status(warehouse, mutation_id)
    assert row["status"] == "failed_terminal"
    assert "needs human review" in row["error"]
    assert _snapshot(warehouse)["contact_cards"] == cards_before


def test_a_later_card_that_is_gone_is_left_for_a_person(warehouse):
    person = _person("Alex", "Sample", phone="+1 555 010 0001")
    mutation_id = _seed_stuck_and_later(
        warehouse, stuck=person, later=person,
        card=_google_card("people/other", "Alex", "Sample", phone="+15550100001", is_deleted=1),
    )
    assert _plan(warehouse)[mutation_id].verdict == reconcile.OUTCOME_UNKNOWN


@pytest.mark.parametrize(
    "stuck_phone, other_phone",
    [
        ("+44 7700 900123", "+1 770 090 0123"),
        ("+1 415 555 0100", "+44 415 555 0100"),
        ("0044 415 555 0100", "(415) 555-0100"),
    ],
)
def test_international_numbers_sharing_ten_digits_are_different_people(warehouse, stuck_phone, other_phone):
    mutation_id = _seed_stuck_and_later(
        warehouse,
        stuck=_person("Alex", "Sample", phone=stuck_phone),
        later=_person("Alex", "Sample", phone=other_phone),
        card=_google_card("people/other", "Alex", "Sample", phone=other_phone),
    )
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert "successor_card_id" not in verdict.operations[0].evidence
    assert verdict.operations[0].evidence["same_name_later_card_ids"] == ["people/other"]


def test_a_phone_written_with_an_extension_is_not_the_same_number_written_without_one(warehouse):
    mutation_id = _seed_stuck_and_later(
        warehouse,
        stuck=_person("Alex", "Sample", phone="(415) 555-0100;123"),
        later=_person("Alex", "Sample", phone="+4155550100123"),
        card=_google_card("people/other", "Alex", "Sample", phone="+4155550100123"),
    )
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict == reconcile.OUTCOME_UNKNOWN
    assert "a person must compare them" in "; ".join(verdict.reasons)


def test_phone_normalization_keeps_the_whole_number():
    assert reconcile._phone("+44 7700 900123") != reconcile._phone("+1 770 090 0123")
    assert reconcile._phone("+1 415 555 0100") != reconcile._phone("+44 415 555 0100")
    assert reconcile._phone("0044 415 555 0100") == reconcile._phone("+44 415 555 0100")
    # North American numbers match however they are written.
    assert {reconcile._phone(v) for v in ("(415) 555-0100", "415.555.0100", "1-415-555-0100", "+1 415 555 0100")} == {
        "+14155550100"
    }
    # A bare non-NANP number has no country code to compare and only matches itself.
    assert reconcile._phone("07700 900123") == "local:07700900123"
    assert reconcile._phone("07700 900123") != reconcile._phone("+44 7700 900123")
    assert reconcile._phone("12345") == ""
    # Google's canonicalForm is preferred over the display value.
    assert reconcile._phones([{"value": "(415) 555-0100", "canonicalForm": "+14155550100"}]) == frozenset({"+14155550100"})


@pytest.mark.parametrize(
    "stuck, later, card",
    [
        # Name only: the same name with no phone or email to compare.
        (_person("Alex", "Sample"), _person("Alex", "Sample"), ("Alex", "Sample", "")),
        # Same name, phone differs only outside the last ten digits.
        (_person("Alex", "Sample", phone="+44 415 555 0100"), _person("Alex", "Sample", phone="+1 415 555 0100"),
         ("Alex", "Sample", "+1 415 555 0100")),
        # Same phone, a different name.
        (_person("Alex", "Sample", phone="+1 555 010 0001"), _person("Blair", "Sample", phone="+1 555 010 0001"),
         ("Blair", "Sample", "+1 555 010 0001")),
    ],
)
def test_a_name_or_a_phone_alone_is_not_a_replacement(warehouse, stuck, later, card):
    given, family, phone = card
    mutation_id = _seed_stuck_and_later(
        warehouse, stuck=stuck, later=later,
        card=_google_card("people/other", given, family, phone=phone),
    )
    verdict = _plan(warehouse)[mutation_id]
    assert verdict.verdict != reconcile.SUPERSEDED
    assert "successor_card_id" not in verdict.operations[0].evidence
