"""Fictional labels only; real labels belong in the ignored private file."""

import json
from unittest.mock import Mock

import pytest

from personal_data_warehouse import priority_benchmark as benchmark
from scripts import priority_benchmark as script
from scripts.priority_benchmark import proposed_sql, replace_required
from tests.test_timeline import (
    warehouse,
    provision_every_table,
    _seed_sources,
    _engine,
    _gmail_tiers,
    _NOW,
    _sent_by_zach,
    EXPECTED_SEEDED_PRIORITIES,
)
from tests.warehouse_setup import provision_every_table


def payload(rows):
    requirements = {}
    for row in rows:
        strata = requirements.setdefault(row["adapter"], {})
        strata[row["stratum"]] = strata.get(row["stratum"], 0) + 1
    return dict(requirements=requirements, labels=rows)


def test_private_label_paths_and_incomplete_labels_fail(tmp_path):
    with pytest.raises(ValueError, match="priority-eval"):
        benchmark.assert_private_path(tmp_path / "public.json")
    with pytest.raises(ValueError, match="unmeasured"):
        benchmark.validate_payload(dict(requirements={}, labels=[]))
    data = payload(
        [dict(adapter="example", event_id="one", expected="self", stratum="all")]
    )
    data["requirements"]["example"]["all"] = 2
    with pytest.raises(ValueError, match="Missing labels"):
        benchmark.validate_payload(data)
    with pytest.raises(ValueError, match="SQL shape changed"):
        replace_required("SELECT 1", "nonexistent target", "replacement")
    unknown = payload(
        [
            dict(
                adapter="unsupported",
                event_id="fictional",
                expected="self",
                stratum="all",
            )
        ]
    )
    with pytest.raises(ValueError, match="No proposed adapter SQL"):
        proposed_sql(unknown)


def test_pipeline_health_owns_priority_schema_without_timeline_tables(warehouse):
    assert not warehouse._relation_exists("timeline_events")
    warehouse.ensure_pipeline_health_tables()
    assert warehouse._relation_exists("priority_benchmark_labels")
    assert warehouse._relation_exists("priority_benchmark_results")
    rows = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")
    assert len(rows) == 1 and rows[0]["adapter"] == "unpublished"
    assert rows[0]["status"] == "failing"
    assert not warehouse._relation_exists("timeline_events")


@pytest.mark.parametrize("command", ["publish-labels", "measure"])
def test_cli_uses_only_benchmark_schema_setup(monkeypatch, command):
    warehouse = Mock()
    warehouse._query_dicts.return_value = []
    monkeypatch.setattr("personal_data_warehouse.config.load_settings", Mock())
    monkeypatch.setattr(
        "personal_data_warehouse.warehouse.warehouse_from_settings",
        Mock(return_value=warehouse),
    )
    monkeypatch.setattr(script.benchmark, "load_labels", Mock())
    monkeypatch.setattr(script.benchmark, "publish_labels", Mock(return_value=1))
    monkeypatch.setattr(script.benchmark, "measure", Mock())
    monkeypatch.setattr("sys.argv", ["priority_benchmark.py", command])
    script.main()
    warehouse.ensure_priority_benchmark_tables.assert_called_once()
    warehouse.ensure_timeline_tables.assert_not_called()
    warehouse.close.assert_called_once()


def test_private_label_roundtrip_and_missing_measurements_fail_loudly(warehouse):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_priority_benchmark_tables()

    def verdict():
        return warehouse._query_dicts(
            "SELECT * FROM @marts_timeline_priority_correctness"
        )[0]

    assert verdict()["status"] == "failing" and verdict()["adapter"] == "unpublished"
    data = payload(
        [
            dict(adapter="example", event_id="one", expected="self", stratum="all"),
            dict(adapter="example", event_id="two", expected="cc", stratum="all"),
        ]
    )
    assert benchmark.publish_labels(warehouse, data) == 2
    assert benchmark.pull_labels(warehouse) == data
    assert verdict()["status"] == "failing"  # published but never measured
    for event_id, tier in (("one", "self"), ("two", "noise")):
        warehouse._command(
            "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,occurred_at) "
            "VALUES ('example',%s,'example','example',%s,now())",
            (event_id, tier),
        )
    benchmark.measure(warehouse)
    assert verdict()["accuracy"] == 0.5 and verdict()["status"] == "failing"
    warehouse._command("UPDATE @timeline_events SET priority='cc' WHERE event_id='two'")
    benchmark.measure(warehouse)
    assert verdict()["status"] == "ok"
    warehouse._command("DELETE FROM @timeline_events WHERE event_id='one'")
    benchmark.measure(warehouse)
    assert verdict()["missing"] == 1 and verdict()["status"] == "failing"
    # Labels changed after a passing measurement cannot reuse its old verdict.
    benchmark.publish_labels(warehouse, data)
    assert verdict()["status"] == "failing" and verdict()["missing"] == 2
    warehouse._command(
        "UPDATE @priority_benchmark_labels SET payload_json=%s",
        (json.dumps(dict(requirements=data["requirements"], labels=[])),),
    )
    assert verdict()["status"] == "failing" and verdict()["missing"] == 2


# The adapters that carry `direct` and most `self`: the benchmark must be able
# to evaluate a proposed rule on each of them, not only the four it began with.
ATTENTION_ADAPTERS = {
    "agent_session",
    "agent_session_turn",
    "slack_message",
    "gmail_email",
    "android_notification",
    "android_message",
    "apple_message",
    "whatsapp_message",
    "x_post",
    "calendar_event",
}


def test_every_adapter_that_can_emit_direct_is_supported():
    """A tier an adapter can assign is a tier the benchmark must be able to grade."""
    from personal_data_warehouse.timeline import TIMELINE_ADAPTERS

    direct = {
        adapter.name
        for adapter in TIMELINE_ADAPTERS
        if "'direct'" in adapter.priority_expression
    }
    assert direct
    assert direct <= script.supported_adapters()


def test_proposed_sql_covers_the_attention_adapters():
    assert ATTENTION_ADAPTERS <= script.supported_adapters()


def test_proposed_sql_reads_no_sync_state_the_query_role_cannot(warehouse):
    """The proposed SQL runs as the read-only query role (`pdw sql --file`).
    calendar_event asks whether Zach organized an event through the synced
    accounts list, an ops table that role cannot read, so it is rebuilt from
    public rows for every adapter that names it, not only gmail_email."""
    labels = [
        dict(adapter="calendar_event", event_id="a|primary|e1", expected="self", stratum="all"),
        dict(adapter="gmail_email", event_id="a|m1", expected="self", stratum="all"),
    ]
    sql = proposed_sql(payload(labels), namespace=warehouse.schema_namespace)
    assert "gmail_sync_state" not in sql
    assert sql.count("benchmark_accounts AS MATERIALIZED") == 1


def test_proposed_adapter_sql_reproduces_every_stored_classification(warehouse):
    provision_every_table(warehouse)
    _seed_sources(warehouse)
    engine = _engine(warehouse)
    try:
        engine.run()
    finally:
        engine.close()
    supported = script.supported_adapters()
    rows = warehouse._query_dicts(
        "SELECT adapter,event_id,priority::text AS expected FROM @timeline_events "
        "WHERE adapter = ANY(%s) ORDER BY adapter,event_id",
        (sorted(supported),),
    )
    labels = [dict(**row, stratum="all") for row in rows]
    assert ATTENTION_ADAPTERS <= {row["adapter"] for row in labels}
    data = payload(labels)
    result = warehouse._query_dicts(
        proposed_sql(data, output="rows", namespace=warehouse.schema_namespace)
    )
    assert len(result) == len(labels)
    wrong = [r for r in result if r["actual"] != r["expected"]]
    assert wrong == []
    # A hard-coded background classifier cannot clear the same gold coverage.
    background = (
        "(SELECT adapter,event_id,'background'::text priority FROM @timeline_events)"
    )
    baseline = warehouse._query_dicts(
        benchmark.benchmark_sql(data, actual_relation=background)
    )
    assert not all(r["correct"] == r["expected_count"] for r in baseline)


def test_missing_stratum_measurement_cannot_pass_at_ninety_percent(warehouse):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_priority_benchmark_tables()
    data = payload(
        [
            dict(
                adapter="example",
                event_id=f"event-{i}",
                expected="self",
                stratum="all" if i < 9 else "self",
            )
            for i in range(10)
        ]
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,occurred_at) "
        "SELECT 'example','event-'||i,'example','example','self',now() FROM generate_series(0,9) i"
    )
    benchmark.publish_labels(warehouse, data)
    scores = benchmark.measure(warehouse)
    assert (
        warehouse._query_dicts(
            "SELECT status FROM @marts_timeline_priority_correctness"
        )[0]["status"]
        == "ok"
    )
    warehouse._command(
        "UPDATE @priority_benchmark_results SET results_json=%s",
        (json.dumps([r for r in scores if r["stratum"] == "all"]),),
    )
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert float(row["accuracy"]) == pytest.approx(0.9) and row["status"] == "failing"


def test_gold_self_floor_rejects_always_background_despite_high_overall_accuracy(
    warehouse,
):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_priority_benchmark_tables()
    data = payload(
        [
            dict(
                adapter="example",
                event_id=f"event-{i}",
                expected="self" if i == 10 else "background",
                stratum="all",
            )
            for i in range(11)
        ]
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,occurred_at) "
        "SELECT 'example','event-'||i,'example','example','background',now() FROM generate_series(0,10) i"
    )
    benchmark.publish_labels(warehouse, data)
    benchmark.measure(warehouse)
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert (
        row["accuracy"] > 0.9
        and row["gold_self_recall"] == 0
        and row["status"] == "failing"
    )
    warehouse._command(
        "UPDATE @timeline_events SET priority='self' WHERE event_id='event-10'"
    )
    benchmark.measure(warehouse)
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert row["gold_self_labeled"] == row["gold_self_correct"] == 1
    assert row["gold_self_recall"] == 1 and row["status"] == "ok"
    warehouse._command(
        "UPDATE @priority_benchmark_results SET collected_at=now()-interval '8 days'"
    )
    assert (
        warehouse._query_dicts(
            "SELECT status FROM @marts_timeline_priority_correctness"
        )[0]["status"]
        == "failing"
    )


def test_no_gold_self_labels_need_no_self_recall_but_legacy_measurements_fail(
    warehouse,
):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_priority_benchmark_tables()
    data = payload(
        [
            dict(
                adapter="example",
                event_id="background-event",
                expected="background",
                stratum="all",
            )
        ]
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,occurred_at) "
        "VALUES ('example','background-event','example','example','background',now())"
    )
    benchmark.publish_labels(warehouse, data)
    scores = benchmark.measure(warehouse)
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert row["gold_self_recall"] is None and row["status"] == "ok"
    for score in scores:
        del score["self_labeled"]
        del score["self_correct"]
    warehouse._command(
        "UPDATE @priority_benchmark_results SET results_json=%s", (json.dumps(scores),)
    )
    assert (
        warehouse._query_dicts(
            "SELECT status FROM @marts_timeline_priority_correctness"
        )[0]["status"]
        == "failing"
    )


def test_self_precision_sample_cannot_hide_behind_other_strata(warehouse):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_priority_benchmark_tables()
    data = payload(
        [
            dict(
                adapter="example",
                event_id=f"event-{i}",
                expected="background" if i == 1 else "self",
                stratum="blind_self_precision" if i < 2 else "all",
            )
            for i in range(12)
        ]
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,occurred_at) "
        "SELECT 'example','event-'||i,'example','example','self',now() FROM generate_series(0,11) i"
    )
    benchmark.publish_labels(warehouse, data)
    benchmark.measure(warehouse)
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert row["accuracy"] > 0.9 and row["gold_self_recall"] == 1
    assert row["self_precision"] == 0.5 and row["status"] == "failing"
    assert row["precision_sample_count"] == 2
    warehouse._command(
        "UPDATE @timeline_events SET priority='background' WHERE event_id='event-1'"
    )
    scores = benchmark.measure(warehouse)
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert row["self_precision"] == 1 and row["status"] == "ok"
    # Old result JSON cannot silently omit the new precision evidence.
    for score in scores:
        del score["predicted_self"]
        del score["true_self"]
    warehouse._command(
        "UPDATE @priority_benchmark_results SET results_json=%s", (json.dumps(scores),)
    )
    assert (
        warehouse._query_dicts(
            "SELECT status FROM @marts_timeline_priority_correctness"
        )[0]["status"]
        == "failing"
    )


def test_self_precision_sample_with_no_predictions_fails(warehouse):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_priority_benchmark_tables()
    data = payload(
        [
            dict(
                adapter="example",
                event_id="one",
                expected="background",
                stratum="blind_self_precision",
            )
        ]
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,occurred_at) VALUES ('example','one','example','example','background',now())"
    )
    benchmark.publish_labels(warehouse, data)
    benchmark.measure(warehouse)
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert (
        row["accuracy"] == 1
        and row["self_precision"] is None
        and row["status"] == "failing"
    )


def test_each_independent_precision_sample_must_meet_its_floor(warehouse):
    warehouse.ensure_timeline_tables()
    warehouse.ensure_priority_benchmark_tables()
    data = payload(
        [
            dict(
                adapter="example",
                event_id=f"event-{i}",
                expected="background" if i == 11 else "self",
                stratum=(
                    "blind_self_precision"
                    if i < 10
                    else "blind_self_precision_delivery"
                ),
            )
            for i in range(12)
        ]
    )
    warehouse._command(
        "INSERT INTO @timeline_events (adapter,event_id,source,kind,priority,occurred_at) "
        "SELECT 'example','event-'||i,'example','example','self',now() FROM generate_series(0,11) i"
    )
    benchmark.publish_labels(warehouse, data)
    benchmark.measure(warehouse)
    row = warehouse._query_dicts("SELECT * FROM @marts_timeline_priority_correctness")[
        0
    ]
    assert row["accuracy"] > 0.9 and row["self_precision"] > 0.9
    assert row["gold_self_recall"] == 1 and row["precision_sample_count"] == 12
    assert row["status"] == "failing"  # Second independent cohort scores only 1/2.


def test_gmail_direct_demotion_synthetic_benchmark_cases(warehouse):
    """Synthetic labeled benchmark cases for the five automated/bulk noise
    categories and the must-stay-direct categories, verified through both
    TimelineSyncEngine and proposed_sql."""
    from datetime import timedelta

    later = _NOW + timedelta(hours=1)
    cases = [
        # Five automated/bulk categories -> noise
        ("bm-parking", "noise", {
            "id": "bm-parking", "from": "garages@example-lots.test",
            "subject": "Reminder: Parking Reservation for West Garage",
            "body": "Parking pass issued for Lot C. Free cancellation up to 12 hours before arrival.",
            "headers": {"X-Authentic-SMTP": "2001.1:3001"},
        }),
        ("bm-checkin", "noise", {
            "id": "bm-checkin", "from": "booking@example-vehicles.test",
            "subject": "Complete online check-in before arrival",
            "body": "Mobile check-in is ready before arrival; skip the counter at the desk.",
            "labels": ["CATEGORY_UPDATES"],
            "headers": {"X-SFMC-Stack": "7", "List-Help": "<https://example-vehicles.test/prefs>"},
        }),
        ("bm-usage-limit", "noise", {
            "id": "bm-usage-limit", "from": "Taylor Rep <taylor@example-pipe.test>",
            "subject": "Notice: 95% of monthly quota used on ExamplePipe",
            "body": "Hello, your workspace has reached 95% of its monthly workflow quota.",
            "labels": ["CATEGORY_UPDATES"],
            "headers": {"Feedback-ID": "x:y:z:HubSpot", "X-HS-Cid": "hs-999"},
        }),
        ("bm-mass-holiday", "noise", {
            "id": "bm-mass-holiday", "from": "Casey Partner <casey@example-guild.test>",
            "subject": "Happy Holidays from Example Guild",
            "body": "Dear valued partners,\nWarm seasonal wishes from all of us at Example Guild!",
        }),
        ("bm-vendor-subprocessor", "noise", {
            "id": "bm-vendor-subprocessor", "from": "hello-team@example-cloud.test",
            "subject": "Changes to the ExampleCloud subprocessor list",
            "body": "We are adding a vendor to our list of subprocessors. New entry: Example Queue.",
            "headers": {"Feedback-ID": "example-cloud:1:2:Mailer"},
        }),
        ("bm-vendor-terms", "noise", {
            "id": "bm-vendor-terms", "from": "crew@example-phones.test",
            "subject": "ExamplePhones: revised Terms of Use and Privacy Notice",
            "body": "The revised terms take effect on May 9. No action is required from any pilot.",
            "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"},
        }),
        # Must stay direct
        ("bm-person-contract", "direct", {
            "id": "bm-person-contract", "from": "Robin <robin@example-partner.test>",
            "subject": "Updated data processing agreement",
            "body": "We have updated our data processing agreement with the clause on student records. Does it work for the robot clubs?",
        }),
        ("bm-person-policy-crm", "direct", {
            "id": "bm-person-policy-crm", "from": "Taylor <taylor@example-vendor.test>",
            "subject": "Changes to our moonbase terms of service",
            "body": "I wanted to walk you through it before we change our moonbase terms of service in the fall.",
            "headers": {"Feedback-ID": "x:y:z:HubSpot", "X-HS-Cid": "hs-2"},
        }),
        ("bm-sign-request", "direct", {
            "id": "bm-sign-request", "from": "Sender via DocuSign <dse_na1@docusign.net>",
            "subject": "Reminder: Please DocuSign: Example Grant Agreement",
            "body": "Example Sender sent you a document to review and sign.",
            "labels": ["CATEGORY_UPDATES"],
            "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"},
        }),
        ("bm-cold-pitch", "direct", {
            "id": "bm-cold-pitch", "from": "Pat <pat@example-agency.test>",
            "subject": "Quick idea for your workshops",
            "body": "Hi Zach, we organize hardware workshops for students. Open to a quick chat?",
        }),
        ("bm-human-booking", "direct", {
            "id": "bm-human-booking", "from": "sitter@gmail.com",
            "subject": "Pet Boarding Reservation Confirmation",
            "body": "We have space next week. Give me a call whenever you want to arrange drop-off.",
        }),
        ("bm-host-landlord", "direct", {
            "id": "bm-host-landlord", "from": "pat@example-rentals.test",
            "subject": "Kiln rental confirmation",
            "body": "Arrival date: June 3. I will meet you with the keys at the front porch.",
        }),
        ("bm-canceled-booking", "direct", {
            "id": "bm-canceled-booking", "from": "booking@example-vehicles.test",
            "subject": "Booking update for Ref: CAR8811",
            "body": "Our dispatch team had to cancel your reservation. Please pick another kayak.",
            "labels": ["CATEGORY_UPDATES"],
            "headers": {"X-SES-Outgoing": "2026.02.02-1.2.3.4"},
        }),
        ("bm-failed-payment", "direct", {
            "id": "bm-failed-payment", "from": "care@example-cover.test",
            "subject": "Urgent: Update your payment card for account 4012",
            "body": "Payment declined for your monthly plan. Please update your payment card today.",
            "labels": ["CATEGORY_UPDATES"],
            "headers": {"X-SFMC-Stack": "4", "List-Help": "<https://example-cover.test/prefs>"},
        }),
    ]
    messages = [msg for _, _, msg in cases]
    # Forward CATEGORY_UPDATES items so each enters _GMAIL_DIRECT_DEMOTION.
    for msg_id in ("bm-checkin", "bm-usage-limit", "bm-sign-request", "bm-canceled-booking", "bm-failed-payment"):
        messages.append(_sent_by_zach(msg_id, to="teammate@example.com", at=later))

    tiers = _gmail_tiers(warehouse, messages)
    for msg_id, expected, _ in cases:
        assert tiers[msg_id] == expected, f"{msg_id}: expected {expected}, got {tiers[msg_id]}"

    labels = [
        dict(
            adapter="gmail_email",
            event_id=f"z@x.test|{msg_id}",
            expected=expected,
            stratum="synthetic_gmail_direct_demotion",
        )
        for msg_id, expected, _ in cases
    ]
    data = payload(labels)
    summary = warehouse._query_dicts(
        proposed_sql(data, output="summary", namespace=warehouse.schema_namespace)
    )
    assert len(summary) == 1
    assert summary[0]["correct"] == len(cases)
    assert summary[0]["failures"] == 0


def test_human_mail_restored_from_noise_synthetic_benchmark_cases(warehouse):
    """Labeled synthetic twins of the mail the bulk fallback used to bury, with
    the automation beside each, scored by the engine and by proposed_sql."""
    from datetime import timedelta
    from tests.test_timeline import _NOW, _away_reply, _gmail_tiers, _sent_by_zach

    updates = ["CATEGORY_UPDATES"]
    typed = "<CAExampleTypedByHand@mail.gmail.com>"
    desk = {"X-Intercom-Comment-Id": "7", "X-Intercom-Notification-Reason": "support_email"}
    signer = "Example Sender via Docusign <dse_na1@docusign.net>"
    asked = "Example Sender sent you a document to review and sign."
    cases = [
        ("host-message", "direct", {
            "from": "express@example-rentals.test", "subject": "RE: Reservation at Example Cabin", "labels": updates,
            "headers": {"X-Category": "message", "Reply-To": "a1b2c3d4e5f6a7b8c9d0e1f2@reply.example-rentals.test"}}),
        ("host-receipt", "noise", {
            "from": "express@example-rentals.test", "subject": "Your receipt for Example Cabin", "labels": updates}),
        ("staff-answer", "direct", {
            "from": "support@example-bank.test", "subject": "Re: Moving the kite fund", "headers": desk}),
        ("staff-answer-copied", "cc", {
            "from": "support@example-bank.test", "subject": "Re: Moving the kite fund", "headers": desk,
            "to": ["teammate@example.com"], "cc": ["z@x.test"]}),
        ("personal-address", "direct", {"from": "example.user.hello@gmail.com", "subject": "Kite evening"}),
        ("community-note", "direct", {
            "from": "robin@example-guild.test", "subject": "The robot club started", "labels": updates,
            "rfc822_message_id": typed}),
        ("community-mailing", "noise", {
            "from": "robin@example-guild.test", "subject": "The robot club started", "labels": updates}),
        ("first-signature-request", "direct", {
            "from": signer, "subject": "Please DocuSign: Example agreement", "body": asked, "labels": updates}),
        ("signed", "noise", {
            "from": signer, "subject": "Completed: Example agreement", "labels": updates,
            "body": "Your document has been completed"}),
        ("traffic-notice", "noise", {
            "from": "express@example-host.test", "subject": "Server example-1 has exceeded its included traffic",
            "labels": updates}),
    ]
    messages = [{"id": name, **message} for name, _, message in cases]
    messages.append(_sent_by_zach("staff-answer", to="support@example-bank.test", at=_NOW - timedelta(hours=1)))
    messages.append(_away_reply("traffic-notice", to="express@example-host.test", at=_NOW + timedelta(hours=1)))
    tiers = _gmail_tiers(warehouse, messages)
    assert {name: tiers[name] for name, _, _ in cases} == {name: expected for name, expected, _ in cases}

    data = payload([
        dict(adapter="gmail_email", event_id=f"z@x.test|{name}", expected=expected, stratum="synthetic_restored_mail")
        for name, expected, _ in cases
    ])
    [summary] = warehouse._query_dicts(proposed_sql(data, output="summary", namespace=warehouse.schema_namespace))
    assert (summary["correct"], summary["failures"]) == (len(cases), 0)
