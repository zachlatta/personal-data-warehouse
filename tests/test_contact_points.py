"""marts_contacts.contact_points: one identity row per card, point type and value.

The view used to SELECT DISTINCT over (value, label), so a card's primary
phone or email appeared twice, once under its own label and once more under a
synthetic ``primary`` label, and every lookup that joined it saw duplicates.
It also prefixed any ten-digit number with a US ``1`` even when the card wrote
an explicit ``+``, and kept the digits of a post-dial sequence (``;123``,
``,,,1#``, ``ext 12``) in the identity key, so the card no longer matched the
messages from that number.

``tests/fixtures/contact_phone_keys.json`` is the phone key both languages
compute: this module runs it through the view and the Apple Messages handle
join, and ``app/internal/warehouse/contact_points_test.go`` runs it through
``warehouse.ContactPhoneKey``, which the review previews and notification
lookups use. One fixture is what keeps the two sides agreeing.
"""

from __future__ import annotations

import json
from pathlib import Path

from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.schema import (
    APPLE_MESSAGE_COLUMNS,
    APPLE_MESSAGE_HANDLE_COLUMNS,
    CONTACT_CARD_COLUMNS,
)
from tests.test_marts_layering import TS, _columns, _dicts, _row, warehouse  # noqa: F401

PHONE_CASES = json.loads(
    (Path(__file__).parent / "fixtures" / "contact_phone_keys.json").read_text()
)["cases"]


def _card(table: str, source: str, card_id: str, **overrides) -> dict:
    fields = {
        "source": source,
        "account": "zach",
        "source_kind": "local" if source == "apple_contacts" else "people",
        "address_book_id": "ab",
        "card_id": card_id,
        "source_updated_at": TS,
        "synced_at": TS,
        "sync_version": 1,
    }
    fields.update(overrides)
    return _row(CONTACT_CARD_COLUMNS, table=table, **fields)


def _points(wh: PostgresWarehouse) -> list[dict]:
    return _dicts(
        wh,
        "clean_contact_points",
        order_by="source, address_book_id, card_id, point_type, normalized_value",
    )


def test_a_primary_value_listed_under_its_own_label_is_one_row(
    warehouse: PostgresWarehouse,
) -> None:
    """The primary email and phone repeat in the card's lists: one row each,
    keeping every label the card gave and saying the value is primary."""
    warehouse.ensure_contacts_tables()
    warehouse.insert_contact_cards(
        [
            _card(
                "contact_cards",
                "google_people",
                "people/c1",
                display_name="Sample Person",
                primary_email="Sample@Example.test",
                primary_phone="+15555550100",
                emails=[
                    {"value": "sample@example.test", "type": "home"},
                    {"value": "Sample@Example.test ", "type": "work"},
                    {"value": "other@example.test", "type": "other"},
                ],
                phones=[
                    {"value": "(555) 555-0100", "canonicalForm": "+15555550100", "type": "mobile"},
                    {"value": "555-555-0100;123", "type": "work"},
                    {"value": "(555) 555-0199", "canonicalForm": "+15555550199", "type": "home"},
                ],
            )
        ]
    )

    points = _points(warehouse)
    keys = [(p["point_type"], p["normalized_value"]) for p in points]
    assert keys == [
        ("email", "other@example.test"),
        ("email", "sample@example.test"),
        ("phone", "15555550100"),
        ("phone", "15555550199"),
    ]
    by_key = {(p["point_type"], p["normalized_value"]): p for p in points}

    primary_email = by_key[("email", "sample@example.test")]
    assert primary_email["is_primary"] == 1
    assert primary_email["point_labels"] == ["home", "work"]
    assert sorted(primary_email["point_values"]) == sorted(
        ["sample@example.test", "Sample@Example.test ", "Sample@Example.test"]
    )

    primary_phone = by_key[("phone", "15555550100")]
    assert primary_phone["is_primary"] == 1
    assert primary_phone["point_labels"] == ["mobile", "work"]
    # The extension stays readable in the raw spellings; only the key drops it.
    assert "555-555-0100;123" in primary_phone["point_values"]
    assert primary_phone["point_value"] in primary_phone["point_values"]

    other = by_key[("email", "other@example.test")]
    assert other["is_primary"] == 0
    assert other["point_labels"] == ["other"]
    assert other["point_values"] == ["other@example.test"]
    assert "point_label" not in other


def test_separate_cards_keep_separate_rows_on_their_full_key(
    warehouse: PostgresWarehouse,
) -> None:
    """Two cards with one number stay two rows, also when only the address
    book tells them apart, and a value only the primary column holds is kept."""
    warehouse.ensure_contacts_tables()
    warehouse.insert_apple_contact_cards(
        [
            _card(
                "apple_contact_cards",
                "apple_contacts",
                "card-1",
                display_name="First Card",
                phones=[{"value": "(555) 555-0100", "label": "mobile"}],
            ),
            _card(
                "apple_contact_cards",
                "apple_contacts",
                "card-1",
                address_book_id="ab-2",
                display_name="Same Id Other Book",
                phones=[{"value": "+1 555 555 0100", "label": "iPhone"}],
            ),
            _card(
                "apple_contact_cards",
                "apple_contacts",
                "card-2",
                display_name="Second Card",
                primary_phone="555.555.0100",
            ),
        ]
    )
    points = _points(warehouse)
    assert [
        (p["address_book_id"], p["card_id"], p["normalized_value"], p["is_primary"], p["point_labels"])
        for p in points
    ] == [
        ("ab", "card-1", "15555550100", 0, ["mobile"]),
        ("ab", "card-2", "15555550100", 1, []),
        ("ab-2", "card-1", "15555550100", 0, ["iPhone"]),
    ]


def test_every_shared_phone_case_keys_the_same_in_the_view_and_the_handle_join(
    warehouse: PostgresWarehouse,
) -> None:
    """The contact-point key and the Messages handle join apply one rule:
    an explicit ``+`` never gains a US code, a bare ten-digit number does,
    and a post-dial sequence is not part of the identity."""
    warehouse.ensure_contacts_tables()
    warehouse.ensure_apple_messages_tables()
    cards = []
    handles = []
    messages = []
    for index, case in enumerate(PHONE_CASES):
        cards.append(
            _card(
                "apple_contact_cards",
                "apple_contacts",
                f"card-{index}",
                display_name=f"Case {case['name']}",
                phones=[{"value": case["input"], "label": "mobile"}],
            )
        )
        if not case["expected"]:
            continue
        handles.append(
            _row(
                APPLE_MESSAGE_HANDLE_COLUMNS,
                account="zach",
                handle_id=f"h-{index}",
                handle_rowid=index + 1,
                address=case["input"],
                service="SMS",
                ingested_at=TS,
                sync_version=1,
            )
        )
        messages.append(
            _row(
                APPLE_MESSAGE_COLUMNS,
                account="zach",
                message_id=f"m-{index}",
                message_rowid=index + 1,
                handle_id=f"h-{index}",
                service="SMS",
                body_text="hello",
                body_source="text",
                body_decode_status="ok",
                is_from_me=0,
                message_at=TS,
                ingested_at=TS,
                sync_version=1,
            )
        )
    warehouse.insert_apple_contact_cards(cards)
    warehouse.insert_apple_message_handles(handles)
    warehouse.insert_apple_messages(messages)
    warehouse.ensure_apple_messages_tables()

    keys = {p["card_id"]: p["normalized_value"] for p in _points(warehouse)}
    for index, case in enumerate(PHONE_CASES):
        assert keys[f"card-{index}"] == case["expected"], case["name"]

    # Each handle resolves to a card whose key equals its own: the handle
    # spelled exactly like case N must find a card holding case N's key.
    cards_by_key: dict[str, set[str]] = {}
    for card_id, key in keys.items():
        cards_by_key.setdefault(key, set()).add(card_id)
    resolved = {
        row["message_id"]: row["contact_card_id"]
        for row in _dicts(warehouse, "clean_apple_messages")
    }
    for index, case in enumerate(PHONE_CASES):
        if not case["expected"]:
            continue
        assert resolved[f"m-{index}"] in cards_by_key[case["expected"]], case["name"]


def test_a_changed_contact_points_definition_rebuilds_the_messages_views(
    warehouse: PostgresWarehouse,
) -> None:
    """Replacing a contact_points view whose columns differ drops the Apple
    Messages views that depend on it, and the contacts ensure path must put
    them back rather than leave the messages marts missing."""
    warehouse.ensure_contacts_tables()
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_whatsapp_tables()
    warehouse._command("DROP VIEW @marts_contacts_person_points")
    warehouse._command("DROP VIEW @marts_contacts_people")
    warehouse._command("DROP VIEW @marts_messages_messages")
    warehouse._command("DROP VIEW @clean_apple_messages")
    warehouse._command("DROP VIEW @clean_contact_points")
    warehouse._command(
        "CREATE VIEW @clean_contact_points AS SELECT "
        "''::text AS source, ''::text AS account, ''::text AS source_kind, "
        "''::text AS address_book_id, ''::text AS card_id, ''::text AS display_name, "
        "''::text AS organization, now() AS source_updated_at, ''::text AS point_type, "
        "''::text AS point_value, ''::text AS point_label, ''::text AS normalized_value "
        "WHERE false"
    )
    warehouse._command(
        "CREATE VIEW @clean_apple_messages AS SELECT cp.card_id FROM @clean_contact_points cp"
    )

    warehouse.ensure_contacts_tables()

    assert "is_primary" in _columns(warehouse, "clean_contact_points")
    assert "sender_name" in _columns(warehouse, "clean_apple_messages")
    assert "sender_name" in _columns(warehouse, "marts_messages_messages")
    assert "person_id" in _columns(warehouse, "marts_contacts_people")
    assert "point_status" in _columns(warehouse, "marts_contacts_person_points")

