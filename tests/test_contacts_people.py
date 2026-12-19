"""marts_contacts.people and marts_contacts.person_points: one lookup across the books.

Zach keeps three address books that PDW reads: his personal Google book (the one
he chose as primary), his work Google book, and the Apple book. Most people are
in two or three of them as separate cards, so a lookup over
``marts_contacts.contacts`` returns copies that read like different people,
while a phone number on cards for two different people (a family landline, an
office line) reads like one person when a lookup joins on it.

These views link cards only through an email or phone, never through a name:
an identifier no other person holds links its cards, and an identifier on cards
whose names disagree is reported as shared and links nothing. Names only ever
*withhold* a link or flag a disagreement. All fixtures are made up.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime

import pytest
from dotenv import load_dotenv

from tests.conftest import cleanup_test_warehouse, make_test_schema

from personal_data_warehouse.postgres import JSONB_ARRAY_COLUMNS_BY_TABLE, PostgresWarehouse
from personal_data_warehouse.relations import CATALOG
from personal_data_warehouse.schema import CONTACT_CARD_COLUMNS

TS = datetime(2026, 8, 1, 12, 0, tzinfo=UTC)
PERSONAL = "zach@zachlatta.com"
WORK = "zach@hackclub.com"


def _postgres_url() -> str:
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        if os.environ.get("CI"):
            pytest.fail("POSTGRES_DATABASE_URL must be configured in CI")
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


@pytest.fixture()
def warehouse():
    wh = PostgresWarehouse(_postgres_url(), schema=make_test_schema("contacts_people"))
    try:
        wh.ensure_contacts_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _card(book: str, card_id: str, name: str, *, emails=(), phones=(), deleted: int = 0) -> tuple[str, dict]:
    table = "apple_contact_cards" if book == "apple" else "contact_cards"
    jsonb_arrays = JSONB_ARRAY_COLUMNS_BY_TABLE.get(table, set())
    row: dict = {}
    for column in CONTACT_CARD_COLUMNS:
        row[column] = [] if column in jsonb_arrays else ""
    if book == "apple":
        source, account, kind, address_book = "apple_contacts", PERSONAL, "apple_contacts", "book-uuid"
    else:
        source, kind, address_book = "google_people", "google_contacts", "people/me"
        account = PERSONAL if book == "personal_google" else WORK
    row.update(
        source=source,
        account=account,
        source_kind=kind,
        address_book_id=address_book,
        card_id=card_id,
        display_name=name,
        primary_email=emails[0] if emails else "",
        primary_phone=phones[0] if phones else "",
        emails=[{"value": value, "type": "home"} for value in emails],
        phones=[{"value": value, "type": "mobile"} for value in phones],
        addresses=[],
        organizations=[],
        urls=[],
        nicknames=[],
        groups=[],
        photos=[],
        dates={},
        raw_json={},
        is_deleted=deleted,
        source_updated_at=TS,
        synced_at=TS,
        sync_version=1,
    )
    return table, row


def _seed(wh: PostgresWarehouse, *cards: tuple[str, dict]) -> None:
    google = [row for table, row in cards if table == "contact_cards"]
    apple = [row for table, row in cards if table == "apple_contact_cards"]
    if google:
        wh.insert_contact_cards(google)
    if apple:
        wh.insert_apple_contact_cards(apple)


def _people(wh: PostgresWarehouse) -> dict[str, dict]:
    columns = [
        "person_id",
        "match_status",
        "is_preferred",
        "book",
        "book_rank",
        "card_id",
        "display_name",
        "person_card_count",
        "person_books",
        "person_names",
        "linked_by",
        "shared_identifiers",
    ]
    rows = wh._query(f"SELECT {', '.join(columns)} FROM {wh.sql_relation('marts_contacts_people')}")
    return {f"{row[3]}:{row[5]}": dict(zip(columns, row)) for row in rows}


def _points(wh: PostgresWarehouse, value: str) -> list[dict]:
    columns = [
        "person_id",
        "match_status",
        "point_type",
        "normalized_value",
        "point_values",
        "books",
        "missing_from_books",
        "other_people",
        "point_status",
    ]
    rows = wh._query(
        f"SELECT {', '.join(columns)} FROM {wh.sql_relation('marts_contacts_person_points')} "
        "WHERE normalized_value = %s ORDER BY person_id",
        (value,),
    )
    return [dict(zip(columns, row)) for row in rows]


def test_copies_of_one_card_across_the_three_books_are_one_person_preferring_personal_google(
    warehouse: PostgresWarehouse,
) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Pat Example", emails=["Pat@Example.test"], phones=["(555) 010-0001"]),
        _card("personal_google", "people/c1", "Pat Example", emails=["pat@example.test"]),
        _card("work_google", "people/w1", "pat example ", phones=["+1 555 010 0001"]),
    )

    people = _people(warehouse)

    apple, personal, work = people["apple:A1:ABPerson"], people["personal_google:people/c1"], people["work_google:people/w1"]
    assert apple["person_id"] == personal["person_id"] == work["person_id"] == "personal_google:people/c1"
    assert {row["match_status"] for row in (apple, personal, work)} == {"copies"}
    assert (personal["is_preferred"], apple["is_preferred"], work["is_preferred"]) == (1, 0, 0)
    assert (personal["book_rank"], apple["book_rank"], work["book_rank"]) == (1, 2, 3)
    assert personal["person_card_count"] == 3
    assert personal["person_books"] == ["personal_google", "apple", "work_google"]
    assert apple["linked_by"] == ["email:pat@example.test", "phone:15550100001"]
    assert apple["shared_identifiers"] == []


def test_a_number_on_cards_with_different_names_links_nobody_and_keeps_each_candidate(
    warehouse: PostgresWarehouse,
) -> None:
    landline = "+1 555 010 0099"
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Pat Example", emails=["pat@example.test"], phones=[landline]),
        _card("apple", "A2:ABPerson", "Sam Example", phones=[landline]),
        _card("personal_google", "people/c1", "Pat Example", emails=["pat@example.test"], phones=[landline]),
    )

    people = _people(warehouse)

    pat_apple, sam, pat_google = (
        people["apple:A1:ABPerson"],
        people["apple:A2:ABPerson"],
        people["personal_google:people/c1"],
    )
    assert pat_apple["person_id"] == pat_google["person_id"] == "personal_google:people/c1"
    assert pat_apple["match_status"] == "copies"
    assert pat_apple["linked_by"] == ["email:pat@example.test"]
    assert sam["person_id"] == "apple:A2:ABPerson"
    assert sam["match_status"] == "single"
    assert sam["is_preferred"] == 1
    for row in (pat_apple, sam, pat_google):
        assert row["shared_identifiers"] == ["phone:15550100099"]

    points = _points(warehouse, "15550100099")
    assert [(p["person_id"], p["other_people"], p["point_status"]) for p in points] == [
        ("apple:A2:ABPerson", 1, "shared_with_other_people"),
        ("personal_google:people/c1", 1, "shared_with_other_people"),
    ]


def test_cards_that_share_only_a_name_are_never_linked(warehouse: PostgresWarehouse) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Jordan Sample", emails=["jordan@one.test"]),
        _card("personal_google", "people/c1", "Jordan Sample", emails=["jordan@two.test"]),
    )

    people = _people(warehouse)

    assert people["apple:A1:ABPerson"]["person_id"] != people["personal_google:people/c1"]["person_id"]
    assert {row["match_status"] for row in people.values()} == {"single"}


def test_same_named_duplicates_in_one_book_join_but_name_no_preferred_card(warehouse: PostgresWarehouse) -> None:
    _seed(
        warehouse,
        _card("personal_google", "people/c1", "Casey Example", emails=["casey@example.test"]),
        _card("personal_google", "people/c2", "Casey Example", emails=["casey@example.test"]),
        _card("apple", "A1:ABPerson", "Casey Example", emails=["casey@example.test"]),
    )

    people = _people(warehouse)

    assert {row["person_id"] for row in people.values()} == {"personal_google:people/c1"}
    assert {row["match_status"] for row in people.values()} == {"duplicate_cards"}
    assert {row["is_preferred"] for row in people.values()} == {0}
    assert {tuple(row["shared_identifiers"]) for row in people.values()} == {()}


def test_a_card_matching_two_differently_named_cards_links_only_where_names_agree(
    warehouse: PostgresWarehouse,
) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Riley Example", emails=["robin@example.test"], phones=["555-010-0005"]),
        _card("personal_google", "people/c1", "Riley Example", phones=["555-010-0005"]),
        _card("personal_google", "people/c2", "Robin Example", emails=["robin@example.test"]),
    )

    people = _people(warehouse)

    riley, robin = people["apple:A1:ABPerson"], people["personal_google:people/c2"]
    assert riley["person_id"] == "personal_google:people/c1"
    assert riley["match_status"] == "copies"
    assert robin["person_id"] == "personal_google:people/c2"
    assert riley["shared_identifiers"] == robin["shared_identifiers"] == ["email:robin@example.test"]


def test_an_unnamed_card_bridging_two_named_cards_in_one_book_is_ambiguous(
    warehouse: PostgresWarehouse,
) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "", emails=["robin@example.test"], phones=["555-010-0005"]),
        _card("personal_google", "people/c1", "Riley Example", phones=["555-010-0005"]),
        _card("personal_google", "people/c2", "Robin Example", emails=["robin@example.test"]),
    )

    people = _people(warehouse)

    assert len({row["person_id"] for row in people.values()}) == 1
    assert {row["match_status"] for row in people.values()} == {"ambiguous"}
    assert {row["is_preferred"] for row in people.values()} == {0}
    assert people["apple:A1:ABPerson"]["person_names"] == ["Riley Example", "Robin Example"]


def test_one_office_number_on_differently_named_cards_in_two_books_links_nobody(
    warehouse: PostgresWarehouse,
) -> None:
    office = "+1 555 010 0042"
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Pat Example", phones=[office]),
        _card("personal_google", "people/c1", "Sam Sample", phones=[office]),
    )

    people = _people(warehouse)

    pat, sam = people["apple:A1:ABPerson"], people["personal_google:people/c1"]
    assert pat["person_id"] != sam["person_id"]
    assert pat["person_card_count"] == sam["person_card_count"] == 1
    assert pat["linked_by"] == sam["linked_by"] == []
    assert pat["shared_identifiers"] == sam["shared_identifiers"] == ["phone:15550100042"]
    assert [(p["person_id"], p["point_status"]) for p in _points(warehouse, "15550100042")] == [
        ("apple:A1:ABPerson", "shared_with_other_people"),
        ("personal_google:people/c1", "shared_with_other_people"),
    ]


def test_a_nickname_sharing_one_identifier_stays_a_separate_candidate(warehouse: PostgresWarehouse) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Alex Q.", emails=["alex@example.test"]),
        _card("personal_google", "people/c1", "Alexander Quinn", emails=["alex@example.test"]),
    )

    people = _people(warehouse)

    apple, personal = people["apple:A1:ABPerson"], people["personal_google:people/c1"]
    assert apple["person_id"] != personal["person_id"]
    assert apple["shared_identifiers"] == personal["shared_identifiers"] == ["email:alex@example.test"]


def test_a_nickname_corroborated_by_two_identifiers_is_one_person_and_shows_both_names(
    warehouse: PostgresWarehouse,
) -> None:
    _seed(
        warehouse,
        _card(
            "apple",
            "A1:ABPerson",
            "Alex Q.",
            emails=["alex@example.test"],
            phones=["555-010-0006", "555-010-0007"],
        ),
        _card("personal_google", "people/c1", "Alexander Quinn", emails=["alex@example.test"], phones=["5550100006"]),
    )

    people = _people(warehouse)

    personal = people["personal_google:people/c1"]
    assert people["apple:A1:ABPerson"]["person_id"] == personal["person_id"]
    assert personal["match_status"] == "names_differ"
    assert personal["is_preferred"] == 1
    assert personal["person_names"] == ["Alexander Quinn", "Alex Q."]
    assert personal["linked_by"] == ["email:alex@example.test", "phone:15550100006"]
    assert personal["shared_identifiers"] == []

    phone = _points(warehouse, "15550100007")
    assert [(p["books"], p["missing_from_books"], p["point_status"]) for p in phone] == [
        (["apple"], ["personal_google"], "missing_from_some_books")
    ]
    shared = _points(warehouse, "15550100006")
    assert [(p["books"], p["point_status"], p["point_values"]) for p in shared] == [
        (["personal_google", "apple"], "in_every_book", ["555-010-0006", "5550100006"])
    ]


def test_punctuation_and_an_email_shown_as_the_name_do_not_count_as_different_names(
    warehouse: PostgresWarehouse,
) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Example. co Support", emails=["support@example.test"]),
        _card("personal_google", "people/c1", "Example.co Support", emails=["support@example.test"]),
        _card("apple", "A2:ABPerson", "pat@example.test", emails=["pat@example.test"]),
        _card("personal_google", "people/c2", "Pat Example", emails=["pat@example.test"]),
    )

    people = _people(warehouse)

    assert people["apple:A1:ABPerson"]["person_id"] == "personal_google:people/c1"
    assert people["apple:A2:ABPerson"]["person_id"] == "personal_google:people/c2"
    assert {row["match_status"] for row in people.values()} == {"copies"}


def test_conflicting_names_joined_through_an_unnamed_card_are_ambiguous(warehouse: PostgresWarehouse) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Pat Example", emails=["pat@example.test"]),
        _card("personal_google", "people/c1", "", emails=["pat@example.test"], phones=["555-010-0008"]),
        _card("work_google", "people/w1", "Sam Sample", phones=["555-010-0008"]),
    )

    people = _people(warehouse)

    assert len({row["person_id"] for row in people.values()}) == 1
    assert {row["match_status"] for row in people.values()} == {"ambiguous"}
    assert {row["is_preferred"] for row in people.values()} == {0}


def test_lookup_reads_one_row_per_card_value_contact_points_and_survives_its_drift_rebuild(
    warehouse: PostgresWarehouse,
) -> None:
    # contact_points keeps one row per card and value with every raw spelling in
    # point_values. The lookup must keep every spelling, and must be dropped and
    # rebuilt when the ensure path replaces a contact_points whose columns drifted.
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Pat Example", phones=["(555) 010-0009", "555.010.0009"]),
        _card("personal_google", "people/c1", "Pat Example", phones=["5550100009"]),
    )

    points = _points(warehouse, "15550100009")
    assert [(p["person_id"], p["point_values"]) for p in points] == [
        ("personal_google:people/c1", ["(555) 010-0009", "555.010.0009", "5550100009"])
    ]

    # Another checkout's contact_points with a column this code does not define,
    # with the lookup views built on top of it: CREATE OR REPLACE cannot drop the
    # column, so the ensure path must drop the lookup views first.
    current = warehouse._query(
        "SELECT pg_get_viewdef(to_regclass(%s))", (warehouse.sql_relation("clean_contact_points"),)
    )[0][0].strip().rstrip(";")
    warehouse._command("DROP VIEW @marts_contacts_person_points")
    warehouse._command("DROP VIEW @marts_contacts_people")
    warehouse._command("DROP VIEW @clean_contact_points")
    warehouse._command(
        f"CREATE VIEW @clean_contact_points AS SELECT drifted.*, ''::text AS point_label FROM ({current}) drifted"
    )
    warehouse._ensure_contact_people_views()

    warehouse.ensure_contacts_tables()

    rebuilt = _points(warehouse, "15550100009")
    assert [(p["person_id"], p["point_values"]) for p in rebuilt] == [
        ("personal_google:people/c1", ["(555) 010-0009", "555.010.0009", "5550100009"])
    ]
    assert _people(warehouse)["apple:A1:ABPerson"]["match_status"] == "copies"
    columns = {
        row[0]
        for row in warehouse._query(
            "SELECT attname FROM pg_attribute WHERE attrelid = to_regclass(%s) AND attnum > 0",
            (warehouse.sql_relation("clean_contact_points"),),
        )
    }
    assert "point_label" not in columns


def test_deleted_cards_are_left_out(warehouse: PostgresWarehouse) -> None:
    _seed(
        warehouse,
        _card("apple", "A1:ABPerson", "Pat Example", emails=["pat@example.test"]),
        _card("personal_google", "people/c1", "Pat Example", emails=["pat@example.test"], deleted=1),
    )

    people = _people(warehouse)

    assert list(people) == ["apple:A1:ABPerson"]
    assert people["apple:A1:ABPerson"]["match_status"] == "single"


def test_the_lookup_views_are_cataloged_public_marts_views() -> None:
    for logical, name in (("marts_contacts_people", "people"), ("marts_contacts_person_points", "person_points")):
        obj = CATALOG.object(logical)
        assert (obj.schema, obj.name, obj.kind, obj.layer) == ("marts_contacts", name, "view", "marts")
        assert obj.discoverable and obj.query_access == "public"
        assert obj.comment.strip()
