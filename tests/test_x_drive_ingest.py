from __future__ import annotations

from datetime import UTC, datetime
import gzip
import json
import os

from dagster import DagsterInstance, SkipReason, build_sensor_context
from dotenv import load_dotenv
import pytest

from personal_data_warehouse.defs import x_drive_ingest as defs_module
from personal_data_warehouse.objectstore import ObjectListing
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.x_drive_ingest import (
    XDriveIngestRunner,
    iter_batch_payloads,
    record_to_follower_event_row,
    record_to_follower_row,
    record_to_notification_row,
    record_to_post_engagement_row,
    record_to_post_row,
    record_to_relation_row,
)
from tests.conftest import cleanup_test_warehouse, make_test_schema


@pytest.fixture()
def warehouse():
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    wh = PostgresWarehouse(url, schema=make_test_schema())
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


class FakeLogger:
    def info(self, *_args, **_kwargs) -> None:
        pass


class FakeWarehouse:
    def __init__(self) -> None:
        self.ensure_called = False
        self.posts: list[dict[str, object]] = []
        self.relations: list[dict[str, object]] = []
        self.followers: list[dict[str, object]] = []
        self.follower_events: list[dict[str, object]] = []
        self.notifications: list[dict[str, object]] = []
        self.post_metric_snapshots: list[dict[str, object]] = []

    def ensure_x_tables(self) -> None:
        self.ensure_called = True

    def insert_x_posts(self, rows) -> None:
        self.posts.extend(rows)

    def insert_x_user_posts(self, rows) -> None:
        self.relations.extend(rows)

    def insert_x_followers(self, rows) -> None:
        self.followers.extend(rows)

    def insert_x_follower_events(self, rows) -> None:
        self.follower_events.extend(rows)

    def insert_x_notifications(self, rows) -> None:
        self.notifications.extend(rows)

    def insert_x_post_metric_snapshots(self, rows) -> int:
        self.post_metric_snapshots.extend(rows)
        return len(rows)


class FakeObjectStore:
    backend = "google_drive"

    def __init__(self, *, listings=None, payloads=None) -> None:
        self.listings = list(listings or [])
        self.payloads = dict(payloads or {})
        self.moved: list[tuple[str, str]] = []
        self.fetched: list[str] = []

    def list_objects(self, *, kind, stage=None, properties=None):
        return list(self.listings) if kind == "x_export_batch" else []

    def find_object(self, *, kind, stage=None, properties=None):
        if kind == "x_export_batch" and self.listings:
            return self.listings[0]
        return None

    def get_object(self, ref):
        self.fetched.append(str(ref["storage_file_id"]))
        return self.payloads[str(ref["storage_file_id"])]

    def move_object(self, ref, *, new_object_key, app_properties=None):
        self.moved.append((str(ref["storage_file_id"]), new_object_key))
        return {**ref, "storage_key": new_object_key}


def post_envelope(
    post_id: str = "1900000000000000001",
    *,
    text: str = "Shipping the new warehouse source today",
    like_count: int = 3,
    exported_at: str = "2026-11-27T12:00:00+00:00",
):
    return {
        "schema_version": 1,
        "source": "x",
        "account": "ZachLatta",
        "exported_at": exported_at,
        "record_type": "post",
        "record": {
            "post_id": post_id,
            "author_user_id": "100",
            "author_screen_name": "zachlatta",
            "author_name": "Zach Latta",
            "created_at": "2026-11-27T11:00:00+00:00",
            "text": text,
            "lang": "en",
            "conversation_id": post_id,
            "in_reply_to_post_id": "",
            "in_reply_to_user_id": "",
            "in_reply_to_screen_name": "",
            "quoted_post_id": "",
            "retweeted_post_id": "",
            "is_retweet": False,
            "is_quote": False,
            "mentions_account": False,
            "reply_count": 1,
            "retweet_count": 2,
            # The Go uploader's JSON numbers may arrive as floats.
            "like_count": float(like_count),
            "quote_count": 0,
            "bookmark_count": 0,
            "view_count": 120,
            "url": f"https://x.com/zachlatta/status/{post_id}",
            "raw": {"rest_id": post_id},
        },
    }


def relation_envelope(
    post_id: str = "1900000000000000001",
    relation: str = "authored",
    *,
    exported_at: str = "2026-11-27T12:00:00+00:00",
):
    return {
        "schema_version": 1,
        "source": "x",
        "account": "zachlatta",
        "exported_at": exported_at,
        "record_type": "relation",
        "record": {
            "post_id": post_id,
            "relation": relation,
            "discovered_at": "2026-11-27T11:30:00+00:00",
            "sort_index": 1999999999999999999,
        },
    }


def listing(file_id: str, exported_at: str) -> ObjectListing:
    return ObjectListing(
        ref={"storage_backend": "google_drive", "storage_key": "", "storage_file_id": file_id, "storage_url": ""},
        app_properties={"content_sha256": file_id, "exported_at": exported_at},
        filename=f"{file_id}.jsonl.gz",
    )


def gz(*records) -> bytes:
    return gzip.compress("\n".join(json.dumps(record) for record in records).encode())


def test_record_to_post_row_maps_every_column_and_lowercases_the_account() -> None:
    row = record_to_post_row(post_envelope())
    assert row["account"] == "zachlatta"
    assert row["post_id"] == "1900000000000000001"
    assert row["created_at"] == datetime(2026, 11, 27, 11, tzinfo=UTC)
    assert row["like_count"] == 3
    assert row["is_retweet"] == 0
    assert row["mentions_account"] == 0
    assert row["raw_json"] == {"rest_id": "1900000000000000001"}
    assert row["sync_version"] == int(datetime(2026, 11, 27, 12, tzinfo=UTC).timestamp() * 1_000_000)


def test_record_to_relation_row_keeps_the_sort_index_exactly() -> None:
    row = record_to_relation_row(relation_envelope(relation="liked"))
    assert (row["account"], row["post_id"], row["relation"]) == ("zachlatta", "1900000000000000001", "liked")
    assert row["sort_index"] == 1999999999999999999
    assert row["discovered_at"] == datetime(2026, 11, 27, 11, 30, tzinfo=UTC)


def test_an_unknown_relation_is_refused() -> None:
    with pytest.raises(ValueError, match="relation"):
        record_to_relation_row(relation_envelope(relation="followed"))


def test_drive_ingest_writes_and_promotes_each_batch_oldest_first_up_to_the_cap() -> None:
    store = FakeObjectStore(
        listings=[
            listing("newer", "2026-11-27T13:00:00+00:00"),
            listing("older", "2026-11-27T12:00:00+00:00"),
            listing("newest", "2026-11-27T14:00:00+00:00"),
        ],
        payloads={
            "older": gz(post_envelope("1"), post_envelope("1", like_count=9), relation_envelope("1")),
            "newer": gz(post_envelope("2"), relation_envelope("2", "liked")),
            "newest": gz(post_envelope("3")),
        },
    )
    warehouse = FakeWarehouse()
    summary = XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: iter_batch_payloads(object_store=store),
        object_store=store,
        logger=FakeLogger(),
        max_batches=2,
    ).sync()

    assert warehouse.ensure_called
    assert (summary.batches_seen, summary.posts_written, summary.relations_written) == (2, 2, 2)
    assert [p["post_id"] for p in warehouse.posts] == ["1", "2"]
    # The later read of the same post in one batch wins.
    assert warehouse.posts[0]["like_count"] == 9
    assert [(r["post_id"], r["relation"]) for r in warehouse.relations] == [("1", "authored"), ("2", "liked")]
    assert store.moved == [
        ("older", "x/library/batches/2026/11/older.jsonl.gz"),
        ("newer", "x/library/batches/2026/11/newer.jsonl.gz"),
    ]
    # The cap never downloads a batch it will not write.
    assert store.fetched == ["older", "newer"]


def test_posts_and_relations_round_trip_through_the_warehouse_and_upsert(warehouse) -> None:
    XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [{"records": [post_envelope(), relation_envelope()]}],
        logger=FakeLogger(),
    ).sync()
    XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            {
                "records": [
                    post_envelope(like_count=40, exported_at="2026-11-27T12:30:00+00:00"),
                    relation_envelope(exported_at="2026-11-27T12:30:00+00:00"),
                    relation_envelope(relation="bookmarked", exported_at="2026-11-27T12:30:00+00:00"),
                ]
            }
        ],
        logger=FakeLogger(),
    ).sync()
    posts = warehouse._query_dicts("SELECT account, like_count, created_at, is_quote, raw_json FROM @x_posts")
    assert posts == [
        {
            "account": "zachlatta",
            "like_count": 40,
            "created_at": datetime(2026, 11, 27, 11, tzinfo=UTC),
            "is_quote": 0,
            "raw_json": {"rest_id": "1900000000000000001"},
        }
    ]
    relations = warehouse._query_dicts("SELECT relation, sort_index FROM @x_user_posts ORDER BY relation")
    assert relations == [
        {"relation": "authored", "sort_index": 1999999999999999999},
        {"relation": "bookmarked", "sort_index": 1999999999999999999},
    ]


class FakeSettings:
    x = type("X", (), {"google_drive_folder_id": "folder", "google_drive_account": "owner@example.test"})()


def test_sensor_skips_an_empty_inbox(monkeypatch) -> None:
    assert defs_module.x_drive_inbox_sensor.minimum_interval_seconds == 60
    monkeypatch.setattr(defs_module, "load_settings", lambda **_kwargs: FakeSettings())
    monkeypatch.setattr(defs_module, "x_object_store", lambda _settings: object())
    monkeypatch.setattr(defs_module, "has_batch_payloads", lambda **_kwargs: False)
    with DagsterInstance.ephemeral() as instance:
        result = defs_module.x_drive_inbox_sensor(build_sensor_context(instance=instance))
    assert isinstance(result, SkipReason)


def follower_envelope(
    user_id: str = "801",
    *,
    is_following: bool = True,
    unfollowed_at: str = "",
    follow_count: int = 1,
    exported_at: str = "2026-11-28T12:00:00+00:00",
):
    return {
        "schema_version": 1,
        "source": "x",
        "account": "ZachLatta",
        "exported_at": exported_at,
        "record_type": "follower",
        "record": {
            "follower_user_id": user_id,
            "screen_name": f"synth_{user_id}",
            "name": f"Synth {user_id}",
            "bio": "synthetic bio",
            "location": "Test City",
            "profile_image_url": "https://pbs.twimg.com/test.jpg",
            "is_blue_verified": True,
            "is_verified": False,
            "is_protected": False,
            "followers_count": 42,
            "following_count": 17,
            "tweets_count": 99,
            "account_created_at": "2010-04-04T22:50:42+00:00",
            "is_following_back": True,
            "is_following": is_following,
            "first_seen_at": "2026-11-28T10:00:00+00:00",
            "last_seen_at": "2026-11-28T12:00:00+00:00",
            "unfollowed_at": unfollowed_at,
            "follow_count": follow_count,
            "last_sweep_id": "sweep-1",
            "raw": {"rest_id": user_id},
        },
    }


def follower_event_envelope(
    event_id: str = "unfollow:801:sweep-2",
    *,
    user_id: str = "801",
    event_type: str = "unfollowed",
    is_initial_snapshot: bool = False,
    exported_at: str = "2026-11-28T18:00:00+00:00",
):
    return {
        "schema_version": 1,
        "source": "x",
        "account": "zachlatta",
        "exported_at": exported_at,
        "record_type": "follower_event",
        "record": {
            "event_id": event_id,
            "follower_user_id": user_id,
            "screen_name": f"synth_{user_id}",
            "name": f"Synth {user_id}",
            "event_type": event_type,
            "is_initial_snapshot": is_initial_snapshot,
            "occurred_at": exported_at,
            "sweep_id": "sweep-2",
            "raw": {"rest_id": user_id},
        },
    }


def notification_envelope(
    notification_id: str = "notif-1",
    *,
    interaction_type: str = "like",
    is_tweet_entry: bool = False,
    exported_at: str = "2026-11-28T12:00:00+00:00",
):
    return {
        "schema_version": 1,
        "source": "x",
        "account": "zachlatta",
        "exported_at": exported_at,
        "record_type": "notification",
        "record": {
            "notification_id": notification_id,
            "interaction_type": interaction_type,
            "notification_icon": "heart_icon",
            "message": "Synth A liked your post",
            "primary_actor_user_id": "701",
            "primary_actor_screen_name": "synth_a",
            "primary_actor_name": "Synth A",
            "actor_count": 1,
            "actors": [{"user_id": "701", "screen_name": "synth_a", "name": "Synth A"}],
            "target_post_id": "1900000000000000001",
            "target_post_ids": ["1900000000000000001"],
            "is_tweet_entry": is_tweet_entry,
            "occurred_at": "2026-11-28T11:55:00+00:00",
            "sort_index": 1999999999999999998,
            "raw": {"id": notification_id},
        },
    }


def test_record_to_follower_event_and_notification_validate_enums() -> None:
    row = record_to_follower_row(follower_envelope())
    assert row["account"] == "zachlatta"
    assert row["is_following"] == 1
    assert row["unfollowed_at"] == datetime(1970, 1, 1, tzinfo=UTC)

    ev = record_to_follower_event_row(follower_event_envelope())
    assert (ev["event_type"], ev["is_initial_snapshot"]) == ("unfollowed", 0)
    with pytest.raises(ValueError, match="event_type"):
        record_to_follower_event_row(follower_event_envelope(event_type="blocked"))

    notif = record_to_notification_row(notification_envelope())
    assert (notif["notification_id"], notif["interaction_type"], notif["actor_count"]) == ("notif-1", "like", 1)
    assert notif["sort_index"] == 1999999999999999998
    with pytest.raises(ValueError, match="interaction_type"):
        record_to_notification_row(notification_envelope(interaction_type="poked"))


def test_followers_events_and_notifications_round_trip_through_warehouse(warehouse) -> None:
    summary = XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            {
                "records": [
                    follower_envelope("801", is_following=True),
                    follower_envelope(
                        "801",
                        is_following=False,
                        unfollowed_at="2026-11-28T18:00:00+00:00",
                        exported_at="2026-11-28T18:00:00+00:00",
                    ),
                    follower_event_envelope(),
                    notification_envelope(),
                ]
            }
        ],
        logger=FakeLogger(),
    ).sync()
    assert (summary.followers_written, summary.follower_events_written, summary.notifications_written) == (1, 1, 1)

    followers = warehouse._query_dicts(
        "SELECT follower_user_id, is_following, unfollowed_at, followers_count FROM @x_followers"
    )
    assert followers == [
        {
            "follower_user_id": "801",
            "is_following": 0,
            "unfollowed_at": datetime(2026, 11, 28, 18, tzinfo=UTC),
            "followers_count": 42,
        }
    ]
    events = warehouse._query_dicts("SELECT event_id, event_type, is_initial_snapshot FROM @x_follower_events")
    assert events == [{"event_id": "unfollow:801:sweep-2", "event_type": "unfollowed", "is_initial_snapshot": 0}]
    notifs = warehouse._query_dicts(
        "SELECT notification_id, interaction_type, actor_count, actors_json, target_post_ids_json FROM @x_notifications"
    )
    assert notifs == [
        {
            "notification_id": "notif-1",
            "interaction_type": "like",
            "actor_count": 1,
            "actors_json": [{"user_id": "701", "screen_name": "synth_a", "name": "Synth A"}],
            "target_post_ids_json": ["1900000000000000001"],
        }
    ]


def post_engagement_envelope(
    *,
    post_id: str = "1900000000000000001",
    actor_user_id: str = "901",
    actor_screen_name: str = "synth_rt1",
    actor_name: str = "Synth RT1",
    engagement_type: str = "repost",
    engagement_post_id: str = "",
    is_initial_snapshot: bool = False,
    occurred_at: str = "2026-11-28T12:00:00+00:00",
    first_seen_at: str = "2026-11-28T12:00:00+00:00",
    last_seen_at: str = "2026-11-28T12:00:00+00:00",
    source_method: str = "retweeters",
    exported_at: str = "2026-11-28T12:00:00+00:00",
):
    return {
        "schema_version": 1,
        "source": "x",
        "account": "zachlatta",
        "exported_at": exported_at,
        "record_type": "post_engagement",
        "record": {
            "post_id": post_id,
            "actor_user_id": actor_user_id,
            "actor_screen_name": actor_screen_name,
            "actor_name": actor_name,
            "engagement_type": engagement_type,
            "engagement_post_id": engagement_post_id,
            "is_initial_snapshot": is_initial_snapshot,
            "occurred_at": occurred_at,
            "first_seen_at": first_seen_at,
            "last_seen_at": last_seen_at,
            "source_method": source_method,
            "raw": {"rest_id": actor_user_id},
        },
    }


def test_post_engagement_validates_enum() -> None:
    row = record_to_post_engagement_row(post_engagement_envelope())
    assert (row["post_id"], row["actor_user_id"], row["engagement_type"]) == (
        "1900000000000000001",
        "901",
        "repost",
    )
    with pytest.raises(ValueError, match="engagement_type"):
        record_to_post_engagement_row(post_engagement_envelope(engagement_type="bookmark"))


def test_grouped_notification_expands_every_actor_and_dedupes_across_syncs(warehouse) -> None:
    grouped_repost = {
        "schema_version": 1,
        "source": "x",
        "account": "zachlatta",
        "exported_at": "2026-11-28T12:00:00+00:00",
        "record_type": "notification",
        "record": {
            "notification_id": "notif-grp-rt",
            "interaction_type": "repost",
            "notification_icon": "retweet_icon",
            "message": "Synth One and 2 others reposted your post",
            "primary_actor_user_id": "901",
            "primary_actor_screen_name": "synth_rt1",
            "primary_actor_name": "Synth RT1",
            "actor_count": 3,
            "actors": [
                {"user_id": "901", "screen_name": "synth_rt1", "name": "Synth RT1"},
                {"user_id": "902", "screen_name": "synth_rt2", "name": "Synth RT2"},
                {"user_id": "903", "screen_name": "synth_rt3", "name": "Synth RT3"},
            ],
            "target_post_id": "1900000000000000001",
            "target_post_ids": ["1900000000000000001"],
            "is_tweet_entry": False,
            "occurred_at": "2026-11-28T11:30:00+00:00",
            "sort_index": 100,
            "raw": {"id": "notif-grp-rt"},
        },
    }
    # Batch 1: grouped notification with 3 reposters -> all 3 land individually.
    s1 = XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [{"records": [grouped_repost]}],
        logger=FakeLogger(),
    ).sync()
    assert (s1.notifications_written, s1.post_engagements_written) == (1, 3)

    # Batch 2: later Retweeters sync re-sees 901 (with later timestamp and empty name)
    # plus adds a 4th reposter 904 who was dropped from the grouped notification.
    s2 = XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            {
                "records": [
                    post_engagement_envelope(
                        actor_user_id="901",
                        actor_screen_name="synth_rt1",
                        actor_name="",
                        occurred_at="2026-11-28T13:00:00+00:00",
                        first_seen_at="2026-11-28T13:00:00+00:00",
                        last_seen_at="2026-11-28T13:00:00+00:00",
                        exported_at="2026-11-28T13:00:00+00:00",
                    ),
                    post_engagement_envelope(
                        actor_user_id="904",
                        actor_screen_name="synth_rt4",
                        actor_name="Synth RT4",
                        occurred_at="2026-11-28T13:00:00+00:00",
                        first_seen_at="2026-11-28T13:00:00+00:00",
                        last_seen_at="2026-11-28T13:00:00+00:00",
                        exported_at="2026-11-28T13:00:00+00:00",
                    ),
                ]
            }
        ],
        logger=FakeLogger(),
    ).sync()
    assert s2.post_engagements_written == 2

    rows = warehouse._query_dicts(
        "SELECT actor_user_id, actor_screen_name, actor_name, engagement_type, occurred_at, first_seen_at, last_seen_at "
        "FROM @x_post_engagements ORDER BY actor_user_id"
    )
    assert [r["actor_user_id"] for r in rows] == ["901", "902", "903", "904"]
    # 901 was deduped: kept earliest occurred_at/first_seen_at (11:30), preserved non-empty name, advanced last_seen_at (13:00).
    assert rows[0]["actor_name"] == "Synth RT1"
    assert rows[0]["occurred_at"] == datetime(2026, 11, 28, 11, 30, tzinfo=UTC)
    assert rows[0]["first_seen_at"] == datetime(2026, 11, 28, 11, 30, tzinfo=UTC)
    assert rows[0]["last_seen_at"] == datetime(2026, 11, 28, 13, 0, tzinfo=UTC)
    assert rows[3]["occurred_at"] == datetime(2026, 11, 28, 13, 0, tzinfo=UTC)


def test_initial_snapshot_flag_is_preserved_across_resyncs(warehouse) -> None:
    # First walk of an older post records actor 950 with is_initial_snapshot=True.
    XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            {
                "records": [
                    post_engagement_envelope(
                        post_id="1800000000000000001",
                        actor_user_id="950",
                        is_initial_snapshot=True,
                        exported_at="2026-11-28T12:00:00+00:00",
                    ),
                ]
            }
        ],
        logger=FakeLogger(),
    ).sync()
    # Later sync re-sees 950 with is_initial_snapshot=False and discovers new actor 951.
    XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            {
                "records": [
                    post_engagement_envelope(
                        post_id="1800000000000000001",
                        actor_user_id="950",
                        is_initial_snapshot=False,
                        exported_at="2026-11-28T13:00:00+00:00",
                    ),
                    post_engagement_envelope(
                        post_id="1800000000000000001",
                        actor_user_id="951",
                        is_initial_snapshot=False,
                        exported_at="2026-11-28T13:00:00+00:00",
                    ),
                ]
            }
        ],
        logger=FakeLogger(),
    ).sync()
    rows = warehouse._query_dicts(
        "SELECT actor_user_id, is_initial_snapshot FROM @x_post_engagements "
        "WHERE post_id = '1800000000000000001' ORDER BY actor_user_id"
    )
    assert rows == [
        {"actor_user_id": "950", "is_initial_snapshot": 1},
        {"actor_user_id": "951", "is_initial_snapshot": 0},
    ]
