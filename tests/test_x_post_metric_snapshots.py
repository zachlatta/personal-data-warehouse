"""base_x.post_metric_snapshots: the count history of Zach's own X posts.

base_x.posts upserts the newest counts, so a post's curve was lost on every
read. Each ingest now appends one snapshot per own post read whose counts
moved, the Drive library replays into the same table once, and
marts_ops.x_post_engagement_coverage compares the newest counts with the
reposters and quoters recorded per post.
"""

from __future__ import annotations

from datetime import UTC, datetime
import os

from dotenv import load_dotenv
import pytest

from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.x_drive_ingest import (
    batch_post_metric_snapshot_rows,
    INBOX,
    is_own_post,
    record_to_post_row,
    XDriveIngestRunner,
)
from personal_data_warehouse.x_metric_snapshot_backfill import XMetricSnapshotBackfill, format_summary
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.test_x_drive_ingest import (
    FakeLogger,
    FakeObjectStore,
    gz,
    listing,
    post_engagement_envelope,
    post_envelope,
    relation_envelope,
)

POST = "1900000000000000001"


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


def own_post(post_id: str = POST, *, exported_at: str, **counts):
    envelope = post_envelope(post_id, exported_at=exported_at)
    envelope["record"].update(counts)
    return envelope


def others_post(post_id: str, *, exported_at: str, **fields):
    envelope = post_envelope(post_id, exported_at=exported_at)
    envelope["record"].update({"author_user_id": "200", "author_screen_name": "someone_else", **fields})
    return envelope


def snapshots(wh: PostgresWarehouse) -> list[dict]:
    return wh._query_dicts(
        "SELECT post_id, observed_at, reply_count, retweet_count, like_count, quote_count, "
        "bookmark_count, view_count, synced_at FROM @x_post_metric_snapshots ORDER BY post_id, observed_at"
    )


def at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 11, 27, hour, minute, tzinfo=UTC)


def iso(hour: int, minute: int = 0) -> str:
    return at(hour, minute).isoformat()


class SnapshotFakeWarehouse:
    def __init__(self) -> None:
        self.snapshots: list[dict] = []

    def ensure_x_tables(self) -> None:
        pass

    def insert_x_posts(self, rows) -> None:
        pass

    def insert_x_user_posts(self, rows) -> None:
        pass

    def insert_x_post_engagements(self, rows) -> None:
        pass

    insert_x_followers = insert_x_follower_events = insert_x_notifications = insert_x_post_engagements

    def insert_x_post_metric_snapshots(self, rows) -> int:
        self.snapshots.extend(rows)
        return len(rows)


def test_only_zachs_own_posts_quotes_and_replies_get_snapshots_not_his_reposts_or_others_posts() -> None:
    own = record_to_post_row(own_post(exported_at=iso(12)))
    own_reply = record_to_post_row(own_post("2", exported_at=iso(12), in_reply_to_post_id="9"))
    own_quote = record_to_post_row(own_post("3", exported_at=iso(12), is_quote=True, quoted_post_id="8"))
    # The handle's case does not matter; X handles are case-insensitive.
    shouting = record_to_post_row(own_post("4", exported_at=iso(12), author_screen_name="ZachLatta"))
    repost = record_to_post_row(own_post("5", exported_at=iso(12), is_retweet=True, retweeted_post_id="7"))
    others = record_to_post_row(others_post("6", exported_at=iso(12)))

    assert [is_own_post(r) for r in (own, own_reply, own_quote, shouting, repost, others)] == [
        True,
        True,
        True,
        True,
        False,
        False,
    ]
    rows = batch_post_metric_snapshot_rows(
        [
            own_post(exported_at=iso(12)),
            own_post("5", exported_at=iso(12), is_retweet=True, retweeted_post_id="7"),
            others_post("6", exported_at=iso(12)),
        ]
    )
    assert rows == [
        {
            "account": "zachlatta",
            "post_id": POST,
            "observed_at": at(12),
            "reply_count": 1,
            "retweet_count": 2,
            "like_count": 3,
            "quote_count": 0,
            "bookmark_count": 0,
            "view_count": 120,
            "synced_at": at(12),
        }
    ]


def graphql_tweet(post_id: str, screen_name: str, *, views: int, retweets: int, quotes: int = 0,
                  likes: int = 0, wrapped: bool = False, quoted=None, retweeted=None) -> dict:
    """A GraphQL tweet result in the shape x.com returns and the uploader keeps as raw."""
    legacy = {
        "id_str": post_id,
        "full_text": "synthetic",
        "reply_count": 1,
        "retweet_count": retweets,
        "favorite_count": likes,
        "quote_count": quotes,
        "bookmark_count": 2,
        "is_quote_status": quoted is not None,
    }
    if retweeted is not None:
        legacy["retweeted_status_result"] = {"result": retweeted}
    tweet = {
        "__typename": "Tweet",
        "rest_id": post_id,
        "core": {"user_results": {"result": {"__typename": "User", "rest_id": "u-" + screen_name,
                                             "core": {"screen_name": screen_name}}}},
        "legacy": legacy,
        "views": {"count": str(views), "state": "EnabledWithCount"},
    }
    if quoted is not None:
        tweet["quoted_status_result"] = {"result": quoted}
    if wrapped:
        return {"__typename": "TweetWithVisibilityResults", "tweet": tweet}
    return tweet


def quote_search_read(quote_id: str, quoter: str, quoted: dict, *, exported_at: str) -> list[dict]:
    """What the uploader's quote search sends for one quote of Zach's post.

    The quoter's post (a `post` record, raw = the quote tweet) and the
    per-person `post_engagement`; Zach's own post is never a record of its
    own, only the `quoted_status_result` inside each quote's raw.
    """
    quote_raw = graphql_tweet(quote_id, quoter, views=50, retweets=0, quoted=quoted)
    post = others_post(quote_id, exported_at=exported_at, is_quote=True,
                       quoted_post_id=quoted.get("rest_id") or quoted["tweet"]["rest_id"])
    post["record"]["author_screen_name"] = quoter
    post["record"]["raw"] = quote_raw
    engagement = post_engagement_envelope(
        post_id=quoted.get("rest_id") or quoted["tweet"]["rest_id"], actor_user_id="u-" + quoter,
        actor_screen_name=quoter, engagement_type="quote", engagement_post_id=quote_id,
        source_method="quote_search", exported_at=exported_at,
    )
    engagement["record"]["raw"] = quote_raw
    return [post, engagement]


def test_ingest_snapshots_own_posts_embedded_in_a_quote_search_read() -> None:
    warehouse = SnapshotFakeWarehouse()
    mine_at_13 = graphql_tweet("1", "ZachLatta", views=900, retweets=7, quotes=2)
    mine_at_13_older_copy = graphql_tweet("1", "zachlatta", views=880, retweets=7, quotes=2)
    other_quoted = graphql_tweet("8", "someone_else", views=5, retweets=1)
    summary = XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            # A posts-stream page: two own posts and someone else's post that rode along.
            {"records": [own_post("1", exported_at=iso(12)), own_post("2", exported_at=iso(12)),
                         others_post("3", exported_at=iso(12)), relation_envelope("1")]},
            # A quote-search read of post 1: two quotes, each embedding post 1 as
            # read then (one copy behind a visibility wrapper), plus a quote of
            # someone else's post that must not produce a snapshot.
            {"records": [
                *quote_search_read("q1", "quoter_one", mine_at_13_older_copy, exported_at=iso(13)),
                *quote_search_read("q2", "quoter_two", {"__typename": "TweetWithVisibilityResults",
                                                         "tweet": mine_at_13}, exported_at=iso(13)),
                *quote_search_read("q3", "quoter_three", other_quoted, exported_at=iso(13)),
            ]},
        ],
        logger=FakeLogger(),
    ).sync()
    rows = [(r["post_id"], r["observed_at"], r["retweet_count"], r["quote_count"], r["view_count"])
            for r in warehouse.snapshots]
    assert rows == [
        ("1", at(12), 2, 0, 120),
        ("2", at(12), 2, 0, 120),
        # The embedded reading, at the batch's export; the highest copy wins whatever the order.
        ("1", at(13), 7, 2, 900),
    ]
    assert summary.post_metric_snapshots_written == 3


def test_a_top_level_read_wins_over_embedded_copies_and_reposts_and_stubs_are_ignored() -> None:
    mine = graphql_tweet("1", "zachlatta", views=999, retweets=50)
    batch = [
        *quote_search_read("q1", "quoter_one", mine, exported_at=iso(13)),
        own_post("1", exported_at=iso(13), view_count=400, retweet_count=40),
    ]
    rows = batch_post_metric_snapshot_rows(batch)
    assert [(r["post_id"], r["view_count"], r["retweet_count"]) for r in rows] == [("1", 400, 40)]

    # His repost embedded in a quote carries someone else's counts: no row for it,
    # but the reposted post (if his) is its own reading. A stub without counts is none.
    original = graphql_tweet("5", "zachlatta", views=70, retweets=3)
    his_repost = graphql_tweet("6", "zachlatta", views=0, retweets=3, retweeted=original)
    stub = {"__typename": "Tweet", "rest_id": "7",
            "core": {"user_results": {"result": {"core": {"screen_name": "zachlatta"}}}},
            "legacy": {"id_str": "7"}}
    notification = {
        "schema_version": 1, "source": "x", "account": "zachlatta", "exported_at": iso(14),
        "record_type": "notification",
        "record": {"notification_id": "n1", "interaction_type": "like",
                   "raw": {"content": {"items": [{"tweet_results": {"result": his_repost}},
                                                 {"tweet_results": {"result": stub}}]}}},
    }
    rows = batch_post_metric_snapshot_rows([notification])
    assert [(r["post_id"], r["observed_at"], r["view_count"]) for r in rows] == [("5", at(14), 70)]


def test_snapshots_are_insert_only_and_skip_counts_equal_to_the_previous_snapshot(warehouse) -> None:
    def ingest(*records):
        return XDriveIngestRunner(
            warehouse=warehouse, batch_source=lambda: [{"records": list(records)}], logger=FakeLogger()
        ).sync()

    ingest(own_post(exported_at=iso(12), like_count=3, view_count=100))
    # Same counts 30 minutes later: not a change, nothing written.
    assert ingest(own_post(exported_at=iso(12, 30), like_count=3, view_count=100)).post_metric_snapshots_written == 0
    ingest(own_post(exported_at=iso(13), like_count=9, view_count=400))
    # Back to an earlier value is still a change against the previous snapshot.
    ingest(own_post(exported_at=iso(14), like_count=3, view_count=400))

    rows = snapshots(warehouse)
    assert [(r["observed_at"], r["like_count"], r["view_count"]) for r in rows] == [
        (at(12), 3, 100),
        (at(13), 9, 400),
        (at(14), 3, 400),
    ]
    # base_x.posts still holds only the newest counts.
    assert warehouse._query_dicts("SELECT like_count FROM @x_posts") == [{"like_count": 3}]

    # Replaying a batch writes nothing and changes nothing: insert only.
    assert ingest(own_post(exported_at=iso(13), like_count=999, view_count=1)).post_metric_snapshots_written == 0
    assert snapshots(warehouse) == rows


def test_one_call_drops_its_own_repeats_and_keeps_history_ordered_by_observed_at(warehouse) -> None:
    warehouse.ensure_x_tables()
    base = {"account": "zachlatta", "post_id": POST, "reply_count": 0, "retweet_count": 0,
            "quote_count": 0, "bookmark_count": 0, "view_count": 10}
    written = warehouse.insert_x_post_metric_snapshots(
        [
            {**base, "observed_at": at(14), "like_count": 2, "synced_at": at(14)},
            {**base, "observed_at": at(12), "like_count": 1, "synced_at": at(12)},
            {**base, "observed_at": at(13), "like_count": 1, "synced_at": at(13)},
            {**base, "observed_at": at(12), "like_count": 1, "synced_at": at(12)},
        ]
    )
    assert written == 2
    assert [(r["observed_at"], r["like_count"]) for r in snapshots(warehouse)] == [(at(12), 1), (at(14), 2)]
    # An older observation that lands later (a backfill) is compared with ITS predecessor.
    assert warehouse.insert_x_post_metric_snapshots(
        [{**base, "observed_at": at(11), "like_count": 0, "synced_at": at(11)}]
    ) == 1
    assert warehouse.insert_x_post_metric_snapshots(
        [{**base, "observed_at": at(12, 30), "like_count": 1, "synced_at": at(12, 30)}]
    ) == 0


def library_store() -> FakeObjectStore:
    return FakeObjectStore(
        listings=[
            listing("b2", iso(12, 30)),
            listing("b1", iso(12)),
            listing("b3", iso(13)),
        ],
        payloads={
            "b1": gz(own_post(exported_at=iso(12), like_count=1), others_post("7", exported_at=iso(12))),
            # Unchanged counts: no snapshot.
            "b2": gz(own_post(exported_at=iso(12, 30), like_count=1)),
            "b3": gz(own_post(exported_at=iso(13), like_count=5), own_post("2", exported_at=iso(13))),
        },
    )


def test_backfill_dry_run_reads_the_library_and_writes_nothing() -> None:
    store = library_store()
    summary = XMetricSnapshotBackfill(
        warehouse=None,
        batch_source=lambda: INBOX.iter_batch_payloads(object_store=store, stage="library"),
        apply=False,
    ).run()
    assert (summary.batches_seen, summary.post_records, summary.own_post_reads) == (3, 5, 4)
    assert (summary.distinct_own_posts, summary.snapshots) == (2, 3)
    assert (summary.first_observed_at, summary.last_observed_at) == (at(12), at(13))
    assert store.moved == []
    assert "dry run" in format_summary(summary)


def test_backfill_apply_writes_only_snapshots_moves_nothing_and_is_idempotent(warehouse) -> None:
    # Live state before the backfill: a newer read already in base_x.posts and its snapshot.
    XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [{"records": [own_post(exported_at=iso(15), like_count=40)]}],
        logger=FakeLogger(),
    ).sync()
    posts_before = warehouse._query_dicts("SELECT post_id, like_count, synced_at, sync_version FROM @x_posts")

    store = library_store()

    def backfill():
        return XMetricSnapshotBackfill(
            warehouse=warehouse,
            batch_source=lambda: INBOX.iter_batch_payloads(object_store=store, stage="library"),
            apply=True,
        ).run()

    first = backfill()
    assert first.snapshots == 3
    assert [(r["post_id"], r["observed_at"], r["like_count"]) for r in snapshots(warehouse)] == [
        (POST, at(12), 1),
        (POST, at(13), 5),
        (POST, at(15), 40),
        ("2", at(13), 3),
    ]
    # Nothing but the snapshot table changed, and no batch moved.
    assert warehouse._query_dicts("SELECT post_id, like_count, synced_at, sync_version FROM @x_posts") == posts_before
    assert store.moved == []
    assert backfill().snapshots == 0


def test_engagement_coverage_compares_the_newest_counts_with_the_people_recorded(warehouse) -> None:
    XDriveIngestRunner(
        warehouse=warehouse,
        batch_source=lambda: [
            {"records": [own_post("1", exported_at=iso(12), retweet_count=1, quote_count=0)]},
            {
                "records": [
                    # Post 1: X says 3 reposts and 1 quote; PDW has 2 reposters and the quoter.
                    own_post("1", exported_at=iso(13), retweet_count=3, quote_count=1),
                    post_engagement_envelope(post_id="1", actor_user_id="901", exported_at=iso(13)),
                    post_engagement_envelope(post_id="1", actor_user_id="902", exported_at=iso(13)),
                    post_engagement_envelope(
                        post_id="1", actor_user_id="903", engagement_type="quote", exported_at=iso(13)
                    ),
                    # A like is not amplification and is not counted.
                    post_engagement_envelope(
                        post_id="1", actor_user_id="904", engagement_type="like", exported_at=iso(13)
                    ),
                    # Post 2: every reposter recorded.
                    own_post("2", exported_at=iso(13), retweet_count=1, quote_count=0),
                    post_engagement_envelope(post_id="2", actor_user_id="901", exported_at=iso(13)),
                    # Post 3: amplified, nobody recorded yet. Post 4: nothing to record.
                    own_post("3", exported_at=iso(13), retweet_count=2, quote_count=0),
                    own_post("4", exported_at=iso(13), retweet_count=0, quote_count=0),
                ]
            },
        ],
        logger=FakeLogger(),
    ).sync()
    rows = warehouse._query_dicts(
        "SELECT post_id, counts_observed_at, retweet_count, reposters_recorded, repost_gap, "
        "quote_count, quoters_recorded, quote_gap, coverage_status "
        "FROM @marts_ops_x_post_engagement_coverage ORDER BY post_id"
    )
    assert [
        (r["post_id"], r["retweet_count"], r["reposters_recorded"], r["repost_gap"],
         r["quote_count"], r["quoters_recorded"], r["quote_gap"], r["coverage_status"])
        for r in rows
    ] == [
        ("1", 3, 2, 1, 1, 1, 0, "partial"),
        ("2", 1, 1, 0, 0, 0, 0, "complete"),
        ("3", 2, 0, 2, 0, 0, 0, "not_recorded"),
        ("4", 0, 0, 0, 0, 0, 0, "no_amplification"),
    ]
    assert {r["counts_observed_at"] for r in rows} == {at(13)}


def test_engagement_coverage_reads_absent_timestamps_as_null_not_the_epoch(warehouse) -> None:
    warehouse.ensure_x_tables()
    # A snapshot whose post row has not landed: created_at and the engagement clock are absent.
    warehouse.insert_x_post_metric_snapshots(
        [{"account": "zachlatta", "post_id": "1", "observed_at": at(12), "retweet_count": 1, "synced_at": at(12)}]
    )
    row = warehouse._query_dicts(
        "SELECT created_at, counts_observed_at, engagements_last_seen_at FROM @marts_ops_x_post_engagement_coverage"
    )[0]
    assert row == {"created_at": None, "counts_observed_at": at(12), "engagements_last_seen_at": None}
    # And a post row carrying the epoch sentinel reads NULL too.
    warehouse.insert_x_posts([{"account": "zachlatta", "post_id": "1", "author_screen_name": "zachlatta"}])
    assert warehouse._query_dicts("SELECT created_at FROM @marts_ops_x_post_engagement_coverage") == [
        {"created_at": None}
    ]
