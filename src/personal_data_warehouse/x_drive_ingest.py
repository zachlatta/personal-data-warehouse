"""Promote X (Twitter) batches from the Drive inbox into base_x.

The Mac uploader (``pdw ingest x``) reads Zach's own X account through the
web client's GraphQL API with the signed-in Chrome's session, and posts
gzipped JSONL batches to the app's /ingest/x/batch endpoint, which writes them
into the Drive inbox. A batch carries two record types: ``post`` (one tweet,
normalized by the uploader, with the API's result verbatim in ``raw``) and
``relation`` (why a post is archived: authored / liked / bookmarked /
mentioned). Each batch is written and promoted to the library on its own.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from personal_data_warehouse.export_batches import (
    ExportBatchRunner,
    ExportInbox,
    int_value,
    keyed_rows,
    nested_mapping,
    parse_datetime,
    records_of,
    sync_version,
)
from personal_data_warehouse.schema import X_POST_METRIC_COUNT_COLUMNS

INBOX = ExportInbox("x", "x", "x_export_batch", "x_blob")

#: Why a post can be in the archive. Anything else is refused, so a renamed
#: stream in the uploader fails loudly instead of landing an unknown relation
#: the timeline's priority would file as noise.
RELATIONS = frozenset({"authored", "liked", "bookmarked", "mentioned"})

#: Allowed transition kinds in base_x.follower_events.
FOLLOWER_EVENT_TYPES = frozenset({"followed", "unfollowed"})

#: Normalized interaction kinds in base_x.notifications.
INTERACTION_TYPES = frozenset({"like", "repost", "reply", "quote", "mention", "follow", "other"})

#: Per-person post engagement kinds in base_x.post_engagements.
POST_ENGAGEMENT_TYPES = frozenset({"repost", "quote", "reply", "like"})


@dataclass(frozen=True)
class XDriveIngestSummary:
    batches_seen: int
    posts_written: int
    relations_written: int
    files_promoted: int
    followers_written: int = 0
    follower_events_written: int = 0
    notifications_written: int = 0
    post_engagements_written: int = 0
    post_metric_snapshots_written: int = 0


class XDriveIngestRunner(ExportBatchRunner):
    inbox = INBOX
    summary = XDriveIngestSummary
    ensure_tables = "ensure_x_tables"

    def write(self, records: list[Mapping[str, Any]]) -> dict[str, int]:
        def rows(record_type: str, to_row: Callable[..., dict[str, Any]], *key: str) -> list[dict[str, Any]]:
            return keyed_rows(map(to_row, records_of(records, record_type)), "account", *key)

        posts = rows("post", record_to_post_row, "post_id")
        relations = rows("relation", record_to_relation_row, "post_id", "relation")
        followers = rows("follower", record_to_follower_row, "follower_user_id")
        follower_events = rows("follower_event", record_to_follower_event_row, "event_id")
        notifications = rows("notification", record_to_notification_row, "notification_id")
        # In the batch's order: a later sighting of one engagement is merged into the earlier.
        engagements: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        for record in records_of(records, "notification", "post_engagement"):
            if record["record_type"] == "post_engagement":
                sightings = [record_to_post_engagement_row(record)]
            else:
                sightings = notification_row_to_post_engagements(record_to_notification_row(record))
            for row in sightings:
                key = (row["account"], row["post_id"], row["actor_user_id"], row["engagement_type"])
                _merge_post_engagement(engagements, key, row)
        snapshots = batch_post_metric_snapshot_rows(records)
        # Posts first: the others may name posts the same batch carries.
        self._warehouse.insert_x_posts(posts)
        self._warehouse.insert_x_user_posts(relations)
        self._warehouse.insert_x_followers(followers)
        self._warehouse.insert_x_follower_events(follower_events)
        self._warehouse.insert_x_notifications(notifications)
        self._warehouse.insert_x_post_engagements(list(engagements.values()))
        return {
            "posts_written": len(posts),
            "relations_written": len(relations),
            "followers_written": len(followers),
            "follower_events_written": len(follower_events),
            "notifications_written": len(notifications),
            "post_engagements_written": len(engagements),
            "post_metric_snapshots_written": self._warehouse.insert_x_post_metric_snapshots(snapshots),
        }


def _account(envelope: Mapping[str, Any]) -> str:
    # X handles are case-insensitive; the timeline compares lowercased.
    account = str(envelope.get("account", "")).strip().lower()
    if not account:
        raise ValueError("X record has no account")
    return account


def _versioning(envelope: Mapping[str, Any]) -> dict[str, Any]:
    exported_at = parse_datetime(envelope.get("exported_at"))
    return {
        "exported_at": exported_at,
        "synced_at": exported_at,
        "sync_version": sync_version(exported_at),
    }


def record_to_post_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    post_id = str(record.get("post_id", "")).strip()
    if not post_id:
        raise ValueError("X post record has no post_id")
    raw = record.get("raw")
    text_fields = (
        "author_user_id",
        "author_screen_name",
        "author_name",
        "text",
        "lang",
        "conversation_id",
        "in_reply_to_post_id",
        "in_reply_to_user_id",
        "in_reply_to_screen_name",
        "quoted_post_id",
        "retweeted_post_id",
        "url",
    )
    count_fields = (
        "reply_count",
        "retweet_count",
        "like_count",
        "quote_count",
        "bookmark_count",
        "view_count",
    )
    return {
        "account": _account(envelope),
        "post_id": post_id,
        **{field: str(record.get(field, "") or "") for field in text_fields},
        "created_at": parse_datetime(record.get("created_at")),
        "is_retweet": int(bool(record.get("is_retweet"))),
        "is_quote": int(bool(record.get("is_quote"))),
        "mentions_account": int(bool(record.get("mentions_account"))),
        **{field: int_value(record.get(field)) for field in count_fields},
        "raw_json": dict(raw) if isinstance(raw, Mapping) else {},
        **_versioning(envelope),
    }


def is_own_post(post_row: Mapping[str, Any]) -> bool:
    """Zach wrote it: a post, quote or reply by the account, not a repost.

    A repost's counts are the reposted post's, so they are not his post's
    curve. The author test is the timeline's own (`lower(author_screen_name)
    = account`); `account` is already lowercased.
    """
    return (
        str(post_row.get("author_screen_name", "")).strip().lower() == post_row["account"]
        and not post_row.get("is_retweet")
    )


#: Record types whose raw JSON can carry one of Zach's posts as it was at the
#: read: a quote (``quoted_status_result``), a repost of it
#: (``legacy.retweeted_status_result``), or a notification's tweet.
_EMBEDDING_RECORD_TYPES = frozenset({"post", "post_engagement", "notification"})


def batch_post_metric_snapshot_rows(envelopes: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Every own-post count reading in one batch, one row per post.

    The live ingest and the Drive-library backfill both call this, so they
    read a batch the same way. Two kinds of reading count:

    - a top-level ``post`` record Zach wrote (the later one in the batch wins,
      as in base_x.posts);
    - a post of his embedded in another record's raw JSON. The uploader's
      per-post reads never send his post as a record of its own (the quote
      search drops his posts and keeps the quotes, Retweeters sends users),
      so the quotes' ``quoted_status_result`` is where those reads carry his
      counts. Every embedded copy was read at the batch's ``exported_at``.

    A top-level record wins over an embedded copy of the same post. Among
    several embedded copies the highest counts win (views first), which does
    not depend on record order.
    """
    top_level: dict[tuple[str, str], dict[str, Any]] = {}
    embedded: dict[tuple[str, str], dict[str, Any]] = {}
    for envelope in envelopes:
        record_type = str(envelope.get("record_type", ""))
        if record_type not in _EMBEDDING_RECORD_TYPES:
            continue
        if record_type == "post":
            row = record_to_post_row(envelope)
            if is_own_post(row):
                top_level[(row["account"], row["post_id"])] = _snapshot_row(row)
        account = _account(envelope)
        versioning = _versioning(envelope)
        raw = nested_mapping(envelope, "record").get("raw")
        for tweet in _embedded_tweets(raw):
            row = _embedded_snapshot_row(tweet, account=account, versioning=versioning)
            if row is None:
                continue
            key = (row["account"], row["post_id"])
            current = embedded.get(key)
            if current is None or _count_rank(row) > _count_rank(current):
                embedded[key] = row
    return [*top_level.values(), *(row for key, row in embedded.items() if key not in top_level)]


def _snapshot_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "account": row["account"],
        "post_id": row["post_id"],
        "observed_at": row["exported_at"],
        **{column: row[column] for column in X_POST_METRIC_COUNT_COLUMNS},
        "synced_at": row["synced_at"],
    }


def _count_rank(row: Mapping[str, Any]) -> tuple[int, ...]:
    return (int(row["view_count"]), *(int(row[c]) for c in X_POST_METRIC_COUNT_COLUMNS))


def _unwrap_tweet(node: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """The Tweet inside a GraphQL tweet result, as the uploader's ``unwrap`` reads it."""
    typename = str(node.get("__typename", ""))
    if typename == "TweetWithVisibilityResults":
        inner = node.get("tweet")
        node = inner if isinstance(inner, Mapping) else {}
        typename = str(node.get("__typename", ""))
    if typename not in ("Tweet", "") or not isinstance(node.get("legacy"), Mapping):
        return None
    if not isinstance(node.get("core"), Mapping):
        return None
    return node


def _embedded_tweets(raw: object) -> Iterable[Mapping[str, Any]]:
    """Every tweet nested anywhere under a raw payload (not the payload itself)."""
    stack: list[object] = []
    if isinstance(raw, Mapping):
        stack.extend(raw.values())
    elif isinstance(raw, list):
        stack.extend(raw)
    while stack:
        node = stack.pop()
        if isinstance(node, Mapping):
            tweet = _unwrap_tweet(node)
            if tweet is not None:
                yield tweet
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)


def _embedded_snapshot_row(
    tweet: Mapping[str, Any], *, account: str, versioning: Mapping[str, Any]
) -> dict[str, Any] | None:
    legacy = nested_mapping(tweet, "legacy")
    post_id = str(tweet.get("rest_id") or legacy.get("id_str") or "").strip()
    user = nested_mapping(nested_mapping(nested_mapping(tweet, "core"), "user_results"), "result")
    screen_name = str(
        nested_mapping(user, "core").get("screen_name") or nested_mapping(user, "legacy").get("screen_name") or ""
    )
    if not post_id or screen_name.strip().lower() != account:
        return None
    # A stub without counts is not a reading; zeros would read as a drop.
    if "favorite_count" not in legacy or "retweet_count" not in legacy:
        return None
    # His repost carries the reposted post's counts, not a curve of his own.
    if nested_mapping(nested_mapping(legacy, "retweeted_status_result"), "result"):
        return None
    return {
        "account": account,
        "post_id": post_id,
        "observed_at": versioning["exported_at"],
        "reply_count": int_value(legacy.get("reply_count")),
        "retweet_count": int_value(legacy.get("retweet_count")),
        "like_count": int_value(legacy.get("favorite_count")),
        "quote_count": int_value(legacy.get("quote_count")),
        "bookmark_count": int_value(legacy.get("bookmark_count")),
        "view_count": int_value(nested_mapping(tweet, "views").get("count")),
        "synced_at": versioning["synced_at"],
    }


def record_to_relation_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    post_id = str(record.get("post_id", "")).strip()
    relation = str(record.get("relation", "")).strip()
    if not post_id:
        raise ValueError("X relation record has no post_id")
    if relation not in RELATIONS:
        raise ValueError(f"unknown X relation {relation!r}; expected one of {sorted(RELATIONS)}")
    sort_index = record.get("sort_index")
    return {
        "account": _account(envelope),
        "post_id": post_id,
        "relation": relation,
        "discovered_at": parse_datetime(record.get("discovered_at")),
        # X's sortIndex is a 64-bit integer; never round-trip it through float.
        "sort_index": _exact_int(sort_index),
        **_versioning(envelope),
    }


def record_to_follower_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    follower_user_id = str(record.get("follower_user_id", "")).strip()
    if not follower_user_id:
        raise ValueError("X follower record has no follower_user_id")
    raw = record.get("raw")
    text_fields = (
        "screen_name",
        "name",
        "bio",
        "location",
        "profile_image_url",
        "last_sweep_id",
    )
    count_fields = (
        "followers_count",
        "following_count",
        "tweets_count",
        "follow_count",
    )
    bool_fields = (
        "is_blue_verified",
        "is_verified",
        "is_protected",
        "is_following_back",
        "is_following",
    )
    return {
        "account": _account(envelope),
        "follower_user_id": follower_user_id,
        **{field: str(record.get(field, "") or "") for field in text_fields},
        **{field: int(bool(record.get(field))) for field in bool_fields},
        **{field: int_value(record.get(field)) for field in count_fields},
        "account_created_at": parse_datetime(record.get("account_created_at")),
        "first_seen_at": parse_datetime(record.get("first_seen_at")),
        "last_seen_at": parse_datetime(record.get("last_seen_at")),
        "unfollowed_at": parse_datetime(record.get("unfollowed_at")),
        "raw_json": dict(raw) if isinstance(raw, Mapping) else {},
        **_versioning(envelope),
    }


def record_to_follower_event_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    event_id = str(record.get("event_id", "")).strip()
    follower_user_id = str(record.get("follower_user_id", "")).strip()
    event_type = str(record.get("event_type", "")).strip()
    if not event_id:
        raise ValueError("X follower_event record has no event_id")
    if not follower_user_id:
        raise ValueError("X follower_event record has no follower_user_id")
    if event_type not in FOLLOWER_EVENT_TYPES:
        raise ValueError(
            f"unknown X follower event_type {event_type!r}; expected one of {sorted(FOLLOWER_EVENT_TYPES)}"
        )
    raw = record.get("raw")
    return {
        "account": _account(envelope),
        "event_id": event_id,
        "follower_user_id": follower_user_id,
        "screen_name": str(record.get("screen_name", "") or ""),
        "name": str(record.get("name", "") or ""),
        "event_type": event_type,
        "is_initial_snapshot": int(bool(record.get("is_initial_snapshot"))),
        "occurred_at": parse_datetime(record.get("occurred_at")),
        "sweep_id": str(record.get("sweep_id", "") or ""),
        "raw_json": dict(raw) if isinstance(raw, Mapping) else {},
        **_versioning(envelope),
    }


def record_to_notification_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    notification_id = str(record.get("notification_id", "")).strip()
    interaction_type = str(record.get("interaction_type", "")).strip()
    if not notification_id:
        raise ValueError("X notification record has no notification_id")
    if interaction_type not in INTERACTION_TYPES:
        raise ValueError(
            f"unknown X interaction_type {interaction_type!r}; expected one of {sorted(INTERACTION_TYPES)}"
        )
    raw = record.get("raw")
    actors_raw = record.get("actors")
    actors = [dict(a) for a in actors_raw if isinstance(a, Mapping)] if isinstance(actors_raw, list) else []
    target_ids_raw = record.get("target_post_ids")
    target_post_ids = (
        [str(pid) for pid in target_ids_raw if str(pid).strip()]
        if isinstance(target_ids_raw, list)
        else []
    )
    return {
        "account": _account(envelope),
        "notification_id": notification_id,
        "interaction_type": interaction_type,
        "notification_icon": str(record.get("notification_icon", "") or ""),
        "message": str(record.get("message", "") or ""),
        "primary_actor_user_id": str(record.get("primary_actor_user_id", "") or ""),
        "primary_actor_screen_name": str(record.get("primary_actor_screen_name", "") or ""),
        "primary_actor_name": str(record.get("primary_actor_name", "") or ""),
        "actor_count": int_value(record.get("actor_count")) or len(actors),
        "actors_json": actors,
        "target_post_id": str(record.get("target_post_id", "") or ""),
        "target_post_ids_json": target_post_ids,
        "is_tweet_entry": int(bool(record.get("is_tweet_entry"))),
        "occurred_at": parse_datetime(record.get("occurred_at")),
        "sort_index": _exact_int(record.get("sort_index")),
        "raw_json": dict(raw) if isinstance(raw, Mapping) else {},
        **_versioning(envelope),
    }


def record_to_post_engagement_row(envelope: Mapping[str, Any]) -> dict[str, Any]:
    record = nested_mapping(envelope, "record")
    post_id = str(record.get("post_id", "")).strip()
    actor_user_id = str(record.get("actor_user_id", "")).strip()
    engagement_type = str(record.get("engagement_type", "")).strip()
    if not post_id:
        raise ValueError("X post_engagement record has no post_id")
    if not actor_user_id:
        raise ValueError("X post_engagement record has no actor_user_id")
    if engagement_type not in POST_ENGAGEMENT_TYPES:
        raise ValueError(
            f"unknown X engagement_type {engagement_type!r}; expected one of {sorted(POST_ENGAGEMENT_TYPES)}"
        )
    versioning = _versioning(envelope)
    exported_at = versioning["exported_at"]
    occurred_at = _non_epoch_datetime(record.get("occurred_at"), fallback=exported_at)
    first_seen_at = _non_epoch_datetime(record.get("first_seen_at"), fallback=occurred_at)
    last_seen_at = _non_epoch_datetime(record.get("last_seen_at"), fallback=exported_at)
    raw = record.get("raw")
    return {
        "account": _account(envelope),
        "post_id": post_id,
        "actor_user_id": actor_user_id,
        "engagement_type": engagement_type,
        "actor_screen_name": str(record.get("actor_screen_name", "") or ""),
        "actor_name": str(record.get("actor_name", "") or ""),
        "engagement_post_id": str(record.get("engagement_post_id", "") or ""),
        "is_initial_snapshot": int(bool(record.get("is_initial_snapshot"))),
        "occurred_at": occurred_at,
        "first_seen_at": first_seen_at,
        "last_seen_at": last_seen_at,
        "source_method": str(record.get("source_method", "") or ""),
        "raw_json": dict(raw) if isinstance(raw, Mapping) else {},
        **versioning,
    }


def notification_row_to_post_engagements(notification_row: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Expand every actor in a notification (grouped or ungrouped) into per-person engagement rows."""
    interaction_type = str(notification_row.get("interaction_type", "")).strip()
    if interaction_type not in POST_ENGAGEMENT_TYPES:
        return []
    target_ids: list[str] = []
    raw_targets = notification_row.get("target_post_ids_json")
    if isinstance(raw_targets, list):
        target_ids = [str(pid).strip() for pid in raw_targets if str(pid).strip()]
    if not target_ids:
        single_target = str(notification_row.get("target_post_id", "") or "").strip()
        if single_target:
            target_ids = [single_target]
    if not target_ids:
        return []
    actors_raw = notification_row.get("actors_json")
    actors = [a for a in actors_raw if isinstance(a, Mapping)] if isinstance(actors_raw, list) else []
    if not actors and str(notification_row.get("primary_actor_user_id", "") or "").strip():
        actors = [
            {
                "user_id": notification_row.get("primary_actor_user_id", ""),
                "screen_name": notification_row.get("primary_actor_screen_name", ""),
                "name": notification_row.get("primary_actor_name", ""),
            }
        ]
    engagement_post_id = ""
    if notification_row.get("is_tweet_entry"):
        nid = str(notification_row.get("notification_id", "") or "")
        if nid.startswith("tweet-"):
            engagement_post_id = nid.removeprefix("tweet-")
    exported_at = notification_row["exported_at"]
    occurred_at = notification_row.get("occurred_at") or exported_at
    if hasattr(occurred_at, "year") and occurred_at.year <= 1970:
        occurred_at = exported_at
    out: list[dict[str, Any]] = []
    for target_post_id in target_ids:
        for actor in actors:
            actor_user_id = str(actor.get("user_id", "") or "").strip()
            if not actor_user_id:
                continue
            out.append(
                {
                    "account": notification_row["account"],
                    "post_id": target_post_id,
                    "actor_user_id": actor_user_id,
                    "engagement_type": interaction_type,
                    "actor_screen_name": str(actor.get("screen_name", "") or ""),
                    "actor_name": str(actor.get("name", "") or ""),
                    "engagement_post_id": engagement_post_id,
                    "is_initial_snapshot": 0,
                    "occurred_at": occurred_at,
                    "first_seen_at": occurred_at,
                    "last_seen_at": exported_at,
                    "source_method": "notification",
                    "raw_json": dict(notification_row.get("raw_json") or {}),
                    "exported_at": exported_at,
                    "synced_at": notification_row["synced_at"],
                    "sync_version": notification_row["sync_version"],
                }
            )
    return out


def _non_epoch_datetime(value: object, *, fallback: Any) -> Any:
    if value is None or str(value).strip() == "":
        return fallback
    parsed = parse_datetime(value)
    if parsed.year <= 1970:
        return fallback
    return parsed


def _merge_post_engagement(
    store: dict[tuple[str, str, str, str], dict[str, Any]],
    key: tuple[str, str, str, str],
    incoming: dict[str, Any],
) -> None:
    existing = store.get(key)
    if existing is None:
        store[key] = incoming
        return
    merged = dict(existing)
    if incoming["first_seen_at"] < merged["first_seen_at"]:
        merged["first_seen_at"] = incoming["first_seen_at"]
    if incoming["occurred_at"] < merged["occurred_at"]:
        merged["occurred_at"] = incoming["occurred_at"]
    if incoming["last_seen_at"] > merged["last_seen_at"]:
        merged["last_seen_at"] = incoming["last_seen_at"]
    for field in ("actor_screen_name", "actor_name", "engagement_post_id", "source_method"):
        if incoming[field]:
            merged[field] = incoming[field]
    if incoming["raw_json"]:
        merged["raw_json"] = incoming["raw_json"]
    if incoming["sync_version"] >= merged["sync_version"]:
        merged["exported_at"] = incoming["exported_at"]
        merged["synced_at"] = incoming["synced_at"]
        merged["sync_version"] = incoming["sync_version"]
    store[key] = merged


def _exact_int(value: object) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    text = str(value or "").strip()
    if text.lstrip("-").isdigit():
        return int(text)
    return int_value(value)
