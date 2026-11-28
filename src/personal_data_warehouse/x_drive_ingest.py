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
from itertools import islice
from typing import Any

from personal_data_warehouse.browser_history_drive_ingest import (
    batch_records,
    int_value,
    load_jsonl_gz_object,
    nested_mapping,
    parse_datetime,
)
from personal_data_warehouse.objectstore import ObjectStore

SOURCE = "x"
OBJECT_PREFIX = "x"
INBOX_PREFIX = f"{OBJECT_PREFIX}/inbox/"
LIBRARY_PREFIX = f"{OBJECT_PREFIX}/library/"
BATCH_KIND = "x_export_batch"
BLOB_KIND = "x_blob"

#: Why a post can be in the archive. Anything else is refused, so a renamed
#: stream in the uploader fails loudly instead of landing an unknown relation
#: the timeline's priority would file as noise.
RELATIONS = frozenset({"authored", "liked", "bookmarked", "mentioned"})

#: Allowed transition kinds in base_x.follower_events.
FOLLOWER_EVENT_TYPES = frozenset({"followed", "unfollowed"})

#: Normalized interaction kinds in base_x.notifications.
INTERACTION_TYPES = frozenset({"like", "repost", "reply", "quote", "mention", "follow", "other"})


@dataclass(frozen=True)
class XDriveIngestSummary:
    batches_seen: int
    posts_written: int
    relations_written: int
    files_promoted: int
    followers_written: int = 0
    follower_events_written: int = 0
    notifications_written: int = 0


class XDriveIngestRunner:
    def __init__(
        self,
        *,
        warehouse,
        batch_source: Callable[[], Iterable[Mapping[str, Any]]],
        object_store: ObjectStore | None = None,
        logger,
        max_batches: int = 0,
    ) -> None:
        self._warehouse = warehouse
        self._batch_source = batch_source
        self._object_store = object_store
        self._logger = logger
        self._max_batches = max_batches

    def sync(self) -> XDriveIngestSummary:
        self._warehouse.ensure_x_tables()
        batches = posts_written = relations_written = promoted = 0
        followers_written = follower_events_written = notifications_written = 0
        source = iter(self._batch_source())
        if self._max_batches:
            # islice stops BEFORE pulling the next batch, so the cap never
            # downloads a batch it will not write.
            source = islice(source, self._max_batches)
        for batch in source:
            batches += 1
            posts: dict[tuple[str, str], dict[str, Any]] = {}
            relations: dict[tuple[str, str, str], dict[str, Any]] = {}
            followers: dict[tuple[str, str], dict[str, Any]] = {}
            follower_events: dict[tuple[str, str], dict[str, Any]] = {}
            notifications: dict[tuple[str, str], dict[str, Any]] = {}
            for envelope in batch_records(batch):
                record_type = str(envelope.get("record_type", ""))
                if record_type == "post":
                    row = record_to_post_row(envelope)
                    posts[(row["account"], row["post_id"])] = row
                elif record_type == "relation":
                    row = record_to_relation_row(envelope)
                    relations[(row["account"], row["post_id"], row["relation"])] = row
                elif record_type == "follower":
                    row = record_to_follower_row(envelope)
                    followers[(row["account"], row["follower_user_id"])] = row
                elif record_type == "follower_event":
                    row = record_to_follower_event_row(envelope)
                    follower_events[(row["account"], row["event_id"])] = row
                elif record_type == "notification":
                    row = record_to_notification_row(envelope)
                    notifications[(row["account"], row["notification_id"])] = row
            # Posts first: relations and notifications may name posts the same batch carries.
            self._warehouse.insert_x_posts(list(posts.values()))
            self._warehouse.insert_x_user_posts(list(relations.values()))
            if followers:
                self._warehouse.insert_x_followers(list(followers.values()))
            if follower_events:
                self._warehouse.insert_x_follower_events(list(follower_events.values()))
            if notifications:
                self._warehouse.insert_x_notifications(list(notifications.values()))
            posts_written += len(posts)
            relations_written += len(relations)
            followers_written += len(followers)
            follower_events_written += len(follower_events)
            notifications_written += len(notifications)
            if self._object_store is not None:
                ref = nested_mapping(batch, "batch_file")
                target_key = library_storage_key(str(ref.get("storage_key", "")))
                if ref.get("storage_file_id") and target_key:
                    self._object_store.move_object(ref, new_object_key=target_key)
                    promoted += 1
        self._logger.info(
            "Ingested %s X batches: %s posts, %s relations, %s followers, %s follower events, %s notifications",
            batches,
            posts_written,
            relations_written,
            followers_written,
            follower_events_written,
            notifications_written,
        )
        return XDriveIngestSummary(
            batches_seen=batches,
            posts_written=posts_written,
            relations_written=relations_written,
            files_promoted=promoted,
            followers_written=followers_written,
            follower_events_written=follower_events_written,
            notifications_written=notifications_written,
        )


def iter_batch_payloads(*, object_store: ObjectStore, stage: str = "inbox") -> Iterable[Mapping[str, Any]]:
    """Yield inbox batches oldest export first, loading one at a time."""
    listings = sorted(
        object_store.list_objects(kind=BATCH_KIND, stage=stage),
        key=lambda listing: (parse_datetime(listing.app_properties.get("exported_at")), listing.filename),
    )
    for listing in listings:
        exported_at = parse_datetime(listing.app_properties.get("exported_at"))
        storage_key = f"{OBJECT_PREFIX}/{stage}/batches/{exported_at:%Y/%m}/{listing.filename}"
        yield {
            "schema_version": 1,
            "source": SOURCE,
            "batch_file": {
                **listing.ref,
                "storage_key": storage_key,
                "content_sha256": str(listing.app_properties.get("content_sha256", "")),
            },
            "records": list(load_jsonl_gz_object(object_store, listing.ref)),
        }


def has_batch_payloads(*, object_store: ObjectStore, stage: str = "inbox") -> bool:
    return object_store.find_object(kind=BATCH_KIND, stage=stage) is not None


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
        "sync_version": int(exported_at.timestamp() * 1_000_000),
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


def _exact_int(value: object) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    text = str(value or "").strip()
    if text.lstrip("-").isdigit():
        return int(text)
    return int_value(value)


def library_storage_key(storage_key: str) -> str:
    if storage_key.startswith(INBOX_PREFIX):
        return LIBRARY_PREFIX + storage_key[len(INBOX_PREFIX) :]
    return storage_key
