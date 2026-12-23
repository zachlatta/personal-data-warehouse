"""Read the alert and adjusted lines of Android's events log from the line itself.

The phone's tail (``pdw ingest android-notifications tail-system-log``,
app/internal/uploaders/androidnotifications/systemlog.go) names each line's
values before it sends them, and its version 1 counted them from the right. An
Android update on 2026-11-20 gave ``notification_alert`` two more values, so
every value it named moved by two and the notification key took the first two;
a ``notification_adjusted`` value with commas in it pushed its start into the key.

Each record carries the whole ``log_line``, so the ingest reads these two tags
again here and does not trust the phone's reading. A batch from an old tail, or
an old batch replayed, then lands right. The Go reader follows the same rules;
tests/fixtures/android_system_log_lines.json is read by the tests of both.
"""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any

#: StatusBarNotification's key, user|package|id|tag|uid, plus
#: |user|package|g:<section> when Android grouped the notification itself. The
#: tag may hold commas and pipes. The same text as systemlog.go's.
NOTIFICATION_KEY = (
    r"(-?[0-9]+\|[^|]*\|-?[0-9]+\|.*?\|[0-9]+(?:\|-?[0-9]+\|[^|,]*\|g:[^|,]*)?)"
)
_NUMBER = r"(-?[0-9]+)"
_WORD = r"([a-z][a-z0-9_]*)"
_FREE_TEXT = r"(.*)"

_ALERT = ("buzz", "beep", "blink", "politeness", "mute_reason")
_ALERT_LIGHTS = ("notification_light_reason", "priority_light_reason")

#: Every known way Android writes each tag: its (field, pattern) pairs in order.
SHAPES: dict[str, tuple[tuple[tuple[str, str], ...], ...]] = {
    "notification_alert": (
        tuple((name, _NUMBER) for name in _ALERT),
        tuple((name, _NUMBER) for name in _ALERT + _ALERT_LIGHTS),
    ),
    "notification_adjusted": ((("adjustment_type", _WORD), ("new_value", _FREE_TEXT)),),
}
_PATTERNS = {
    tag: tuple(
        (shape, re.compile(",".join([NOTIFICATION_KEY, *(pattern for _, pattern in shape)])))
        for shape in shapes
    )
    for tag, shapes in SHAPES.items()
}
_KEY_FIELDS = ("notification_key", "package_name", "notification_id", "user_id", "tag")

#: What the reading decides; everything else in a record is the line's identity.
READ_FIELDS: dict[str, tuple[str, ...]] = {
    tag: (*_KEY_FIELDS, *dict.fromkeys(name for shape in shapes for name, _ in shape), "unknown_shape")
    for tag, shapes in SHAPES.items()
}


def reread_system_log_record(record: Mapping[str, Any]) -> Mapping[str, Any]:
    """The record with its fields read from ``log_line``.

    Any record but a system-log alert or adjustment is returned as it is. A line
    of a shape not listed above keeps only its identity and ``unknown_shape``.
    """
    tag = str(record.get("log_tag", ""))
    if record.get("event_source") != "system_log" or tag not in SHAPES:
        return record
    kept = {key: value for key, value in record.items() if key not in READ_FIELDS[tag]}
    fields = _read(tag, str(record.get("log_line", "")))
    return {**kept, **(fields if fields is not None else {"unknown_shape": True})}


def _read(tag: str, line: str) -> dict[str, Any] | None:
    _, found, payload = line.partition(f" {tag}:")
    if not found:
        return None
    payload = payload.strip().removeprefix("[").removesuffix("]")
    for shape, pattern in _PATTERNS[tag]:
        match = pattern.fullmatch(payload)
        if match is None:
            continue
        key, *values = match.groups()
        pieces = key.split("|")
        fields: dict[str, Any] = {
            "notification_key": key,
            "user_id": float(pieces[0]),
            "package_name": pieces[1],
            "notification_id": float(pieces[2]),
        }
        shown_tag = "|".join(pieces[3:-1])
        if shown_tag != "null":
            fields["tag"] = shown_tag
        for (name, kind), value in zip(shape, values, strict=True):
            if kind == _NUMBER:
                # A float, as every number in the uploader's JSON is, so
                # raw_json->>'buzz' reads the same on every row.
                fields[name] = float(value)
            else:
                value = value.strip()
                fields[name] = "" if value == "NULL" else value
        return fields
    return None
