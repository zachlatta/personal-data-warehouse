"""Fakes that more than one test file needs."""

from __future__ import annotations

import json


class FakeLogger:
    """Keeps every line as it would be written, so a bad format string fails the test."""

    def __init__(self) -> None:
        self.messages: list[str] = []
        self.infos: list[str] = []
        self.warnings: list[str] = []

    def info(self, message, *args, **_kwargs) -> None:
        self.infos.append(str(message) % args if args else str(message))
        self.messages.append(self.infos[-1])

    def warning(self, message, *args, **_kwargs) -> None:
        self.warnings.append(str(message) % args if args else str(message))
        self.messages.append(self.warnings[-1])


class InboxObjectStore:
    """A Drive inbox holding one kind of object. `payloads` maps a file id to its bytes, or to the
    value its JSON decodes to."""

    backend = "google_drive"
    kind: str

    def __init__(self, *, listings=None, payloads=None) -> None:
        self.listings = list(listings or [])
        self.payloads = dict(payloads or {})
        self.moved: list[tuple[str, str]] = []
        self.fetched: list[str] = []

    def list_objects(self, *, kind, stage=None, properties=None):
        return list(self.listings) if kind == self.kind else []

    def find_object(self, *, kind, stage=None, properties=None):
        return next(iter(self.listings), None) if kind == self.kind else None

    def get_object(self, ref):
        self.fetched.append(str(ref["storage_file_id"]))
        payload = self.payloads[self.fetched[-1]]
        return payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")

    def move_object(self, ref, *, new_object_key, app_properties=None):
        self.moved.append((str(ref.get("storage_file_id", "")), new_object_key))
        return {**ref, "storage_backend": self.backend, "storage_key": new_object_key,
                "storage_url": "https://drive/promoted"}
