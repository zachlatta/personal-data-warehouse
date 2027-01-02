"""A Drive inbox of files that each arrive with a metadata envelope naming their sha256.

Two deliberate deviations from the voice-memos ingest:

- The blob lookup falls back inbox -> library: a second envelope can reference
  bytes an earlier ingest already promoted (identical file from two sources),
  in which case only the metadata object is promoted.
- Envelope metadata objects are deduped by provenance sha (not blob sha), so
  one blob can carry several envelopes; rows upsert by the same provenance
  primary key.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from personal_data_warehouse.export_batches import load_json_object, nested_mapping
from personal_data_warehouse.objectstore import ObjectListing, ObjectStore


@dataclass(frozen=True)
class PairedFileInbox:
    label: str
    slug: str
    metadata_kind: str
    file_kind: str

    def iter_metadata_payloads(self, *, object_store: ObjectStore, stage: str = "inbox") -> Iterable[Mapping[str, Any]]:
        for listing in object_store.list_objects(kind=self.metadata_kind, stage=stage):
            payload = dict(load_json_object(object_store, listing.ref))
            file_listing = self.find_file_listing(object_store=object_store, payload=payload, stage=stage)
            yield attach_storage_context(payload, metadata_listing=listing, file_listing=file_listing)

    def has_metadata_payloads(self, *, object_store: ObjectStore, stage: str = "inbox") -> bool:
        return object_store.find_object(kind=self.metadata_kind, stage=stage) is not None

    def find_file_listing(self, *, object_store: ObjectStore, payload: Mapping[str, Any], stage: str) -> ObjectListing:
        """The envelope's blob, wherever it lives: bytes shared by two envelopes are
        promoted by whichever ingests first, and the second must still resolve them."""
        content_sha256 = str(nested_mapping(payload, "file").get("content_sha256", ""))
        if not content_sha256:
            raise ValueError(f"{self.label} metadata envelope is missing file.content_sha256")
        for candidate_stage in (stage, "library"):
            listing = object_store.find_object(
                kind=self.file_kind,
                stage=candidate_stage,
                properties={"content_sha256": content_sha256},
            )
            if listing is not None:
                return listing
        raise ValueError(f"Could not find {self.label} object for content_sha256={content_sha256}")

    def promote_payload(self, object_store: ObjectStore, payload: Mapping[str, Any]) -> int:
        """Move this envelope's inbox objects to the library; already-promoted
        blobs (found via the library fallback) are left in place."""
        promoted = 0
        for key in ("file_object", "metadata_object"):
            stored = nested_mapping(payload, key)
            if not stored:
                continue
            storage_key = str(stored.get("storage_key", ""))
            file_id = str(stored.get("storage_file_id", ""))
            if not storage_key:
                # An empty key silently skipping the inbox-prefix check is exactly
                # how promotion broke in production (listings without a resolvable
                # object key), leaving the inbox to be re-ingested forever.
                raise ValueError(
                    f"{self.label} {key} (file id {file_id!r}) has no storage key; cannot decide inbox promotion"
                )
            target_key = self.library_storage_key(storage_key)
            if target_key == storage_key:
                continue
            if not file_id:
                raise ValueError(f"{self.label} {key} is missing a storage file id")
            object_store.move_object(stored, new_object_key=target_key)
            promoted += 1
        return promoted

    def library_storage_key(self, storage_key: str) -> str:
        """Promotion preserves every folder below the stage."""
        inbox = f"{self.slug}/inbox/"
        return f"{self.slug}/library/{storage_key[len(inbox):]}" if storage_key.startswith(inbox) else storage_key

    def row(self, metadata: Mapping[str, Any], *, ingested_at: datetime) -> dict[str, Any]:
        """The columns every source of this shape has; a source adds its own."""
        file_block = nested_mapping(metadata, "file")
        file_object = nested_mapping(metadata, "file_object")
        metadata_object = nested_mapping(metadata, "metadata_object")
        return {
            "source": str(metadata.get("source", "")),
            "account": str(metadata.get("account", "")),
            "source_native_id": str(file_block.get("native_id", "")),
            "filename": str(file_block.get("filename", "")),
            "mime_type": str(file_block.get("mime_type", "")),
            "size_bytes": int(file_block.get("size_bytes", 0) or 0),
            "content_sha256": str(file_block.get("content_sha256", "")),
            # Raw envelope kept losslessly (jsonb) so a later reading can re-run
            # forever; only the transient storage context is stripped.
            "raw_metadata_json": clean_metadata_payload(metadata),
            "storage_backend": str(file_object.get("storage_backend", "")),
            "storage_key": self.library_storage_key(str(file_object.get("storage_key", ""))),
            "storage_file_id": str(file_object.get("storage_file_id", "")),
            "storage_url": str(file_object.get("storage_url", "")),
            "metadata_storage_key": self.library_storage_key(str(metadata_object.get("storage_key", ""))),
            "metadata_storage_file_id": str(metadata_object.get("storage_file_id", "")),
            "metadata_storage_url": str(metadata_object.get("storage_url", "")),
            "metadata_content_sha256": str(metadata_object.get("content_sha256", "")),
            "is_deleted": 0,
            "ingested_at": ingested_at,
            "sync_version": int(ingested_at.timestamp() * 1_000_000),
        }


def attach_storage_context(
    payload: Mapping[str, Any], *, metadata_listing: ObjectListing, file_listing: ObjectListing
) -> dict[str, Any]:
    return {
        **clean_metadata_payload(payload),
        "file_object": dict(file_listing.ref),
        "metadata_object": {
            **metadata_listing.ref,
            "content_sha256": str(metadata_listing.app_properties.get("content_sha256", "")),
        },
    }


def clean_metadata_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    return {key: deepcopy(value) for key, value in payload.items() if key not in ("file_object", "metadata_object")}
