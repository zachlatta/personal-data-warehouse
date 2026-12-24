"""Store the chat messages in the Muse copies PDW already holds.

    python -m personal_data_warehouse.muse_conversation_backfill [--files FILE] [--apply]

Reads every ``conversation.md`` still in ``base_muse.files`` and, with
``--files``, saved copies: a JSON list of ``{path, content_text, modified_at}``.
Prints counts only, and writes nothing without ``--apply``. Safe to run again:
the ingest's own code builds the rows, on the same keys.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
import json
import logging
from pathlib import Path
from typing import Any

from personal_data_warehouse.agent_sessions_drive_ingest import muse_copied_event_rows
from personal_data_warehouse.muse_conversation import is_conversation_copy, parse_conversation_copy

logger = logging.getLogger(__name__)


def backfill(warehouse, *, saved: Sequence[dict[str, Any]] = (), apply: bool = False) -> dict[str, int]:
    stored = warehouse._query_dicts(
        "SELECT account, device, path, content_text, modified_at FROM @muse_files"
        " WHERE is_deleted = 0 AND path LIKE '%/conversation.md' ORDER BY modified_at"
    )
    owners = {(row["account"], row["device"]) for row in stored}
    if saved and not owners:
        owners = {
            (row["account"], row["device"])
            for row in warehouse._query_dicts("SELECT DISTINCT account, device FROM @muse_files")
        }
    if saved and len(owners) != 1:
        raise SystemExit(f"--files needs exactly one Muse account and device in base_muse.files, found {len(owners)}")
    records = [_record(row, row["account"], row["device"]) for row in stored]
    for row in saved:
        records.extend(_record(row, account, device) for account, device in owners)
    records = [record for record in records if is_conversation_copy(record["record"]["path"])]
    records.sort(key=lambda record: record["record"]["modified_at"])
    rows = muse_copied_event_rows(warehouse, records, ingested_at=datetime.now(tz=UTC), logger=logger)
    if apply and rows:
        warehouse.insert_agent_session_events(rows)
    found = {
        message.message_id
        for record in records
        for message in parse_conversation_copy(record["record"]["content_text"])
    }
    return {
        "copies": len(records),
        "messages": len(found),
        "already_held": len(found) - len(rows),
        "new": len(rows),
        "written": len(rows) if apply else 0,
    }


def _record(row: dict[str, Any], account: str, device: str) -> dict[str, Any]:
    modified = row["modified_at"]
    return {
        "account": account,
        "device": device,
        "record": {
            "path": row["path"],
            "content_text": row["content_text"],
            "modified_at": modified.isoformat() if isinstance(modified, datetime) else str(modified),
        },
    }


def main() -> None:
    from personal_data_warehouse.config import load_settings
    from personal_data_warehouse.warehouse import warehouse_from_settings

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--files", type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    saved = json.loads(args.files.read_text()) if args.files else []
    warehouse = warehouse_from_settings(load_settings(require_gmail=False))
    try:
        print(json.dumps(backfill(warehouse, saved=saved, apply=args.apply)))
    finally:
        warehouse.close()


if __name__ == "__main__":
    main()
