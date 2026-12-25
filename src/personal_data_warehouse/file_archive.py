"""Keep a second copy of chosen Slack and Google Drive originals on the home NAS.

PDW stores what these files are; the bytes stay with Slack and Google. This job
copies the bytes, one file at a time, to a dedicated folder it reaches over the
host's existing SSH login. It runs resident on a dev host (one window per
process, see ``bin/file-archive-systemd``), reads what exists through ``pdw``
and downloads through the app's ``get_object``.

What is copied: files in Slack direct messages, group messages and private
channels, the owner's own files in public channels, and Drive files PDW's own
rules keep. Every other public-channel file is excluded on purpose, and private
channels named in ``PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS`` are held out
until the owner decides. ``_status/status.json`` in the archive counts both.

Rules that must survive a refactor:

* **Slack is paced, never burst.** Slack audits every full download and flags
  heavy use (``slack_file_fingerprints``). The daily limit is a rolling 24
  hours, one download per ``86400 / limit`` seconds, and lost time is not made
  up. A rate limit stops Slack for a day; a new ``excessive_downloads`` row
  stops it until an operator runs ``resume-slack``. An audit log that cannot be
  read stops it too.
* **An archived file is never overwritten or deleted.** Its name is its
  SHA-256 under its source id, so a changed file lands beside the old one.
* **Bytes are streamed**, to a spool file and from there to the NAS, which
  hashes what it wrote before renaming it into place.

Docs: docs/agents/file-archive.md.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import random
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests

PIPELINE = "file_archive"
DAY = 86400.0
FULL_LISTING_SECONDS = DAY
INCREMENTAL_LISTING_SECONDS = 1800.0
INCREMENTAL_LOOKBACK_SECONDS = 3 * DAY
AUDIT_CHECK_SECONDS = 3600.0
STATUS_SECONDS = 3600.0
#: A new file still waiting after this long means the job has fallen behind.
BEHIND_SECONDS = 2 * DAY
MAX_ATTEMPTS = 5
#: Unexplained failures of one source in a row that are treated like a rate limit.
FAILURE_BREAKER = 3
#: Never let the spool take the host's last disk space.
SPOOL_HEADROOM_BYTES = 20 * 10**9
#: What the app serves to a link that carries no bearer.
APP_LINK_CAP_BYTES = 100 * 1024 * 1024
SQL_ROW_CAP = 100_000
CHUNK = 1024 * 1024
DAMAGED = "the archive holds different bytes under this file's hash"

DRIVE = "google_drive"
SLACK = "slack"
#: Slack groups in copy order; a file in several belongs to the first.
SLACK_GROUPS = {
    "slack_dm": "c.is_im = 1",
    "slack_group_dm": "c.is_mpim = 1",
    "slack_own_public": (
        "c.is_im = 0 AND c.is_mpim = 0 AND c.is_private = 0"
        " AND f.user_id IN (SELECT user_id FROM base_slack.account_identities)"
    ),
    "slack_private": "c.is_private = 1 AND c.is_im = 0 AND c.is_mpim = 0",
}
GROUPS = (*SLACK_GROUPS, DRIVE)
#: How long a rate limit, or a run of failures, stops each source.
RATE_LIMIT_PAUSE = {SLACK: DAY, DRIVE: 3600.0}
#: How ``get_object`` names a rate limit: the app's own words, Slack's, and what
#: an app that passes Google's answer through says (Drive also sends it as a 403).
_RATE_LIMITED = re.compile(
    r"rate limited|ratelimited|status 429|HTTP 429|RATE_LIMIT_EXCEEDED"
    r"|\b(?:userRateLimit|rateLimit|sharingRateLimit|dailyLimit|quota)Exceeded\b"
)
EXPORTABLE_NATIVE = {
    f"application/vnd.google-apps.{kind}" for kind in ("document", "presentation", "spreadsheet")
}
#: Google can hand these over, but PDW's object store does not ask for them: a
#: choice, not a limit of Google's. Vids also needs a different download call.
NATIVE_PDW_DOES_NOT_EXPORT = {
    "application/vnd.google-apps.drawing": "Google Drawing",
    "application/vnd.google-apps.script": "Google Apps Script",
    "application/vnd.google-apps.vid": "Google Vids video",
}
#: Slack serves these as HTML, which the app cannot always tell from a login
#: page, and redirects PDFs and SVGs on some addresses. One of these failing
#: says nothing about a rate limit.
SPECIAL_ON_SLACK = {"text/html", "application/vnd.slack-docs", "application/pdf", "image/svg+xml"}
_SAFE_NAME = re.compile(r"^[A-Za-z0-9_@+-][A-Za-z0-9._@+-]*$")
_CHANNEL_ID = re.compile(r"^[CGD][A-Z0-9]{2,}$")


class ArchiveError(RuntimeError):
    """The run cannot continue."""


class Unfetchable(Exception):
    """This file will not succeed by trying again; the text is its reason."""


class TryLater(Exception):
    """This file is worth another try."""


class NeedsNewerApp(TryLater):
    """The app will not serve a file this large yet."""


class RateLimited(Exception):
    """The provider rate limited us."""


@dataclass(frozen=True)
class Settings:
    root: str
    ssh_host: str
    excluded_channels: tuple[str, ...]
    state_dir: Path
    slack_daily_limit: int = 250
    min_free_bytes: int = 2 * 10**12

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Settings:
        def required(name: str) -> str:
            value = env.get(name, "").strip()
            if not value:
                raise ArchiveError(f"{name} is not set")
            return value

        # Required even when nothing is held out ("none"): a lost setting must
        # not quietly put a held-out channel back in scope.
        raw = required("PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS")
        channels = () if raw == "none" else tuple(part.strip() for part in raw.split(","))
        if any(not _CHANNEL_ID.match(channel) for channel in channels):
            raise ArchiveError("PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS is not a list of channel ids")
        root = required("PDW_FILE_ARCHIVE_ROOT").rstrip("/")
        if not root.startswith("/"):
            raise ArchiveError("PDW_FILE_ARCHIVE_ROOT must be an absolute path")
        limit = int(env.get("PDW_FILE_ARCHIVE_SLACK_DAILY_LIMIT") or cls.slack_daily_limit)
        if limit < 1:
            raise ArchiveError("PDW_FILE_ARCHIVE_SLACK_DAILY_LIMIT must be at least 1")
        state = env.get("PDW_FILE_ARCHIVE_STATE_DIR") or "~/.local/state/pdw-file-archive"
        return cls(
            root=root,
            ssh_host=required("PDW_FILE_ARCHIVE_SSH_HOST"),
            excluded_channels=channels,
            state_dir=Path(state).expanduser(),
            slack_daily_limit=limit,
            min_free_bytes=int(env.get("PDW_FILE_ARCHIVE_MIN_FREE_BYTES") or cls.min_free_bytes),
        )


# --- the NAS ------------------------------------------------------------------

# Runs on the NAS. $1 root, $2 path under it, $3 size, $4 sha256, $5 the free
# bytes that must remain. The body arrives on stdin. The last line is the verdict.
_PUT = r"""
set -eu
umask 077
root=$1; final=$1/$2; size=$3; sha=$4; floor=$5
[ -d "$root" ] || { echo missing-root; exit 0; }
avail=$(df -B1 --output=avail "$root" | tail -n 1 | tr -d ' ')
[ $((avail - size)) -ge "$floor" ] || { echo low-space; exit 0; }
if [ -e "$final" ]; then
  if [ "$(sha256sum < "$final" | cut -d' ' -f1)" = "$sha" ]; then echo exists; else echo conflict; fi
  exit 0
fi
mkdir -p "$root/.incoming" "$(dirname "$final")"
tmp=$root/.incoming/$6
trap 'rm -f "$tmp"' EXIT
dd of="$tmp" bs=1M conv=fsync 2>/dev/null
[ "$(stat -c %s "$tmp")" = "$size" ] || { echo short; exit 0; }
[ "$(sha256sum < "$tmp" | cut -d' ' -f1)" = "$sha" ] || { echo corrupt; exit 0; }
mv -nT "$tmp" "$final"
[ ! -e "$tmp" ] || { echo conflict; exit 0; }
echo stored
"""


class Nas:
    """The archive folder, reached by running shell on its host."""

    def __init__(self, root: str, shell: list[str], *, min_free_bytes: int) -> None:
        self._root = root
        self._shell = shell
        self._min_free_bytes = min_free_bytes

    @classmethod
    def over_ssh(cls, settings: Settings) -> Nas:
        control = settings.state_dir / "ssh-%C"
        return cls(
            settings.root,
            [
                "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", "-o", "ServerAliveInterval=30",
                "-o", "ControlMaster=auto", "-o", f"ControlPath={control}", "-o", "ControlPersist=120",
                settings.ssh_host,
            ],
            min_free_bytes=settings.min_free_bytes,
        )  # fmt: skip

    def _run(self, script: str, *args: str, stdin: Any = None, data: bytes | None = None) -> str:
        command = " ".join(["bash", "-c", shlex.quote(script), "file-archive", *map(shlex.quote, args)])
        kwargs: dict[str, Any] = {"input": data} if data is not None else {"stdin": stdin or subprocess.DEVNULL}
        done = subprocess.run([*self._shell, command], capture_output=True, **kwargs)
        if done.returncode != 0:
            raise ArchiveError(f"archive host command failed (exit {done.returncode}): {done.stderr.decode()[-300:].strip()}")
        return done.stdout.decode()

    def free_bytes(self) -> int:
        return int(self._run('df -B1 --output=avail "$1" | tail -n 1', self._root))

    def has_room(self) -> bool:
        return self.free_bytes() >= self._min_free_bytes

    def put(self, path: str, body: Path | bytes, *, size: int, sha256: str) -> str:
        """Store body at path unless it is there. Returns ``stored`` or ``exists``."""
        args = (self._root, path, str(size), sha256, str(self._min_free_bytes), uuid.uuid4().hex)
        if isinstance(body, bytes):
            verdict = self._run(_PUT, *args, data=body)
        else:
            with body.open("rb") as handle:
                verdict = self._run(_PUT, *args, stdin=handle)
        verdict = verdict.strip()
        if verdict in ("stored", "exists"):
            return verdict
        if verdict in ("short", "corrupt"):
            raise TryLater(f"the copy on the archive host was {verdict}")
        if verdict == "conflict":
            raise Unfetchable(DAMAGED)
        raise ArchiveError(f"archive host refused a file: {verdict or 'no answer'}")

    def put_sidecar(self, path: str, record: Mapping[str, Any]) -> None:
        """Write a metadata file once; the first one written stays."""
        body = (json.dumps(record, sort_keys=True, ensure_ascii=False) + "\n").encode()
        if self._run('if [ -e "$1/$2" ]; then echo yes; fi', self._root, path).strip():
            return
        self.put(path, body, size=len(body), sha256=hashlib.sha256(body).hexdigest())

    def write_status(self, name: str, body: bytes) -> None:
        """Replace a report. Only ``_status/`` is ever replaced."""
        self._run(
            'umask 077; mkdir -p "$1/_status" && cat > "$1/_status/.$2.new" && mv -fT "$1/_status/.$2.new" "$1/_status/$2"',
            self._root, name, data=body,
        )  # fmt: skip

    def sidecars(self) -> Iterable[dict[str, Any]]:
        out = self._run('[ ! -d "$1/objects" ] || find "$1/objects" -name "*.json" -type f -exec cat {} +', self._root)
        return [json.loads(line) for line in out.splitlines() if line]

    def verify(self, files: Iterable[tuple[str, int, str]]) -> list[str]:
        """Re-read stored files; returns the paths whose size or hash is wrong."""
        expected = {path: (size, sha) for path, size, sha in files}
        out = self._run(
            'cd "$1"; while IFS= read -r p; do printf "%s\\t%s\\t%s\\n" "$p" "$(stat -c %s "$p" 2>/dev/null)"'
            ' "$(sha256sum < "$p" 2>/dev/null | cut -d" " -f1)"; done',
            self._root, data="".join(f"{path}\n" for path in expected).encode(),
        )  # fmt: skip
        found = {path: (size, sha) for path, size, sha in (line.split("\t") for line in out.splitlines())}
        return [path for path, (size, sha) in expected.items() if found.get(path) != (str(size), sha)]


# --- the warehouse ------------------------------------------------------------


def slack_listing_sql(group: str, excluded: tuple[str, ...], since: float | None = None) -> str:
    where = [SLACK_GROUPS[group], "f.is_deleted = 0"]
    if excluded:
        where.append(f"c.conversation_id NOT IN ({', '.join(_sql_text(c) for c in excluded)})")
    if since is not None:
        where.append(f"f.created_at >= to_timestamp({int(since)})")
    return (
        "SELECT f.account, f.file_id, max(f.name) AS name, max(f.mimetype) AS mime_type, max(f.size) AS size,"
        " extract(epoch FROM max(f.created_at))::bigint AS changed_at,"
        " bool_or(f.url_private LIKE 'https://files.slack.com/%') AS hosted"
        " FROM base_slack.conversations c JOIN base_slack.files f USING (account, team_id, conversation_id)"
        f" WHERE {' AND '.join(where)} GROUP BY 1, 2"
    )


def drive_listing_sql(since: float | None = None) -> str:
    recent = f" AND modified_time >= to_timestamp({int(since)})" if since is not None else ""
    return (
        "SELECT account, file_id, name, mime_type, size_bytes AS size, md5_checksum AS md5, is_google_native,"
        " extract(epoch FROM modified_time)::bigint AS changed_at"
        " FROM base_google_drive.files"
        " WHERE trashed = 0 AND is_excluded = 0 AND mime_type <> 'application/vnd.google-apps.folder'" + recent
    )


def excluded_counts_sql(excluded: tuple[str, ...]) -> dict[str, str]:
    """Count what is left out, so the archive says so itself."""
    count = (
        "SELECT count(*) AS files, coalesce(sum(size), 0)::bigint AS bytes FROM (SELECT max(f.size) AS size"
        " FROM base_slack.conversations c JOIN base_slack.files f USING (account, team_id, conversation_id)"
        " WHERE {} GROUP BY f.account, f.file_id) x"
    )
    queries = {
        "other_public_channel_files": count.format(
            "c.is_im = 0 AND c.is_mpim = 0 AND c.is_private = 0"
            " AND f.user_id NOT IN (SELECT user_id FROM base_slack.account_identities)"
        )
    }
    if excluded:
        ids = ", ".join(_sql_text(c) for c in excluded)
        queries["held_out_private_channels"] = count.format(f"c.conversation_id IN ({ids})")
    return queries


def _sql_text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class Pdw:
    """The warehouse and the originals, through the host's own ``pdw`` login."""

    def __init__(self, *, binary: str, token: str = "", session: Any | None = None) -> None:
        self._binary = binary
        self._session = session or requests.Session()
        self._headers = {"User-Agent": "personal-data-warehouse-file-archive/1", "Accept-Encoding": "identity"}
        if token:
            # Only an authenticated request may have an object over the app's cap.
            self._headers["Authorization"] = f"Bearer pdw-file-archive:{token}"

    def _run(self, args: list[str], body: str) -> str:
        done = subprocess.run([self._binary, *args], input=body, capture_output=True, text=True, timeout=300)
        if done.returncode != 0:
            raise ArchiveError(f"pdw {args[0]} failed: {(done.stderr or done.stdout)[-300:].strip()}")
        return done.stdout

    def sql(self, statement: str) -> list[dict[str, Any]]:
        out = self._run(["sql", "--output", "json"], statement)
        rows = json.loads(out) or []
        if len(rows) >= SQL_ROW_CAP:
            raise ArchiveError("a listing reached the SQL row cap and is incomplete")
        return rows

    def excessive_download_flags(self, since: float) -> int:
        """Slack's own flags on the archive owner's user after ``since``."""
        users = ", ".join(_sql_text(row["user_id"]) for row in self.sql("SELECT user_id FROM base_slack.account_identities"))
        if not users:
            raise ArchiveError("no Slack identity to check the audit log for")
        statement = (
            "SELECT count(*) AS flags FROM base_slack.audit_logs WHERE action = 'anomaly'"
            f" AND date_create > to_timestamp({int(since)})"
            " AND details->>'reason' LIKE '%excessive_downloads%'"
            f" AND (actor->'user'->>'id' IN ({users}) OR entity->'user'->>'id' IN ({users}))"
        )
        out = self._run(
            ["call", "hack_club_data_warehouse__query", "--output", "text", "--data", "@-"],
            json.dumps({"sql": statement, "format": "json"}),
        )
        for line in out.splitlines():
            if line.startswith("{"):
                return int(json.loads(line)["flags"])
        raise ArchiveError("the Slack audit log gave no answer")

    def describe(self, row: Mapping[str, Any]) -> dict[str, Any]:
        ref = {"storage_file_id": row["file_id"]}
        if row["source"] == DRIVE:
            ref |= {"storage_backend": "google_drive_source", "account": row["account"]}
        done = subprocess.run(
            [self._binary, "call", "get_object", "--output", "json", "--data", "@-"],
            input=json.dumps(ref), capture_output=True, text=True, timeout=300,
        )  # fmt: skip
        try:
            meta = json.loads(done.stdout)
        except ValueError:
            raise TryLater("get_object gave no answer") from None
        error = str(meta.get("error") or "")
        if _RATE_LIMITED.search(error):
            raise RateLimited
        if blocked := re.search(r"blocked:[a-z_]+", error):
            raise Unfetchable(blocked.group(0))
        if error:
            raise TryLater("get_object failed")
        if not meta.get("exists"):
            raise Unfetchable("deleted at the source")
        return meta

    def download(self, url: str, spool: Path) -> tuple[int, str, str]:
        """Stream url to spool. Returns its size, SHA-256 and MD5."""
        try:
            with self._session.get(url, headers=self._headers, stream=True, timeout=(30, 300), allow_redirects=False) as resp:
                _raise_for_download(resp)
                size, sha, md5 = 0, hashlib.sha256(), hashlib.md5(usedforsecurity=False)
                with spool.open("wb") as out:
                    for chunk in resp.iter_content(CHUNK):
                        out.write(chunk)
                        sha.update(chunk)
                        md5.update(chunk)
                        size += len(chunk)
                declared = resp.headers.get("Content-Length")
        except requests.RequestException as exc:
            raise TryLater(f"download broke off ({type(exc).__name__})") from None
        if declared is not None and int(declared) != size:
            raise TryLater("download was shorter than declared")
        return size, sha.hexdigest(), md5.hexdigest()


def _raise_for_download(resp: Any) -> None:
    status = int(resp.status_code)
    if status == 200:
        return
    if status == 429:
        raise RateLimited
    if status == 404:
        raise Unfetchable("deleted at the source")
    if status == 413:
        raise NeedsNewerApp("larger than the app serves")
    if status == 403 and "blocked:redirect" in resp.text:
        # The app would not follow Slack's redirect: about that address, not the file.
        raise TryLater("Slack redirected the download")
    if status == 403 and (blocked := re.search(r"blocked:[a-z_]+", resp.text)):
        raise Unfetchable(blocked.group(0))
    if status == 502 and "web page" in resp.text:
        raise TryLater("the provider returned a web page instead of the file")
    raise TryLater(f"the app answered HTTP {status}")


# --- local state --------------------------------------------------------------

_SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
  source TEXT, account TEXT, file_id TEXT, version TEXT,
  grp TEXT, grp_rank INTEGER, name TEXT, mime_type TEXT, size INTEGER, md5 TEXT, changed_at REAL,
  is_new INTEGER, first_seen REAL, last_listed REAL, due REAL,
  status TEXT DEFAULT 'pending', reason TEXT DEFAULT '', attempts INTEGER DEFAULT 0,
  sha256 TEXT DEFAULT '', stored_size INTEGER DEFAULT 0, stored_at REAL DEFAULT 0, seconds REAL DEFAULT 0,
  path TEXT DEFAULT '',
  PRIMARY KEY (source, account, file_id, version)
);
CREATE INDEX IF NOT EXISTS files_pending ON files (source, status, due);
CREATE TABLE IF NOT EXISTS downloads (source TEXT, at REAL);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
"""


class State:
    """What is known, stored and refused. Rebuilt from the sidecars if lost."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = sqlite3.connect(path, isolation_level=None)
        path.chmod(0o600)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(_SCHEMA)

    def get(self, key: str, default: Any = None) -> Any:
        row = self.db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return default if row is None else json.loads(row["value"])

    def set(self, key: str, value: Any) -> None:
        self.db.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (key, json.dumps(value)))

    def rows(self, sql: str, *args: Any) -> list[sqlite3.Row]:
        return self.db.execute(sql, args).fetchall()

    def update(self, row: Mapping[str, Any], **values: Any) -> None:
        self.db.execute(
            f"UPDATE files SET {', '.join(f'{name} = ?' for name in values)}"
            " WHERE source = ? AND account = ? AND file_id = ? AND version = ?",
            (*values.values(), row["source"], row["account"], row["file_id"], row["version"]),
        )

    def list_file(self, item: Mapping[str, Any], *, group: str, now: float, started_at: float) -> None:
        source = DRIVE if group == DRIVE else SLACK
        version = str(item.get("md5") or item["changed_at"]) if source == DRIVE else ""
        key = (source, item["account"], item["file_id"])
        due, status, reason = now, "pending", ""
        if source == SLACK and not item["hosted"]:
            status, reason = "failed", "not hosted by Slack (no Slack download address)"
        elif item["mime_type"].startswith("application/vnd.google-apps.") and item["mime_type"] not in EXPORTABLE_NATIVE:
            status, reason = "failed", _native_reason(item["mime_type"])
        else:
            # A file being edited gets at most one new version a day, its newest.
            self.db.execute(
                "DELETE FROM files WHERE source = ? AND account = ? AND file_id = ? AND version <> ? AND status = 'pending'",
                (*key, version),
            )
            last = self.db.execute(
                "SELECT max(stored_at) FROM files WHERE source = ? AND account = ? AND file_id = ?", key
            ).fetchone()[0]
            due = max(now, (last or 0) + DAY)
        # Within one listing the groups run in copy order, so the first one keeps the file.
        self.db.execute(
            "INSERT INTO files (source, account, file_id, version, grp, grp_rank, name, mime_type, size, md5, changed_at,"
            " is_new, first_seen, last_listed, due, status, reason) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT DO UPDATE SET last_listed = excluded.last_listed,"
            " grp = CASE WHEN excluded.grp_rank < grp_rank THEN excluded.grp ELSE grp END,"
            " grp_rank = min(grp_rank, excluded.grp_rank),"
            # The listing's own reason is kept current; how a download failed is not its to say.
            " reason = CASE WHEN status = 'failed' AND excluded.status = 'failed' THEN excluded.reason ELSE reason END",
            (
                *key, version, group, GROUPS.index(group), item["name"], item["mime_type"], int(item["size"] or 0),
                str(item.get("md5") or ""), float(item["changed_at"] or 0), int(float(item["changed_at"] or 0) >= started_at),
                now, now, due, status, reason,
            ),
        )  # fmt: skip

    def next_file(self, source: str, now: float, *, new_only: bool = False) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT * FROM files WHERE source = ? AND status = 'pending' AND due <= ? AND last_listed >= ?"
            + (" AND is_new = 1" if new_only else "")
            + " ORDER BY is_new DESC, grp_rank, changed_at DESC LIMIT 1",
            (source, now, self.get("full_listing_at", 0)),
        ).fetchone()

    def downloads_since(self, source: str, since: float) -> int:
        return self.db.execute("SELECT count(*) FROM downloads WHERE source = ? AND at > ?", (source, since)).fetchone()[0]

    def last_download(self, source: str) -> float:
        return self.db.execute("SELECT max(at) FROM downloads WHERE source = ?", (source,)).fetchone()[0] or 0.0


def _native_reason(mime_type: str) -> str:
    if kind := NATIVE_PDW_DOES_NOT_EXPORT.get(mime_type):
        return f"{kind}: Google can export it, PDW does not (it exports Docs, Sheets and Slides)"
    if mime_type == "application/vnd.google-apps.shortcut":
        return "Drive shortcut: it points at another file and has no content of its own"
    return "Google-native type with no export in Google's documentation"


def archive_path(row: Mapping[str, Any], sha256: str) -> str:
    for part in (row["account"], row["file_id"]):
        if not _SAFE_NAME.match(part):
            raise Unfetchable("the source id is not safe as a file name")
    return f"objects/{row['source']}/{row['account']}/{row['file_id'][-2:]}/{row['file_id']}/{sha256}"


# --- the job ------------------------------------------------------------------


class Archive:
    def __init__(
        self,
        settings: Settings,
        *,
        state: State,
        nas: Nas,
        pdw: Any,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self.state = state
        self.nas = nas
        self.pdw = pdw
        self._now = clock
        self._sleep = sleep
        if state.get("started_at") is None:
            state.set("started_at", clock())
            state.set("slack_flags_since", clock())

    # listing

    def refresh(self) -> None:
        """List what should be archived: everything once a day, new files between."""
        now = self._now()
        full = now - self.state.get("full_listing_at", 0) >= FULL_LISTING_SECONDS
        if not full and now - self.state.get("listing_at", 0) < INCREMENTAL_LISTING_SECONDS:
            return
        self._recover()
        since = None if full else now - INCREMENTAL_LOOKBACK_SECONDS
        listed = {group: self.pdw.sql(slack_listing_sql(group, self.settings.excluded_channels, since)) for group in SLACK_GROUPS}
        listed[DRIVE] = self.pdw.sql(drive_listing_sql(since))
        if full and not all(listed.values()):
            raise ArchiveError("a full listing came back empty for " + ", ".join(g for g, rows in listed.items() if not rows))
        started_at = self.state.get("started_at")
        self.state.db.execute("BEGIN")
        for group, rows in listed.items():
            for item in rows:
                self.state.list_file(item, group=group, now=now, started_at=started_at)
        if full:
            # Files listed before but not now (deleted, trashed, held out) stop being due.
            self.state.set("full_listing_at", now)
        self.state.set("listing_at", now)
        self.state.db.execute("COMMIT")
        if full:
            self.state.set(
                "excluded",
                {name: self.pdw.sql(sql)[0] for name, sql in excluded_counts_sql(self.settings.excluded_channels).items()},
            )

    def _recover(self) -> None:
        """After losing the local state, learn what is stored from the archive."""
        if self.state.get("recovered"):
            return
        for record in self.nas.sidecars():
            self.state.db.execute(
                "INSERT OR IGNORE INTO files (source, account, file_id, version, grp, grp_rank, name, mime_type, size, md5,"
                " changed_at, is_new, first_seen, last_listed, due, status, sha256, stored_size, stored_at, path)"
                " VALUES (:source, :account, :source_id, :version, :group, :rank, :name, :mime_type, :size, '',"
                " :changed_at, 0, :archived_at, 0, 0, 'stored', :sha256, :size, :archived_at, :path)",
                {**record, "rank": GROUPS.index(record["group"])},
            )
        self.state.set("recovered", True)

    # one file

    def archive_file(self, row: Mapping[str, Any]) -> str:
        """Copy one file and record how it went. Returns its new status."""
        now = self._now()
        try:
            values = self._transfer(row)
        except Unfetchable as exc:
            self._note_result(row, failed=False)
            values = {"status": "failed", "reason": str(exc)}
        except NeedsNewerApp as exc:
            values = {"reason": str(exc), "due": now + DAY}
        except RateLimited:
            pause = RATE_LIMIT_PAUSE[row["source"]]
            self.state.set(f"{row['source']}_paused_until", now + pause)
            values = {"reason": "the provider rate limited the download", "due": now + pause}
        except TryLater as exc:
            attempts = row["attempts"] + 1
            values = {"attempts": attempts, "reason": str(exc), "due": now + 3600 * 4**attempts}
            if attempts >= MAX_ATTEMPTS:
                values |= {"status": "failed", "reason": f"gave up after {attempts} tries: {exc}"}
            self._note_result(row, failed=True)
        else:
            self._note_result(row, failed=False)
        self.state.update(row, **values)
        return values.get("status", "pending")

    def _note_result(self, row: Mapping[str, Any], *, failed: bool) -> None:
        """Pause a source after several unexplained failures in a row."""
        source = row["source"]
        if failed and source == SLACK and row["mime_type"] in SPECIAL_ON_SLACK:
            return
        streak = self.state.get(f"{source}_failure_streak", 0) + 1 if failed else 0
        if streak >= FAILURE_BREAKER:
            self.state.set(f"{source}_paused_until", self._now() + RATE_LIMIT_PAUSE[source])
            streak = 0
        self.state.set(f"{source}_failure_streak", streak)

    def _transfer(self, row: Mapping[str, Any]) -> dict[str, Any]:
        meta = self.pdw.describe(row)
        native = row["mime_type"] in EXPORTABLE_NATIVE
        expected = 0 if native else int(meta.get("size_bytes") or 0)
        spool_dir = self.settings.state_dir / "spool"
        spool_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        if shutil.disk_usage(spool_dir).free < expected + SPOOL_HEADROOM_BYTES:
            raise ArchiveError("this host has too little free disk to spool the next file")
        spool = spool_dir / "current"
        try:
            self.state.db.execute("INSERT INTO downloads VALUES (?, ?)", (row["source"], self._now()))
            started = time.monotonic()
            size, sha256, md5 = self.pdw.download(meta["download_url"], spool)
            seconds = time.monotonic() - started
            if expected and size != expected:
                raise TryLater("the size differs from the source's")
            if row["md5"] and not native and md5 != row["md5"]:
                raise TryLater("the checksum differs from Drive's (changed since it was listed?)")
            path = archive_path(row, sha256)
            self.nas.put(path, spool, size=size, sha256=sha256)
        finally:
            spool.unlink(missing_ok=True)
        archived_at = self._now()
        record = {
            "source": row["source"], "account": row["account"], "source_id": row["file_id"], "version": row["version"],
            "group": row["grp"], "name": meta.get("filename") or row["name"], "mime_type": row["mime_type"],
            "stored_mime_type": meta.get("content_type") or row["mime_type"], "size": size, "sha256": sha256,
            "changed_at": row["changed_at"], "archived_at": archived_at, "path": path,
        }  # fmt: skip
        self.nas.put_sidecar(f"{path}.json", record)
        return {
            "status": "stored", "reason": "", "sha256": sha256, "stored_size": size,
            "stored_at": archived_at, "seconds": seconds, "path": path,
        }  # fmt: skip

    # Slack's limits

    def check_slack_flags(self) -> None:
        """Stop Slack for good, until an operator looks, if Slack flagged us."""
        now = self._now()
        if now - self.state.get("slack_flags_checked_at", 0) < AUDIT_CHECK_SECONDS:
            return
        flags = self.pdw.excessive_download_flags(self.state.get("slack_flags_since"))
        self.state.set("slack_flags_checked_at", now)
        if flags:
            self.state.set("slack_halted", f"Slack logged {flags} new excessive_downloads flag(s)")

    def resume_slack(self) -> None:
        self.state.set("slack_flags_since", self._now())
        self.state.set("slack_flags_checked_at", 0)
        self.state.set("slack_halted", "")
        self.state.set("slack_paused_until", 0)

    def slack_allowed(self) -> bool:
        now = self._now()
        return (
            not self.state.get("slack_halted")
            and now >= self.state.get("slack_paused_until", 0)
            and now - self.state.get("slack_flags_checked_at", 0) < 2 * AUDIT_CHECK_SECONDS
            and self.state.downloads_since(SLACK, now - DAY) < self.settings.slack_daily_limit
        )

    def slack_slot_open(self) -> bool:
        spacing = DAY / self.settings.slack_daily_limit
        return self.slack_allowed() and self._now() - self.state.last_download(SLACK) >= spacing

    # runs

    def run(self, window_seconds: float) -> list[str]:
        """Work for one window. Returns what is wrong, for the health row."""
        problems: list[str] = []
        deadline = self._now() + window_seconds
        for step in (self.refresh, self.check_slack_flags):
            try:
                step()
            except (ArchiveError, subprocess.TimeoutExpired) as exc:
                problems.append(f"{step.__name__}: {exc}")
        try:
            while self._now() < deadline:
                row = self._next()
                if row is None:
                    self._sleep(min(15.0, max(0.1, deadline - self._now())))
                elif self.nas.has_room():
                    self.archive_file(row)
                else:
                    problems.append("paused: the archive volume is below its free-space floor")
                    break
            self._write_status()
        except (ArchiveError, subprocess.TimeoutExpired) as exc:
            problems.append(str(exc))
        return problems + self.problems()

    def _next(self) -> sqlite3.Row | None:
        now = self._now()
        drive = self.state.next_file(DRIVE, now) if now >= self.state.get(f"{DRIVE}_paused_until", 0) else None
        if self.slack_slot_open():
            # Drive's backlog goes before Slack's; a new Slack file waits for neither.
            slack = self.state.next_file(SLACK, now, new_only=drive is not None)
            if slack is not None:
                return slack
        return drive

    def problems(self) -> list[str]:
        now = self._now()
        out = []
        if halted := self.state.get("slack_halted"):
            out.append(f"Slack downloads halted: {halted}; run resume-slack after a decision")
        for source in (SLACK, DRIVE):
            if self.state.get(f"{source}_paused_until", 0) > now:
                out.append(f"{source} downloads paused after a rate limit or repeated failures")
        full_at = self.state.get("full_listing_at", 0)
        if now - full_at > 2 * FULL_LISTING_SECONDS:
            out.append("no full listing in two days")
        damaged = self.state.rows("SELECT count(*) AS n FROM files WHERE reason = ?", DAMAGED)[0]["n"]
        if damaged:
            out.append(f"{damaged} archived file(s) no longer match their hash")
        waiting = self.state.rows(
            "SELECT count(*) AS n FROM files WHERE status = 'pending' AND is_new = 1 AND attempts = 0"
            " AND last_listed >= ? AND due < ?",
            full_at, now - BEHIND_SECONDS,
        )[0]["n"]  # fmt: skip
        if waiting:
            out.append(f"behind: {waiting} new file(s) waiting over two days")
        overdue = self.state.rows(
            "SELECT count(*) AS n, min(due) AS oldest FROM files WHERE status = 'pending' AND due <= ? AND last_listed >= ?",
            now, full_at,
        )[0]  # fmt: skip
        last_stored = self.state.rows("SELECT max(stored_at) AS at FROM files")[0]["at"] or 0
        if overdue["n"] and now - max(last_stored, overdue["oldest"]) > DAY:
            out.append(f"nothing stored in a day with {overdue['n']} file(s) due")
        return out

    def status(self) -> dict[str, Any]:
        full_at = self.state.get("full_listing_at", 0)
        groups: dict[str, dict[str, Any]] = {group: {} for group in GROUPS}
        for row in self.state.rows(
            "SELECT grp, status, count(*) AS files, sum(CASE WHEN status = 'stored' THEN stored_size ELSE size END) AS bytes"
            " FROM files WHERE status <> 'pending' OR last_listed >= ? GROUP BY 1, 2",
            full_at,
        ):
            groups[row["grp"]][row["status"]] = {"files": row["files"], "bytes": row["bytes"]}
        reasons = self.state.rows(
            "SELECT grp, reason, count(*) AS files FROM files WHERE reason <> '' AND status <> 'stored' GROUP BY 1, 2 ORDER BY 1, 3 DESC"
        )
        excluded = dict(self.state.get("excluded", {}))
        notes = {
            "other_public_channel_files": "excluded by design",
            "held_out_private_channels": "excluded, waiting for Zach",
        }
        pending = any("pending" in counts for counts in groups.values())
        return {
            "written_at": self._now(),
            "complete": bool(full_at) and not pending and not self.settings.excluded_channels,
            "groups": groups,
            "not_stored_reasons": [dict(row) for row in reasons],
            "excluded": {name: {**counts, "why": notes[name]} for name, counts in excluded.items()},
            "slack_downloads_24h": self.state.downloads_since(SLACK, self._now() - DAY),
            "slack_daily_limit": self.settings.slack_daily_limit,
            "problems": self.problems(),
        }

    def _write_status(self, *, force: bool = False) -> None:
        now = self._now()
        if not force and now - self.state.get("status_written_at", 0) < STATUS_SECONDS:
            return
        failed = self.state.rows(
            "SELECT source, account, file_id AS source_id, version, grp AS 'group', reason, attempts, status"
            " FROM files WHERE reason <> '' AND status <> 'stored' ORDER BY 1, 2, 3"
        )
        self.nas.write_status("not-stored.jsonl", "".join(json.dumps(dict(row)) + "\n" for row in failed).encode())
        self.nas.write_status("status.json", (json.dumps(self.status(), indent=2) + "\n").encode())
        self.state.set("status_written_at", now)

    def sample(self, per_group: int, spacing: float, *, seed: int | None = None) -> dict[str, Any]:
        """Copy a few random files of every group, inside the same Slack budget."""
        self.refresh()
        self.check_slack_flags()
        chooser = random.Random(seed)
        report: dict[str, Any] = {}
        for group in GROUPS:
            eligible = self.state.rows(
                "SELECT * FROM files WHERE grp = ? AND status = 'pending' AND last_listed >= ? AND size <= ?"
                " ORDER BY source, account, file_id, version",
                group, self.state.get("full_listing_at", 0), APP_LINK_CAP_BYTES,
            )  # fmt: skip
            chosen = chooser.sample(eligible, min(per_group, len(eligible)))
            tally: dict[str, Any] = {"expected": len(chosen), "stored": 0, "not_stored": {}}
            started = time.monotonic()
            for row in chosen:
                if not self.nas.has_room():
                    raise ArchiveError("the archive volume is below its free-space floor")
                if group != DRIVE:
                    if not self.slack_allowed():
                        tally["stopped"] = "Slack downloads are not allowed now"
                        break
                    self._sleep(max(0.0, self.state.last_download(SLACK) + spacing - self._now()))
                if self.archive_file(row) == "stored":
                    tally["stored"] += 1
                else:
                    reason = self.state.rows(
                        "SELECT reason FROM files WHERE source = ? AND account = ? AND file_id = ? AND version = ?",
                        row["source"], row["account"], row["file_id"], row["version"],
                    )[0]["reason"]  # fmt: skip
                    tally["not_stored"][reason] = tally["not_stored"].get(reason, 0) + 1
            tally["wall_seconds"] = round(time.monotonic() - started, 1)
            totals = self.state.rows(
                "SELECT count(*) AS n, sum(stored_size) AS bytes, sum(seconds) AS seconds FROM files WHERE grp = ? AND status = 'stored'",
                group,
            )[0]
            if totals["n"]:
                tally |= {"stored_bytes": totals["bytes"], "download_seconds": round(totals["seconds"], 1)}
            report[group] = tally
        self._write_status(force=True)
        return report

    def verify(self) -> dict[str, int]:
        """Re-read every stored file on the NAS against what was recorded."""
        rows = self.state.rows("SELECT path, stored_size, sha256 FROM files WHERE status = 'stored'")
        bad = self.nas.verify((row["path"], row["stored_size"], row["sha256"]) for row in rows)
        return {"checked": len(rows), "wrong": len(bad)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="file_archive", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="archive for one window")
    run.add_argument("--window", type=float, default=300.0)
    sample = commands.add_parser("sample", help="copy a few files of every group")
    sample.add_argument("--per-group", type=int, default=20)
    sample.add_argument("--spacing", type=float, default=20.0, help="seconds between Slack downloads")
    commands.add_parser("status", help="print counts, reasons and problems")
    commands.add_parser("verify", help="re-hash every stored file on the archive host")
    commands.add_parser("resume-slack", help="clear a Slack halt or pause after a decision")
    args = parser.parse_args(argv)
    try:
        settings = Settings.from_env(os.environ)
        settings.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        with (settings.state_dir / "lock").open("w") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ArchiveError("another file archive process is running") from None
            archive = Archive(
                settings,
                state=State(settings.state_dir / "state.sqlite"),
                nas=Nas.over_ssh(settings),
                pdw=Pdw(binary=os.environ.get("PDW_BIN") or shutil.which("pdw") or "pdw", token=os.environ.get("PDW_SECRET_TOKEN", "")),
            )
            if args.command == "run":
                problems = archive.run(args.window)
                if problems:
                    raise ArchiveError("; ".join(problems))
            elif args.command == "sample":
                print(json.dumps(archive.sample(args.per_group, args.spacing), indent=2))
            elif args.command == "status":
                print(json.dumps(archive.status(), indent=2))
            elif args.command == "verify":
                result = archive.verify()
                print(json.dumps(result))
                return 1 if result["wrong"] else 0
            else:
                archive.resume_slack()
    except ArchiveError as exc:
        # One line, last: the wrapper's heartbeat carries it to the health page.
        print("error: " + " ".join(str(exc).split()), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
