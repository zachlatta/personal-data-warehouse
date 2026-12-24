"""Read each screen timelapse frame: was the device in use, and what was on it.

The screen timelapse (base_screen_timelapse.screenshots) is a whole-screen
image about once a minute per device and display, plus the accessibility tree
of the same moment when the capture loop could read one. Neither says in words
what was on the screen, and many frames show nothing at all: on 2026-10-24 the
iPhone had written 1,127 byte-identical black frames in five days, one a minute
while it lay asleep.

An agent reads every frame and decides two things: whether the device was in
use (screen_state active, locked or off), and what the screen showed (app,
window title, a summary and the main text). It reads the accessibility tree
first, because the tree carries exact text for free, and opens the screenshot
only when the tree does not say what is on screen. That call is the agent's:
on the 2026-10-24 samples a Mac tree named the query and the error in DataGrip,
while the phone's tree of an open Superhuman email held the buttons and the
sender but not one word of the email.

The tree is read from its inline copy (base_screen_timelapse.accessibility_trees
.content_text, written by the app at ingest); a tree stored before that column
existed is fetched once from the object store and its text written back, and
backfill_accessibility_tree_text does the same for every older tree.

Only the recent window is read (24 hours unless configured), newest first, so
a change to the prompt can be iterated on a day of frames before the history
is spent on it. Code fetches frames, pages candidates and records answers; a
byte-identical frame without a tree reuses the answer already given for those
bytes, because its input is the same. marts_screen_timelapse.active_screens
serves the frames an agent judged active.

All devices land in one raw table, so this reads it directly: there is no
second screen source for an intermediate layer to conform (contract C5's
registry says so in tests/test_repo_contracts.py).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
import gzip
import hashlib
from io import BytesIO
import json
from pathlib import Path
import tempfile
from typing import Any

from personal_data_warehouse.agent_runner import (
    DEFAULT_AGENT_INPUTS_DIR_NAME,
    AgentRunRequest,
    AgentRunResult,
    agent_run_event_rows,
    agent_run_row,
    agent_run_tool_call_rows,
    logged_output_is_masked,
)
from personal_data_warehouse.file_attachment_enrichment import (
    DEFAULT_AI_CLAIM_LEASE_SECONDS,
    normalized_model_image,
)

SCREEN_DESCRIPTION_PROMPT_VERSION = "screen-description-v1"
SCREEN_DESCRIPTION_TASK_TYPE = "screen_timelapse_description"
DEFAULT_SCREEN_DESCRIPTION_LOOKBACK = timedelta(hours=24)
DEFAULT_SCREEN_DESCRIPTION_MAX_ERROR_ATTEMPTS = 3
# Screens are dense with small text. The attachment pass's 1280 px makes a
# Retina Mac frame (3600x2338) unreadable; 2048 keeps body text legible.
SCREEN_IMAGE_MAX_EDGE = 2048
# MCP ImageContent preview: <= 1568 px long-edge JPEG so Claude/MCP clients
# render Mac HEIC and Pixel AVIF frames directly without server-side CGO decode.
# PNG/JPEG/GIF are resized in pure Go on the fly and WebP is inlined directly.
SCREEN_PREVIEW_MAX_EDGE = 1568
SCREEN_PREVIEW_MIME_TYPES = ("image/heic", "image/heif", "image/avif")
DEFAULT_PREVIEW_BACKFILL_LIMIT = 100
# Measured 2026-10-24: a Mac tree 21 KB, the Pixel's 19 KB, the iPhone's
# 133 KB. The caps only guard against a pathological tree: the inline copy
# stops where the app's does (8 MiB), and the agent reads at most 400k chars.
ACCESSIBILITY_TREE_TEXT_MAX_BYTES = 8 << 20
ACCESSIBILITY_TREE_MAX_CHARS = 400_000
DEFAULT_TREE_TEXT_BACKFILL_LIMIT = 500
SCREENSHOT_INPUT = "screenshot.jpg"
SCREEN_STATES = ("active", "locked", "off")
EVIDENCE_KINDS = ("accessibility_tree", "screenshot", "both")
STATUS_COMPLETED = "completed"
STATUS_ERROR = "error"


@dataclass(frozen=True)
class ScreenTimelapseEnrichmentSummary:
    frames_seen: int
    frames_described: int
    frames_reused: int
    frames_active: int
    frames_failed: int


def screen_description_claim_checksum(*, content_sha256: str, tree_sha256: str) -> str:
    """Stable claim key for one frame's paid agent inputs.

    A tree-less frame is keyed directly by the screenshot checksum so identical
    black/idle frames share one claim. When an accessibility tree is present,
    both hashes are folded together because secure/screen-off phone captures
    reuse identical black screenshot bytes across distinct active trees.
    """
    if not tree_sha256:
        return content_sha256
    return hashlib.sha256(f"{content_sha256}:{tree_sha256}".encode("utf-8")).hexdigest()


def load_screen_description_candidates(
    warehouse,
    *,
    prompt_version: str,
    since: datetime,
    limit: int | None,
    max_error_attempts: int = DEFAULT_SCREEN_DESCRIPTION_MAX_ERROR_ATTEMPTS,
    force_prompt_version: bool = False,
) -> list[dict[str, Any]]:
    """Frames captured or ingested since ``since`` with no completed reading, newest first.

    A completed reading stands: neither a re-encoded image nor a late-arriving
    accessibility tree re-pays for an already-described frame, and a new prompt
    version only applies to new frames unless ``force_prompt_version`` is set.
    A failed reading is retried until it has failed ``max_error_attempts`` times
    (0 retries forever).
    """
    error_sql = "d.status = 'error'"
    params: list[Any] = [prompt_version, since, since]
    if max_error_attempts > 0:
        error_sql += " AND d.attempts < %s"
        params.append(int(max_error_attempts))
    prior_completed_sql = ""
    if not force_prompt_version:
        prior_completed_sql = """
          AND NOT EXISTS (
              SELECT 1
              FROM @screen_timelapse_descriptions done
              WHERE done.device = s.device
                AND done.captured_at = s.captured_at
                AND done.display_index = s.display_index
                AND done.status = 'completed'
          )
        """
    limit_sql = ""
    if limit is not None and limit > 0:
        limit_sql = "LIMIT %s"
        params.append(int(limit))
    rows = warehouse._query_dicts(
        f"""
        SELECT
            s.device,
            s.captured_at,
            s.display_index,
            s.content_sha256,
            s.mime_type,
            s.source_filename,
            s.storage_backend,
            s.storage_key,
            s.storage_file_id,
            s.storage_url,
            COALESCE(t.content_sha256, '') AS tree_sha256,
            COALESCE(t.content_text, '') AS tree_content_text,
            COALESCE(t.mime_type, '') AS tree_mime_type,
            COALESCE(t.storage_backend, '') AS tree_storage_backend,
            COALESCE(t.storage_key, '') AS tree_storage_key,
            COALESCE(t.storage_file_id, '') AS tree_storage_file_id,
            COALESCE(t.storage_url, '') AS tree_storage_url,
            (
                SELECT count(*)
                FROM @screen_timelapse_screenshots o
                WHERE o.device = s.device AND o.captured_at = s.captured_at
            ) AS displays_at_moment,
            CASE WHEN d.status = 'error' THEN d.attempts ELSE 0 END AS prior_attempts
        FROM @screen_timelapse_screenshots s
        LEFT JOIN @screen_timelapse_accessibility_trees t
          ON t.device = s.device
         AND t.captured_at = s.captured_at
        LEFT JOIN @screen_timelapse_descriptions d
          ON d.device = s.device
         AND d.captured_at = s.captured_at
         AND d.display_index = s.display_index
         AND d.prompt_version = %s
        WHERE (s.captured_at >= %s OR s.ingested_at >= %s)
          AND s.storage_file_id <> ''
          AND (
              d.device IS NULL
              OR ({error_sql})
          )
          {prior_completed_sql}
        ORDER BY s.captured_at DESC, s.device, s.display_index
        {limit_sql}
        """,
        params,
    )
    return [dict(row) for row in rows]


def load_reusable_description(
    warehouse,
    *,
    content_sha256: str,
    prompt_version: str,
    accessibility_tree_sha256: str = "",
) -> dict[str, Any] | None:
    """A completed reading of the exact same screenshot + tree bytes, if one exists."""
    rows = warehouse._query_dicts(
        """
        SELECT *
        FROM @screen_timelapse_descriptions
        WHERE content_sha256 = %s
          AND prompt_version = %s
          AND accessibility_tree_sha256 = %s
          AND status = 'completed'
        ORDER BY created_at DESC
        LIMIT 1
        """,
        (content_sha256, prompt_version, accessibility_tree_sha256),
    )
    return dict(rows[0]) if rows else None


def accessibility_tree_text(content: bytes) -> str:
    """A stored tree's bytes as the text its inline copy holds.

    The Mac writes gzipped JSON, the iPhone plain JSON and the Pixel a gzipped
    uiautomator XML dump. The app decodes the same way at ingest
    (screenTimelapseTreeText): decompressed, at most 8 MiB, and with invalid
    UTF-8 and NUL (which Postgres text cannot hold) replaced.
    """
    if content[:2] == b"\x1f\x8b":
        with gzip.GzipFile(fileobj=BytesIO(content)) as reader:
            content = reader.read(ACCESSIBILITY_TREE_TEXT_MAX_BYTES)
    else:
        content = content[:ACCESSIBILITY_TREE_TEXT_MAX_BYTES]
    return content.decode("utf-8", errors="replace").replace("\x00", "\ufffd")


def backfill_accessibility_tree_text(warehouse, object_store, *, limit: int, logger) -> int:
    """Fill content_text for trees stored before the app wrote it inline.

    Newest first. The update is guarded by the tree's sha, so a tree the app
    replaced meanwhile keeps the text the app wrote. Returns trees filled.
    """
    rows = warehouse._query_dicts(
        """
        SELECT device, captured_at, content_sha256, storage_backend, storage_key, storage_file_id, storage_url
        FROM @screen_timelapse_accessibility_trees
        WHERE content_text = ''
          AND size_bytes > 0
          AND storage_file_id <> ''
        ORDER BY captured_at DESC
        LIMIT %s
        """,
        (int(limit),),
    )
    filled = 0
    for row in rows:
        try:
            text = accessibility_tree_text(object_store.get_object(_storage_ref(row, prefix="")))
        except Exception as exc:  # noqa: BLE001 - one unreadable tree must not stop the rest
            logger.warning("could not read accessibility tree %s/%s: %s", row["device"], row["captured_at"], exc)
            continue
        _write_tree_text(warehouse, row, text)
        filled += 1
    if rows:
        logger.info("accessibility tree text: filled %s of %s trees", filled, len(rows))
    return filled


def _write_tree_text(warehouse, row: Mapping[str, Any], text: str) -> None:
    warehouse._command(
        """
        UPDATE @screen_timelapse_accessibility_trees
        SET content_text = %s
        WHERE device = %s AND captured_at = %s AND content_sha256 = %s
        """,
        (text, row["device"], row["captured_at"], row["content_sha256"]),
    )


def accessibility_tree_input(text: str) -> tuple[str, str]:
    """The tree as one text file the agent can read, named for its format."""
    extension = "xml" if text.lstrip().startswith("<") else "json"
    if len(text) > ACCESSIBILITY_TREE_MAX_CHARS:
        remaining = len(text) - ACCESSIBILITY_TREE_MAX_CHARS
        text = text[:ACCESSIBILITY_TREE_MAX_CHARS] + f"\n[truncated: {remaining} more characters]"
    return f"accessibility_tree.{extension}", text


def screen_description_schema() -> dict[str, Any]:
    # Codex enforces strict structured outputs: every property is required.
    return {
        "type": "object",
        "additionalProperties": False,
        "required": [
            "screen_state",
            "evidence",
            "app",
            "window_title",
            "summary",
            "screen_text",
            "uncertainties",
        ],
        "properties": {
            "screen_state": {"type": "string", "enum": list(SCREEN_STATES)},
            "evidence": {"type": "string", "enum": list(EVIDENCE_KINDS)},
            "app": {"type": "string"},
            "window_title": {"type": "string"},
            "summary": {"type": "string"},
            "screen_text": {"type": "string"},
            "uncertainties": {"type": "array", "items": {"type": "string"}},
        },
    }


def screen_description_instructions(*, has_tree: bool) -> list[str]:
    if has_tree:
        source = [
            "Read the accessibility tree first. It lists the apps, windows and on-screen elements with "
            "their exact text. If it tells you which app is in front and what its main content is (the "
            "email, message, page, document, query or code being shown), answer from the tree alone and "
            "do not open the screenshot: evidence accessibility_tree.",
            "Open the screenshot when the tree does not tell you that: the main content is a web view, "
            "image, video, map, canvas or terminal the tree shows as an empty element; the tree holds only "
            "toolbar and navigation chrome; you cannot tell from it whether the screen was locked or off; "
            "or the tree covers several displays and you cannot tell which windows were on this one. Then "
            "evidence both.",
        ]
    else:
        source = [
            "There is no accessibility tree for this moment. Open the screenshot and answer from it: "
            "evidence screenshot.",
        ]
    return [
        "These are periodic whole-screen captures of Zach Latta's own devices, taken about once a minute "
        "while a device is on. Describe what the screen showed so he can later find what he was looking "
        "at or doing.",
        *source,
        "screen_state: active when the device was in use (an app, the home screen or the desktop is "
        "showing); locked for a lock screen, login window or screensaver, even with notifications on it; "
        "off for a black, blank or asleep display. A frame that is not active needs only a short summary; "
        "leave app, window_title and screen_text empty.",
        "app: the app in front on this display, by the name it shows (Mail, Slack, Google Chrome, "
        "Superhuman); '' if none. window_title: the front window's or page's title; '' if none.",
        "summary: one to three sentences on what is on the screen and what Zach appears to be doing. Name "
        "the specific thing (which conversation, email, page, document, file, query or video), not just "
        "the app.",
        "screen_text: the main readable content, verbatim, most important first: headings, message and "
        "email text, page text, URLs, file names, code. Skip menus and toolbar chrome. At most about 2,000 "
        "characters.",
        "uncertainties: short notes on anything you could not read or decide; [] if none.",
        "Describe only what the tree or the screenshot shows; do not infer from file names. Transcribe "
        "what is there plainly, whatever it is.",
    ]


def screen_description_prompt(candidate: Mapping[str, Any], *, tree_name: str | None) -> str:
    # Paths are relative to the agent's working directory, where inputs/ sits;
    # codex's view_image takes the string verbatim (see attachment_vision_prompt).
    captured_at = candidate.get("captured_at")
    payload: dict[str, Any] = {
        "task": "Say whether this device's screen was in use at this moment, and what was on it.",
        "frame": {
            "device": str(candidate.get("device", "")),
            "captured_at_utc": captured_at.astimezone(UTC).isoformat()
            if isinstance(captured_at, datetime)
            else str(captured_at or ""),
            "display_index": int(candidate.get("display_index") or 1),
            "displays_at_this_moment": int(candidate.get("displays_at_moment") or 1),
        },
        "screenshot": {
            "path": f"{DEFAULT_AGENT_INPUTS_DIR_NAME}/{SCREENSHOT_INPUT}",
            "how_to_view": (
                "Open this exact path with your image-viewing capability (codex: the view_image tool; "
                "claude: the Read tool). It is relative to your current working directory: pass it "
                "verbatim."
            ),
        },
        "instructions": screen_description_instructions(has_tree=tree_name is not None),
        "final_output_contract": {
            "format": "Return one JSON object and no prose.",
            "schema": screen_description_schema(),
        },
        "agent_runtime_notes": [
            "You are running as a one-off CLI agent inside an isolated Docker container.",
            "The final answer must be valid JSON matching final_output_contract.schema.",
        ],
    }
    if tree_name is not None:
        payload["accessibility_tree"] = {
            "path": f"{DEFAULT_AGENT_INPUTS_DIR_NAME}/{tree_name}",
            "how_to_read": "A text file; read it with the shell (cat, grep, jq or python).",
        }
    return json.dumps(payload, sort_keys=True)


def validate_screen_description(result: Mapping[str, Any]) -> list[str]:
    issues: list[str] = []
    if result.get("screen_state") not in SCREEN_STATES:
        issues.append(f"screen_state must be one of {', '.join(SCREEN_STATES)}")
    if result.get("evidence") not in EVIDENCE_KINDS:
        issues.append(f"evidence must be one of {', '.join(EVIDENCE_KINDS)}")
    for key in ("app", "window_title", "summary", "screen_text"):
        if not isinstance(result.get(key), str):
            issues.append(f"{key} must be a string")
    uncertainties = result.get("uncertainties")
    if not isinstance(uncertainties, Sequence) or isinstance(uncertainties, (str, bytes)):
        issues.append("uncertainties must be an array of strings")
    if not str(result.get("summary", "")).strip():
        issues.append("summary must not be empty")
    return issues


def moment_subject_prefix(device: str, captured_at: datetime) -> str:
    """What the subject_id of every run that reads this moment starts with."""
    return f"{device}/{captured_at.astimezone(UTC).isoformat()}/"


def _subject_id(candidate: Mapping[str, Any]) -> str:
    return f"{moment_subject_prefix(str(candidate['device']), candidate['captured_at'])}{candidate['display_index']}"


def _logged_output_is_cleared(raw_output: Any) -> bool:
    """True when a completed run's logged output was emptied (e.g. by a moment purge)."""
    if raw_output is None:
        return True
    if isinstance(raw_output, Mapping):
        return len(raw_output) == 0
    return str(raw_output).strip() in ("", "{}", "null")


class ScreenTimelapseEnrichmentRunner:
    def __init__(
        self,
        *,
        warehouse,
        agent,
        object_store,
        logger,
        provider: str,
        model: str = "",
        prompt_version: str = SCREEN_DESCRIPTION_PROMPT_VERSION,
        lookback: timedelta = DEFAULT_SCREEN_DESCRIPTION_LOOKBACK,
        max_error_attempts: int = DEFAULT_SCREEN_DESCRIPTION_MAX_ERROR_ATTEMPTS,
        force_prompt_version: bool = False,
        claim_lease_seconds: int = DEFAULT_AI_CLAIM_LEASE_SECONDS,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._warehouse = warehouse
        self._agent = agent
        self._object_store = object_store
        self._logger = logger
        self._provider = provider
        self._model = model
        self._prompt_version = prompt_version
        self._lookback = lookback
        self._max_error_attempts = max_error_attempts
        self._force_prompt_version = force_prompt_version
        self._claim_lease_seconds = claim_lease_seconds
        self._now = now or (lambda: datetime.now(tz=UTC))

    @property
    def enrichment_provider(self) -> str:
        return f"agent_{self._provider}"

    def sync(self, *, limit: int | None) -> ScreenTimelapseEnrichmentSummary:
        """Read up to ``limit`` frames with the agent; reused frames are free."""
        self._warehouse.ensure_screen_timelapse_tables()
        self._warehouse.ensure_agent_tables()
        # Reused frames cost no agent run, so page further than the run budget
        # (an asleep phone's backlog is one judgment and many copies).
        page = None if limit is None or limit <= 0 else limit * 20
        candidates = load_screen_description_candidates(
            self._warehouse,
            prompt_version=self._prompt_version,
            since=self._now() - self._lookback,
            limit=page,
            max_error_attempts=self._max_error_attempts,
            force_prompt_version=self._force_prompt_version,
        )
        answered: dict[tuple[str, str], dict[str, Any]] = {}
        agent_runs = described = reused = active = failed = 0
        seen = 0
        for candidate in candidates:
            candidate = self._refresh_missing_tree(candidate)
            reuse_key = (candidate["content_sha256"], candidate["tree_sha256"])
            prior = answered.get(reuse_key) or load_reusable_description(
                self._warehouse,
                content_sha256=candidate["content_sha256"],
                prompt_version=self._prompt_version,
                accessibility_tree_sha256=candidate["tree_sha256"],
            )
            if prior is None and limit is not None and limit > 0 and agent_runs >= limit:
                continue
            seen += 1
            if prior is not None:
                row = self._reused_row(candidate, prior)
                self._warehouse.insert_screen_timelapse_descriptions([row])
                reused += 1
            else:
                label = _subject_id(candidate)
                try:
                    self._logger.info("[%s] reading %s", agent_runs + 1, label)
                    row, paid = self._describe(candidate)
                except Exception as exc:  # noqa: BLE001 - recorded and retried
                    agent_runs += 1
                    failed += 1
                    self._record_failure(candidate, error=str(exc))
                    self._logger.warning("screen description failed for %s: %s", label, exc)
                    continue
                if paid:
                    agent_runs += 1
                if row is None:
                    continue
                if not paid:
                    reused += 1
                answered[reuse_key] = row
            described += 1
            if row["screen_state"] == "active":
                active += 1
        self._logger.info(
            "screen descriptions: saw %s frames, %s agent runs, described %s (%s reused, %s active), failed %s",
            seen,
            agent_runs,
            described,
            reused,
            active,
            failed,
        )
        return ScreenTimelapseEnrichmentSummary(
            frames_seen=seen,
            frames_described=described,
            frames_reused=reused,
            frames_active=active,
            frames_failed=failed,
        )

    def _refresh_missing_tree(self, candidate: Mapping[str, Any]) -> dict[str, Any]:
        """Re-check whether a tree arrived after the candidate batch snapshot."""
        row = dict(candidate)
        if row.get("tree_sha256"):
            return row
        trees = self._warehouse._query_dicts(
            """
            SELECT
                content_sha256 AS tree_sha256,
                content_text AS tree_content_text,
                mime_type AS tree_mime_type,
                storage_backend AS tree_storage_backend,
                storage_key AS tree_storage_key,
                storage_file_id AS tree_storage_file_id,
                storage_url AS tree_storage_url
            FROM @screen_timelapse_accessibility_trees
            WHERE device = %s
              AND captured_at = %s
            LIMIT 1
            """,
            (row["device"], row["captured_at"]),
        )
        if trees:
            row.update(trees[0])
        return row

    def _finalize_description(
        self,
        candidate: Mapping[str, Any],
        *,
        image: bytes,
        tree_name: str | None,
        output: dict[str, Any],
        agent_run_id: str,
        model: str,
    ) -> dict[str, Any] | None:
        issues = validate_screen_description(output)
        if issues:
            raise RuntimeError("agent output failed validation: " + "; ".join(issues[:5]))
        if tree_name is None:
            # There was nothing else to read.
            output["evidence"] = "screenshot"
        mime = str(candidate.get("mime_type") or "").strip().lower()
        preview = (
            _store_preview_jpeg(self._object_store, image)
            if output.get("screen_state") == "active" and mime in SCREEN_PREVIEW_MIME_TYPES
            else {}
        )
        row = self._row(
            candidate,
            status=STATUS_COMPLETED,
            output=output,
            agent_run_id=agent_run_id,
            model=model,
            preview=preview,
        )
        written = self._warehouse.insert_screen_timelapse_descriptions([row])
        if preview:
            drop_orphaned_preview(self._warehouse, self._object_store, preview)
        if written == 0:
            return None
        return row

    def _copy_stored_reading(self, candidate: Mapping[str, Any]) -> dict[str, Any] | None:
        """The full reading another worker stored since this frame was picked, if any.

        For a run whose log is masked: this frame's own reading (its tree may
        have landed late), or one of the same screenshot and tree bytes.
        """
        own = self._warehouse._query_dicts(
            """
            SELECT *
            FROM @screen_timelapse_descriptions
            WHERE device = %s
              AND captured_at = %s
              AND display_index = %s
              AND prompt_version = %s
              AND content_sha256 = %s
              AND status = 'completed'
            """,
            (
                candidate["device"],
                candidate["captured_at"],
                candidate["display_index"],
                self._prompt_version,
                candidate["content_sha256"],
            ),
        )
        if own:
            return dict(own[0])
        prior = load_reusable_description(
            self._warehouse,
            content_sha256=candidate["content_sha256"],
            prompt_version=self._prompt_version,
            accessibility_tree_sha256=candidate["tree_sha256"],
        )
        if prior is None:
            return None
        row = self._reused_row(candidate, prior)
        self._warehouse.insert_screen_timelapse_descriptions([row])
        return row

    def _recover_completed_run_record(
        self,
        candidate: Mapping[str, Any],
        *,
        completed_run: Mapping[str, Any] | None,
        image: bytes,
        tree_name: str | None,
    ) -> dict[str, Any] | None:
        if not completed_run:
            return None
        raw_output = completed_run.get("final_output_json") or ""
        if logged_output_is_masked(raw_output):
            return self._copy_stored_reading(candidate)
        try:
            output = json.loads(raw_output) if isinstance(raw_output, str) else dict(raw_output)
        except Exception:  # noqa: BLE001
            return None
        if not isinstance(output, dict) or validate_screen_description(output):
            return None
        return self._finalize_description(
            candidate,
            image=image,
            tree_name=tree_name,
            output=dict(output),
            agent_run_id=str(completed_run["run_id"]),
            model=str(completed_run.get("model") or self._model),
        )

    def _describe(self, candidate: Mapping[str, Any]) -> tuple[dict[str, Any] | None, bool]:
        image = normalized_model_image(
            self._object_store.get_object(_storage_ref(candidate, prefix="")),
            max_edge=SCREEN_IMAGE_MAX_EDGE,
        )
        input_files: dict[str, str | bytes] = {SCREENSHOT_INPUT: image}
        tree_name = None
        if candidate["tree_sha256"]:
            text = candidate.get("tree_content_text") or ""
            if not text:
                # Stored before the app wrote trees inline: read it once and
                # keep the text, as the backfill would.
                text = accessibility_tree_text(
                    self._object_store.get_object(_storage_ref(candidate, prefix="tree_"))
                )
                _write_tree_text(
                    self._warehouse,
                    {
                        "device": candidate["device"],
                        "captured_at": candidate["captured_at"],
                        "content_sha256": candidate["tree_sha256"],
                    },
                    text,
                )
            tree_name, tree_text = accessibility_tree_input(text)
            input_files[tree_name] = tree_text
        prompt = screen_description_prompt(candidate, tree_name=tree_name)
        request = AgentRunRequest(
            prompt=prompt,
            schema=screen_description_schema(),
            task_type=SCREEN_DESCRIPTION_TASK_TYPE,
            subject_id=_subject_id(candidate),
            prompt_version=self._prompt_version,
            provider=self._provider,
            model=self._model,
            input_files=input_files,
        )
        claim_checksum = screen_description_claim_checksum(
            content_sha256=str(candidate["content_sha256"]),
            tree_sha256=str(candidate.get("tree_sha256") or ""),
        )
        # Guard against a crash after a paid run followed by a late-arriving
        # accessibility tree (which changes claim_checksum for the same frame),
        # or a concurrent worker already holding a live claim for this frame.
        existing_subject_run = self._warehouse.load_completed_agent_run_for_subject(
            task_type=SCREEN_DESCRIPTION_TASK_TYPE,
            subject_id=request.subject_id,
            prompt_version=self._prompt_version,
        )
        if existing_subject_run is not None:
            recovered = self._recover_completed_run_record(
                candidate,
                completed_run=existing_subject_run,
                image=image,
                tree_name=tree_name,
            )
            if recovered is not None:
                self._logger.info(
                    "recovered completed screen description for frame %s (%s)",
                    request.subject_id,
                    existing_subject_run["run_id"],
                )
                return recovered, False
        if self._warehouse.has_active_ai_processing_claim_for_subject(
            task_type=SCREEN_DESCRIPTION_TASK_TYPE,
            prompt_version=self._prompt_version,
            subject_id=request.subject_id,
            now=self._now(),
            exclude_content_sha256=claim_checksum,
        ):
            self._logger.info(
                "skipping %s: another live claim exists for this frame",
                request.subject_id,
            )
            return None, False

        claim = partial(
            self._warehouse.claim_ai_processing,
            content_sha256=claim_checksum,
            task_type=SCREEN_DESCRIPTION_TASK_TYPE,
            prompt_version=self._prompt_version,
            run_id=request.run_id,
            subject_id=request.subject_id,
            claimed_at=self._now(),
            lease_seconds=self._claim_lease_seconds,
        )
        claim_result = claim()
        if not claim_result["acquired"]:
            existing = claim_result.get("claim") or {}
            if existing.get("status") == STATUS_COMPLETED and existing.get("run_id"):
                completed_run = self._warehouse.load_completed_agent_run(str(existing["run_id"]))
                recovered = self._recover_completed_run_record(
                    candidate,
                    completed_run=completed_run,
                    image=image,
                    tree_name=tree_name,
                )
                if recovered is not None:
                    self._logger.info(
                        "recovered completed screen description from claim %s (%s)",
                        claim_checksum[:12],
                        existing["run_id"],
                    )
                    return recovered, False
                if completed_run and (
                    logged_output_is_masked(completed_run["final_output_json"])
                    or _logged_output_is_cleared(completed_run["final_output_json"])
                ):
                    # The only copy of that answer is masked or was emptied by a
                    # purge: read the frame again.
                    claim_result = claim(reopen_completed_run_id=str(existing["run_id"]))
            if not claim_result["acquired"]:
                self._logger.info(
                    "skipping %s: active or completed claim exists (%s)",
                    request.subject_id,
                    existing.get("status") or "unknown",
                )
                return None, False

        if claim_result.get("prior_status") == "in_progress" and claim_result.get("prior_run_id"):
            recovered = self._recover_completed_run_record(
                candidate,
                completed_run=self._warehouse.load_completed_agent_run(str(claim_result["prior_run_id"])),
                image=image,
                tree_name=tree_name,
            )
            if recovered is not None:
                self._warehouse.complete_ai_processing_claim(
                    content_sha256=claim_checksum,
                    task_type=SCREEN_DESCRIPTION_TASK_TYPE,
                    prompt_version=self._prompt_version,
                    run_id=str(claim_result["prior_run_id"]),
                    completed_at=self._now(),
                )
                self._logger.info(
                    "recovered completed screen description from expired claim %s (%s)",
                    claim_checksum[:12],
                    claim_result["prior_run_id"],
                )
                return recovered, False

        # Re-check after acquiring the claim to close the race where another
        # worker completed the same frame under a different tree checksum.
        post_claim_run = self._warehouse.load_completed_agent_run_for_subject(
            task_type=SCREEN_DESCRIPTION_TASK_TYPE,
            subject_id=request.subject_id,
            prompt_version=self._prompt_version,
        )
        if post_claim_run is not None:
            recovered = self._recover_completed_run_record(
                candidate,
                completed_run=post_claim_run,
                image=image,
                tree_name=tree_name,
            )
            if recovered is not None:
                self._warehouse.complete_ai_processing_claim(
                    content_sha256=claim_checksum,
                    task_type=SCREEN_DESCRIPTION_TASK_TYPE,
                    prompt_version=self._prompt_version,
                    run_id=str(post_claim_run["run_id"]),
                    completed_at=self._now(),
                )
                return recovered, False

        try:
            result = self._agent.run(request)
            recorded_full = self._record_agent_result(result, candidate)
            if result.status != "completed":
                raise RuntimeError(result.error or f"agent run {result.run_id} failed")
            if recorded_full is False:
                # The frame was purged while this run was in flight; its run
                # log was stored empty, so release the claim rather than
                # leaving a completed claim pointing at `{}`.
                self._warehouse.release_ai_processing_claim(
                    content_sha256=claim_checksum,
                    task_type=SCREEN_DESCRIPTION_TASK_TYPE,
                    prompt_version=self._prompt_version,
                    run_id=request.run_id,
                )
                return None, False
            output = dict(result.final_output_json)
            issues = validate_screen_description(output)
            if issues:
                raise RuntimeError("agent output failed validation: " + "; ".join(issues[:5]))
            row = self._finalize_description(
                candidate,
                image=image,
                tree_name=tree_name,
                output=output,
                agent_run_id=result.run_id,
                model=result.model or self._model,
            )
            if row is None:
                # The frame was purged before the reading landed (and any
                # preview made meanwhile was dropped); release the claim so a
                # later identical frame is not blocked by an unbacked claim.
                self._warehouse.release_ai_processing_claim(
                    content_sha256=claim_checksum,
                    task_type=SCREEN_DESCRIPTION_TASK_TYPE,
                    prompt_version=self._prompt_version,
                    run_id=request.run_id,
                )
                return None, False
            # Completed only once the reading is stored: a completed claim with
            # a masked log and no reading is reopened, and paid for, at once.
            self._warehouse.complete_ai_processing_claim(
                content_sha256=claim_checksum,
                task_type=SCREEN_DESCRIPTION_TASK_TYPE,
                prompt_version=self._prompt_version,
                run_id=result.run_id,
                completed_at=result.completed_at,
            )
            return row, True
        except Exception as exc:
            self._warehouse.fail_ai_processing_claim(
                content_sha256=claim_checksum,
                task_type=SCREEN_DESCRIPTION_TASK_TYPE,
                prompt_version=self._prompt_version,
                run_id=request.run_id,
                error=str(exc),
                updated_at=self._now(),
            )
            raise

    def _reused_row(self, candidate: Mapping[str, Any], prior: Mapping[str, Any]) -> dict[str, Any]:
        output = {
            "screen_state": prior["screen_state"],
            "evidence": prior["evidence"],
            "app": prior["app"],
            "window_title": prior["window_title"],
            "summary": prior["summary"],
            "screen_text": prior["screen_text"],
            "uncertainties": json.loads(prior.get("uncertainties_json") or "[]"),
        }
        row = self._row(
            candidate,
            status=STATUS_COMPLETED,
            output=output,
            agent_run_id=str(prior.get("agent_run_id", "")),
            model=str(prior.get("model", "")),
            preview={
                "preview_storage_backend": str(prior.get("preview_storage_backend", "")),
                "preview_storage_key": str(prior.get("preview_storage_key", "")),
                "preview_storage_file_id": str(prior.get("preview_storage_file_id", "")),
            },
        )
        row["is_reused"] = 1
        row["attempts"] = 0
        return row

    def _record_failure(self, candidate: Mapping[str, Any], *, error: str) -> None:
        try:
            row = self._row(candidate, status=STATUS_ERROR, output={}, agent_run_id="", model=self._model)
            row["error"] = error[:2000]
            self._warehouse.insert_screen_timelapse_descriptions([row])
        except Exception as exc:  # noqa: BLE001 - the failure is already logged
            self._logger.warning("could not record screen description failure: %s", exc)

    def _row(
        self,
        candidate: Mapping[str, Any],
        *,
        status: str,
        output: Mapping[str, Any],
        agent_run_id: str,
        model: str,
        preview: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        created_at = self._now()
        preview = preview or {}
        return {
            "device": candidate["device"],
            "captured_at": candidate["captured_at"],
            "display_index": candidate["display_index"],
            "prompt_version": self._prompt_version,
            "content_sha256": candidate["content_sha256"],
            "accessibility_tree_sha256": candidate["tree_sha256"],
            "provider": self.enrichment_provider,
            "model": model,
            "status": status,
            "error": "",
            "attempts": int(candidate.get("prior_attempts") or 0) + 1,
            "screen_state": str(output.get("screen_state", "")),
            "evidence": str(output.get("evidence", "")),
            "app": str(output.get("app", "")),
            "window_title": str(output.get("window_title", "")),
            "summary": str(output.get("summary", "")),
            "screen_text": str(output.get("screen_text", "")),
            "uncertainties_json": json.dumps(list(output.get("uncertainties") or []), ensure_ascii=False),
            "is_reused": 0,
            "agent_run_id": agent_run_id,
            "raw_result_json": json.dumps(dict(output), ensure_ascii=False, sort_keys=True) if output else "",
            "preview_storage_backend": str(preview.get("preview_storage_backend", "")),
            "preview_storage_key": str(preview.get("preview_storage_key", "")),
            "preview_storage_file_id": str(preview.get("preview_storage_file_id", "")),
            "created_at": created_at,
            "sync_version": int(created_at.timestamp() * 1000),
        }

    def _record_agent_result(self, result: AgentRunResult, candidate: Mapping[str, Any]) -> bool:
        return self._warehouse.insert_screen_timelapse_agent_run(
            agent_run_row(result),
            events=agent_run_event_rows(result),
            tool_calls=agent_run_tool_call_rows(result),
            frame=candidate,
        )


def _store_preview_jpeg(object_store, image_bytes: bytes) -> dict[str, str]:
    """Store a <= 1568 px content-addressed JPEG preview for MCP inline viewing."""
    empty = {
        "preview_storage_backend": "",
        "preview_storage_key": "",
        "preview_storage_file_id": "",
    }
    if object_store is None or not hasattr(object_store, "put_file"):
        return empty
    preview_bytes = normalized_model_image(image_bytes, max_edge=SCREEN_PREVIEW_MAX_EDGE)
    preview_sha = hashlib.sha256(preview_bytes).hexdigest()
    object_key = f"screen_timelapse/previews/{preview_sha[:2]}/{preview_sha}.jpg"
    with tempfile.NamedTemporaryFile(suffix=".jpg") as tmp:
        tmp.write(preview_bytes)
        tmp.flush()
        stored = object_store.put_file(
            path=Path(tmp.name),
            object_key=object_key,
            content_sha256=preview_sha,
            content_type="image/jpeg",
            skip_existing_check=False,
        )
    return {
        "preview_storage_backend": str(stored.get("storage_backend") or ""),
        "preview_storage_key": str(stored.get("storage_key") or ""),
        "preview_storage_file_id": str(stored.get("storage_file_id") or ""),
    }


def count_screen_timelapse_previews_pending(warehouse) -> int:
    """Count distinct active HEIC/HEIF/AVIF frames still missing a JPEG preview."""
    rows = warehouse._query(
        """
        SELECT count(DISTINCT s.content_sha256)
        FROM @screen_timelapse_descriptions d
        JOIN @screen_timelapse_screenshots s
          ON s.device = d.device
         AND s.captured_at = d.captured_at
         AND s.display_index = d.display_index
        WHERE d.status = 'completed'
          AND d.screen_state = 'active'
          AND d.preview_storage_file_id = ''
          AND s.storage_file_id <> ''
          AND lower(s.mime_type) = ANY(%s)
        """,
        (list(SCREEN_PREVIEW_MIME_TYPES),),
    )
    return int(rows[0][0]) if rows else 0


def drop_orphaned_preview(warehouse, object_store, preview: Mapping[str, str]) -> bool:
    """Delete a preview no reading names: its frame was purged while it was made."""
    file_id = preview["preview_storage_file_id"]
    if not file_id or warehouse._query(
        "SELECT 1 FROM @screen_timelapse_descriptions WHERE preview_storage_file_id = %s LIMIT 1", (file_id,)
    ):
        return False
    object_store.delete_object(_storage_ref(preview, prefix="preview_") | {"storage_url": ""})
    return True


def backfill_screen_timelapse_previews(warehouse, object_store, *, limit: int, logger) -> int:
    """Write <= 1568 px JPEG previews for active HEIC/HEIF/AVIF frames lacking one.

    Zero LLM cost: fetches raw frame bytes once per distinct content_sha256,
    encodes a JPEG preview, uploads content-addressed, and updates every
    matching description row. PNG/JPEG/WebP/GIF frames do not need a stored
    preview because MCP get_object inlines/resizes them directly.
    """
    rows = warehouse._query_dicts(
        """
        SELECT DISTINCT ON (s.content_sha256)
            s.content_sha256,
            s.storage_backend,
            s.storage_key,
            s.storage_file_id,
            s.storage_url,
            s.captured_at
        FROM @screen_timelapse_descriptions d
        JOIN @screen_timelapse_screenshots s
          ON s.device = d.device
         AND s.captured_at = d.captured_at
         AND s.display_index = d.display_index
        WHERE d.status = 'completed'
          AND d.screen_state = 'active'
          AND d.preview_storage_file_id = ''
          AND s.storage_file_id <> ''
          AND lower(s.mime_type) = ANY(%s)
        ORDER BY s.content_sha256, s.captured_at DESC
        LIMIT %s
        """,
        (list(SCREEN_PREVIEW_MIME_TYPES), int(limit)),
    )
    filled = 0
    for row in rows:
        try:
            raw = object_store.get_object(_storage_ref(row, prefix=""))
            preview = _store_preview_jpeg(object_store, raw)
        except Exception as exc:  # noqa: BLE001 - one bad frame must not block the rest
            logger.warning("screen preview backfill failed for sha %s: %s", row["content_sha256"][:12], exc)
            continue
        if not preview["preview_storage_file_id"]:
            continue
        warehouse._command(
            """
            UPDATE @screen_timelapse_descriptions
            SET preview_storage_backend = %s,
                preview_storage_key = %s,
                preview_storage_file_id = %s
            WHERE content_sha256 = %s
              AND preview_storage_file_id = ''
            """,
            (
                preview["preview_storage_backend"],
                preview["preview_storage_key"],
                preview["preview_storage_file_id"],
                row["content_sha256"],
            ),
        )
        if not drop_orphaned_preview(warehouse, object_store, preview):
            filled += 1
    if rows:
        logger.info("screen previews: filled %s of %s distinct active frames", filled, len(rows))
    return filled


def _storage_ref(candidate: Mapping[str, Any], *, prefix: str) -> dict[str, str]:
    return {
        "storage_backend": str(candidate.get(f"{prefix}storage_backend", "")),
        "storage_key": str(candidate.get(f"{prefix}storage_key", "")),
        "storage_file_id": str(candidate.get(f"{prefix}storage_file_id", "")),
        "storage_url": str(candidate.get(f"{prefix}storage_url", "")),
    }
