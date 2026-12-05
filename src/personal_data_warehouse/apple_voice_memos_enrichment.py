from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from difflib import SequenceMatcher
import json
import re
from typing import Any, Protocol

from personal_data_warehouse.agent_runner import (
    AgentRunRequest,
    AgentRunResult,
    agent_run_event_rows,
    agent_run_row,
    agent_run_tool_call_rows,
    extract_tool_name,
    tool_call_payloads,
)
from personal_data_warehouse.apple_voice_memos_transcription import ASSEMBLYAI_KEYTERMS_PROMPT, voice_recording_source


DEFAULT_AGENT_ENRICHMENT_PROVIDER = "agent_codex"
AGENT_ENRICHMENT_PROMPT_VERSION = "apple-voice-memo-enrichment-agent-v13"
DEFAULT_ENRICHMENT_MAX_ERROR_ATTEMPTS = 5
LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL = "[LOCAL_TRANSCRIPT_ASSEMBLY]"
LOCAL_TRANSCRIPT_ASSEMBLY_MIN_SOURCE_CHARS = 12_000
PROMPT_TRANSCRIPT_WITH_SEGMENTS_MAX_CHARS = 8_000
# A bound, not a sample: the locally assembled transcript is built from these
# rows, so a recording with more segments than this would silently lose its
# tail. 2,000 is reachable once long utterances are stored sentence by sentence
# (the 5.7-hour 2026-10-03 benchmark is ~1,350).
TRANSCRIPT_SEGMENTS_READ_LIMIT = 20_000
# A diarized label that speaks this long is a participant the agent must account
# for in speaker_map, not an interjection.
SUBSTANTIAL_SPEAKER_LABEL_MS = 60_000
# A recording this long gets a sectioned summary that scales with its length:
# the 2026-10-03 stage-talks benchmark (5.7 hours, a dozen speakers) was
# summarized in 720 characters, which is no record of the day.
SECTIONED_SUMMARY_MIN_MINUTES = 20
SECTIONED_SUMMARY_CHARS_PER_MINUTE = 50
SECTIONED_SUMMARY_MAX_REQUIRED_CHARS = 6_000
PROMPT_TRANSCRIPT_WITHOUT_SEGMENTS_MAX_CHARS = 60_000
PROMPT_CONTACT_ALIAS_HINTS_LIMIT = 20
PROMPT_CONTACT_ALIAS_TERMS_LIMIT = 40
PROMPT_COMPETING_CONTACTS_LIMIT = 8
CONTACT_INTERACTION_WINDOW_DAYS = 180
PROMPT_EVENT_IDENTITY_TERMS_LIMIT = 8
PROMPT_EVENT_IDENTITY_FIRST_NAMES_LIMIT = 12
PROMPT_EVENT_IDENTITY_HINTS_LIMIT = 18
PROMPT_EVENT_IDENTITY_SOURCE_LIMIT = 6
# Slack hints come from timeline search: this many BM25 candidates, of which
# the ones naming the event and a person (newest first) become the hints.
SLACK_EVENT_IDENTITY_SEARCH_CANDIDATES = 50
PROMPT_EVENT_IDENTITY_CONTEXT_CHARS = 1600
PROMPT_EVENT_IDENTITY_SNIPPET_CHARS = 600


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_like_contains(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return _sql_string(f"%{escaped}%")


PROMPT_GMAIL_MENTIONS_PER_IDENTITY_HINT = 3
AGENT_USER_PROMPT_INPUT_FILE = "user_prompt.json"


@dataclass(frozen=True)
class VoiceMemosEnrichmentSummary:
    recordings_seen: int
    recordings_enriched: int
    recordings_failed: int


class AgentRunClient(Protocol):
    def run_with_pdw(self, request: AgentRunRequest, **kwargs) -> AgentRunResult:
        ...


class ContainerAgentStructuredClient:
    def __init__(
        self,
        *,
        agent: AgentRunClient,
        provider: str,
        model: str,
        warehouse=None,
        logger=None,
    ) -> None:
        self._agent = agent
        self._provider = provider
        self._model = model
        self._warehouse = warehouse
        self._logger = logger

    @property
    def model(self) -> str:
        return self._model

    def create_agentic_structured(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        schema: Mapping[str, Any],
        tools: Sequence[Mapping[str, Any]],
        tool_executor: Callable[[str, Mapping[str, Any]], Mapping[str, Any]],
        max_tool_calls: int = 8,
        min_tool_calls: int = 0,
        require_tool_call: bool = False,
        result_validator: Callable[[Mapping[str, Any]], Sequence[str]] | None = None,
        input_files: Mapping[str, str] | None = None,
        logger=None,
        recording_id: str = "",
        prompt_version: str = "",
        task_type: str = "apple_voice_memo_enrichment",
    ) -> Mapping[str, Any]:
        prompt = container_agent_prompt(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            schema=schema,
            tools=tools,
            min_tool_calls=min_tool_calls,
            max_tool_calls=max_tool_calls,
            require_tool_call=require_tool_call,
            input_files=input_files,
        )
        request = AgentRunRequest(
            prompt=prompt,
            schema=schema,
            task_type=task_type,
            subject_id=recording_id,
            prompt_version=prompt_version,
            provider=self._provider,
            model=self._model,
            input_files=dict(input_files or {}),
        )
        if self._warehouse is not None:
            result = self._agent.run_with_pdw(request)
        else:
            result = self._agent.run(request)
        self._record_agent_result(result)
        if result.status != "completed":
            raise RuntimeError(result.error or f"agent run {result.run_id} failed")
        required_cli_calls = max(min_tool_calls, 1 if require_tool_call else 0)
        actual_cli_calls = count_warehouse_cli_calls(result.events)
        if actual_cli_calls < required_cli_calls:
            raise RuntimeError(
                f"agent ran {actual_cli_calls} warehouse CLI calls; {required_cli_calls} required before final output"
            )

        output = dict(result.final_output_json)
        validation_issues = list(result_validator(output) if result_validator else [])
        if validation_issues:
            output["__validation_issues"] = validation_issues
            if logger or self._logger:
                (logger or self._logger).warning(
                    "Container agent final output for %s has validation issues: %s",
                    recording_id,
                    "; ".join(validation_issues[:5]),
                )
        return output

    def _record_agent_result(self, result) -> None:
        if self._warehouse is None:
            return
        self._warehouse.ensure_agent_tables()
        self._warehouse.insert_agent_runs([agent_run_row(result)])
        event_rows = agent_run_event_rows(result)
        if event_rows:
            self._warehouse.insert_agent_run_events(event_rows)
        tool_call_rows = agent_run_tool_call_rows(result)
        if tool_call_rows:
            self._warehouse.insert_agent_run_tool_calls(tool_call_rows)


class VoiceMemosEnrichmentRunner:
    def __init__(
        self,
        *,
        warehouse,
        client,
        logger,
        now: Callable[[], datetime] | None = None,
        provider: str = DEFAULT_AGENT_ENRICHMENT_PROVIDER,
        prompt_version: str = AGENT_ENRICHMENT_PROMPT_VERSION,
        force_prompt_version: bool = False,
        force_prompt_version_since: datetime | None = None,
        max_error_attempts: int = DEFAULT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
    ) -> None:
        self._warehouse = warehouse
        self._client = client
        self._logger = logger
        self._now = now or (lambda: datetime.now(tz=UTC))
        self._provider = provider
        self._prompt_version = prompt_version
        self._force_prompt_version = force_prompt_version
        self._force_prompt_version_since = force_prompt_version_since
        self._max_error_attempts = max_error_attempts

    def sync(self, *, limit: int | None) -> VoiceMemosEnrichmentSummary:
        self._warehouse.ensure_apple_voice_memos_tables()
        recordings = load_enrichment_candidates(
            self._warehouse,
            provider=self._provider,
            prompt_version=self._prompt_version,
            limit=limit,
            force_prompt_version=self._force_prompt_version,
            force_prompt_version_since=self._force_prompt_version_since,
            max_error_attempts=self._max_error_attempts,
        )
        enriched = 0
        failed = 0
        for index, recording in enumerate(recordings, start=1):
            recording_id = str(recording.get("recording_id", ""))
            try:
                self._logger.info("[%s/%s] enriching %s", index, len(recordings), recording_id)
                calendar_candidates = load_calendar_candidates(self._warehouse, recording)
                transcript_segments = load_transcript_segments(self._warehouse, recording)
                contact_alias_hints = load_contact_alias_hints(
                    self._warehouse,
                    recording=recording,
                    transcript_segments=transcript_segments,
                )
                event_identity_hints = load_event_identity_hints(
                    self._warehouse,
                    recording=recording,
                    calendar_candidates=calendar_candidates,
                    transcript_segments=transcript_segments,
                )
                prompt = enrichment_user_prompt(
                    input_file=AGENT_USER_PROMPT_INPUT_FILE,
                )
                task_input = enrichment_task_input(
                    recording=recording,
                    calendar_candidates=calendar_candidates,
                    transcript_segments=transcript_segments,
                    contact_alias_hints=contact_alias_hints,
                    event_identity_hints=event_identity_hints,
                )
                result = self._client.create_agentic_structured(
                    system_prompt=enrichment_system_prompt(),
                    user_prompt=prompt,
                    schema=enrichment_schema(),
                    tools=[],
                    tool_executor=lambda _name, _arguments: {},
                    min_tool_calls=3,
                    require_tool_call=True,
                    result_validator=lambda result, recording=recording, transcript_segments=transcript_segments: validate_enrichment_result(
                        recording=recording,
                        transcript_segments=transcript_segments,
                        result=result,
                    ),
                    input_files={AGENT_USER_PROMPT_INPUT_FILE: task_input},
                    logger=self._logger,
                    recording_id=recording_id,
                    prompt_version=self._prompt_version,
                )
                result = apply_segment_preserving_transcript_fallback(
                    recording=recording,
                    transcript_segments=transcript_segments,
                    result=result,
                )
                result = ensure_recording_level_fields(
                    recording=recording,
                    transcript_segments=transcript_segments,
                    result=result,
                )
                result = withhold_low_confidence_resolved_speaker_names(result)
                # An enrichment is current while created after its transcript, so
                # a run that started on the old segments of a recording that was
                # re-transcribed meanwhile would land after the new transcript and
                # read as done. Write nothing; the next run enriches the new one.
                consumed = str(recording.get("provider_transcript_id") or "")
                current = current_provider_transcript_id(self._warehouse, recording)
                if consumed and current != consumed:
                    self._logger.warning(
                        "[%s/%s] %s was re-transcribed during enrichment (%s -> %s); not writing the stale result",
                        index,
                        len(recordings),
                        recording_id,
                        consumed,
                        current,
                    )
                    continue
                self._warehouse.insert_apple_voice_memos_enrichments(
                    [
                        enrichment_row(
                            recording=recording,
                            result=result,
                            provider=self._provider,
                            model=self._client.model,
                            prompt_version=self._prompt_version,
                            status="completed",
                            error="",
                            created_at=self._now(),
                        )
                    ]
                )
                enriched += 1
            except Exception as exc:
                failed += 1
                self._warehouse.insert_apple_voice_memos_enrichments(
                    [
                        failed_enrichment_row(
                            recording=recording,
                            provider=self._provider,
                            model=self._client.model,
                            prompt_version=self._prompt_version,
                            error=str(exc),
                            created_at=self._now(),
                        )
                    ]
                )
                self._logger.warning("[%s/%s] failed %s: %s", index, len(recordings), recording_id, exc)
        return VoiceMemosEnrichmentSummary(
            recordings_seen=len(recordings),
            recordings_enriched=enriched,
            recordings_failed=failed,
        )


def load_enrichment_candidates(
    warehouse,
    *,
    provider: str,
    prompt_version: str,
    limit: int | None,
    force_prompt_version: bool = False,
    force_prompt_version_since: datetime | None = None,
    max_error_attempts: int = DEFAULT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
) -> list[dict[str, Any]]:
    filters = [
        # The transcript the mart serves, whichever provider made it: AssemblyAI
        # for audio, or a source's own transcript document for a recording
        # whose audio is gone (alice_transcript_document).
        "r.provider = f.transcript_provider",
        "r.status = 'completed'",
        "e.recording_id IS NULL",
    ]
    if max_error_attempts > 0:
        filters.append(f"COALESCE(a.error_attempts, 0) < {int(max_error_attempts)}")
    limit_sql = f"LIMIT {int(limit)}" if limit and limit > 0 else ""
    completed_prompt_filter = f"AND prompt_version = {_sql_string(prompt_version)}" if force_prompt_version else ""
    # A bounded backfill: an older prompt's enrichment no longer counts as done
    # for a recording made on or after the cutoff, so a prompt fix reaches
    # recent recordings without re-enriching the whole corpus.
    since_prompt_filter = ""
    if force_prompt_version_since is not None and not force_prompt_version:
        since_prompt_filter = (
            f"AND (e.prompt_version = {_sql_string(prompt_version)} OR "
            "COALESCE(f.recorded_at, f.ingested_at, TIMESTAMPTZ '1970-01-01 00:00:00+00') "
            f"< {_sql_string(force_prompt_version_since.isoformat())}::timestamptz)"
        )
    agent_run_provider = provider.removeprefix("agent_")
    error_attempts_join = ""
    if max_error_attempts > 0:
        # Only failures against the CURRENT transcript count: a re-transcription
        # is new input, and a lifetime count kept recordings that failed five
        # times in April (then succeeded) out of the queue after a repair.
        error_attempts_join = f"""
        LEFT JOIN LATERAL
        (
            SELECT count(*) AS error_attempts
            FROM
            (
                SELECT started_at AS failed_at
                FROM @agent_runs
                WHERE task_type = 'apple_voice_memo_enrichment'
                  AND provider = {_sql_string(agent_run_provider)}
                  AND status = 'error'
                  AND subject_id = f.recording_id
                UNION ALL
                SELECT created_at AS failed_at
                FROM @apple_voice_memos_enrichments
                WHERE provider = {_sql_string(provider)}
                  AND status = 'error'
                  AND recording_id = f.recording_id
            ) AS failures
            WHERE failures.failed_at >= r.completed_at
        ) AS a ON TRUE
        """
    # Reads the MART, not base_apple_voice_memos.files. Scanning the raw table
    # made enrichment structurally blind to every voice source but the first:
    # base_alice_voice_recordings was fully registered and still carried 0
    # summaries. The transcription-run and enrichment joins stay on the derived
    # tables because those are the authority on what has already been
    # attempted, and both now match on `source` as well -- a recording_id is
    # unique only inside its own source.
    rows = warehouse._query(
        f"""
        SELECT
            f.source,
            f.account,
            f.recording_id,
            r.content_sha256,
            COALESCE(f.recorded_at, f.ingested_at, TIMESTAMPTZ '1970-01-01 00:00:00+00') AS recorded_at,
            f.source_title,
            f.call_metadata_json,
            r.transcript_text,
            r.provider_transcript_id,
            r.provider AS transcript_provider
        FROM @marts_voice_memos_recordings AS f
        INNER JOIN @apple_voice_memos_transcription_runs AS r
            ON f.source = r.source
              AND f.account = r.account
              AND f.recording_id = r.recording_id
              AND f.content_sha256 = r.content_sha256
        LEFT JOIN
        (
            SELECT source, account, recording_id, content_sha256, prompt_version, created_at
            FROM @apple_voice_memos_enrichments
            WHERE provider = {_sql_string(provider)}
              {completed_prompt_filter}
              AND status = 'completed'
        ) AS e
            ON f.source = e.source
              AND f.account = e.account
              AND f.recording_id = e.recording_id
              AND e.content_sha256 = r.content_sha256
              -- An enrichment counts only for the transcript it consumed: a
              -- recording transcribed again after it was enriched (a better
              -- model, a wider speaker range) is enriched again.
              AND e.created_at >= r.completed_at
              {since_prompt_filter}
        {error_attempts_join}
        WHERE {" AND ".join(filters)}
        ORDER BY f.recorded_at DESC NULLS LAST
        {limit_sql}
        """
    )
    columns = (
        "source",
        "account",
        "recording_id",
        "content_sha256",
        "recorded_at",
        "title",
        "call_metadata_json",
        "transcript_text",
        "provider_transcript_id",
        "transcript_provider",
    )
    return [dict(zip(columns, row, strict=True)) for row in rows]


def recording_transcript_provider(recording: Mapping[str, Any]) -> str:
    """Which provider's run and segments the recording was enriched from."""
    return str(recording.get("transcript_provider") or "assemblyai")


def current_provider_transcript_id(warehouse, recording: Mapping[str, Any]) -> str:
    """The transcript the recording's segments now come from."""
    rows = warehouse._query(
        f"""
        SELECT provider_transcript_id
        FROM @apple_voice_memos_transcription_runs
        WHERE source = {_sql_string(voice_recording_source(recording))}
          AND account = {_sql_string(str(recording.get("account", "")))}
          AND recording_id = {_sql_string(str(recording.get("recording_id", "")))}
          AND provider = {_sql_string(recording_transcript_provider(recording))}
        """
    )
    return str(rows[0][0]) if rows else ""


def load_calendar_candidates(warehouse, recording: Mapping[str, Any]) -> list[dict[str, Any]]:
    # recorded_at is an absolute instant (the Voice Memos store's ZDATE since
    # 2026-10-16; it had been the filename's wall clock read as UTC, and this
    # search used to try both readings).
    recorded_at = recording["recorded_at"]
    if recorded_at.tzinfo is None:
        recorded_at = recorded_at.replace(tzinfo=UTC)
    anchor = _sql_string(recorded_at.astimezone(UTC).isoformat())
    rows = warehouse._query(
        f"""
        SELECT event_id, summary, start_at, end_at, location, attendees_json
        FROM @calendar_events
        WHERE start_at <= {anchor}::timestamptz + INTERVAL '3 hours'
          AND end_at >= {anchor}::timestamptz - INTERVAL '3 hours'
          AND is_deleted = 0
        ORDER BY ABS(EXTRACT(EPOCH FROM (start_at - {anchor}::timestamptz)))
        LIMIT 12
        """
    )
    candidates = []
    for event_id, summary, start_at, end_at, location, attendees_json in rows:
        attendee_details = parse_attendee_details(str(attendees_json or ""))
        identity_hints = load_attendee_identity_hints(warehouse, attendee_details)
        candidates.append(
            {
                "event_id": str(event_id),
                "summary": str(summary),
                "start_at": start_at.isoformat() if hasattr(start_at, "isoformat") else str(start_at),
                "end_at": end_at.isoformat() if hasattr(end_at, "isoformat") else str(end_at),
                "location": str(location),
                "attendees": attendee_summaries_from_details(attendee_details, identity_hints),
                "attendee_details": attendee_details,
                "identity_hints": identity_hints,
            }
        )
    return candidates


def load_transcript_segments(warehouse, recording: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = warehouse._query(
        f"""
        SELECT segment_index, speaker_label, start_ms, end_ms, confidence, text
        FROM @apple_voice_memos_transcript_segments
        WHERE source = {_sql_string(voice_recording_source(recording))}
          AND account = {_sql_string(str(recording.get("account", "")))}
          AND recording_id = {_sql_string(str(recording.get("recording_id", "")))}
          AND provider = {_sql_string(recording_transcript_provider(recording))}
        ORDER BY segment_index
        LIMIT {TRANSCRIPT_SEGMENTS_READ_LIMIT}
        """
    )
    return [
        {
            "segment_index": int(segment_index),
            "speaker_label": str(speaker_label),
            "start_ms": int(start_ms),
            "end_ms": int(end_ms),
            "confidence": float(confidence),
            "text": str(text),
        }
        for segment_index, speaker_label, start_ms, end_ms, confidence, text in rows
    ]


def load_contact_alias_hints(
    warehouse,
    *,
    recording: Mapping[str, Any],
    transcript_segments: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    terms = contact_alias_terms(recording=recording, transcript_segments=transcript_segments)
    if not terms:
        return []
    terms_sql = "VALUES " + ", ".join(f"({_sql_string(term.lower())}, {_sql_string(term)})" for term in terms)
    try:
        rows = warehouse._query(
            f"""
            WITH mention_terms(normalized_term, mention) AS (
                {terms_sql}
            ),
            nickname_matches AS (
                SELECT
                    mt.normalized_term,
                    mt.mention,
                    c.source,
                    c.account,
                    c.source_kind,
                    c.card_id,
                    c.display_name,
                    c.given_name,
                    c.family_name,
                    c.primary_email,
                    c.organization,
                    c.job_title,
                    c.nicknames,
                    c.source_updated_at
                FROM mention_terms mt
                INNER JOIN @clean_contacts c
                  ON EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(c.nicknames) AS nickname
                    WHERE lower(COALESCE(nickname->>'value', nickname->>'displayName', '')) = mt.normalized_term
                  )
                WHERE c.display_name != ''
                ORDER BY mt.mention, c.source_updated_at DESC, c.display_name
                LIMIT {PROMPT_CONTACT_ALIAS_HINTS_LIMIT}
            ),
            competing_given_name_contacts AS (
                SELECT
                    nm.normalized_term,
                    nm.display_name AS alias_display_name,
                    count(DISTINCT c2.normalized_display_name) AS other_given_name_match_count,
                    COALESCE(
                        jsonb_agg(
                            jsonb_build_object(
                                'canonical_name', c2.display_name,
                                'primary_email', c2.primary_email,
                                'emails', c2.emails,
                                'organization', c2.organization,
                                'job_title', c2.job_title
                            )
                            ORDER BY (c2.organization != '') DESC, c2.source_updated_at DESC, c2.display_name
                        ) FILTER (WHERE c2.display_name IS NOT NULL),
                        '[]'::jsonb
                    ) AS competing_contacts_json
                FROM (SELECT DISTINCT normalized_term, display_name FROM nickname_matches) nm
                LEFT JOIN (
                    SELECT
                        lower(given_name) AS normalized_given_name,
                        lower(display_name) AS normalized_display_name,
                        (array_agg(display_name ORDER BY (organization != '') DESC, source_updated_at DESC, display_name))[1] AS display_name,
                        COALESCE((array_agg(primary_email ORDER BY (organization != '') DESC, source_updated_at DESC, primary_email) FILTER (WHERE primary_email != ''))[1], '') AS primary_email,
                        COALESCE(jsonb_agg(DISTINCT lower(primary_email)) FILTER (WHERE primary_email != ''), '[]'::jsonb) AS emails,
                        COALESCE((array_agg(organization ORDER BY (organization != '') DESC, source_updated_at DESC))[1], '') AS organization,
                        COALESCE((array_agg(job_title ORDER BY (job_title != '') DESC, source_updated_at DESC))[1], '') AS job_title,
                        max(source_updated_at) AS source_updated_at
                    FROM @clean_contacts
                    WHERE display_name != '' AND given_name != ''
                    GROUP BY lower(given_name), lower(display_name)
                ) c2
                  ON c2.normalized_given_name = nm.normalized_term
                 AND c2.normalized_display_name != lower(nm.display_name)
                GROUP BY nm.normalized_term, nm.display_name
            )
            SELECT
                nm.mention,
                nm.source,
                nm.account,
                nm.source_kind,
                nm.card_id,
                nm.display_name,
                nm.given_name,
                nm.family_name,
                nm.primary_email,
                nm.organization,
                nm.job_title,
                nm.nicknames::text,
                COALESCE(cg.other_given_name_match_count, 0) AS other_given_name_match_count,
                COALESCE(cg.competing_contacts_json::text, '[]') AS competing_contacts_json
            FROM nickname_matches nm
            LEFT JOIN competing_given_name_contacts cg
              ON cg.normalized_term = nm.normalized_term
             AND cg.alias_display_name = nm.display_name
            """
        )
    except Exception:
        return []

    distinct_targets_by_mention: dict[str, set[str]] = {}
    candidate_emails_by_name: dict[str, set[str]] = {}
    parsed_rows: list[tuple[tuple[Any, ...], list[dict[str, Any]]]] = []
    for row in rows:
        mention_key = str(row[0]).strip().casefold()
        target_name = str(row[5]).strip()
        target_key = target_name.casefold()
        if mention_key and target_key:
            distinct_targets_by_mention.setdefault(mention_key, set()).add(target_key)
        if target_key:
            emails = candidate_emails_by_name.setdefault(target_key, set())
            primary_email = str(row[8] or "").strip().lower()
            if primary_email:
                emails.add(primary_email)
        competing_contacts = competing_contacts_from_json(str(row[13] or "[]"))
        for contact in competing_contacts:
            c_key = contact["canonical_name"].casefold()
            c_emails = candidate_emails_by_name.setdefault(c_key, set())
            for email in contact.get("emails") or ():
                if email:
                    c_emails.add(str(email).strip().lower())
            if contact.get("primary_email"):
                c_emails.add(str(contact["primary_email"]).strip().lower())
        parsed_rows.append((row, competing_contacts))

    interaction_counts = load_contact_interaction_counts(
        warehouse,
        candidate_emails_by_name=candidate_emails_by_name,
        recorded_at=recording.get("recorded_at"),
    )

    hints: list[dict[str, Any]] = []
    for row, competing_contacts in parsed_rows:
        (
            mention,
            source,
            account,
            source_kind,
            card_id,
            display_name,
            given_name,
            family_name,
            primary_email,
            organization,
            job_title,
            nicknames_json,
            other_given_name_match_count,
            _competing_contacts_json,
        ) = row
        mention_str = str(mention)
        other_count = int(other_given_name_match_count or 0)
        is_ambiguous = other_count > 0 or len(distinct_targets_by_mention.get(mention_str.strip().casefold(), set())) > 1
        ranked_competing: list[dict[str, Any]] = []
        for contact in competing_contacts:
            c_key = contact["canonical_name"].casefold()
            ranked_competing.append(
                {
                    "canonical_name": contact["canonical_name"],
                    "primary_email": contact["primary_email"],
                    "organization": contact["organization"],
                    "job_title": contact["job_title"],
                    "recent_interaction_count": int(interaction_counts.get(c_key, 0)),
                }
            )
        ranked_competing.sort(
            key=lambda item: (
                -int(item["recent_interaction_count"]),
                not bool(item["organization"]),
                str(item["canonical_name"]).casefold(),
            )
        )
        hints.append(
            {
                "mention": mention_str,
                "canonical_name": str(display_name),
                "given_name": str(given_name),
                "family_name": str(family_name),
                "primary_email": str(primary_email),
                "organization": str(organization),
                "job_title": str(job_title),
                "aliases": nickname_values_from_json(str(nicknames_json)),
                "source": str(source),
                "source_kind": str(source_kind),
                "account": str(account),
                "card_id": str(card_id),
                "is_ambiguous": is_ambiguous,
                "recent_interaction_count": int(interaction_counts.get(str(display_name).strip().casefold(), 0)),
                "other_given_name_match_count": other_count,
                "competing_contacts": ranked_competing[:PROMPT_COMPETING_CONTACTS_LIMIT],
            }
        )
    return hints


def load_contact_interaction_counts(
    warehouse,
    *,
    candidate_emails_by_name: Mapping[str, set[str]],
    recorded_at: Any = None,
) -> dict[str, int]:
    """Recent interaction counts per candidate contact (messages + Gmail + calendar).

    Used to rank competing same-given-name contacts so close collaborators
    surface ahead of stale or incidental address-book entries.
    """
    if not candidate_emails_by_name:
        return {}
    counts: dict[str, int] = {name: 0 for name in candidate_emails_by_name}
    if isinstance(recorded_at, datetime):
        anchor = recorded_at if recorded_at.tzinfo else recorded_at.replace(tzinfo=UTC)
        anchor = anchor.astimezone(UTC)
    else:
        anchor = datetime.now(tz=UTC)
    window_start = _sql_string((anchor - timedelta(days=CONTACT_INTERACTION_WINDOW_DAYS)).isoformat())
    window_end = _sql_string((anchor + timedelta(days=14)).isoformat())

    # 1. Messages mart (iMessage + Android SMS/RCS + WhatsApp)
    names_list_sql = "(" + ", ".join(_sql_string(name) for name in sorted(candidate_emails_by_name)) + ")"
    try:
        msg_rows = warehouse._query(
            f"""
            SELECT matched_name, count(*)
            FROM (
                SELECT
                    CASE
                        WHEN lower(sender_name) IN {names_list_sql} THEN lower(sender_name)
                        ELSE lower(chat_name)
                    END AS matched_name
                FROM @marts_messages_messages
                WHERE is_deleted = 0
                  AND message_at >= {window_start}::timestamptz
                  AND message_at <= {window_end}::timestamptz
                  AND (lower(sender_name) IN {names_list_sql} OR lower(chat_name) IN {names_list_sql})
            ) t
            GROUP BY matched_name
            """
        )
        for matched_name, cnt in msg_rows:
            key = str(matched_name or "").strip().casefold()
            if key in counts:
                counts[key] += int(cnt or 0)
    except Exception:
        pass

    email_to_names: dict[str, list[str]] = {}
    for name, emails in candidate_emails_by_name.items():
        for email in emails:
            normalized = email.strip().lower()
            if normalized:
                email_to_names.setdefault(normalized, []).append(name)

    if not email_to_names:
        return counts

    sorted_emails = sorted(email_to_names)
    emails_array_sql = "ARRAY[" + ", ".join(_sql_string(e) for e in sorted_emails) + "]::text[]"

    # 2. Gmail (uses GIN index on to_addresses || cc_addresses || bcc_addresses)
    try:
        gmail_rows = warehouse._query(
            f"""
            SELECT addr, count(*)
            FROM (
                SELECT DISTINCT message_id, lower(addr) AS addr
                FROM @gmail_messages,
                     unnest(to_addresses || cc_addresses || bcc_addresses) AS addr
                WHERE is_deleted = 0
                  AND internal_date >= {window_start}::timestamptz
                  AND internal_date <= {window_end}::timestamptz
                  AND (to_addresses || cc_addresses || bcc_addresses) && {emails_array_sql}
                  AND lower(addr) = ANY({emails_array_sql})
            ) t
            GROUP BY addr
            """
        )
        for addr, cnt in gmail_rows:
            for name in email_to_names.get(str(addr or "").strip().lower(), ()):
                counts[name] += int(cnt or 0)
    except Exception:
        pass

    # 3. Calendar events (time-bounded 180-day window)
    try:
        cal_rows = warehouse._query(
            f"""
            SELECT attendees_json
            FROM @calendar_events
            WHERE is_deleted = 0
              AND start_at >= {window_start}::timestamptz
              AND start_at <= {window_end}::timestamptz
              AND attendees_json != ''
            """
        )
        for (attendees_json,) in cal_rows:
            lowered = str(attendees_json or "").lower()
            if not lowered:
                continue
            matched_names: set[str] = set()
            for email, names in email_to_names.items():
                if email in lowered:
                    matched_names.update(names)
            for name in matched_names:
                counts[name] += 1
    except Exception:
        pass

    return counts


def competing_contacts_from_json(value: str) -> list[dict[str, Any]]:
    try:
        payload = json.loads(value)
    except json.JSONDecodeError:
        return []
    if not isinstance(payload, list):
        return []
    contacts: list[dict[str, Any]] = []
    for item in payload:
        if not isinstance(item, Mapping):
            continue
        canonical_name = str(item.get("canonical_name") or "").strip()
        if not canonical_name:
            continue
        raw_emails = item.get("emails") or []
        emails = [str(e).strip().lower() for e in raw_emails if str(e).strip()] if isinstance(raw_emails, list) else []
        contacts.append(
            {
                "canonical_name": canonical_name,
                "primary_email": str(item.get("primary_email") or "").strip(),
                "emails": emails,
                "organization": str(item.get("organization") or "").strip(),
                "job_title": str(item.get("job_title") or "").strip(),
            }
        )
    return contacts


def contact_alias_terms(
    *,
    recording: Mapping[str, Any],
    transcript_segments: Sequence[Mapping[str, Any]],
) -> list[str]:
    text_parts = [str(recording.get("title") or ""), str(recording.get("transcript_text") or "")]
    text_parts.extend(str(segment.get("text") or "") for segment in transcript_segments)
    text = "\n".join(text_parts)
    terms: list[str] = []
    seen: set[str] = set()
    for match in re.finditer(r"\b[A-Z][A-Za-z][A-Za-z'-]{1,40}\b", text):
        term = match.group(0).strip("'")
        normalized = term.lower()
        if normalized in seen or normalized in CONTACT_ALIAS_STOPWORDS:
            continue
        seen.add(normalized)
        terms.append(term)
        if len(terms) >= PROMPT_CONTACT_ALIAS_TERMS_LIMIT:
            break
    return terms


CONTACT_ALIAS_STOPWORDS = {
    "ai",
    "asr",
    "cc",
    "ceo",
    "cfo",
    "cto",
    "def",
    "fwd",
    "gmail",
    "google",
    "hack",
    "re",
    "slack",
    "utc",
    "wise",
    "zoom",
}


def nickname_values_from_json(value: str) -> list[str]:
    try:
        payload = json.loads(value)
    except json.JSONDecodeError:
        return []
    if not isinstance(payload, list):
        return []
    aliases: list[str] = []
    for item in payload:
        if not isinstance(item, Mapping):
            continue
        alias = str(item.get("value") or item.get("displayName") or "").strip()
        if alias and alias not in aliases:
            aliases.append(alias)
    return aliases


def load_event_identity_hints(
    warehouse,
    *,
    recording: Mapping[str, Any],
    calendar_candidates: Sequence[Mapping[str, Any]],
    transcript_segments: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    event_terms = event_identity_terms(
        recording=recording,
        calendar_candidates=calendar_candidates,
        transcript_segments=transcript_segments,
    )
    first_name_terms = event_identity_first_names(
        recording=recording,
        transcript_segments=transcript_segments,
        event_terms=event_terms,
    )
    hints: dict[str, Any] = {
        "event_terms": event_terms,
        "first_name_terms": first_name_terms,
        "warehouse_snippets": [],
    }
    if not event_terms:
        return hints

    snippets: list[dict[str, Any]] = []
    snippets.extend(load_drive_event_identity_snippets(warehouse, event_terms, first_name_terms))
    snippets.extend(load_gmail_event_identity_snippets(warehouse, recording, event_terms, first_name_terms))
    snippets.extend(load_slack_event_identity_snippets(warehouse, recording, event_terms, first_name_terms))
    snippets.extend(load_chat_event_identity_snippets(warehouse, recording, event_terms, first_name_terms))
    hints["warehouse_snippets"] = dedupe_event_identity_snippets(snippets)[:PROMPT_EVENT_IDENTITY_HINTS_LIMIT]
    return hints


def event_identity_terms(
    *,
    recording: Mapping[str, Any],
    calendar_candidates: Sequence[Mapping[str, Any]],
    transcript_segments: Sequence[Mapping[str, Any]],
) -> list[str]:
    terms: list[str] = []
    seen: set[str] = set()

    def add(term: str) -> None:
        normalized = normalize_event_identity_term(term)
        if not normalized:
            return
        key = normalized.casefold()
        if key in seen:
            return
        seen.add(key)
        terms.append(normalized)

    for candidate in calendar_candidates[:5]:
        summary = str(candidate.get("summary") or "")
        summary_phrases = event_context_phrases(summary)
        for phrase in summary_phrases:
            add(phrase)
        if not summary_phrases:
            for part in re.split(r"\s+(?:[-:|/]|–|—)\s+|,", summary):
                add(part)

    text_parts = [
        str(recording.get("title") or ""),
        str(recording.get("transcript_text") or "")[:PROMPT_TRANSCRIPT_WITH_SEGMENTS_MAX_CHARS],
    ]
    text_parts.extend(str(segment.get("text") or "") for segment in transcript_segments[:400])
    for phrase in event_context_phrases("\n".join(text_parts)):
        add(phrase)

    return terms[:PROMPT_EVENT_IDENTITY_TERMS_LIMIT]


def event_identity_first_names(
    *,
    recording: Mapping[str, Any],
    transcript_segments: Sequence[Mapping[str, Any]],
    event_terms: Sequence[str] = (),
) -> list[str]:
    event_words = {
        word.casefold()
        for term in event_terms
        for word in re.findall(r"[A-Za-z][A-Za-z'-]*", term)
    }
    first_names: list[str] = []
    seen: set[str] = set()
    for term in contact_alias_terms(recording=recording, transcript_segments=transcript_segments):
        normalized = term.casefold()
        if normalized in seen or normalized in event_words or normalized in EVENT_IDENTITY_FIRST_NAME_STOPWORDS:
            continue
        if not re.fullmatch(r"[A-Z][A-Za-z'-]{2,30}", term):
            continue
        seen.add(normalized)
        first_names.append(term)
        if len(first_names) >= PROMPT_EVENT_IDENTITY_FIRST_NAMES_LIMIT:
            break
    return first_names


def event_context_phrases(text: str) -> list[str]:
    phrases: list[str] = []
    proper_phrase = r"[A-Z][A-Za-z0-9&'.-]*(?:\s+[A-Z][A-Za-z0-9&'.-]*){0,3}"
    patterns = [
        rf"\b(?:at|during|inside|planning|organizing|running|hosting|staffing)\s+({proper_phrase})",
        rf"\b({proper_phrase}\s+(?:team|staff|organizers?|organising team|organizing team|event|camp|summit|conference|retreat|week))\b",
    ]
    for pattern in patterns:
        for match in re.finditer(pattern, text):
            phrases.append(match.group(1))
    return phrases


def normalize_event_identity_term(value: str) -> str:
    term = re.sub(r"\s+", " ", value.strip(" \t\r\n:;,.!?()[]{}\"'"))
    if not term:
        return ""
    words = re.findall(r"[A-Za-z][A-Za-z0-9&'.-]*", term)
    if not words:
        return ""
    normalized = " ".join(words[:4])
    key = normalized.casefold()
    if key in EVENT_IDENTITY_TERM_STOPWORDS:
        return ""
    if all(word.casefold() in EVENT_IDENTITY_TERM_STOPWORDS for word in words):
        return ""
    if words[0].casefold() in EVENT_IDENTITY_GENERIC_LEADING_STOPWORDS:
        return ""
    if len(normalized) < 4 and len(words) == 1:
        return ""
    return normalized


EVENT_IDENTITY_TERM_STOPWORDS = {
    "agenda",
    "ai",
    "all",
    "and",
    "asr",
    "at",
    "birthday",
    "breakfast",
    "briefing",
    "call",
    "catch",
    "chat",
    "check",
    "checkin",
    "coffee",
    "daily",
    "debrief",
    "discussion",
    "draft",
    "email",
    "event",
    "follow",
    "friday",
    "fwd",
    "google",
    "hack",
    "club",
    "hangout",
    "hello",
    "intro",
    "lunch",
    "meeting",
    "monday",
    "notes",
    "one",
    "planning",
    "prep",
    "re",
    "review",
    "saturday",
    "slack",
    "standup",
    "sunday",
    "sync",
    "team",
    "thursday",
    "tuesday",
    "utc",
    "wednesday",
    "weekly",
    "with",
    "zoom",
}


EVENT_IDENTITY_GENERIC_LEADING_STOPWORDS = {
    "agenda",
    "breakfast",
    "briefing",
    "call",
    "catch",
    "chat",
    "check",
    "checkin",
    "coffee",
    "daily",
    "debrief",
    "discussion",
    "draft",
    "email",
    "follow",
    "hangout",
    "hello",
    "intro",
    "lunch",
    "meeting",
    "notes",
    "planning",
    "prep",
    "re",
    "review",
    "standup",
    "sync",
    "weekly",
    "zoom",
}


EVENT_IDENTITY_FIRST_NAME_STOPWORDS = CONTACT_ALIAS_STOPWORDS | {
    "actually",
    "again",
    "almost",
    "also",
    "and",
    "april",
    "august",
    "because",
    "but",
    "candidate",
    "china",
    "club",
    "cool",
    "definitely",
    "december",
    "else",
    "everyone",
    "everything",
    "february",
    "great",
    "guess",
    "has",
    "hey",
    "hospital",
    "however",
    "it",
    "it's",
    "january",
    "july",
    "june",
    "hello",
    "monday",
    "like",
    "mandarin",
    "march",
    "may",
    "maybe",
    "mcs",
    "nice",
    "november",
    "october",
    "okay",
    "otherwise",
    "pcp",
    "please",
    "probably",
    "really",
    "right",
    "saturday",
    "september",
    "she",
    "should",
    "someone",
    "something",
    "sometimes",
    "sorry",
    "sunday",
    "sure",
    "that",
    "that's",
    "thanks",
    "the",
    "there",
    "they",
    "thing",
    "think",
    "this",
    "thursday",
    "then",
    "tuesday",
    "today",
    "tomorrow",
    "wednesday",
    "verified",
    "you",
    "yeah",
    "yep",
    "yesterday",
}


EVENT_IDENTITY_TEAM_CONTEXT_TERMS = (
    "team",
    "staff",
    "organizer",
    "organizers",
    "organizing",
    "crew",
    "roster",
    "running",
    "hosting",
)


def load_drive_event_identity_snippets(
    warehouse,
    event_terms: Sequence[str],
    first_name_terms: Sequence[str],
) -> list[dict[str, Any]]:
    try:
        rows = warehouse._query(
            f"""
            SELECT
                COALESCE(f.modified_time, t.source_modified_time) AS occurred_at,
                f.name,
                left(COALESCE(t.text, ''), {PROMPT_EVENT_IDENTITY_CONTEXT_CHARS}) AS text
            FROM @google_drive_file_texts AS t
            INNER JOIN @google_drive_files AS f
              ON f.account = t.account
             AND f.file_id = t.file_id
            WHERE t.text_extraction_status = 'ok'
              AND f.trashed = 0
              AND f.is_excluded = 0
              AND {event_identity_match_sql("COALESCE(f.name, '') || ' ' || COALESCE(t.text, '')", event_terms)}
              AND {event_identity_person_or_team_match_sql("COALESCE(f.name, '') || ' ' || COALESCE(t.text, '')", first_name_terms)}
            ORDER BY COALESCE(f.modified_time, t.source_modified_time) DESC NULLS LAST
            LIMIT {PROMPT_EVENT_IDENTITY_SOURCE_LIMIT}
            """
        )
    except Exception:
        return []
    snippets: list[dict[str, Any]] = []
    for occurred_at, title, text in rows:
        snippets.append(
            event_identity_snippet(
                source="google_drive_file_texts",
                occurred_at=occurred_at,
                title=str(title),
                text=str(text),
                event_terms=event_terms,
                first_name_terms=first_name_terms,
            )
        )
    return snippets


def load_gmail_event_identity_snippets(
    warehouse,
    recording: Mapping[str, Any],
    event_terms: Sequence[str],
    first_name_terms: Sequence[str],
) -> list[dict[str, Any]]:
    try:
        rows = warehouse._query(
            f"""
            SELECT
                internal_date,
                from_address,
                subject,
                COALESCE(snippet, '') || ' ' || left(COALESCE(body_text, ''), {PROMPT_EVENT_IDENTITY_CONTEXT_CHARS}) AS text
            FROM @gmail_messages
            WHERE is_deleted = 0
              AND {event_identity_time_window_sql(recording, "internal_date")}
              AND {event_identity_match_sql("COALESCE(from_address, '') || ' ' || COALESCE(subject, '') || ' ' || COALESCE(snippet, '') || ' ' || COALESCE(body_text, '')", event_terms)}
              AND {event_identity_person_or_team_match_sql("COALESCE(from_address, '') || ' ' || COALESCE(subject, '') || ' ' || COALESCE(snippet, '') || ' ' || COALESCE(body_text, '')", first_name_terms)}
            ORDER BY internal_date DESC
            LIMIT {PROMPT_EVENT_IDENTITY_SOURCE_LIMIT}
            """
        )
    except Exception:
        return []
    snippets: list[dict[str, Any]] = []
    for occurred_at, from_address, subject, text in rows:
        snippets.append(
            event_identity_snippet(
                source="gmail_messages",
                occurred_at=occurred_at,
                title=f"{subject} ({from_address})",
                text=str(text),
                event_terms=event_terms,
                first_name_terms=first_name_terms,
            )
        )
    return snippets


def load_slack_event_identity_snippets(
    warehouse,
    recording: Mapping[str, Any],
    event_terms: Sequence[str],
    first_name_terms: Sequence[str],
) -> list[dict[str, Any]]:
    """Slack messages naming the event and a person, through timeline search.

    Until 2026-10-27 this ILIKE-scanned base_slack.messages across the whole
    104-day window: 32 calls read 144 GB in 19 hours, 20-48s each, a fifth of
    every block the database read. Each pass pushed the search indexes out of
    the page cache, and real agent searches took p90 10.0s while it ran
    against 5.8s while it did not. The BM25 index finds the same messages, and
    it is the working set agent searches need resident anyway. Search returns
    candidates for any of the terms; the event-and-person rule and the
    window's end are applied here.
    """
    window = event_identity_time_window(recording)
    query = " ".join(dict.fromkeys(term for term in [*event_terms, *first_name_terms] if term))
    if not query:
        return []
    since_sql = f"{_sql_string(window[0].isoformat())}::timestamptz" if window else "NULL::timestamptz"
    try:
        rows = warehouse._query(
            f"""
            SELECT h.occurred_at, h.who, h.text
            FROM @search_text(
                {_sql_string(query)},
                {SLACK_EVENT_IDENTITY_SEARCH_CANDIDATES},
                ARRAY['slack']::text[],
                {since_sql}
            ) AS h
            """
        )
    except Exception:
        return []
    person_or_team = [*first_name_terms, *EVENT_IDENTITY_TEAM_CONTEXT_TERMS]
    matches = []
    for occurred_at, speaker, text in rows:
        body = str(text or "")
        if window and isinstance(occurred_at, datetime) and not window[0] <= occurred_at <= window[1]:
            continue
        if not _contains_any(body, event_terms) or not _contains_any(body, person_or_team):
            continue
        matches.append((occurred_at, speaker, body))
    matches.sort(key=lambda row: row[0] if isinstance(row[0], datetime) else datetime.min.replace(tzinfo=UTC), reverse=True)
    snippets: list[dict[str, Any]] = []
    for occurred_at, speaker, text in matches[:PROMPT_EVENT_IDENTITY_SOURCE_LIMIT]:
        snippets.append(
            event_identity_snippet(
                source="slack_messages",
                occurred_at=occurred_at,
                title=str(speaker or ""),
                text=text,
                event_terms=event_terms,
                first_name_terms=first_name_terms,
            )
        )
    return snippets


def _contains_any(text: str, terms: Sequence[str]) -> bool:
    lowered = text.casefold()
    return any(term and term.casefold() in lowered for term in terms)


def load_chat_event_identity_snippets(
    warehouse,
    recording: Mapping[str, Any],
    event_terms: Sequence[str],
    first_name_terms: Sequence[str],
) -> list[dict[str, Any]]:
    """iMessage and WhatsApp, through the conforming chat mart (C5).

    Gmail, Drive and Slack each had a loader; the two chat sources had none,
    so a person known only from a text thread never reached the agent's
    prompt. Reading marts_messages.messages rather than either raw table means
    a third chat source is covered the day it joins that mart.
    """
    try:
        rows = warehouse._query(
            f"""
            SELECT
                m.message_at,
                COALESCE(NULLIF(m.sender_name, ''), NULLIF(m.chat_name, ''), m.sender_address, '') AS speaker,
                m.body_text
            FROM @marts_messages_messages AS m
            WHERE m.is_deleted = 0
              AND {event_identity_time_window_sql(recording, "m.message_at")}
              AND {event_identity_match_sql("COALESCE(m.body_text, '')", event_terms)}
              AND {event_identity_person_or_team_match_sql("COALESCE(m.body_text, '')", first_name_terms)}
            ORDER BY m.message_at DESC
            LIMIT {PROMPT_EVENT_IDENTITY_SOURCE_LIMIT}
            """
        )
    except Exception:
        return []
    return [
        event_identity_snippet(
            source="marts_messages_messages",
            occurred_at=occurred_at,
            title=str(speaker),
            text=str(text),
            event_terms=event_terms,
            first_name_terms=first_name_terms,
        )
        for occurred_at, speaker, text in rows
    ]


def event_identity_match_sql(field_sql: str, terms: Sequence[str]) -> str:
    clauses = [f"{field_sql} ILIKE {_sql_like_contains(term)} ESCAPE E'\\\\'" for term in terms if term]
    return "(" + " OR ".join(clauses) + ")" if clauses else "FALSE"


def event_identity_person_or_team_match_sql(field_sql: str, first_name_terms: Sequence[str]) -> str:
    candidates = [*first_name_terms, *EVENT_IDENTITY_TEAM_CONTEXT_TERMS]
    clauses = [f"{field_sql} ILIKE {_sql_like_contains(candidate)} ESCAPE E'\\\\'" for candidate in candidates if candidate]
    return "(" + " OR ".join(clauses) + ")" if clauses else "FALSE"


def event_identity_time_window(recording: Mapping[str, Any]) -> tuple[datetime, datetime] | None:
    recorded_at = recording.get("recorded_at")
    if not isinstance(recorded_at, datetime):
        return None
    if recorded_at.tzinfo is None:
        recorded_at = recorded_at.replace(tzinfo=UTC)
    return (
        recorded_at.astimezone(UTC) - timedelta(days=90),
        recorded_at.astimezone(UTC) + timedelta(days=14),
    )


def event_identity_time_window_sql(recording: Mapping[str, Any], field_sql: str) -> str:
    window = event_identity_time_window(recording)
    if window is None:
        return "TRUE"
    start, end = window
    return (
        f"{field_sql} >= {_sql_string(start.isoformat())}::timestamptz "
        f"AND {field_sql} <= {_sql_string(end.isoformat())}::timestamptz"
    )


def event_identity_snippet(
    *,
    source: str,
    occurred_at: Any,
    title: str,
    text: str,
    event_terms: Sequence[str],
    first_name_terms: Sequence[str],
) -> dict[str, Any]:
    snippet_terms = [*first_name_terms, *event_terms, *EVENT_IDENTITY_TEAM_CONTEXT_TERMS]
    snippet = focused_text_snippet(text, snippet_terms, max_chars=PROMPT_EVENT_IDENTITY_SNIPPET_CHARS)
    return {
        "source": source,
        "occurred_at": occurred_at.isoformat() if hasattr(occurred_at, "isoformat") else str(occurred_at or ""),
        "title": title[:240],
        "snippet": snippet,
    }


def focused_text_snippet(text: str, terms: Sequence[str], *, max_chars: int) -> str:
    compacted = re.sub(r"\s+", " ", text).strip()
    if len(compacted) <= max_chars:
        return compacted
    lowered = compacted.casefold()
    indexes = [lowered.find(term.casefold()) for term in terms if term and lowered.find(term.casefold()) >= 0]
    center = min(indexes) if indexes else 0
    start = max(0, center - max_chars // 3)
    end = min(len(compacted), start + max_chars)
    start = max(0, end - max_chars)
    prefix = "..." if start else ""
    suffix = "..." if end < len(compacted) else ""
    return f"{prefix}{compacted[start:end]}{suffix}"


def dedupe_event_identity_snippets(snippets: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    deduped: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for snippet in snippets:
        compact = prompt_event_identity_snippet(snippet)
        key = (
            compact.get("source", ""),
            compact.get("title", ""),
            compact.get("snippet", "")[:160],
        )
        if key in seen:
            continue
        seen.add(key)
        deduped.append(compact)
    return deduped


LOW_CONFIDENCE_RESOLVED_SPEAKER_THRESHOLD = 0.9
LOW_CONFIDENCE_SPEAKER_EVIDENCE = (
    "Withheld a low-confidence resolved speaker name; keep this diarization label unresolved until identity is verified."
)


def withhold_low_confidence_resolved_speaker_names(result: Mapping[str, Any]) -> dict[str, Any]:
    speaker_map = result.get("speaker_map")
    if not isinstance(speaker_map, list):
        return dict(result)

    replacements: list[tuple[str, str, str]] = []
    updated_speaker_map: list[Any] = []
    changed = False
    for item in speaker_map:
        if not isinstance(item, Mapping):
            updated_speaker_map.append(item)
            continue
        name = str(item.get("speaker_name") or "").strip()
        confidence = float(item.get("confidence") or 0)
        label = str(item.get("speaker_label") or "").strip()
        if not low_confidence_resolved_speaker_name(name=name, confidence=confidence):
            updated_speaker_map.append(dict(item))
            continue

        changed = True
        unresolved_name = unresolved_speaker_label(label)
        prose_name = first_name_for_low_confidence_speaker(name) or unresolved_name
        replacements.append((name, prose_name, unresolved_name))
        updated_item = dict(item)
        updated_item["speaker_name"] = unresolved_name
        updated_item["evidence"] = LOW_CONFIDENCE_SPEAKER_EVIDENCE
        updated_speaker_map.append(updated_item)

    if not changed:
        return dict(result)

    current = _rewrite_low_confidence_speaker_value(dict(result), replacements)
    current["speaker_map"] = _rewrite_low_confidence_speaker_value(updated_speaker_map, replacements)
    current["participants"] = dedupe_preserving_order(
        _rewrite_low_confidence_speaker_value(result_participants(current), replacements)
    )
    current["transcript"] = rewrite_low_confidence_speaker_transcript(result_transcript(result), replacements)

    issues = current.get("__validation_issues")
    if isinstance(issues, list):
        current["__validation_issues"] = [
            issue for issue in issues if not low_confidence_issue_for_withheld_name(str(issue), replacements)
        ]
        if not current["__validation_issues"]:
            current.pop("__validation_issues", None)

    evidence = current.get("evidence")
    if isinstance(evidence, list) and LOW_CONFIDENCE_SPEAKER_EVIDENCE not in evidence:
        evidence.append(LOW_CONFIDENCE_SPEAKER_EVIDENCE)
    return current


def low_confidence_resolved_speaker_name(*, name: str, confidence: float) -> bool:
    if confidence >= LOW_CONFIDENCE_RESOLVED_SPEAKER_THRESHOLD:
        return False
    if unresolved_speaker_name_for_enrichment(name):
        return False
    return looks_like_full_or_initial_person_name(name)


def looks_like_full_or_initial_person_name(name: str) -> bool:
    parts = [part.strip(".,") for part in name.split() if part.strip(".,")]
    return len(parts) >= 2


def unresolved_speaker_label(label: str) -> str:
    return f"Unresolved speaker (label {label})" if label else "Unresolved speaker"


def first_name_for_low_confidence_speaker(name: str) -> str:
    first = name.split()[0].strip(".,") if name.split() else ""
    return first if first else ""


def _rewrite_low_confidence_speaker_value(value: Any, replacements: Sequence[tuple[str, str, str]]) -> Any:
    if isinstance(value, str):
        rewritten = value
        for original, prose_name, _unresolved_name in replacements:
            rewritten = replace_person_name_phrase(rewritten, original=original, replacement=prose_name)
        return rewritten
    if isinstance(value, Mapping):
        return {key: _rewrite_low_confidence_speaker_value(item, replacements) for key, item in value.items()}
    if isinstance(value, list):
        return [_rewrite_low_confidence_speaker_value(item, replacements) for item in value]
    return value


def replace_person_name_phrase(text: str, *, original: str, replacement: str) -> str:
    if not original or original == replacement:
        return text
    pattern = re.compile(rf"(?<![A-Za-z]){re.escape(original)}(?![A-Za-z])")
    return pattern.sub(replacement, text)


def rewrite_low_confidence_speaker_transcript(
    transcript: str,
    replacements: Sequence[tuple[str, str, str]],
) -> str:
    rewritten = transcript
    for original, _prose_name, unresolved_name in replacements:
        pattern = re.compile(rf"(?m)^{re.escape(original)}:")
        rewritten = pattern.sub(f"{unresolved_name}:", rewritten)
    for original, prose_name, _unresolved_name in replacements:
        rewritten = replace_person_name_phrase(rewritten, original=original, replacement=prose_name)
    return rewritten


def low_confidence_issue_for_withheld_name(issue: str, replacements: Sequence[tuple[str, str, str]]) -> bool:
    normalized = issue.lower()
    if "low confidence" not in normalized:
        return False
    return any(
        original.lower() in normalized or prose_name.lower() in normalized
        for original, prose_name, _unresolved_name in replacements
    )


def dedupe_preserving_order(values: Any) -> list[Any]:
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes, bytearray)):
        return []
    deduped: list[Any] = []
    seen: set[str] = set()
    for value in values:
        key = str(value)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(value)
    return deduped


def parse_attendee_summaries(attendees_json: str) -> list[str]:
    return attendee_summaries_from_details(parse_attendee_details(attendees_json), {})


def parse_attendee_details(attendees_json: str) -> list[dict[str, str]]:
    if not attendees_json:
        return []
    try:
        payload = json.loads(attendees_json)
    except json.JSONDecodeError:
        return []
    if not isinstance(payload, list):
        return []
    attendees: list[dict[str, str]] = []
    for attendee in payload[:20]:
        if not isinstance(attendee, Mapping):
            continue
        display_name = str(attendee.get("displayName") or "").strip()
        email = str(attendee.get("email") or "").strip()
        if display_name or email:
            attendees.append({"display_name": display_name, "email": email})
    return attendees


def attendee_summaries_from_details(
    attendee_details: Sequence[Mapping[str, str]],
    identity_hints: Mapping[str, Mapping[str, Any]],
) -> list[str]:
    attendees: list[str] = []
    for attendee in attendee_details:
        display_name = str(attendee.get("display_name") or "").strip()
        email = str(attendee.get("email") or "").strip()
        if display_name:
            attendees.append(display_name)
            continue
        hint = identity_hints.get(email.lower())
        possible_names = hint.get("possible_names") if isinstance(hint, Mapping) else None
        if isinstance(possible_names, list) and possible_names:
            attendees.append(str(possible_names[0]))
        elif email:
            attendees.append(email)
    return attendees


def load_attendee_identity_hints(
    warehouse,
    attendee_details: Sequence[Mapping[str, str]],
) -> dict[str, dict[str, Any]]:
    emails = sorted(
        {
            str(attendee.get("email") or "").strip().lower()
            for attendee in attendee_details
            if str(attendee.get("email") or "").strip()
        }
    )
    hints: dict[str, dict[str, Any]] = {}
    if not emails:
        return hints

    email_list_sql = "(" + ",".join(_sql_string(email) for email in emails) + ")"
    try:
        slack_rows = warehouse._query(
            f"""
            SELECT lower(email), name, real_name, display_name, user_id
            FROM @slack_users
            WHERE lower(email) IN {email_list_sql}
            LIMIT 50
            """
        )
    except Exception:
        slack_rows = []
    for email, name, real_name, display_name, user_id in slack_rows:
        hint = hints.setdefault(str(email), {"email": str(email), "slack_users": [], "gmail_mentions": [], "possible_names": []})
        hint["slack_users"].append(
            {
                "name": str(name),
                "real_name": str(real_name),
                "display_name": str(display_name),
                "user_id": str(user_id),
            }
        )
        for candidate in (str(display_name), str(real_name)):
            add_possible_identity_name(hint, candidate, email=str(email))

    for email in emails:
        local_part = email.partition("@")[0]
        if not local_part:
            continue
        hint = hints.setdefault(email, {"email": email, "slack_users": [], "gmail_mentions": [], "possible_names": []})
        try:
            gmail_rows = warehouse._query(
                f"""
                SELECT from_address, subject, snippet
                FROM @gmail_messages
                WHERE is_deleted = 0
                  AND (
                    from_address ILIKE {_sql_like_contains(email)} ESCAPE E'\\\\'
                    OR subject ILIKE {_sql_like_contains(local_part)} ESCAPE E'\\\\'
                    OR snippet ILIKE {_sql_like_contains(local_part)} ESCAPE E'\\\\'
                  )
                ORDER BY internal_date DESC
                LIMIT 20
                """
            )
        except Exception:
            gmail_rows = []
        for from_address, subject, snippet in gmail_rows:
            mention = {
                "from_address": str(from_address),
                "subject": str(subject),
                "snippet": str(snippet)[:240],
            }
            hint["gmail_mentions"].append(mention)
            for value in mention.values():
                for candidate in possible_identity_names_from_text(value):
                    add_possible_identity_name(hint, candidate, email=email)
    return hints


def add_possible_identity_name(hint: dict[str, Any], candidate: str, *, email: str) -> None:
    candidate = candidate.strip()
    if not candidate or "@" in candidate:
        return
    words = candidate.split()
    if len(words) < 2:
        return
    local_part = email.partition("@")[0].lower()
    if len(local_part) < 3:
        return
    if words[0].lower() not in local_part and local_part not in words[0].lower():
        return
    possible_names = hint.setdefault("possible_names", [])
    if candidate not in possible_names:
        possible_names.append(candidate)


def possible_identity_names_from_text(text: str) -> list[str]:
    names = []
    for match in re.finditer(r"\b[A-Z][A-Za-z]+(?:\s+[A-Z][A-Za-z]+){1,3}\b", text):
        candidate = match.group(0).strip()
        if candidate in {"Re Fwd", "Google Calendar", "Hack Club"}:
            continue
        names.append(candidate)
    return names


def evidence_names_from_result(result: Mapping[str, Any]) -> list[str]:
    names: list[str] = []
    collect_possible_names_from_value(result.get("evidence"), names)
    collect_possible_names_from_value(result.get("__tool_calls"), names)
    return unique_names(names)


def collect_possible_names_from_value(value: Any, names: list[str]) -> None:
    if isinstance(value, str):
        names.extend(possible_identity_names_from_text(value))
        return
    if isinstance(value, Mapping):
        for item in value.values():
            collect_possible_names_from_value(item, names)
        return
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        for item in value:
            collect_possible_names_from_value(item, names)


def unique_names(names: Sequence[str]) -> list[str]:
    unique: list[str] = []
    seen: set[str] = set()
    for name in names:
        stripped = name.strip()
        normalized = stripped.lower()
        if not stripped or normalized in seen:
            continue
        seen.add(normalized)
        unique.append(stripped)
    return unique


def result_transcript(result: Mapping[str, Any]) -> str:
    return str(result.get("transcript") or result.get("corrected_transcript") or result.get("cleaned_transcript") or "")


def result_title(result: Mapping[str, Any]) -> str:
    return str(result.get("title") or result.get("meeting_title") or "")


def result_start_at(result: Mapping[str, Any]) -> str:
    return str(result.get("start_at") or result.get("meeting_start_at") or "")


def result_end_at(result: Mapping[str, Any]) -> str:
    return str(result.get("end_at") or result.get("meeting_end_at") or "")


def result_participants(result: Mapping[str, Any]) -> Any:
    return result.get("participants") or result.get("attendees") or []


def validate_enrichment_result(
    *,
    recording: Mapping[str, Any],
    transcript_segments: Sequence[Mapping[str, Any]],
    result: Mapping[str, Any],
) -> list[str]:
    issues: list[str] = []
    transcript = result_transcript(result)
    source = str(recording.get("transcript_text") or "")
    local_assembly_requested = transcript.strip() == LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL
    if len(source) >= 5_000 and len(transcript) < int(len(source) * 0.60) and not local_assembly_requested:
        issues.append(
            f"transcript is too compressed: {len(transcript)} chars vs {len(source)} source chars; preserve substantive turns"
        )
    if not result_title(result).strip():
        issues.append("title is empty; create a useful title even when there is no matched calendar event")
    if not parseable_model_datetime(result_start_at(result)):
        issues.append("start_at is missing or invalid; use the calendar event start or the recording timestamp")
    if not parseable_model_datetime(result_end_at(result)):
        issues.append("end_at is missing or invalid; use the calendar event end or estimate from transcript segment duration")

    speaker_map = [item for item in result.get("speaker_map", []) if isinstance(item, Mapping)]
    speaker_names = [str(item.get("speaker_name") or "").strip() for item in speaker_map]
    participant_names = [str(name).strip() for name in result_participants(result) if isinstance(name, str)]
    incomplete_participants = incomplete_enrichment_person_names(result_participants(result))
    if incomplete_participants:
        issues.append(
            f"participants contain incomplete names: {incomplete_participants[:5]}; keep researching calendar, Gmail, Slack, and candidate/context messages for full names"
        )

    for item in speaker_map:
        name = str(item.get("speaker_name") or "").strip()
        confidence = float(item.get("confidence") or 0)
        if malformed_enrichment_person_name(name):
            issues.append(
                f"speaker {item.get('speaker_label')} has malformed speaker_name {name!r}; use a verified full name or a clean mixed/unresolved label"
            )
        if confidence < 0.9 and name and not unresolved_speaker_name_for_enrichment(name):
            issues.append(
                f"speaker {item.get('speaker_label')} maps to resolved name {name!r} with low confidence {confidence:.2f}; either verify the person or mark the label mixed/unresolved"
            )
        if ambiguous_enrichment_person_name(name):
            issues.append(
                f"speaker {item.get('speaker_label')} has ambiguous speaker_name {name!r}; use one verified full name or a clearly mixed/unresolved label"
            )

    issues.extend(speaker_turn_issues(result, transcript_segments))
    issues.extend(speaker_coverage_issues(transcript_segments=transcript_segments, result=result))
    issues.extend(summary_length_issues(transcript_segments=transcript_segments, result=result))

    prefix_names = corrected_transcript_prefixes(transcript)
    resolved_prefix_names = [*speaker_names, *participant_names]
    multi_prefix_lines = lines_with_multiple_speaker_prefixes(transcript, resolved_prefix_names)
    if multi_prefix_lines and not local_assembly_requested:
        issues.append(
            f"transcript has multiple speaker turns in one line/paragraph; split each speaker turn separately: {multi_prefix_lines[:2]}"
        )
    if not local_assembly_requested:
        for name in resolved_prefix_names:
            if unresolved_speaker_name_for_enrichment(name) or " " not in name:
                continue
            first = name.split()[0]
            if first in prefix_names and name not in prefix_names:
                issues.append(f"transcript uses first-name prefix {first!r}; use full speaker name {name!r}")

    opening_text = "\n".join(str(segment.get("text") or "") for segment in transcript_segments[:6])
    opening_addressee = re.search(r"\bhow are you,\s*([A-Z][A-Za-z]+)\b", opening_text, flags=re.IGNORECASE)
    if opening_addressee and not local_assembly_requested:
        addressee = opening_addressee.group(1)
        phrase = rf"\bhow are you,\s*{re.escape(addressee)}\b"
        if not re.search(rf":[^\n]{{0,160}}{phrase}", transcript, flags=re.IGNORECASE):
            issues.append(
                f"opening dialogue lost addressee evidence: raw early segment has 'How are you, {addressee}?' and transcript should preserve that addressed turn"
            )
        elif re.search(rf"(?m)^{re.escape(addressee)}(?:\s+\S+)?:[^\n]{{0,160}}{phrase}", transcript, flags=re.IGNORECASE):
            issues.append(
                f"opening dialogue has likely self-address: a line prefixed by {addressee!r} also says 'How are you, {addressee}?'"
            )

    if same_speaker_asks_and_answers_opening_greeting(transcript) and not local_assembly_requested:
        issues.append(
            "opening dialogue has the same speaker asking 'how are you?' and then answering 'I'm doing great'; reassign or merge the short greeting turn"
        )

    return issues


def speaker_label_durations_ms(transcript_segments: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    durations: dict[str, int] = {}
    for segment in transcript_segments:
        label = str(segment.get("speaker_label") or "")
        if not label:
            continue
        start = _int_or_none(segment.get("start_ms")) or 0
        end = _int_or_none(segment.get("end_ms")) or 0
        durations[label] = durations.get(label, 0) + max(0, end - start)
    return durations


def speaker_coverage_issues(
    *,
    transcript_segments: Sequence[Mapping[str, Any]],
    result: Mapping[str, Any],
) -> list[str]:
    durations = speaker_label_durations_ms(transcript_segments)
    mapped = {
        str(item.get("speaker_label") or "") for item in result.get("speaker_map", []) if isinstance(item, Mapping)
    }
    missing = sorted(
        label for label, duration in durations.items() if duration >= SUBSTANTIAL_SPEAKER_LABEL_MS and label not in mapped
    )
    if not missing:
        return []
    return [
        f"speaker_map is missing diarized labels {missing}; every label that speaks for a minute or more needs a speaker_map entry (a name, or a clean mixed/unresolved label)"
    ]


def summary_length_issues(
    *,
    transcript_segments: Sequence[Mapping[str, Any]],
    result: Mapping[str, Any],
) -> list[str]:
    duration_ms = max((_int_or_none(segment.get("end_ms")) or 0 for segment in transcript_segments), default=0)
    minutes = duration_ms // 60_000
    if minutes < SECTIONED_SUMMARY_MIN_MINUTES:
        return []
    required = min(SECTIONED_SUMMARY_MAX_REQUIRED_CHARS, minutes * SECTIONED_SUMMARY_CHARS_PER_MINUTE)
    summary = str(result.get("summary") or "").strip()
    if len(summary) >= required:
        return []
    return [
        f"summary is too short for a {minutes}-minute recording: {len(summary)} chars, need at least {required}; "
        "write a sectioned summary with one section per session, naming who spoke and their key points"
    ]


def incomplete_enrichment_person_names(names: Any) -> list[str]:
    if not isinstance(names, Sequence) or isinstance(names, (str, bytes)):
        return []
    incomplete: list[str] = []
    for name in names:
        if not isinstance(name, str):
            continue
        stripped = name.strip()
        if not stripped or unresolved_speaker_name_for_enrichment(stripped):
            continue
        if "@" in stripped:
            incomplete.append(stripped)
            continue
        if "(" in stripped and ")" in stripped:
            incomplete.append(stripped)
            continue
        if len(stripped.split()) == 1:
            incomplete.append(stripped)
    return incomplete


def ambiguous_enrichment_person_name(name: str) -> bool:
    if not name:
        return False
    normalized = f" {name.lower()} "
    if unresolved_speaker_name_for_enrichment(name):
        if any(marker in normalized for marker in (" likely ", " maybe ", " probably ", " possibly ")) or ";" in name or ":" in name:
            return True
        if unresolved_speaker_name_contains_person_guess(name):
            return True
        if " or " in normalized.replace(" mixed or unresolved ", " mixed/unresolved "):
            return True
        return bool(re.search(r"\b[A-Z][a-z]+ [A-Z][a-z]+\s*/\s*[A-Z][a-z]+ [A-Z][a-z]+", name))
    return " or " in normalized or "/" in name


def malformed_enrichment_person_name(name: str) -> bool:
    if not name or unresolved_speaker_name_for_enrichment(name):
        return False
    return "@" in name or ("(" in name and ")" in name)


def unresolved_speaker_name_contains_person_guess(name: str) -> bool:
    allowed = {"Unresolved Speaker"}
    for match in re.findall(r"\b[A-Z][a-z]+ [A-Z][a-z]+\b", name):
        if match not in allowed:
            return True
    return False


def apply_segment_preserving_transcript_fallback(
    *,
    recording: Mapping[str, Any],
    transcript_segments: Sequence[Mapping[str, Any]],
    result: Mapping[str, Any],
) -> dict[str, Any]:
    current = dict(result)
    issues = list(current.get("__validation_issues") or [])
    local_assembly_requested = result_transcript(current).strip() == LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL
    if not local_assembly_requested and not any(str(issue).startswith("transcript is too compressed") for issue in issues):
        return current
    if not transcript_segments:
        return current

    current["transcript"] = build_segment_preserving_corrected_transcript(
        transcript_segments=transcript_segments,
        result=current,
    )
    current.setdefault("evidence", [])
    if isinstance(current["evidence"], list):
        reason = (
            "Transcript assembled locally from diarized segments because the recording is long."
            if local_assembly_requested
            else "Transcript rebuilt from diarized segments after model output was too compressed."
        )
        current["evidence"].append(reason)
    remaining_issues = validate_enrichment_result(recording=recording, transcript_segments=transcript_segments, result=current)
    if remaining_issues:
        current["__validation_issues"] = remaining_issues
    else:
        current.pop("__validation_issues", None)
    return current


def ensure_recording_level_fields(
    *,
    recording: Mapping[str, Any],
    transcript_segments: Sequence[Mapping[str, Any]],
    result: Mapping[str, Any],
) -> dict[str, Any]:
    current = dict(result)
    calendar_event_id = str(current.get("calendar_event_id") or "").strip()
    if calendar_event_id:
        return current

    start, end = recording_time_bounds(recording=recording, transcript_segments=transcript_segments)
    filled = False
    if not parseable_model_datetime(result_start_at(current)):
        current["start_at"] = start.isoformat()
        filled = True
    if not parseable_model_datetime(result_end_at(current)):
        current["end_at"] = end.isoformat()
        filled = True
    if not result_title(current).strip():
        current["title"] = f"Voice Memo {start.strftime('%Y-%m-%d %H:%M UTC')}"
        filled = True
    if filled:
        current.setdefault("evidence", [])
        if isinstance(current["evidence"], list):
            current["evidence"].append(
                "No matching calendar event was selected; recording-level title/time fields were filled from the recording timestamp and transcript segment duration."
            )
    return current


def recording_time_bounds(
    *,
    recording: Mapping[str, Any],
    transcript_segments: Sequence[Mapping[str, Any]],
) -> tuple[datetime, datetime]:
    recorded_at = recording.get("recorded_at")
    if isinstance(recorded_at, datetime):
        start = recorded_at if recorded_at.tzinfo else recorded_at.replace(tzinfo=UTC)
        start = start.astimezone(UTC)
    else:
        start = datetime.fromtimestamp(0, tz=UTC)

    max_end_ms = 0
    for segment in transcript_segments:
        try:
            max_end_ms = max(max_end_ms, int(segment.get("end_ms") or 0))
        except (TypeError, ValueError):
            continue
    end = start + timedelta(milliseconds=max_end_ms) if max_end_ms > 0 else start
    return start, end


def segment_speaker_names(
    *,
    transcript_segments: Sequence[Mapping[str, Any]],
    result: Mapping[str, Any],
) -> list[str]:
    """The name local assembly gives each segment, in segment order."""
    speaker_map = [item for item in result.get("speaker_map", []) if isinstance(item, Mapping)]
    label_to_name = {
        str(item.get("speaker_label") or ""): segment_preserving_name_for_label(item)
        for item in speaker_map
    }
    local_opening_names = opening_dialogue_local_speaker_names(
        transcript_segments, known_names=known_speaker_names_from_result(result)
    )
    # The agent's turn-level assignments outrank both the label mapping and the
    # opening-greeting heuristic: they are how one diarization label that
    # carried several stage speakers is split back into the people who spoke.
    turn_names = speaker_turn_names_by_segment(result, transcript_segments)
    names = []
    for segment in transcript_segments:
        segment_index = int(segment.get("segment_index") or 0)
        label = str(segment.get("speaker_label") or "")
        names.append(
            turn_names.get(segment_index)
            or local_opening_names.get(segment_index)
            or label_to_name.get(label)
            or f"Speaker {label}".strip()
        )
    return names


def known_speaker_names_from_result(result: Mapping[str, Any]) -> list[str]:
    verified_names = [name for name in result_participants(result) if isinstance(name, str)]
    speaker_names = [
        str(item.get("speaker_name") or "") for item in result.get("speaker_map", []) if isinstance(item, Mapping)
    ]
    return list(
        dict.fromkeys(
            [
                *verified_names,
                *[name for name in speaker_names if " " in name and not unresolved_speaker_name_for_enrichment(name)],
            ]
        )
    )


def build_segment_preserving_corrected_transcript(
    *,
    transcript_segments: Sequence[Mapping[str, Any]],
    result: Mapping[str, Any],
) -> str:
    known_text_names = list(
        dict.fromkeys([*known_speaker_names_from_result(result), *evidence_names_from_result(result)])
    )
    names = segment_speaker_names(transcript_segments=transcript_segments, result=result)
    corrections = transcript_corrections_by_segment(result)
    # One paragraph per turn: long utterances are stored sentence by sentence,
    # and a speaker's consecutive segments read as one paragraph.
    paragraphs: list[tuple[str, list[str]]] = []
    for speaker, segment in zip(names, transcript_segments):
        text = apply_segment_text_corrections(
            str(segment.get("text") or ""),
            corrections.get(_int_or_none(segment.get("segment_index")), []),
        )
        text = canonicalize_text_verified_name_mentions(text, verified_names=known_text_names)
        if paragraphs and paragraphs[-1][0] == speaker:
            paragraphs[-1][1].append(text)
        else:
            paragraphs.append((speaker, [text]))
    return "\n".join(f"{speaker}: {' '.join(texts)}" for speaker, texts in paragraphs)


def transcript_corrections_by_segment(result: Mapping[str, Any]) -> dict[int, list[tuple[str, str]]]:
    """The agent's word fixes for long recordings, keyed by segment_index.

    A long recording's transcript is assembled here from the raw diarized
    segments, so without these the agent's verified spellings reached only its
    evidence: the 2026-10-12 Musk Foundation meeting kept "Gemma Balajoti" for
    Jehn Balajadia and "Lisa Seifert" for Lisa Su although evidence named both.
    Each fix is scoped to one segment, so a real Gemma elsewhere is untouched.
    """
    corrections: dict[int, list[tuple[str, str]]] = {}
    for item in result.get("transcript_corrections") or []:
        if not isinstance(item, Mapping):
            continue
        index = _int_or_none(item.get("segment_index"))
        original = str(item.get("original") or "")
        corrected = str(item.get("corrected") or "")
        if index is None or not original.strip() or original == corrected:
            continue
        corrections.setdefault(index, []).append((original, corrected))
    return corrections


def apply_segment_text_corrections(text: str, corrections: Sequence[tuple[str, str]]) -> str:
    for original, corrected in corrections:
        text = text.replace(original, corrected)
    return text


def segment_preserving_name_for_label(item: Mapping[str, Any]) -> str:
    # A label the agent called mixed or unresolved stays that way. Reading a
    # name out of its evidence ("mostly consistent with X") is what put 302
    # turns of a ten-speaker stage event under one organizer's name; a label
    # that really is several people is split with speaker_turns instead.
    name = str(item.get("speaker_name") or "").strip()
    return name or "Unresolved Speaker"


def opening_dialogue_local_speaker_names(
    transcript_segments: Sequence[Mapping[str, Any]],
    *,
    known_names: Sequence[str],
) -> dict[int, str]:
    if len(transcript_segments) < 4:
        return {}
    first_text = str(transcript_segments[0].get("text") or "")
    third_text = str(transcript_segments[2].get("text") or "")
    addressee_match = re.search(r"\bhey,?\s+([A-Z][A-Za-z]+)\b", first_text, flags=re.IGNORECASE)
    greeter_match = re.search(r"\bhow are you,\s*([A-Z][A-Za-z]+)\b", third_text, flags=re.IGNORECASE)
    if not addressee_match or not greeter_match:
        return {}
    addressee_name = full_name_for_first_name(addressee_match.group(1), known_names)
    greeter_name = full_name_for_first_name(greeter_match.group(1), known_names)
    if not addressee_name or not greeter_name:
        return {}

    local = {
        int(transcript_segments[0].get("segment_index") or 0): greeter_name,
        int(transcript_segments[2].get("segment_index") or 0): addressee_name,
    }
    second_text = str(transcript_segments[1].get("text") or "").strip().lower()
    if re.fullmatch(r"hey,?\s+how are you\??", second_text):
        local[int(transcript_segments[1].get("segment_index") or 0)] = greeter_name
    fourth_text = str(transcript_segments[3].get("text") or "").strip().lower()
    if re.match(r"^(i['’]?m|i am) (good|well|great)", fourth_text):
        local[int(transcript_segments[3].get("segment_index") or 0)] = greeter_name
    return local


def full_name_for_first_name(first_name: str, known_names: Sequence[str]) -> str:
    normalized = first_name.strip().lower()
    for name in known_names:
        parts = name.split()
        if parts and parts[0].lower() == normalized:
            return name
    for name in known_names:
        parts = name.split()
        if parts and should_canonicalize_name_token(first_name, parts[0]):
            return name
    return ""


def corrected_transcript_prefixes(corrected: str) -> set[str]:
    prefixes = set()
    for paragraph in re.split(r"\n+", corrected):
        prefix, separator, _rest = paragraph.partition(":")
        if separator and prefix.strip():
            prefixes.add(prefix.strip())
    return prefixes


def same_speaker_asks_and_answers_opening_greeting(corrected: str) -> bool:
    parsed = corrected_turns(corrected)[:8]
    for (speaker, text), (next_speaker, next_text) in zip(parsed, parsed[1:], strict=False):
        if speaker != next_speaker:
            continue
        if re.search(r"\bhow are you\??$", text.lower()) and re.search(
            r"^(i['’]?m|i am) doing (great|good|well)",
            next_text.lower(),
        ):
            return True
    return False


def corrected_turns(corrected: str) -> list[tuple[str, str]]:
    pattern = re.compile(r"(?P<prefix>[A-Z][^:\n]{1,80}):")
    matches = list(pattern.finditer(corrected))
    turns: list[tuple[str, str]] = []
    for index, match in enumerate(matches):
        start = match.end()
        end = matches[index + 1].start() if index + 1 < len(matches) else len(corrected)
        turns.append((match.group("prefix").strip(), corrected[start:end].strip()))
    return turns


def lines_with_multiple_speaker_prefixes(corrected: str, speaker_names: Sequence[str]) -> list[str]:
    names = [re.escape(name) for name in speaker_names if name and not unresolved_speaker_name_for_enrichment(name)]
    if not names:
        return []
    pattern = re.compile(rf"\b(?:{'|'.join(names)}):")
    bad = []
    for line in [line.strip() for line in corrected.splitlines() if line.strip()]:
        if len(pattern.findall(line)) > 1:
            bad.append(line[:180])
    return bad


def unresolved_speaker_name_for_enrichment(name: str) -> bool:
    normalized = name.lower()
    return (
        "speaker" in normalized
        or "unresolved" in normalized
        or "mixed" in normalized
        or "interviewer" in normalized
    )


# Terms the speech model reliably mishears, as (what the transcript may say,
# what was probably said, why we believe that). This is GUIDANCE for the agent,
# not a rewrite rule: the transcript is kept exactly as the provider returned it,
# because silently editing it would destroy the evidence that the mishearing
# happened and would corrupt a genuine mention of the other term.
#
# Universal-3.5 Pro produces "HackPad" for "Hack Club" on some audio even though
# "Hack Club" is in keyterms_prompt, and AssemblyAI's custom_spelling cannot fix
# it (its "to" field accepts a single word only, and "Hack Club" is two).
# Measured 2026-08-27 over seven recordings: "Hack Club" 29 -> 23 and "HackPad"
# 0 -> 3, all of the loss inside one acoustically hard recording. The corpus
# says which is real: 504 of 632 stored transcripts contain "Hack Club" and 12
# contain "HackPad".
ASR_CONFUSION_HINTS: tuple[tuple[str, str, str], ...] = (
    (
        "HackPad",
        "Hack Club",
        'the speech model mishears "Hack Club"; "Hack Club" appears in 504 of 632 '
        'stored transcripts and "HackPad" in 12',
    ),
)


def asr_confusion_guidance() -> str:
    """One sentence per known mishearing, for the enrichment agent's prompt."""
    if not ASR_CONFUSION_HINTS:
        return ""
    items = "; ".join(
        f'"{heard}" is very likely "{intended}" ({why})'
        for heard, intended, why in ASR_CONFUSION_HINTS
    )
    return (
        "Known speech-recognition confusions in these transcripts: "
        f"{items}. "
        "Treat such a token as the intended term when the surrounding context supports it, "
        "and use the intended term in title, summary, participants and action_items. "
        "Do NOT edit the transcript field itself -- keep it exactly as transcribed -- and "
        "say in evidence that you resolved the term and why. "
        "Verify against the warehouse with a read-only query rather than assuming. "
    )


def enrichment_system_prompt() -> str:
    return (
        "You enrich transcripts from personal Voice Memos. Return only structured JSON matching the schema. "
        "Before final JSON, you must use warehouse tools: first call show_schema to inspect live table/column names, then use sql for read-only investigation. "
        "Use read-only queries to verify likely calendar matches, participants, speaker identities, and domain terms. "
        "The non-negotiable requirements are accurate time/date, accurate participant/name spellings, and accurate domain terms in transcript. "
        + asr_confusion_guidance()
        + "Do not invent calendar links, people, or locations. If uncertain, set low confidence and explain the uncertainty in evidence. "
        "Keep transcript faithful to the source; put synthesized narrative writing only in summary."
    )


def container_agent_prompt(
    *,
    system_prompt: str,
    user_prompt: str,
    schema: Mapping[str, Any],
    tools: Sequence[Mapping[str, Any]],
    min_tool_calls: int,
    max_tool_calls: int,
    require_tool_call: bool,
    input_files: Mapping[str, str] | None = None,
) -> str:
    input_files = input_files or {}
    payload: dict[str, Any] = {
        "system_prompt": system_prompt,
        "user_prompt": user_prompt,
        "final_output_contract": {
            "format": "Return one JSON object and no prose.",
            "schema": schema,
        },
        "agent_runtime_notes": [
            "You are running as a one-off CLI agent inside an isolated Docker container.",
            "The final answer must be valid JSON matching final_output_contract.schema.",
            "Use Bash freely for local scratch scripts and deterministic CLI helpers in the run workspace.",
            "Run \"$PDW_TOOL_HELP\" to see the local CLI tools available in this run.",
            "Use \"$AGENT_INPUT_DIR\" to read large task input files that were intentionally not embedded in this prompt.",
            "Use the authenticated `pdw` CLI for read-only warehouse research. FIRST use `pdw search --priority self,direct,cc '<distinctive event/person terms>'`; every hit includes priority and ref, and timeline.context(ref, 5, 5) reads its conversation. Use `pdw schema` then `pdw columns <relation>` only for structured relation SQL, `pdw sql -q '<intent>' '<SQL>'` to query, and `pdw call get_object` to locate stored blobs. It reaches a short-lived per-run proxy; no database URL or app credential exists in this container.",
            "Before final output, you may write candidate JSON to a file and run \"$PDW_VALIDATE_JSON\" candidate.json \"$AGENT_SCHEMA_PATH\".",
            "These local CLI tools are the only supported tool interface inside the agent container.",
        ],
        "tool_expectations": {
            "tool_names": [str(tool.get("name", "")) for tool in tools if isinstance(tool, Mapping)],
            "min_tool_calls": min_tool_calls,
            "max_tool_calls": max_tool_calls,
            "require_tool_call": require_tool_call,
        },
    }
    if input_files:
        payload["input_files"] = {
            name: {
                "path": f"$AGENT_INPUT_DIR/{name}",
                "read": f"cat \"$AGENT_INPUT_DIR/{name}\"",
            }
            for name in sorted(input_files)
        }
    return json.dumps(payload, sort_keys=True, default=str)


WAREHOUSE_CLI_COMMANDS = frozenset(
    {"pdw search", "pdw sql", "pdw schema", "pdw columns"}
)


def count_warehouse_cli_calls(events: Sequence[Any]) -> int:
    """How many times the run actually reached the warehouse through `pdw`.

    This gates the "did the agent do its research?" check, so it counts executed
    commands only: it reads each event's structured payload rather than its
    text, because the prompt itself contains literal `pdw sql` examples that a
    substring match would happily count as research that never happened.
    `pdw help` and `pdw version` are not warehouse reads and do not count.
    """

    count = 0
    for event in events:
        payload = getattr(event, "event_json", None)
        if not isinstance(payload, Mapping):
            continue
        for call in tool_call_payloads(payload):
            invocation = extract_tool_name(call)
            if invocation in WAREHOUSE_CLI_COMMANDS or invocation.startswith("pdw call "):
                count += 1
    return count


def enrichment_user_prompt(*, input_file: str = AGENT_USER_PROMPT_INPUT_FILE) -> str:
    return json.dumps(
        {
            "task": "Enrich one personal Voice Memo transcript.",
            "input_data": {
                "path": f"$AGENT_INPUT_DIR/{input_file}",
                "read_first": f"cat \"$AGENT_INPUT_DIR/{input_file}\"",
                "format": "JSON",
                "contents": [
                    "recording metadata and transcript length fields",
                    "calendar_candidates with compact attendee identity hints",
                    "contact_alias_hints from contact nicknames when transcript names match, including competing contacts who share that given name and an is_ambiguous flag",
                    "event_identity_hints with compact Slack/Gmail/Drive snippets for event-specific team and first-name resolution",
                    "truncated source transcript",
                    "diarized_segments",
                ],
            },
            "instructions": enrichment_instructions(),
            "local_transcript_assembly": {
                "sentinel": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
                "use_when_transcript_char_count_at_least": LOCAL_TRANSCRIPT_ASSEMBLY_MIN_SOURCE_CHARS,
                "explanation": "For long recordings, return the sentinel as transcript. The pipeline assembles the full detailed transcript locally from diarized_segments after metadata, identity, and term research are complete.",
            },
            "warehouse_context": {
                "result_format": "Tool results are CSV with truncation metadata.",
                "query_notes": [
                    "Start text/person/event discovery with `pdw search --priority self,direct,cc '<distinctive terms>'`. Use `pdw schema` only when structured SQL is needed, then `pdw columns <relation>` for each relation you reference: it gives exact column names, types, and whether fields are scalar or arrays. Do not guess column names.",
                    "For array columns, use Postgres array operators such as value = ANY(column).",
                    "Compare timestamptz columns with typed timestamp literals or ranges; do not compare timestamp columns to untyped ISO strings with timezone suffixes.",
                    "Do not add FORMAT clauses; the tool already returns CSV.",
                    "Prefer small LIMITs and focused SELECT columns.",
                ],
            },
        },
        sort_keys=True,
        default=str,
    )


def enrichment_task_input(
    *,
    recording: Mapping[str, Any],
    calendar_candidates: Sequence[Mapping[str, Any]],
    transcript_segments: Sequence[Mapping[str, Any]] = (),
    contact_alias_hints: Sequence[Mapping[str, Any]] = (),
    event_identity_hints: Mapping[str, Any] | None = None,
) -> str:
    source_transcript = str(recording.get("transcript_text", ""))
    sanitized_segments = [prompt_transcript_segment(segment) for segment in transcript_segments]
    transcript_limit = (
        PROMPT_TRANSCRIPT_WITH_SEGMENTS_MAX_CHARS
        if sanitized_segments
        else PROMPT_TRANSCRIPT_WITHOUT_SEGMENTS_MAX_CHARS
    )
    transcript = source_transcript[:transcript_limit]
    return json.dumps(
        {
            "recording": {
                "recording_id": recording.get("recording_id"),
                "recorded_at": recording.get("recorded_at").isoformat()
                if hasattr(recording.get("recorded_at"), "isoformat")
                else str(recording.get("recorded_at")),
                "title": recording.get("title"),
                "call_metadata": recording.get("call_metadata_json"),
                "transcript_char_count": len(source_transcript),
                "transcript_in_prompt_char_count": len(transcript),
                "transcript_truncated": len(source_transcript) > len(transcript),
            },
            "calendar_candidates": [prompt_calendar_candidate(candidate) for candidate in calendar_candidates],
            "contact_alias_hints": [prompt_contact_alias_hint(hint) for hint in contact_alias_hints],
            "event_identity_hints": prompt_event_identity_hints(event_identity_hints or {}),
            "transcript": transcript,
            "diarized_segments": sanitized_segments,
        },
        sort_keys=True,
        default=str,
    )


def enrichment_instructions() -> list[str]:
    return [
        "For phone calls, use call_metadata as identity evidence: contact names are strong hints, caller names weaker, numbers alone weak. Verify speakers against the transcript; never invent a surname. Identify Zach and the other party only when supported. Title calls Call with <contact or number>, with incoming/outgoing direction when known. Keep transcript corrections evidence-based.",
        "A voicemail (call_metadata.kind is voicemail) is a message the caller left for Zach: Zach does not speak in it, the caller is its only participant unless the recording says otherwise, and the carrier's greeting or prompts are not a speaker. Identify the caller from what they say and the call metadata, title it Voicemail from <caller>, put what they ask of Zach in action_items, and select a calendar event only when the caller names one.",
        "Before final output, read input_data.path, then start with multiple focused `pdw search --priority self,direct,cc '<distinctive terms>'` calls across the timeline. Follow useful refs with timeline.context(ref, 5, 5); use `pdw schema`, `pdw columns`, and `pdw sql -q '<intent>' '<SQL>'` only for structured predicates, aggregates, or drill-down.",
        "Make separate warehouse checks for: the selected calendar event including attendee data, participant/person identity evidence, and suspicious domain terms or organizations that need spelling verification.",
        "Hard requirements: accurate date/time, accurate participant/name spellings, and accurate domain terms in transcript.",
        "participants means actual people who speak or are strongly evidenced as present. Do not include calendar invitees merely because they were invited, especially if responseStatus is needsAction and there is no transcript evidence they attended.",
        "If you select a calendar event, start_at and end_at must come from that calendar event or verified warehouse context.",
        "Do not leave participants as raw email addresses when a full name can be resolved. If a calendar attendee has only an email address, search the address/name first, then use schema-discovered Slack/email identity SQL if needed before finalizing participants or speaker_map.",
        "Do not stop at a one-token name like a Slack display_name or calendar first name when topic-relevant evidence can resolve it. Search Gmail/calendar/Slack/message context around the event title, email local part, usernames, and prior messages about the same topic; if multiple people share that first name and no topic-relevant evidence identifies which one, keep the spoken first name and do not guess a surname.",
        "When a speaker is identified only by a first name, use calendar attendee emails plus Slack/email identity evidence to resolve the full name.",
        "Calendar candidates may include identity_hints for attendee emails. Use possible_names from identity_hints for attendee and speaker names when supported by transcript evidence.",
        "When transcript, title, or calendar context names an event, program, trip, or retreat, use event_identity_hints and focused warehouse queries to identify the event's likely team, staff, organizers, roster, and attendees before accepting a full name for a first-name-only speaker.",
        "For event recordings, search the event term together with the spoken first name across Slack, Gmail, Google Drive text, calendar, and contacts. Prefer event-specific organizer/team/roster evidence over broad global Slack first-name matches.",
        "A global first-name Slack user result is not enough to assign a surname when event-specific context has not been checked or points to another person.",
        "Normalize spoken name mentions in transcript to verified participant spellings when ASR produces a close variant, especially in greetings and introductions.",
        "Keep the spelling of a name as the source transcript has it unless warehouse evidence (an email signature, a contact card, a calendar attendee, a roster) shows a different spelling; your own memory of a public figure is not evidence. Every other mention is rewritten to match the name you choose, so a wrong spelling spreads.",
        "If the transcript says a person or organization name differently than the calendar candidate, query for that spoken name/project before deciding.",
        "contact_alias_hints are candidate nickname matches, NOT a source of truth or default preference over contacts whose actual given_name matches the spoken name. Check is_ambiguous, recent_interaction_count, and competing_contacts (ranked by recent messages, email, and calendar interaction with Zach): when multiple people share a first name or nickname, disambiguate using topic-specific, contemporaneous evidence (call_metadata, calendar attendees, or Slack/SMS/email threads about the same topic or incident) and search timeline.events for any explicit prior identity clarification from Zach (for example a voice memo stating which person he means by a first name). An unrelated email or a contact nickname alone is never evidence that a person was present or referenced.",
        "For a dictated instruction or reminder naming a bare first name (for example 'send this to NAME' or 'text NAME'), if Zach has an explicit prior clarification in the warehouse or one collaborator has overwhelmingly stronger recent interaction with Zach and no topic evidence points to another candidate, resolve to that collaborator and cite the evidence. For a multi-person call or meeting, require topic-specific or contemporaneous evidence before assigning a speaker's surname. Whenever a spoken first name remains ambiguous, keep the name exactly as spoken in speaker_map, speaker_turns, summary, and transcript, omit the unverified full name from participants, and note the ambiguity in evidence.",
        "Keep valid spoken first names as spoken in transcript unless warehouse evidence proves an actual ASR mishearing; never rewrite a spoken name into a different person's legal given name based on a contact nickname.",
        "For technical/product terms that are unclear or unfamiliar, query Slack/Gmail for likely spelling variants and use the spelling supported by warehouse evidence.",
        "Correct ASR domain-term errors in transcript, for example Hack Club not Hat Club, Hackatime not Hackertime/Hacker Time, Stardance not Start Dance, OpenRouter, OpenAI, Anthropic, Congressional App Challenge, Challenger, Framework, Spindrift, and Pellegrino.",
        "recording.recorded_at is the recording's absolute start time. Match calendar events against it together with transcript evidence.",
        "Direct spoken names, greetings, introductions, and project names are strong evidence. If they conflict with a nearby calendar candidate, query for the spoken name/project before selecting the candidate.",
        "Pick the best calendar event if supported by transcript/time/context evidence.",
        "If no calendar event matches, set calendar_event_id to an empty string and calendar_confidence to 0, but still produce a useful title, start_at, end_at, summary, action_items, evidence, and transcript. Personal journal entries or ad-hoc voice notes are valid outputs.",
        "For no-calendar recordings, derive start_at from the recording timestamp and estimate end_at from diarized segment duration when available.",
        "speaker_map must summarize each original diarized_segments speaker_label as a real person only when that label is stable; otherwise map it to an unresolved mixed label. Do not invent generic speaker labels that are not present in diarized_segments.",
        "If a speaker label might be one of several interviewers, do not write a candidate list as the speaker_name. Use a clearly mixed/unresolved label and put the candidate names in evidence unless you can verify a single person.",
        "Assign real speaker names only when directly supported by greetings, self-introductions, calendar attendees, Slack/email identity evidence, or strongly identifying transcript context. Use low confidence and an unresolved label when uncertain.",
        "Audit every diarized speaker_label across all its turns before assigning a real person. If one label contains turns from multiple apparent people, contradictory greetings, or identity-bearing turns with very low confidence, mark that label as mixed/unresolved instead of assigning a real name.",
        "In greetings, 'Hey NAME' or 'How are you, NAME?' usually means NAME is the addressee, not the speaker. Do not swap addressee and speaker when correcting transcript prefixes.",
        "Do not infer a diarized label's identity from a single low-confidence short greeting or interjection. Prefer the label's longer, high-confidence turns and conversational consistency.",
        "If a speaker label says lines that only the addressee could say, such as 'How are you, PERSON?' under PERSON's prefix, your mapping is wrong. Re-evaluate the speaker_map or mark the label mixed/unresolved.",
        "For opening small talk, reason as a dialogue chain: greeting to addressee, addressee response, return question, original speaker response. Use that chain to validate speaker labels before final output.",
        "Opening greetings are often split across diarization labels. If a low-confidence initial 'Hey NAME' is followed by another label saying 'hey/how are you' and a third label replies 'I'm doing great. How are you, PERSON?', attribute the greeting fragments to PERSON when that matches the later stable speaker, not to a different participant who only appears later.",
        "Before final output, scan transcript for self-address contradictions. A line prefixed by PERSON must not contain 'How are you, PERSON?' or similar direct address to the same person. In an opening chain, 'I'm doing great. How are you, PERSON?' is spoken by the person who was just greeted, and the next 'I'm good' is PERSON's reply.",
        "In opening greetings, the same speaker should not ask 'how are you?' and then immediately answer 'I'm doing great'. If diarization splits 'Hey NAME, how are you?' into two short segments, merge or attribute those short greeting fragments to the greeter.",
        "If the first few short greeting segments conflict with later stable diarization, prefer a coherent dialogue chain over the raw short-segment labels. It is better to merge or reattribute short opening greetings than to create a transcript where someone asks how they themselves are.",
        "Use diarized_segments as the source of truth for speaker turns. Preserve chronological turn order in transcript.",
        "Diarization merges people when there are more speakers than it can separate: a stage event, panel, conference or talk series often gives several speakers one speaker_label. When a label carries more than one person, keep it mixed/unresolved in speaker_map and split it with speaker_turns: contiguous diarized segment_index ranges, each with the one verified person speaking. Find the boundaries from on-stage introductions and handoffs ('please welcome NAME', 'thank you, NAME', 'next up'), self-introductions, and the selected calendar event's agenda, description or speaker list, which give the order of speakers; search the warehouse for the event's agenda when the calendar description lacks it.",
        "Cover each session completely with few entries: when a label is one person for a whole session (a guest's label during their interview, the MC's label during handoffs), write one label-scoped speaker_turns entry (speaker_label set) over the session's whole segment range; it names every segment of that label there. Then add exact turns (speaker_label empty) only where a label holds two people, such as an interviewer's questions on the guest's label; an exact turn outranks a label-scoped one. Long sessions left without any entry print as unresolved.",
        "Before finalizing speaker_turns, check the segment just before each range: a turn often opens with a short lead-in sentence ('Yeah, so...', 'There's a lot more...') that belongs to it. Then look for gaps: an unassigned segment between two ranges of the same person, or right after one of their ranges, that continues the same line of thought is part of their turn. Coverage matters; a person's turn left half-assigned prints half of it as unresolved.",
        "Every speaker_turns entry needs confidence of at least 0.9 to be applied; ranges must not overlap and must use segment_index values present in diarized_segments. Leave a stretch out of speaker_turns rather than guess. Use an empty speaker_turns list when speaker_map already attributes every turn. speaker_turns matters most for long recordings, whose transcript the pipeline assembles locally from diarized_segments.",
        "Every diarized speaker_label that speaks for a minute or more needs a speaker_map entry: a verified name, or a clean mixed/unresolved label.",
        "Long recordings often hold several sessions: talks, interviews, panels, breaks, and side conversations. Before naming anyone, split the recording into sessions by time using introductions, handoffs, applause, and topic changes, and write down each session's start offset and who was introduced. Labels are clustered across the whole file, so one label can be different people in different sessions; attribute speakers session by session.",
        "An on-stage introduction ('next up we have NAME, interviewed by NAME') names who speaks in the following session: the interviewer asks the questions and the guest gives the long answers. Use that question/answer shape, not the label alone, to tell interviewer from guest.",
        "When one label holds two people inside a session (an interviewer and a guest sharing stage microphones is common), write one speaker_turns entry per turn: each question's segment range to the interviewer and each answer's range to the guest. Long utterances are already split into sentence-sized segments for this. A range spanning both people's turns attributes one person's words to the other.",
        "A speaker introduced by first name only (on stage, in a greeting, or by a host) whose surname you cannot verify is named by that first name exactly as introduced, for example 'Sam', in speaker_map and speaker_turns. That is accurate; leaving every one of their turns unresolved is not. participants still needs full names, so put them in evidence instead.",
        "Zach Latta is the recording owner and is usually closest to the microphone. In breaks, receptions, and side conversations his label also holds other people's turns, so name his identifiable turns (first-person statements about Hack Club, self-introductions, his own plans) with speaker_turns rather than leaving the whole label unresolved.",
        f"If transcript_char_count is at least {LOCAL_TRANSCRIPT_ASSEMBLY_MIN_SOURCE_CHARS}, set transcript exactly to {LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL}. Do not emit the full transcript in your JSON for long recordings; focus on calendar matching, participant identities, speaker_map, speaker_turns, transcript_corrections, summary, and action items.",
        "For a locally assembled transcript, transcript_corrections is the only way a fix reaches the transcript: a spelling you verify but leave only in evidence stays wrong in the transcript. Read every diarized segment and add one entry per error: segment_index, the exact original substring from that segment's text, the corrected text, and the evidence. Cover misheard person names, organizations, programs, products and domain terms, and every occurrence, not just the first.",
        "People who are mentioned but not present are misheard most often (a participant's colleague or boss, the person a meeting is about), and ASR often turns an unfamiliar name into a familiar word or product name. For each unfamiliar or odd-sounding name, look it up: search the spoken form and its surname, and list the people at each participant's organization (contacts and email at the same email domain, the organization's correspondence), then use the verified spelling. Mark a name you cannot verify in evidence rather than guessing.",
        "When you are not using the local transcript assembly sentinel, every substantive diarized segment should be represented in transcript. Do not compress it into a summary.",
        "Format transcript as speaker turns, one turn per line or paragraph. Never put multiple 'Name:' speaker turns in the same paragraph.",
        "Use full resolved person names as turn prefixes, for example 'Person One:' instead of 'Person:'.",
        "Transcript attribution is turn-level: do not blindly apply a global speaker label when diarization is mixed. If a low-confidence or contradictory segment has local dialogue evidence for a different speaker, prefix that turn with the locally supported person or an unresolved label.",
        "Do not attribute an opening low-confidence label to a later stable speaker if the dialogue chain contradicts it. For example, a label that later belongs to one participant may still have an early greeting turn that should be another participant or unresolved based on surrounding dialogue.",
        "Only replace an original diarization label with a real person name when local turn evidence or stable speaker_map evidence supports it. If a label is mixed, unstable, or below 0.9 confidence, speaker_map should say mixed/unresolved, while transcript may still use real names for individual turns that have strong local evidence.",
        "Write transcript as a faithful speaker-labeled transcript. Correct obvious ASR errors, names, punctuation, and paragraph breaks, but do not summarize, reorder, omit substantive sections, merge unrelated turns, or convert the transcript into prose notes.",
        "Create a concise useful title.",
        f"Scale summary to the recording. A short note gets one or two sentences. A recording of {SECTIONED_SUMMARY_MIN_MINUTES} minutes or more gets a sectioned summary: one section per session in chronological order, each opening with its offset and who spoke (for example '0:18 - Guest Name interviewed by Host Name'), then the key arguments, claims, numbers, decisions, and follow-ups from that session attributed to named speakers. Aim for roughly {SECTIONED_SUMMARY_CHARS_PER_MINUTE} characters per recorded minute, at least {SECTIONED_SUMMARY_MIN_MINUTES * SECTIONED_SUMMARY_CHARS_PER_MINUTE} characters.",
        "Extract participants and action items.",
    ]


def prompt_transcript_segment(segment: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "segment_index": int(segment.get("segment_index") or 0),
        "speaker_label": str(segment.get("speaker_label") or ""),
        "start_ms": int(segment.get("start_ms") or 0),
        "end_ms": int(segment.get("end_ms") or 0),
        "confidence": float(segment.get("confidence") or 0),
        "text": str(segment.get("text") or ""),
    }


def prompt_calendar_candidate(candidate: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "event_id": str(candidate.get("event_id") or ""),
        "summary": str(candidate.get("summary") or ""),
        "start_at": str(candidate.get("start_at") or ""),
        "end_at": str(candidate.get("end_at") or ""),
        "location": str(candidate.get("location") or ""),
        "attendees": [str(attendee) for attendee in candidate.get("attendees") or []],
        "attendee_details": [
            prompt_attendee_detail(attendee)
            for attendee in candidate.get("attendee_details") or []
            if isinstance(attendee, Mapping)
        ],
        "identity_hints": prompt_identity_hints(candidate.get("identity_hints") or {}),
    }


def prompt_attendee_detail(attendee: Mapping[str, Any]) -> dict[str, str]:
    return {
        "display_name": str(attendee.get("display_name") or ""),
        "email": str(attendee.get("email") or ""),
    }


def prompt_identity_hints(identity_hints: Mapping[str, Any]) -> dict[str, Any]:
    compacted: dict[str, Any] = {}
    for email, raw_hint in identity_hints.items():
        if not isinstance(raw_hint, Mapping):
            continue
        compacted[str(email)] = {
            "email": str(raw_hint.get("email") or email),
            "possible_names": [str(name) for name in raw_hint.get("possible_names") or []],
            "slack_users": [
                prompt_slack_user(user) for user in raw_hint.get("slack_users") or [] if isinstance(user, Mapping)
            ],
            "gmail_mentions": [
                prompt_gmail_mention(mention)
                for mention in list(raw_hint.get("gmail_mentions") or [])[:PROMPT_GMAIL_MENTIONS_PER_IDENTITY_HINT]
                if isinstance(mention, Mapping)
            ],
        }
    return compacted


def prompt_contact_alias_hint(hint: Mapping[str, Any]) -> dict[str, Any]:
    raw_competing = hint.get("competing_contacts") or []
    competing_contacts = [
        {
            "canonical_name": str(item.get("canonical_name") or ""),
            "primary_email": str(item.get("primary_email") or ""),
            "organization": str(item.get("organization") or ""),
            "job_title": str(item.get("job_title") or ""),
            "recent_interaction_count": int(item.get("recent_interaction_count") or 0),
        }
        for item in raw_competing[:PROMPT_COMPETING_CONTACTS_LIMIT]
        if isinstance(item, Mapping) and str(item.get("canonical_name") or "").strip()
    ]
    return {
        "mention": str(hint.get("mention") or ""),
        "canonical_name": str(hint.get("canonical_name") or ""),
        "given_name": str(hint.get("given_name") or ""),
        "family_name": str(hint.get("family_name") or ""),
        "aliases": [str(alias) for alias in hint.get("aliases") or []],
        "primary_email": str(hint.get("primary_email") or ""),
        "organization": str(hint.get("organization") or ""),
        "job_title": str(hint.get("job_title") or ""),
        "source": str(hint.get("source") or ""),
        "source_kind": str(hint.get("source_kind") or ""),
        "account": str(hint.get("account") or ""),
        "card_id": str(hint.get("card_id") or ""),
        "is_ambiguous": bool(hint.get("is_ambiguous", False)),
        "recent_interaction_count": int(hint.get("recent_interaction_count") or 0),
        "other_given_name_match_count": int(hint.get("other_given_name_match_count") or 0),
        "competing_contacts": competing_contacts,
    }


def prompt_event_identity_hints(hints: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "event_terms": [str(term) for term in list(hints.get("event_terms") or [])[:PROMPT_EVENT_IDENTITY_TERMS_LIMIT]],
        "first_name_terms": [
            str(term) for term in list(hints.get("first_name_terms") or [])[:PROMPT_EVENT_IDENTITY_FIRST_NAMES_LIMIT]
        ],
        "warehouse_snippets": [
            prompt_event_identity_snippet(snippet)
            for snippet in list(hints.get("warehouse_snippets") or [])[:PROMPT_EVENT_IDENTITY_HINTS_LIMIT]
            if isinstance(snippet, Mapping)
        ],
    }


def prompt_event_identity_snippet(snippet: Mapping[str, Any]) -> dict[str, str]:
    return {
        "source": str(snippet.get("source") or ""),
        "occurred_at": str(snippet.get("occurred_at") or ""),
        "title": str(snippet.get("title") or "")[:240],
        "snippet": str(snippet.get("snippet") or "")[:PROMPT_EVENT_IDENTITY_SNIPPET_CHARS],
    }


def prompt_slack_user(user: Mapping[str, Any]) -> dict[str, str]:
    return {
        "name": str(user.get("name") or ""),
        "real_name": str(user.get("real_name") or ""),
        "display_name": str(user.get("display_name") or ""),
        "user_id": str(user.get("user_id") or ""),
    }


def prompt_gmail_mention(mention: Mapping[str, Any]) -> dict[str, str]:
    return {
        "from_address": str(mention.get("from_address") or ""),
        "subject": str(mention.get("subject") or "")[:240],
        "snippet": str(mention.get("snippet") or "")[:240],
    }


def enrichment_schema() -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "calendar_event_id": {"type": "string"},
            "calendar_confidence": {"type": "number"},
            "title": {"type": "string"},
            "start_at": {"type": "string"},
            "end_at": {"type": "string"},
            "participants": {"type": "array", "items": {"type": "string"}},
            "speaker_map": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "speaker_label": {
                            "type": "string",
                            "description": "Exact original speaker_label from diarized_segments, for example A, B, Speaker 1, or speaker_0.",
                        },
                        "speaker_name": {
                            "type": "string",
                            "description": "Resolved person name, or an unresolved stable label if identity is not supported.",
                        },
                        "confidence": {
                            "type": "number",
                            "description": "0 to 1 confidence that this original diarization label belongs to speaker_name.",
                        },
                        "evidence": {
                            "type": "string",
                            "description": "Brief evidence for the mapping, including uncertainty where relevant.",
                        },
                    },
                    "required": ["speaker_label", "speaker_name", "confidence", "evidence"],
                },
            },
            "speaker_turns": {
                "type": "array",
                "description": "Turn-level speaker assignments for diarization labels that carry more than one person. Empty when speaker_map already attributes every turn.",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "start_segment_index": {
                            "type": "integer",
                            "description": "First diarized_segments segment_index of this person's contiguous turn.",
                        },
                        "end_segment_index": {
                            "type": "integer",
                            "description": "Last diarized_segments segment_index of the turn, inclusive.",
                        },
                        "speaker_label": {
                            "type": "string",
                            "description": "Empty for an exact turn that names every segment in the range. A diarized speaker_label to name only that label's segments in the range, e.g. a guest's label over their whole session.",
                        },
                        "speaker_name": {
                            "type": "string",
                            "description": "Verified full name of the person speaking in these segments, or the first name exactly as introduced when no surname can be verified.",
                        },
                        "confidence": {
                            "type": "number",
                            "description": "0 to 1 confidence that speaker_name spoke every segment in the range.",
                        },
                        "evidence": {
                            "type": "string",
                            "description": "Introduction, handoff or agenda evidence for the boundary and the identity.",
                        },
                    },
                    "required": [
                        "start_segment_index",
                        "end_segment_index",
                        "speaker_label",
                        "speaker_name",
                        "confidence",
                        "evidence",
                    ],
                },
            },
            "transcript_corrections": {
                "type": "array",
                "description": "Word-level ASR fixes the pipeline applies to diarized segment text when it assembles a long recording's transcript locally. Empty when transcript is written in full.",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "segment_index": {
                            "type": "integer",
                            "description": "diarized_segments segment_index whose text holds the error.",
                        },
                        "original": {
                            "type": "string",
                            "description": "Exact substring of that segment's text as transcribed, for example 'Gemma Balajoti'.",
                        },
                        "corrected": {
                            "type": "string",
                            "description": "Replacement text, for example 'Jehn Balajadia'.",
                        },
                        "evidence": {
                            "type": "string",
                            "description": "Warehouse evidence for the spelling: contact card, email signature, calendar attendee, roster, correspondence.",
                        },
                    },
                    "required": ["segment_index", "original", "corrected", "evidence"],
                },
            },
            "transcript": {"type": "string"},
            "summary": {"type": "string"},
            "action_items": {"type": "array", "items": {"type": "string"}},
            "evidence": {"type": "array", "items": {"type": "string"}},
        },
        "required": [
            "calendar_event_id",
            "calendar_confidence",
            "title",
            "start_at",
            "end_at",
            "participants",
            "speaker_map",
            "speaker_turns",
            "transcript_corrections",
            "transcript",
            "summary",
            "action_items",
            "evidence",
        ],
    }


def enrichment_row(
    *,
    recording: Mapping[str, Any],
    result: Mapping[str, Any],
    provider: str,
    model: str,
    prompt_version: str,
    status: str,
    error: str,
    created_at: datetime,
) -> dict[str, Any]:
    result = canonicalize_result_verified_name_mentions(result)
    speaker_names = speaker_names_from_result(result)
    transcript = normalize_corrected_transcript_prefixes(
        result_transcript(result),
        speaker_names=speaker_names,
    )
    return {
        "source": voice_recording_source(recording),
        "account": str(recording.get("account", "")),
        "recording_id": str(recording.get("recording_id", "")),
        "content_sha256": str(recording.get("content_sha256", "")),
        "provider": provider,
        "model": model,
        "prompt_version": prompt_version,
        "status": status,
        "error": error,
        "calendar_event_id": str(result.get("calendar_event_id", "")),
        "calendar_confidence": float(result.get("calendar_confidence", 0) or 0),
        "title": result_title(result),
        "start_at": parse_model_datetime(result_start_at(result)),
        "end_at": parse_model_datetime(result_end_at(result)),
        "participants_json": json.dumps(result_participants(result), sort_keys=True, separators=(",", ":")),
        "transcript": transcript,
        "summary": str(result.get("summary", "")),
        "action_items_json": json.dumps(result.get("action_items") or [], sort_keys=True, separators=(",", ":")),
        "evidence_json": json.dumps(result.get("evidence") or [], sort_keys=True, separators=(",", ":")),
        "raw_result_json": json.dumps(result, sort_keys=True, separators=(",", ":")),
        "created_at": created_at,
        "sync_version": int(created_at.timestamp() * 1_000_000),
    }


def failed_enrichment_row(
    *,
    recording: Mapping[str, Any],
    provider: str,
    model: str,
    prompt_version: str,
    error: str,
    created_at: datetime,
) -> dict[str, Any]:
    return enrichment_row(
        recording=recording,
        result={
            "calendar_event_id": "",
            "calendar_confidence": 0,
            "title": "",
            "start_at": "",
            "end_at": "",
            "participants": [],
            "speaker_map": [],
            "transcript": "",
            "summary": "",
            "action_items": [],
            "evidence": [],
        },
        provider=provider,
        model=model,
        prompt_version=prompt_version,
        status="error",
        error=error,
        created_at=created_at,
    )


def speaker_names_from_result(result: Mapping[str, Any]) -> list[str]:
    speaker_map = result.get("speaker_map") or []
    if not isinstance(speaker_map, list):
        return []
    names = []
    for item in [*speaker_map, *speaker_turns_from_result(result)]:
        if isinstance(item, Mapping) and item.get("speaker_name"):
            names.append(str(item["speaker_name"]))
    return list(dict.fromkeys(names))


def speaker_turns_from_result(result: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    turns = result.get("speaker_turns") or []
    if not isinstance(turns, list):
        return []
    return [item for item in turns if isinstance(item, Mapping)]


def speaker_turn_label(item: Mapping[str, Any]) -> str:
    return str(item.get("speaker_label") or "").strip()


def speaker_turn_names_by_segment(
    result: Mapping[str, Any], transcript_segments: Sequence[Mapping[str, Any]]
) -> dict[int, str]:
    """segment_index -> verified person, from the agent's turn-level assignments.

    An entry without a speaker_label names every segment in its range (an exact
    turn); an entry with one names only that label's segments in the range (a
    session-wide "label J is this person"). Exact turns win, so a session default
    can be split turn by turn where two people share the label. Only a confident
    assignment to a real name counts; anything else leaves the segment to its
    diarization label, which is the same bar speaker_map holds.
    """
    labels = {int(segment.get("segment_index") or 0): str(segment.get("speaker_label") or "") for segment in transcript_segments}
    exact: dict[int, str] = {}
    scoped: dict[int, str] = {}
    for item in speaker_turns_from_result(result):
        name = str(item.get("speaker_name") or "").strip()
        if not name or unresolved_speaker_name_for_enrichment(name):
            continue
        if _float_or_zero(item.get("confidence")) < LOW_CONFIDENCE_RESOLVED_SPEAKER_THRESHOLD:
            continue
        start = _int_or_none(item.get("start_segment_index"))
        end = _int_or_none(item.get("end_segment_index"))
        if start is None or end is None or start > end:
            continue
        label = speaker_turn_label(item)
        for index in range(start, end + 1):
            if not label:
                exact.setdefault(index, name)
            elif labels.get(index) == label:
                scoped.setdefault(index, name)
    return {**scoped, **exact}


def speaker_turn_issues(
    result: Mapping[str, Any], transcript_segments: Sequence[Mapping[str, Any]]
) -> list[str]:
    labels = {int(segment.get("segment_index") or 0): str(segment.get("speaker_label") or "") for segment in transcript_segments}
    known = set(labels)
    known_labels = set(labels.values())
    issues: list[str] = []
    # Two exact turns, or two entries scoped to the same label, may not claim
    # one segment; an exact turn inside a label-scoped session entry is the
    # intended way to split a shared label and is allowed.
    claimed: dict[tuple[str, int], int] = {}
    for position, item in enumerate(speaker_turns_from_result(result)):
        start = _int_or_none(item.get("start_segment_index"))
        end = _int_or_none(item.get("end_segment_index"))
        if start is None or end is None:
            issues.append(f"speaker_turns[{position}] needs integer start_segment_index and end_segment_index")
            continue
        if start > end:
            issues.append(
                f"speaker_turns[{position}] start_segment_index {start} is after end_segment_index {end}"
            )
            continue
        for bound in (start, end):
            if known and bound not in known:
                issues.append(
                    f"speaker_turns[{position}] names segment_index {bound}, which is not in diarized_segments"
                )
        label = speaker_turn_label(item)
        if label and known_labels and label not in known_labels:
            issues.append(f"speaker_turns[{position}] speaker_label {label!r} is not a diarized label")
            continue
        for index in range(start, end + 1):
            if label and labels.get(index) != label:
                continue
            key = (label, index)
            if key in claimed:
                issues.append(
                    f"speaker_turns[{position}] and speaker_turns[{claimed[key]}] overlap at segment_index {index}; each segment has one speaker"
                )
                break
            claimed[key] = position
    return issues


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float_or_zero(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def canonicalize_result_verified_name_mentions(result: Mapping[str, Any]) -> dict[str, Any]:
    verified_names = verified_human_names_from_result(result)
    if not verified_names:
        return dict(result)
    return {
        str(key): (value if key == "__tool_calls" else canonicalize_value_verified_name_mentions(value, verified_names))
        for key, value in result.items()
    }


def verified_human_names_from_result(result: Mapping[str, Any]) -> list[str]:
    names: list[str] = []
    for participant in result_participants(result):
        if isinstance(participant, str) and participant.strip() and "@" not in participant:
            names.append(participant.strip())
    names.extend(speaker_names_from_result(result))

    unique: list[str] = []
    seen: set[str] = set()
    for name in names:
        normalized = name.lower()
        if normalized in seen:
            continue
        seen.add(normalized)
        unique.append(name)
    return unique


def canonicalize_value_verified_name_mentions(value: Any, verified_names: Sequence[str]) -> Any:
    if isinstance(value, str):
        return canonicalize_text_verified_name_mentions(value, verified_names=verified_names)
    if isinstance(value, list):
        return [canonicalize_value_verified_name_mentions(item, verified_names) for item in value]
    if isinstance(value, dict):
        return {
            key: canonicalize_value_verified_name_mentions(item, verified_names)
            for key, item in value.items()
        }
    return value


def protected_domain_words() -> frozenset[str]:
    """Words of known domain terms that name canonicalization must never rewrite.

    The fuzzy first-name pass rewrote every "Hack" in 27 stored transcripts --
    to "Hacker", "Jack", "Hackle" or "Zack" -- whenever a "name" one edit away
    was in play: a participant spelled Zack, or an ASR variant the agent had
    named in its evidence ("the ASR rendered Hacker Club") harvested as a
    person. A domain term is never a misspelled name.
    """
    terms = [*ASSEMBLYAI_KEYTERMS_PROMPT, *(intended for _heard, intended, _why in ASR_CONFUSION_HINTS)]
    return frozenset(word.lower() for term in terms for word in re.findall(r"[A-Za-z]+", term))


def canonicalize_text_verified_name_mentions(text: str, *, verified_names: Sequence[str]) -> str:
    if not text:
        return text
    # A word the same text also uses in lowercase ("changes", "challenge") is an
    # ordinary word, not a misheard name.
    protected = protected_domain_words() | {word for word in re.findall(r"\b[a-z]{4,}\b", text)}
    replacements: dict[str, str] = {}
    for name in verified_names:
        text = canonicalize_full_name_mentions(text, verified_name=name)
        first_name = name.split()[0] if name.split() else ""
        if len(first_name) < 4:
            continue
        for token in set(re.findall(r"\b[A-Z][A-Za-z]{3,}\b", text)):
            if token.lower() in protected:
                continue
            if should_canonicalize_name_token(token, first_name):
                replacements[token] = first_name
    for token, replacement in sorted(replacements.items(), key=lambda item: len(item[0]), reverse=True):
        text = re.sub(rf"\b{re.escape(token)}\b", replacement, text)
    return text


def canonicalize_full_name_mentions(text: str, *, verified_name: str) -> str:
    parts = verified_name.split()
    if len(parts) < 2:
        return text
    first_name = parts[0]
    last_name = parts[-1]
    if len(first_name) < 3 or len(last_name) < 4:
        return text
    pattern = re.compile(rf"\b{re.escape(first_name)}\s+([A-Z][A-Za-z]{{3,}})\b")

    protected = protected_domain_words()

    def replace(match: re.Match[str]) -> str:
        spoken_last = match.group(1)
        if spoken_last == last_name or spoken_last.lower() in protected:
            return match.group(0)
        if should_canonicalize_name_token(spoken_last, last_name):
            return f"{first_name} {last_name}"
        return match.group(0)

    return pattern.sub(replace, text)


def should_canonicalize_name_token(token: str, verified_first_name: str) -> bool:
    if token.lower() == verified_first_name.lower():
        return False
    if abs(len(token) - len(verified_first_name)) > 2:
        return False
    if token[0].lower() == verified_first_name[0].lower():
        ratio = SequenceMatcher(a=token.lower(), b=verified_first_name.lower()).ratio()
        return ratio >= 0.78 or (len(token) >= 5 and len(verified_first_name) >= 5 and ratio >= 0.6)
    token_key = phonetic_name_key(token)
    name_key = phonetic_name_key(verified_first_name)
    # Different first letters are only a spelling variant when they make the
    # same sound (Kristen/Cristen). Without this, "Hack" scored exactly 0.75
    # against "Zack" and every "Hack Club" in a transcript became "Zack Club".
    if token_key[:1] != name_key[:1]:
        return False
    return SequenceMatcher(a=token_key, b=name_key).ratio() >= 0.75


def phonetic_name_key(name: str) -> str:
    normalized = name.lower()
    if normalized[:1] in {"k", "q"}:
        normalized = "c" + normalized[1:]
    normalized = normalized.replace("y", "i")
    return normalized


def normalize_corrected_transcript_prefixes(corrected_transcript: str, *, speaker_names: Sequence[str]) -> str:
    if not corrected_transcript or not speaker_names:
        return corrected_transcript
    allowed = set(speaker_names)
    paragraphs = [paragraph.strip() for paragraph in corrected_transcript.split("\n\n")]
    normalized: list[str] = []
    current_speaker = ""
    for paragraph in paragraphs:
        if not paragraph:
            continue
        prefix, separator, rest = paragraph.partition(":")
        stripped_prefix = prefix.strip()
        if separator and stripped_prefix in allowed:
            current_speaker = stripped_prefix
            normalized.append(f"{stripped_prefix}: {rest.strip()}")
            continue
        if current_speaker and should_prefix_as_continuation(paragraph, stripped_prefix, bool(separator)):
            normalized.append(f"{current_speaker}: {paragraph}")
            continue
        normalized.append(paragraph)
    return "\n\n".join(normalized)


def should_prefix_as_continuation(paragraph: str, prefix_before_colon: str, has_colon: bool) -> bool:
    if not has_colon:
        return True
    words = prefix_before_colon.split()
    if len(words) >= 4:
        return True
    if len(prefix_before_colon) >= 40:
        return True
    if prefix_before_colon[:1].islower():
        return True
    return False


def parse_model_datetime(value: str) -> datetime:
    if not value:
        return datetime.fromtimestamp(0, tz=UTC)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return datetime.fromtimestamp(0, tz=UTC)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def parseable_model_datetime(value: str) -> bool:
    if not value:
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True
