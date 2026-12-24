from __future__ import annotations

from datetime import UTC, datetime

from personal_data_warehouse.apple_voice_memos_enrichment import (
    AGENT_USER_PROMPT_INPUT_FILE,
    AGENT_ENRICHMENT_PROMPT_VERSION,
    ContainerAgentStructuredClient,
    LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
    apply_segment_preserving_transcript_fallback,
    ensure_recording_level_fields,
    enrichment_row,
    enrichment_schema,
    enrichment_task_input,
    enrichment_user_prompt,
    event_identity_first_names,
    event_identity_terms,
    load_calendar_candidates,
    canonicalize_text_verified_name_mentions,
    count_warehouse_cli_calls,
    load_attendee_identity_hints,
    load_contact_alias_hints,
    load_enrichment_candidates,
    load_event_identity_hints,
    normalize_corrected_transcript_prefixes,
    parse_attendee_summaries,
    possible_identity_names_from_text,
    validate_enrichment_result,
    withhold_low_confidence_resolved_speaker_names,
)
from personal_data_warehouse.agent_runner import AgentRunEvent, AgentRunResult


class FakeIdentityWarehouse:
    def __init__(self) -> None:
        self.queries: list[str] = []

    def _query(self, sql):
        self.queries.append(sql)
        if "FROM @slack_users" in sql:
            return [("guest@example.com", "guest", "guest", "", "U1")]
        if "FROM @gmail_messages" in sql:
            return [("system@example.com", "Guest Person accepted their invite", "Guest Person joined")]
        return []


def test_container_agent_structured_client_keeps_prompt_and_stores_extra_input_files() -> None:
    class FakeAgent:
        def __init__(self) -> None:
            self.request = None

        def run(self, request):
            self.request = request
            now = datetime(2026, 4, 27, tzinfo=UTC)
            return AgentRunResult(
                run_id=request.run_id,
                provider=request.provider or "codex",
                model=request.model or "gpt-test",
                task_type=request.task_type,
                subject_id=request.subject_id,
                prompt_version=request.prompt_version,
                input_sha256=request.input_sha256,
                status="completed",
                final_output_json={"ok": True},
                error="",
                exit_code=0,
                started_at=now,
                completed_at=now,
                events=[],
            )

    agent = FakeAgent()
    user_prompt = "Read the extra input file and return JSON."
    large_input = '{"transcript":"' + ("hello " * 10_000) + '"}'

    result = ContainerAgentStructuredClient(agent=agent, provider="codex", model="gpt-test").create_agentic_structured(
        system_prompt="system",
        user_prompt=user_prompt,
        schema={"type": "object"},
        tools=[],
        tool_executor=lambda _name, _arguments: {},
        min_tool_calls=0,
        input_files={AGENT_USER_PROMPT_INPUT_FILE: large_input},
    )

    assert result == {"ok": True}
    assert agent.request is not None
    assert agent.request.input_files == {AGENT_USER_PROMPT_INPUT_FILE: large_input}
    assert user_prompt in agent.request.prompt
    assert large_input not in agent.request.prompt
    assert f"$AGENT_INPUT_DIR/{AGENT_USER_PROMPT_INPUT_FILE}" in agent.request.prompt


def test_validate_enrichment_result_flags_compression_short_prefixes_and_opening_loss() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "x" * 10_000},
        transcript_segments=[
            {"text": "Hey, Priya."},
            {"text": "Hey, how are you?"},
            {"text": "I'm doing great. How are you, Alex?"},
        ],
        result={
            "speaker_map": [
                {"speaker_label": "B", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
                {"speaker_label": "C", "speaker_name": "Priya Narayan", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "Alex: I'm doing great. How are you.",
        },
    )

    assert any("too compressed" in issue for issue in issues)
    assert any("first-name prefix 'Alex'" in issue for issue in issues)
    assert any("How are you, Alex" in issue for issue in issues)


def test_validate_enrichment_result_flags_same_speaker_asking_and_answering_greeting() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "speaker_map": [
                {"speaker_label": "B", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
                {"speaker_label": "C", "speaker_name": "Priya Narayan", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "\n".join(
                [
                    "Alex Rivera: Hey, Priya.",
                    "Priya Narayan: Hey, how are you?",
                    "Priya Narayan: I'm doing great. How are you, Alex?",
                    "Alex Rivera: I'm good.",
                ]
            ),
        },
    )

    assert any("same speaker asking" in issue for issue in issues)


def test_validate_enrichment_result_flags_multiple_speaker_turns_on_one_line() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "speaker_map": [
                {"speaker_label": "B", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
                {"speaker_label": "C", "speaker_name": "Priya Narayan", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "Alex Rivera: Hi. Priya Narayan: Hello.",
        },
    )

    assert any("multiple speaker turns" in issue for issue in issues)


def test_validate_enrichment_result_allows_full_attendee_prefix_outside_speaker_map() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "title": "Test",
            "start_at": "2026-04-27T14:00:00+00:00",
            "end_at": "2026-04-27T14:30:00+00:00",
            "participants": ["Alex Rivera", "Priya Narayan"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "Unresolved mixed speaker (label A)",
                    "confidence": 0.4,
                    "evidence": "mixed",
                }
            ],
            "transcript": "Alex Rivera: Hello.\nUnresolved mixed speaker (label A): Hi.",
        },
    )

    assert not any("first-name prefix" in issue for issue in issues)


def test_validate_enrichment_result_allows_local_transcript_assembly_sentinel_for_long_recordings() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[{"text": "I'm doing great. How are you, Alex?"}],
        result={
            "title": "Long Recording",
            "start_at": "2026-04-27T14:00:00+00:00",
            "end_at": "2026-04-27T14:30:00+00:00",
            "participants": ["Alex Rivera", "Priya Narayan"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
                {"speaker_label": "B", "speaker_name": "Priya Narayan", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
        },
    )

    assert not any("too compressed" in issue for issue in issues)
    assert not any("opening dialogue" in issue for issue in issues)


def test_validate_enrichment_result_flags_incomplete_attendee_names() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "participants": ["Riley", "Jordan Ellis"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Jordan Ellis", "confidence": 0.99, "evidence": "test"},
                {"speaker_label": "B", "speaker_name": "Riley", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "Jordan Ellis: Hey, Riley.\nRiley: Hey.",
        },
    )

    assert any("participants contain incomplete names" in issue for issue in issues)


def test_validate_enrichment_result_flags_attendee_email_name_hybrids() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "participants": ["Riley (riley@example.com)", "Jordan Ellis"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Jordan Ellis", "confidence": 0.99, "evidence": "test"},
                {"speaker_label": "B", "speaker_name": "Riley (riley@example.com)", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "Jordan Ellis: Hey, Riley.\nRiley (riley@example.com): Hey.",
        },
    )

    assert any("participants contain incomplete names" in issue for issue in issues)
    assert any("malformed speaker_name" in issue for issue in issues)


def test_validate_enrichment_result_flags_low_confidence_resolved_speaker_names() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "participants": ["Jordan Ellis", "Casey Morgan"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Jordan Ellis", "confidence": 0.56, "evidence": "weak"},
                {
                    "speaker_label": "B",
                    "speaker_name": "Interviewer (Casey Morgan or Taylor Reed)",
                    "confidence": 0.56,
                    "evidence": "mixed",
                },
            ],
            "transcript": "Jordan Ellis: Hello.\nInterviewer (Casey Morgan or Taylor Reed): Hi.",
        },
    )

    assert any("Jordan Ellis" in issue and "low confidence" in issue for issue in issues)
    assert any("ambiguous speaker_name" in issue for issue in issues)


def test_withhold_low_confidence_resolved_speaker_names_removes_unsafe_surnames() -> None:
    result = withhold_low_confidence_resolved_speaker_names(
        {
            "__validation_issues": [
                "speaker A maps to resolved name 'Candidate Alpha' with low confidence 0.58",
            ],
            "participants": ["Candidate Alpha", "Verified Beta"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "Candidate Alpha",
                    "confidence": 0.58,
                    "evidence": "First-name-only lookup found Candidate Alpha.",
                },
                {
                    "speaker_label": "B",
                    "speaker_name": "Verified Beta",
                    "confidence": 0.95,
                    "evidence": "Direct self-introduction.",
                },
            ],
            "transcript": "Candidate Alpha: I can help.\nVerified Beta: Thanks Candidate Alpha.",
            "summary": "Candidate Alpha and Verified Beta discussed the plan.",
            "action_items": ["Candidate Alpha will follow up."],
            "evidence": ["Warehouse lookup weakly suggested Candidate Alpha."],
        }
    )

    assert result["participants"] == ["Candidate", "Verified Beta"]
    assert result["speaker_map"][0]["speaker_name"] == "Unresolved speaker (label A)"
    assert result["speaker_map"][0]["evidence"].startswith("Withheld a low-confidence")
    assert result["transcript"].splitlines()[0] == "Unresolved speaker (label A): I can help."
    assert "Verified Beta: Thanks Candidate." in result["transcript"]
    assert "Candidate Alpha" not in str(result)
    assert "__validation_issues" not in result


def test_withhold_low_confidence_resolved_speaker_names_leaves_first_names() -> None:
    result = withhold_low_confidence_resolved_speaker_names(
        {
            "participants": ["Candidate"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "Candidate",
                    "confidence": 0.58,
                    "evidence": "Only first name known.",
                },
            ],
            "transcript": "Candidate: Hello.",
        }
    )

    assert result["participants"] == ["Candidate"]
    assert result["speaker_map"][0]["speaker_name"] == "Candidate"
    assert result["transcript"] == "Candidate: Hello."


def test_validate_enrichment_result_flags_slash_separated_candidate_speaker_names() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "participants": ["Jordan Ellis", "Casey Morgan", "Taylor Reed"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "Interviewer (mixed: Casey Morgan / Taylor Reed)",
                    "confidence": 0.56,
                    "evidence": "mixed",
                },
            ],
            "transcript": "Interviewer (mixed: Casey Morgan / Taylor Reed): Hello.",
        },
    )

    assert any("ambiguous speaker_name" in issue for issue in issues)


def test_validate_enrichment_result_flags_uncertainty_inside_speaker_name() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "participants": ["Jordan Ellis", "Casey Morgan"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "Interviewer (likely Jordan Ellis; may include Casey Morgan)",
                    "confidence": 0.56,
                    "evidence": "mixed",
                },
            ],
            "transcript": "Interviewer (likely Jordan Ellis; may include Casey Morgan): Hello.",
        },
    )

    assert any("ambiguous speaker_name" in issue for issue in issues)


def test_validate_enrichment_result_flags_person_guess_inside_unresolved_speaker_name() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "participants": ["Jordan Ellis", "Casey Morgan"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "Mixed/Unresolved (Jordan Ellis + interviewer)",
                    "confidence": 0.56,
                    "evidence": "mixed",
                },
            ],
            "transcript": "Mixed/Unresolved (Jordan Ellis + interviewer): Hello.",
        },
    )

    assert any("ambiguous speaker_name" in issue for issue in issues)


def test_validate_enrichment_result_allows_plain_mixed_unresolved_speaker_names() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=[],
        result={
            "participants": ["Jordan Ellis", "Casey Morgan"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Mixed/Unresolved Speaker (A)", "confidence": 0.56, "evidence": "mixed"},
                {"speaker_label": "B", "speaker_name": "Jordan Ellis", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "Mixed/Unresolved Speaker (A): Hello.\nJordan Ellis: Hi.",
        },
    )

    assert not any("ambiguous speaker_name" in issue for issue in issues)


def test_segment_preserving_fallback_rebuilds_compressed_transcript_with_opening_heuristic() -> None:
    segments = [
        {"segment_index": 0, "speaker_label": "A", "text": "Hey, Prya."},
        {"segment_index": 1, "speaker_label": "B", "text": "Hey, how are you?"},
        {"segment_index": 2, "speaker_label": "C", "text": "I'm doing great. How are you, Alex?"},
        {"segment_index": 3, "speaker_label": "A", "text": "I'm good."},
        {"segment_index": 4, "speaker_label": "A", "text": "We have 33 centers."},
    ]

    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 10_000},
        transcript_segments=segments,
        result={
            "__validation_issues": ["transcript is too compressed: 10 chars vs 10000 source chars"],
            "participants": ["Alex Rivera", "Priya Narayan", "Morgan Lee"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "A (mixed/unresolved)",
                    "confidence": 0.5,
                    "evidence": "mostly consistent with Morgan Lee but opening is mixed",
                },
                {"speaker_label": "B", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
                {"speaker_label": "C", "speaker_name": "Priya Narayan", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "short",
            "evidence": [],
        },
    )

    corrected = result["transcript"]
    # A mixed label stays unresolved however its evidence leans: "mostly
    # consistent with Morgan Lee" at 0.5 is the shape that put 302 turns of a
    # multi-speaker stage event under one organizer's name.
    # Consecutive segments by one speaker read as one paragraph.
    assert corrected.splitlines()[:4] == [
        "Alex Rivera: Hey, Priya. Hey, how are you?",
        "Priya Narayan: I'm doing great. How are you, Alex?",
        "Alex Rivera: I'm good.",
        "A (mixed/unresolved): We have 33 centers.",
    ]
    assert any("too compressed" in issue for issue in result["__validation_issues"])


def stage_event_segments() -> list[dict]:
    return [
        {"segment_index": 0, "speaker_label": "A", "text": "Welcome, everyone. Please welcome our first speaker."},
        {"segment_index": 1, "speaker_label": "C", "text": "Thank you. I want to talk about open science."},
        {"segment_index": 2, "speaker_label": "C", "text": "Funding should follow the work."},
        {"segment_index": 3, "speaker_label": "A", "text": "Thank you. Next up is our second speaker."},
        {"segment_index": 4, "speaker_label": "C", "text": "Thanks. My talk is about civic institutions."},
        {"segment_index": 5, "speaker_label": "C", "text": "And how they decay."},
    ]


def test_speaker_turns_split_one_mixed_label_into_the_people_who_spoke() -> None:
    """Diarization gave three stage speakers one label; the agenda tells them apart.

    speaker_map can only say a label is mixed. speaker_turns lets the agent put
    a verified person on a contiguous run of segments -- from on-stage
    introductions and the event agenda -- and local assembly applies it.
    """
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=stage_event_segments(),
        result={
            "participants": ["Morgan Lee", "Riley Chen", "Jordan Ellis"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Morgan Lee", "confidence": 0.95, "evidence": "host"},
                {
                    "speaker_label": "C",
                    "speaker_name": "Unresolved mixed speaker (label C)",
                    "confidence": 0.3,
                    "evidence": "every stage speaker",
                },
            ],
            "speaker_turns": [
                {
                    "start_segment_index": 1,
                    "end_segment_index": 2,
                    "speaker_name": "Riley Chen",
                    "confidence": 0.95,
                    "evidence": "introduced as the first speaker; agenda order",
                },
                {
                    "start_segment_index": 4,
                    "end_segment_index": 5,
                    "speaker_name": "Jordan Ellis",
                    "confidence": 0.93,
                    "evidence": "introduced second; talk title matches the agenda",
                },
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": [],
        },
    )

    assert result["transcript"].splitlines() == [
        "Morgan Lee: Welcome, everyone. Please welcome our first speaker.",
        "Riley Chen: Thank you. I want to talk about open science. Funding should follow the work.",
        "Morgan Lee: Thank you. Next up is our second speaker.",
        "Jordan Ellis: Thanks. My talk is about civic institutions. And how they decay.",
    ]


def test_speaker_turns_below_the_confidence_bar_or_unresolved_do_not_name_anyone() -> None:
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=stage_event_segments(),
        result={
            "participants": ["Morgan Lee", "Riley Chen"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Morgan Lee", "confidence": 0.95, "evidence": "host"},
                {"speaker_label": "C", "speaker_name": "Unresolved speaker (label C)", "confidence": 0.3, "evidence": "mixed"},
            ],
            "speaker_turns": [
                {
                    "start_segment_index": 1,
                    "end_segment_index": 2,
                    "speaker_name": "Riley Chen",
                    "confidence": 0.6,
                    "evidence": "a guess",
                },
                {
                    "start_segment_index": 4,
                    "end_segment_index": 5,
                    "speaker_name": "Unresolved speaker",
                    "confidence": 0.95,
                    "evidence": "unknown",
                },
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": [],
        },
    )

    prefixes = [line.split(":", 1)[0] for line in result["transcript"].splitlines()]
    assert prefixes == [
        "Morgan Lee",
        "Unresolved speaker (label C)",
        "Morgan Lee",
        "Unresolved speaker (label C)",
    ]


def test_validate_flags_speaker_turns_that_do_not_fit_the_segments() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "short"},
        transcript_segments=stage_event_segments(),
        result={
            "title": "t",
            "start_at": "2026-10-03T23:00:00Z",
            "end_at": "2026-10-04T02:00:00Z",
            "participants": ["Riley Chen", "Jordan Ellis"],
            "speaker_map": [],
            "speaker_turns": [
                {"start_segment_index": 2, "end_segment_index": 1, "speaker_name": "Riley Chen", "confidence": 0.95, "evidence": "e"},
                {"start_segment_index": 4, "end_segment_index": 99, "speaker_name": "Jordan Ellis", "confidence": 0.95, "evidence": "e"},
                {"start_segment_index": 0, "end_segment_index": 1, "speaker_name": "Riley Chen", "confidence": 0.95, "evidence": "e"},
                {"start_segment_index": 1, "end_segment_index": 3, "speaker_name": "Jordan Ellis", "confidence": 0.95, "evidence": "e"},
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
        },
    )

    turn_issues = [issue for issue in issues if issue.startswith("speaker_turns")]
    assert any("start_segment_index 2 is after end_segment_index 1" in issue for issue in turn_issues)
    assert any("segment_index 99" in issue for issue in turn_issues)
    assert any("overlap" in issue for issue in turn_issues)


def test_enrichment_schema_requires_speaker_turns() -> None:
    schema = enrichment_schema()
    turns = schema["properties"]["speaker_turns"]
    assert "speaker_turns" in schema["required"]
    assert turns["type"] == "array"
    item = turns["items"]
    assert item["additionalProperties"] is False
    assert set(item["required"]) == set(item["properties"]) == {
        "start_segment_index",
        "end_segment_index",
        "speaker_label",
        "speaker_name",
        "confidence",
        "evidence",
    }


def test_transcript_corrections_reach_a_locally_assembled_transcript() -> None:
    """A long recording's verified spellings must land in its transcript.

    A 2026-10-12 meeting (names changed) was assembled from raw segments, so
    "Gemma Exampel" (for Jenna Example) survived even where the agent had
    verified a spelling: it could only write it into evidence. Fixes are scoped
    to their segment, so a real Gemma in another segment is left alone.
    """
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[
            {"segment_index": 0, "speaker_label": "A", "text": "I help while Gemma's out. Gemma Exampel runs it."},
            {"segment_index": 1, "speaker_label": "B", "text": "Gemma Sample shipped a project."},
            {"segment_index": 2, "speaker_label": "A", "text": "Robin Sampel from Acme."},
        ],
        result={
            "participants": ["Casey Example", "Zach Latta"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Casey Example", "confidence": 0.95, "evidence": "e"},
                {"speaker_label": "B", "speaker_name": "Zach Latta", "confidence": 0.95, "evidence": "e"},
            ],
            "speaker_turns": [],
            "transcript_corrections": [
                {"segment_index": 0, "original": "Gemma's", "corrected": "Jenna's", "evidence": "contact card"},
                {"segment_index": 0, "original": "Gemma Exampel", "corrected": "Jenna Example", "evidence": "contact card"},
                {"segment_index": 2, "original": "Robin Sampel", "corrected": "Robin Sample", "evidence": "Acme correspondence"},
                {"segment_index": 2, "original": "not in the text", "corrected": "ignored", "evidence": "e"},
                {"segment_index": 99, "original": "Gemma", "corrected": "Jenna", "evidence": "no such segment"},
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": [],
        },
    )

    assert result["transcript"].splitlines() == [
        "Casey Example: I help while Jenna's out. Jenna Example runs it.",
        "Zach Latta: Gemma Sample shipped a project.",
        "Casey Example: Robin Sample from Acme.",
    ]


def test_enrichment_schema_requires_transcript_corrections() -> None:
    schema = enrichment_schema()
    corrections = schema["properties"]["transcript_corrections"]
    assert "transcript_corrections" in schema["required"]
    item = corrections["items"]
    assert item["additionalProperties"] is False
    assert set(item["required"]) == set(item["properties"]) == {"segment_index", "original", "corrected", "evidence"}


def test_enrichment_prompt_says_long_transcripts_change_only_through_corrections() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)
    assert "transcript_corrections is the only way a fix reaches the transcript" in prompt
    assert "mentioned but not present" in prompt


def test_enrichment_prompt_teaches_turn_level_speakers_from_the_agenda() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)
    assert "speaker_turns" in prompt
    assert "agenda" in prompt
    assert AGENT_ENRICHMENT_PROMPT_VERSION == "apple-voice-memo-enrichment-agent-v13"


def test_enrichment_prompt_teaches_that_a_voicemail_is_the_caller_alone() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)
    assert "call_metadata.kind is voicemail" in prompt
    assert "Zach does not speak in it" in prompt
    assert "Voicemail from <caller>" in prompt


def test_segment_preserving_fallback_assembles_local_transcript_sentinel() -> None:
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[{"segment_index": 0, "speaker_label": "A", "text": "Hello there."}],
        result={
            "participants": ["Alex Rivera"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": [],
        },
    )

    assert result["transcript"] == "Alex Rivera: Hello there."
    assert any("assembled locally" in evidence for evidence in result["evidence"])


def test_segment_preserving_fallback_does_not_use_context_phrases_as_speaker_names() -> None:
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[{"segment_index": 0, "speaker_label": "A", "text": "Hello there."}],
        result={
            "participants": ["Riley Chen"],
            "speaker_map": [
                {
                    "speaker_label": "A",
                    "speaker_name": "Unresolved mixed speaker (label A)",
                    "confidence": 0.4,
                    "evidence": "Before Riley joins, this label contains setup banter.",
                },
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": ["Before Riley joins, this label contains setup banter."],
        },
    )

    assert result["transcript"] == "Unresolved mixed speaker (label A): Hello there."
    assert "Before Riley:" not in result["transcript"]


def test_name_canonicalization_handles_close_first_name_variant() -> None:
    assert (
        canonicalize_text_verified_name_mentions(
            "Hey, Prya.",
            verified_names=["Priya Narayan"],
        )
        == "Hey, Priya."
    )


def test_name_canonicalization_handles_full_name_variant_from_evidence() -> None:
    assert (
        canonicalize_text_verified_name_mentions(
            "I went on a walk with Robyn Correct.",
            verified_names=["Robin Correct"],
        )
        == "I went on a walk with Robin Correct."
    )


def test_segment_preserving_fallback_uses_tool_evidence_names_for_asr_variants() -> None:
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 5_000},
        transcript_segments=[{"segment_index": 0, "speaker_label": "A", "text": "I spoke with Robyn Correct."}],
        result={
            "__validation_issues": ["transcript is too compressed: 10 chars vs 5000 source chars"],
            "__tool_calls": [
                {
                    "name": "sql",
                    "output": {
                        "csv": "subject,snippet\nRobin Correct,Great connection with Robin Correct",
                    },
                }
            ],
            "participants": ["Alex Rivera"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
            ],
            "transcript": "short",
            "evidence": [],
        },
    )

    assert "Robin Correct" in result["transcript"]
    assert "Robyn Correct" not in result["transcript"]


def test_normalize_corrected_transcript_prefixes_carries_obvious_continuations() -> None:
    corrected = normalize_corrected_transcript_prefixes(
        "Alex Rivera: Hello.\n\nThis is a continuation: with a colon.\n\nUnknown: Leave this alone.\n\nRiley: Hi.",
        speaker_names=["Alex Rivera", "Riley"],
    )

    assert "Alex Rivera: This is a continuation: with a colon." in corrected
    assert "Unknown: Leave this alone." in corrected
    assert "Riley: Hi." in corrected


def test_parse_attendee_summaries_reads_calendar_json() -> None:
    attendees = parse_attendee_summaries('[{"email":"a@example.com"},{"displayName":"Person"}]')

    assert attendees == ["a@example.com", "Person"]


def test_load_attendee_identity_hints_extracts_possible_full_names_without_hardcoding() -> None:
    warehouse = FakeIdentityWarehouse()
    hints = load_attendee_identity_hints(
        warehouse,
        [{"display_name": "", "email": "guest@example.com"}],
    )

    assert hints["guest@example.com"]["possible_names"] == ["Guest Person"]
    assert hints["guest@example.com"]["gmail_mentions"][0]["subject"] == "Guest Person accepted their invite"
    gmail_query = next(query for query in warehouse.queries if "FROM @gmail_messages" in query)
    assert "ILIKE" in gmail_query
    assert "is_deleted = 0" in gmail_query
    assert "position(lower" not in gmail_query


def test_possible_identity_names_from_text_reads_capitalized_full_names() -> None:
    assert "Guest Person" in possible_identity_names_from_text("Guest Person accepted their invite")


def test_enrichment_schema_uses_simplified_output_fields() -> None:
    schema = enrichment_schema()

    assert "transcript" in schema["properties"]
    assert "title" in schema["properties"]
    assert "start_at" in schema["properties"]
    assert "end_at" in schema["properties"]
    assert "participants" in schema["properties"]
    assert "cleaned_transcript" not in schema["properties"]
    assert "corrected_transcript" not in schema["properties"]
    assert "meeting_notes" not in schema["properties"]
    assert "topics" not in schema["properties"]
    assert "transcript" in schema["required"]
    assert "participants" in schema["required"]


def test_enrichment_user_prompt_includes_task_rules_and_input_file_reference() -> None:
    prompt = enrichment_user_prompt(
        input_file=AGENT_USER_PROMPT_INPUT_FILE,
    )

    assert f"$AGENT_INPUT_DIR/{AGENT_USER_PROMPT_INPUT_FILE}" in prompt
    assert "source of truth for speaker turns" in prompt
    assert "Do not invent generic speaker labels" in prompt
    assert "Transcript attribution is turn-level" in prompt
    assert "below 0.9 confidence" in prompt
    assert "Hard requirements: accurate date/time" in prompt
    assert "full name can be resolved" in prompt
    assert "calendar attendee emails plus Slack/email identity evidence" in prompt
    assert "event_identity_hints" in prompt
    assert "event's likely team, staff, organizers, roster, and attendees" in prompt
    assert "Prefer event-specific organizer/team/roster evidence" in prompt
    assert "global first-name Slack user result is not enough" in prompt
    assert "relevant_tables" not in prompt
    assert "calendar_events(account" not in prompt
    assert "identity_hints" in prompt
    assert "Audit every diarized speaker_label" in prompt
    assert "NAME is the addressee, not the speaker" in prompt
    assert "opening small talk" in prompt
    assert "How are you, PERSON?" in prompt
    assert "Hack Club not Hat Club" in prompt
    assert "Hackatime not Hackertime" in prompt
    assert "Stardance not Start Dance" in prompt
    assert "Personal journal entries or ad-hoc voice notes are valid outputs" in prompt
    assert LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL in prompt
    assert '"speaker_label": "A"' not in prompt


def test_enrichment_task_input_includes_diarized_segments_and_recording_context() -> None:
    task_input = enrichment_task_input(
        recording={"recording_id": "rec1", "recorded_at": datetime(2026, 4, 27, tzinfo=UTC), "title": "Title"},
        calendar_candidates=[],
        transcript_segments=[
            {
                "segment_index": 0,
                "speaker_label": "A",
                "start_ms": 0,
                "end_ms": 1000,
                "confidence": 0.9,
                "text": "Hello",
            }
        ],
        contact_alias_hints=[
            {
                "mention": "Ace",
                "canonical_name": "Taylor Example",
                "given_name": "Taylor",
                "family_name": "Example",
                "aliases": ["Ace"],
                "primary_email": "taylor@example.com",
                "source": "google_people",
                "source_kind": "google_contacts",
                "account": "account@example.com",
                "card_id": "people/c1",
                "is_ambiguous": True,
                "other_given_name_match_count": 2,
                "competing_contacts": [
                    {
                        "canonical_name": "Ace Rivera",
                        "primary_email": "ace@example.com",
                        "organization": "Example Org",
                        "job_title": "Lead",
                    }
                ],
            }
        ],
        event_identity_hints={
            "event_terms": ["Launch Week"],
            "first_name_terms": ["Nova"],
            "warehouse_snippets": [
                {
                    "source": "google_drive_file_texts",
                    "occurred_at": "2026-04-20T10:00:00+00:00",
                    "title": "Launch Week Team Plan",
                    "snippet": "Nova is listed with the Launch Week organizing team.",
                }
            ],
        },
    )

    assert '"speaker_label": "A"' in task_input
    assert "recorded_at_interpretations" not in task_input
    assert "diarized_segments" in task_input
    assert "contact_alias_hints" in task_input
    assert "Taylor Example" in task_input
    assert "Ace Rivera" in task_input
    assert '"is_ambiguous": true' in task_input
    assert '"other_given_name_match_count": 2' in task_input
    assert "event_identity_hints" in task_input
    assert "Launch Week Team Plan" in task_input
    assert "source of truth for speaker turns" not in task_input


def test_enrichment_task_input_omits_raw_provider_payload_fields() -> None:
    task_input = enrichment_task_input(
        recording={
            "recording_id": "rec1",
            "recorded_at": datetime(2026, 4, 27, tzinfo=UTC),
            "title": "Title",
            "transcript_text": "Transcript text",
            "raw_result_json": "LEAK_RECORDING_RAW",
        },
        calendar_candidates=[
            {
                "event_id": "event1",
                "summary": "Meeting",
                "start_at": "2026-04-27T10:00:00+00:00",
                "end_at": "2026-04-27T10:30:00+00:00",
                "location": "Zoom",
                "attendees": ["Guest Person"],
                "attendee_details": [{"display_name": "Guest Person", "email": "guest@example.com"}],
                "identity_hints": {
                    "guest@example.com": {
                        "email": "guest@example.com",
                        "possible_names": ["Guest Person"],
                        "gmail_mentions": [
                            {"from_address": "a@example.com", "subject": f"subject {index}", "snippet": "snippet"}
                            for index in range(10)
                        ],
                        "raw_result_json": "LEAK_HINT_RAW",
                    }
                },
                "raw_json": "LEAK_EVENT_RAW",
            }
        ],
        transcript_segments=[
            {
                "segment_index": 0,
                "speaker_label": "A",
                "start_ms": 0,
                "end_ms": 1000,
                "confidence": 0.9,
                "text": "Hello",
                "words_json": "LEAK_WORDS",
                "raw_result_json": "LEAK_SEGMENT_RAW",
            }
        ],
        event_identity_hints={
            "event_terms": ["Launch Week"],
            "first_name_terms": ["Nova"],
            "warehouse_snippets": [
                {
                    "source": "gmail_messages",
                    "occurred_at": "2026-04-20T10:00:00+00:00",
                    "title": "Launch Week",
                    "snippet": "Nova is coordinating Launch Week.",
                    "raw_result_json": "LEAK_EVENT_HINT_RAW",
                }
            ],
            "raw_result_json": "LEAK_EVENT_HINT_ROOT",
        },
    )

    assert "LEAK_" not in task_input
    assert "words_json" not in task_input
    assert "raw_result_json" not in task_input
    assert "subject 0" in task_input
    assert "subject 3" not in task_input


def test_event_identity_terms_and_first_names_use_event_context() -> None:
    recording = {
        "title": "Voice memo",
        "transcript_text": "At Launch Week, Nova asks Quill about the organizing team.",
    }
    transcript_segments = [
        {
            "segment_index": 0,
            "speaker_label": "A",
            "start_ms": 0,
            "end_ms": 1000,
            "confidence": 0.9,
            "text": "At Launch Week, Nova asks Quill about the organizing team.",
        }
    ]

    terms = event_identity_terms(
        recording=recording,
        calendar_candidates=[{"summary": "Launch Week - Team Dinner"}],
        transcript_segments=transcript_segments,
    )
    first_names = event_identity_first_names(
        recording=recording,
        transcript_segments=transcript_segments,
        event_terms=terms,
    )

    assert "Launch Week" in terms
    assert "Nova" in first_names
    assert "Quill" in first_names
    assert "Launch" not in first_names


def test_load_event_identity_hints_queries_event_specific_context() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            if "FROM @google_drive_file_texts" in sql:
                return [
                    (
                        datetime(2026, 4, 20, tzinfo=UTC),
                        "Launch Week Team Plan",
                        "Nova and Quill are listed on the Launch Week organizing team.",
                    )
                ]
            if "FROM @gmail_messages" in sql:
                return [
                    (
                        datetime(2026, 4, 21, tzinfo=UTC),
                        "lead@example.com",
                        "Launch Week roster",
                        "Nova is coordinating Launch Week.",
                    )
                ]
            if "FROM @search_text(" in sql and "ARRAY['slack']" in sql:
                return [
                    (
                        datetime(2026, 4, 22, tzinfo=UTC),
                        "Coordinator",
                        "Quill is helping staff Launch Week.",
                    )
                ]
            if "FROM @marts_messages_messages" in sql:
                return [
                    (
                        datetime(2026, 4, 23, tzinfo=UTC),
                        "Nova Example",
                        "Launch Week dinner is at 7, Quill is bringing the slides",
                    )
                ]
            return []

    hints = load_event_identity_hints(
        Warehouse(),
        recording={
            "recording_id": "rec1",
            "recorded_at": datetime(2026, 4, 27, tzinfo=UTC),
            "title": "Voice memo",
            "transcript_text": "At Launch Week, Nova asks Quill about the plan.",
        },
        calendar_candidates=[{"summary": "Launch Week - Team Dinner"}],
        transcript_segments=[],
    )

    assert "Launch Week" in hints["event_terms"]
    assert "Nova" in hints["first_name_terms"]
    assert "Quill" in hints["first_name_terms"]
    # iMessage and WhatsApp reach the agent through the conforming chat mart
    # (C5): a person known only from a text thread was invisible before.
    assert {snippet["source"] for snippet in hints["warehouse_snippets"]} == {
        "google_drive_file_texts",
        "gmail_messages",
        "slack_messages",
        "marts_messages_messages",
    }
    assert any("google_drive_file_texts" in query for query in queries)
    assert any("gmail_messages" in query for query in queries)
    assert not any("@slack_messages" in query for query in queries), (
        "Slack hints come from timeline search, not a scan of the raw Slack heap"
    )
    assert all("Launch Week" in query for query in queries)
    assert all("Nova" in query for query in queries)


def test_slack_event_identity_hints_come_from_bm25_search_and_keep_the_event_and_person_rule() -> None:
    """The Slack hint lookup searches the timeline instead of scanning base_slack.

    The raw ILIKE scan over a 104-day window read 144 GB in 19 hours on
    production (2026-10-27) and evicted the search indexes agents read. Search
    returns candidates for any term, so the old SQL predicate -- an event term
    AND a person or team term, inside the window -- is applied to them here.
    """
    from personal_data_warehouse.apple_voice_memos_enrichment import load_slack_event_identity_snippets

    queries: list[str] = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return [
                (datetime(2026, 4, 20, tzinfo=UTC), "Coordinator", "Quill is helping staff Launch Week."),
                (datetime(2026, 4, 25, tzinfo=UTC), "Coordinator", "Nova booked the room for Launch Week."),
                (datetime(2026, 4, 26, tzinfo=UTC), "Someone", "Launch Week is next month."),
                (datetime(2026, 4, 24, tzinfo=UTC), "Someone", "Nova and Quill had lunch."),
                (datetime(2025, 12, 1, tzinfo=UTC), "Old", "Nova on Launch Week, last year."),
                (datetime(2026, 6, 1, tzinfo=UTC), "Late", "Nova on Launch Week, too late."),
            ]

    snippets = load_slack_event_identity_snippets(
        Warehouse(),
        {"recorded_at": datetime(2026, 4, 27, tzinfo=UTC)},
        ["Launch Week"],
        ["Nova", "Quill"],
    )

    [sql] = queries
    assert "FROM @search_text(" in sql
    assert "ARRAY['slack']::text[]" in sql
    assert "'Launch Week Nova Quill'" in sql
    assert "'2026-01-27T00:00:00+00:00'::timestamptz" in sql, "the window's start is pushed into search"
    assert "@slack_messages" not in sql and "ILIKE" not in sql
    assert [snippet["snippet"] for snippet in snippets] == [
        "Nova booked the room for Launch Week.",
        "Quill is helping staff Launch Week.",
    ], "event AND person, inside the window, newest first"
    assert {snippet["source"] for snippet in snippets} == {"slack_messages"}


def test_slack_event_identity_hints_survive_a_failed_search() -> None:
    from personal_data_warehouse.apple_voice_memos_enrichment import load_slack_event_identity_snippets

    class Warehouse:
        def _query(self, sql):
            raise RuntimeError("canceling statement due to statement timeout")

    assert load_slack_event_identity_snippets(Warehouse(), {}, ["Launch Week"], ["Nova"]) == []


def test_load_contact_alias_hints_reads_human_edited_contact_nicknames() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return [
                (
                    "Ace",
                    "google_people",
                    "account@example.com",
                    "google_contacts",
                    "people/c1",
                    "Taylor Example",
                    "Taylor",
                    "Example",
                    "taylor@example.com",
                    "",
                    "",
                    '[{"value":"Ace"}]',
                    0,
                    "[]",
                )
            ]

    hints = load_contact_alias_hints(
        Warehouse(),
        recording={"title": "Call", "transcript_text": "Talked to Ace about launch."},
        transcript_segments=[],
    )

    assert "jsonb_array_elements(c.nicknames)" in queries[0]
    assert "competing_given_name_contacts" in queries[0]
    assert hints == [
        {
            "mention": "Ace",
            "canonical_name": "Taylor Example",
            "given_name": "Taylor",
            "family_name": "Example",
            "primary_email": "taylor@example.com",
            "organization": "",
            "job_title": "",
            "aliases": ["Ace"],
            "source": "google_people",
            "source_kind": "google_contacts",
            "account": "account@example.com",
            "card_id": "people/c1",
            "is_ambiguous": False,
            "recent_interaction_count": 0,
            "other_given_name_match_count": 0,
            "competing_contacts": [],
        }
    ]


def test_load_contact_alias_hints_marks_nickname_colliding_with_given_name_ambiguous() -> None:
    class Warehouse:
        def _query(self, sql):
            if "competing_given_name_contacts" in sql:
                return [
                    (
                        "Alex",
                        "google_people",
                        "account@example.com",
                        "google_contacts",
                        "people/c2",
                        "Alexander Vance",
                        "Alexander",
                        "Vance",
                        "alexvance@example.org",
                        "Example Org",
                        "Fellow",
                        '[{"value":"Alex"}]',
                        2,
                        '[{"canonical_name":"Alex Chen","primary_email":"alex@other.example","emails":["alex@other.example"],"organization":"Other Org","job_title":""},{"canonical_name":"Alex Rivera","primary_email":"alex@example.org","emails":["alex@example.org"],"organization":"Example Org","job_title":"Tech Lead"}]',
                    )
                ]
            if "@marts_messages_messages" in sql:
                return [("alex rivera", 42)]
            if "@gmail_messages" in sql:
                return [("alex@example.org", 15), ("alexvance@example.org", 2)]
            if "@calendar_events" in sql:
                return [('[{"email":"alex@example.org"}]',), ('[{"email":"alexvance@example.org"}]',)]
            return []

    hints = load_contact_alias_hints(
        Warehouse(),
        recording={"title": "Call", "transcript_text": "Thanks for joining, Alex.", "recorded_at": datetime(2026, 3, 10, tzinfo=UTC)},
        transcript_segments=[],
    )

    assert len(hints) == 1
    assert hints[0]["canonical_name"] == "Alexander Vance"
    assert hints[0]["is_ambiguous"] is True
    assert hints[0]["recent_interaction_count"] == 3
    assert hints[0]["other_given_name_match_count"] == 2
    # Close collaborator Alex Rivera ranks #1 ahead of alphabetically earlier Alex Chen
    assert [c["canonical_name"] for c in hints[0]["competing_contacts"]] == ["Alex Rivera", "Alex Chen"]
    assert hints[0]["competing_contacts"][0]["recent_interaction_count"] == 58
    assert hints[0]["competing_contacts"][1]["recent_interaction_count"] == 0


def test_enrichment_runner_does_not_blindly_rewrite_contact_nicknames(monkeypatch) -> None:
    from personal_data_warehouse import apple_voice_memos_enrichment as module

    assert not hasattr(module, "apply_contact_alias_corrections")

    class AliasClient:
        model = "test-model"

        def create_agentic_structured(self, **_kwargs):
            return {
                "calendar_event_id": "",
                "calendar_confidence": 0.0,
                "title": "Planning call with Alex",
                "start_at": "2026-03-10T15:00:00+00:00",
                "end_at": "2026-03-10T15:30:00+00:00",
                "participants": ["Jordan Example", "Alex Rivera"],
                "speaker_map": [
                    {"speaker_label": "A", "speaker_name": "Jordan Example", "confidence": 0.99, "evidence": "host"},
                    {"speaker_label": "B", "speaker_name": "Alex Rivera", "confidence": 0.95, "evidence": "project thread"},
                ],
                "speaker_turns": [],
                "transcript_corrections": [],
                "transcript": "Jordan Example: Thanks for joining, Alex.\n\nAlex Rivera: The draft is ready.",
                "summary": "Jordan and Alex Rivera reviewed the draft. Alex shared next steps.",
                "action_items": ["Follow up with Alex."],
                "evidence": ["Project thread says Alex owns the draft."],
            }

    candidate = {
        "source": "android_call_recordings",
        "account": "account@example.com",
        "recording_id": "call-1",
        "content_sha256": "sha",
        "recorded_at": datetime(2026, 3, 10, 15, 0, 0, tzinfo=UTC),
        "title": "Call",
        "transcript_text": "Thanks for joining, Alex.",
        "provider_transcript_id": "tx-1",
    }
    warehouse = _RunnerWarehouse("tx-1")
    monkeypatch.setattr(module, "load_enrichment_candidates", lambda *_a, **_k: [dict(candidate)])
    monkeypatch.setattr(module, "load_calendar_candidates", lambda *_a, **_k: [])
    monkeypatch.setattr(
        module,
        "load_transcript_segments",
        lambda *_a, **_k: [{"segment_index": 0, "speaker_label": "A", "start_ms": 0, "end_ms": 1000, "text": "Thanks for joining, Alex."}],
    )
    monkeypatch.setattr(
        module,
        "load_contact_alias_hints",
        lambda *_a, **_k: [
            {
                "mention": "Alex",
                "canonical_name": "Alexander Vance",
                "given_name": "Alexander",
                "family_name": "Vance",
                "aliases": ["Alex"],
                "is_ambiguous": True,
                "other_given_name_match_count": 2,
                "competing_contacts": [{"canonical_name": "Alex Rivera", "primary_email": "alex@example.org"}],
            }
        ],
    )
    monkeypatch.setattr(module, "load_event_identity_hints", lambda *_a, **_k: {})
    monkeypatch.setattr(module, "current_provider_transcript_id", lambda wh, _recording: wh.current_transcript_id)

    module.VoiceMemosEnrichmentRunner(warehouse=warehouse, client=AliasClient(), logger=_Logger()).sync(limit=1)

    assert len(warehouse.enrichment_rows) == 1
    row = warehouse.enrichment_rows[0]
    assert "Alexander" not in row["title"]
    assert "Alexander" not in row["summary"]
    assert "Alexander" not in row["transcript"]
    assert "Alexander" not in row["evidence_json"]
    assert "Thanks for joining, Alex." in row["transcript"]
    assert "Alex owns the draft." in row["evidence_json"]


def test_enrichment_prompt_treats_contact_nicknames_as_non_authoritative_candidates() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)

    assert "NOT a source of truth" in prompt
    assert "competing_contacts" in prompt
    assert "recent_interaction_count" in prompt
    assert "explicit prior identity clarification" in prompt
    assert "unrelated email or a contact nickname alone is never evidence" in prompt
    assert "keep the name exactly as spoken" in prompt
    assert "source-of-truth candidate" not in prompt
    assert "merely exact contact match" not in prompt


def test_load_enrichment_candidates_scans_all_recording_history_without_limit() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=None,
    )

    assert "f.recorded_at >=" not in queries[0]
    assert "LIMIT" not in queries[0]
    # The mart, never the raw table: enrichment serves the voice DOMAIN, and
    # scanning one source's raw rows is what left the second source with no
    # summaries at all.
    assert "FROM @marts_voice_memos_recordings AS f" in queries[0]
    assert "@apple_voice_memos_files" not in queries[0]
    assert "INNER JOIN @apple_voice_memos_transcription_runs AS r" in queries[0]
    assert "FROM @apple_voice_memos_enrichments" in queries[0]
    assert "r.content_sha256" in queries[0]
    assert "f.content_sha256 = r.content_sha256" in queries[0]
    assert "e.content_sha256 = r.content_sha256" in queries[0]
    assert "AND prompt_version = 'test-prompt'\n              AND status = 'completed'" not in queries[0]
    assert "COALESCE(a.error_attempts, 0) < 5" in queries[0]


def test_load_enrichment_candidates_keeps_limit_when_configured() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=12,
    )

    assert "LIMIT 12" in queries[0]


def test_load_enrichment_candidates_can_force_current_prompt_version() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=1,
        force_prompt_version=True,
    )

    assert "AND prompt_version = 'test-prompt'\n              AND status = 'completed'" in queries[0]


def test_load_enrichment_candidates_can_force_current_prompt_version_since_a_date() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=1,
        force_prompt_version_since=datetime(2026, 9, 14, tzinfo=UTC),
    )

    # An older prompt's enrichment still counts as done for a recording made
    # before the cutoff, and no longer counts for one made on or after it.
    assert (
        "AND (e.prompt_version = 'test-prompt' OR "
        "COALESCE(f.recorded_at, f.ingested_at, TIMESTAMPTZ '1970-01-01 00:00:00+00') "
        "< '2026-09-14T00:00:00+00:00'::timestamptz)"
    ) in queries[0]
    assert "AND prompt_version = 'test-prompt'\n              AND status = 'completed'" not in queries[0]


def test_load_enrichment_candidates_without_force_since_ignores_prompt_version() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=1,
    )

    assert "e.prompt_version" not in queries[0]


def test_load_enrichment_candidates_does_not_use_model_for_completion_and_failure_identity() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=1,
    )

    assert "model =" not in queries[0]


def test_load_enrichment_candidates_uses_agent_error_budget() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=1,
        max_error_attempts=7,
    )

    assert "FROM @agent_runs" in queries[0]
    assert "FROM @apple_voice_memos_enrichments" in queries[0]
    assert "provider = 'codex'" in queries[0]
    assert "provider = 'agent_codex'" in queries[0]
    assert "prompt_version = 'test-prompt'" not in queries[0].split("count(*) AS error_attempts", 1)[1]
    assert "failures.failed_at >= r.completed_at" in queries[0]
    assert "COALESCE(a.error_attempts, 0) < 7" in queries[0]


def test_load_enrichment_candidates_can_disable_agent_error_budget() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(
        Warehouse(),
        provider="agent_codex",
        prompt_version="test-prompt",
        limit=1,
        max_error_attempts=0,
    )

    assert "FROM @agent_runs" not in queries[0]
    assert "error_attempts" not in queries[0]


def test_ensure_recording_level_fields_fills_no_calendar_outputs() -> None:
    result = ensure_recording_level_fields(
        recording={
            "recorded_at": datetime(2026, 4, 27, 14, 0, tzinfo=UTC),
        },
        transcript_segments=[{"end_ms": 90_000}],
        result={
            "calendar_event_id": "",
            "calendar_confidence": 0,
            "title": "",
            "start_at": "",
            "end_at": "",
            "evidence": [],
        },
    )

    assert result["title"] == "Voice Memo 2026-04-27 14:00 UTC"
    assert result["start_at"] == "2026-04-27T14:00:00+00:00"
    assert result["end_at"] == "2026-04-27T14:01:30+00:00"
    assert any("No matching calendar event" in evidence for evidence in result["evidence"])


def test_load_calendar_candidates_searches_around_the_absolute_recorded_at_only() -> None:
    """recorded_at is the store's ZDATE, an absolute instant, since 2026-10-16.

    It used to be the filename's wall-clock stamp read as UTC, so the search
    also tried that stamp as New York wall time. Searching the second anchor
    now would offer events four hours away as if they fit.
    """
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_calendar_candidates(Warehouse(), {"recorded_at": datetime(2026, 4, 23, 11, 10, tzinfo=UTC)})

    assert "2026-04-23T11:10:00+00:00" in queries[0]
    assert "2026-04-23T15:10:00+00:00" not in queries[0]
    assert "LIMIT 12" in queries[0]


def test_enrichment_row_serializes_structured_result() -> None:
    row = enrichment_row(
        recording={"account": "zach@example.com", "recording_id": "rec1", "content_sha256": "audio-hash"},
        result={
            "calendar_event_id": "event1",
            "calendar_confidence": 0.8,
            "title": "Meeting",
            "start_at": "2026-04-27T10:00:00+00:00",
            "end_at": "2026-04-27T11:00:00+00:00",
            "location": "Zoom",
            "participants": ["a@example.com"],
            "speaker_map": [],
            "transcript": "Speaker A: Hello",
            "summary": "Summary",
            "action_items": [],
            "evidence": ["Evidence"],
        },
        provider="agent_codex",
        model="gpt-5.3-codex",
        prompt_version=AGENT_ENRICHMENT_PROMPT_VERSION,
        status="completed",
        error="",
        created_at=datetime(2026, 4, 27, tzinfo=UTC),
    )

    assert row["calendar_event_id"] == "event1"
    assert row["content_sha256"] == "audio-hash"
    assert row["start_at"] == datetime(2026, 4, 27, 10, tzinfo=UTC)
    assert row["participants_json"] == '["a@example.com"]'
    assert row["transcript"] == "Speaker A: Hello"


def test_enrichment_row_normalizes_corrected_transcript_prefixes() -> None:
    row = enrichment_row(
        recording={"account": "zach@example.com", "recording_id": "rec1"},
        result={
            "calendar_event_id": "",
            "calendar_confidence": 0,
            "title": "Meeting",
            "start_at": "",
            "end_at": "",
            "location": "",
            "participants": [],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 1, "evidence": "intro"},
            ],
            "transcript": "Alex Rivera: Hello.\n\nThis is continued.",
            "summary": "Summary",
            "action_items": [],
            "evidence": [],
        },
        provider="agent_codex",
        model="gpt-5.3-codex",
        prompt_version=AGENT_ENRICHMENT_PROMPT_VERSION,
        status="completed",
        error="",
        created_at=datetime(2026, 4, 27, tzinfo=UTC),
    )

    assert row["transcript"] == "Alex Rivera: Hello.\n\nAlex Rivera: This is continued."


def test_enrichment_row_canonicalizes_close_name_variants_to_verified_attendees() -> None:
    row = enrichment_row(
        recording={"account": "zach@example.com", "recording_id": "rec1"},
        result={
            "calendar_event_id": "",
            "calendar_confidence": 0,
            "title": "Meeting",
            "start_at": "",
            "end_at": "",
            "location": "",
            "participants": ["Alex Rivera", "Taylor Singh"],
            "speaker_map": [
                {"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 1, "evidence": "intro"},
                {"speaker_label": "B", "speaker_name": "Taylor Singh", "confidence": 1, "evidence": "calendar"},
            ],
            "transcript": "Alex Rivera: Hey Tayler, how are you?\n\nTaylor Singh: Good.",
            "summary": "Call with Tayler.",
            "action_items": [],
            "evidence": ["Opening line says Tayler, matching Taylor Singh."],
        },
        provider="agent_codex",
        model="gpt-5.3-codex",
        prompt_version=AGENT_ENRICHMENT_PROMPT_VERSION,
        status="completed",
        error="",
        created_at=datetime(2026, 4, 27, tzinfo=UTC),
    )

    assert "Hey Taylor" in row["transcript"]
    assert "Tayler" not in row["raw_result_json"]


def _command_event(index: int, command: str) -> AgentRunEvent:
    return AgentRunEvent(
        event_index=index,
        stream="stdout",
        event_type="item.completed",
        event_json={"type": "item.completed", "item": {"type": "command_execution", "command": command}},
        text="{}",
        created_at=datetime(2026, 4, 27, tzinfo=UTC),
    )


def test_count_warehouse_cli_calls_counts_executed_pdw_reads() -> None:
    events = [
        _command_event(0, "pdw search --priority self,direct,cc 'event person'"),
        _command_event(1, "pdw schema"),
        _command_event(2, "pdw sql -q 'attendees' 'SELECT 1'"),
        _command_event(3, "pdw columns google_calendar.events"),
        _command_event(4, "pdw call get_object --data '{}'"),
    ]

    assert count_warehouse_cli_calls(events) == 5


def test_count_warehouse_cli_calls_ignores_non_research_commands() -> None:
    events = [
        _command_event(0, "pdw help"),
        _command_event(1, "pdw version"),
        _command_event(2, "rg -n TODO ."),
    ]

    assert count_warehouse_cli_calls(events) == 0


def test_count_warehouse_cli_calls_ignores_prompt_text_that_only_mentions_pdw() -> None:
    """The prompt itself shows `pdw sql` examples; quoting them is not research."""

    echoed_prompt = AgentRunEvent(
        event_index=0,
        stream="stdout",
        event_type="user_message",
        event_json={
            "type": "user_message",
            "text": "Before final output, run `pdw schema` and multiple focused `pdw sql -q ...` calls.",
        },
        text="Before final output, run `pdw schema` and multiple `pdw sql` calls.",
        created_at=datetime(2026, 4, 27, tzinfo=UTC),
    )

    assert count_warehouse_cli_calls([echoed_prompt]) == 0


def test_canonicalize_text_verified_name_mentions_only_rewrites_close_name_variants() -> None:
    text = canonicalize_text_verified_name_mentions(
        "Hey Tayler, maybe we should talk with Morgan and Kory.",
        verified_names=["Taylor Singh", "Morgan Lee", "Cory Person"],
    )

    assert text == "Hey Taylor, maybe we should talk with Morgan and Cory."


def _long_session_segments() -> list[dict]:
    # Two sessions of one long recording: label A is a moderator in the first
    # session and a different person in the second, which a single
    # whole-recording speaker_map entry cannot express.
    return [
        {"segment_index": 0, "speaker_label": "A", "start_ms": 0, "end_ms": 600_000, "text": "Welcome to the first panel."},
        {"segment_index": 1, "speaker_label": "B", "start_ms": 600_000, "end_ms": 1_200_000, "text": "Thanks for having me."},
        {"segment_index": 2, "speaker_label": "A", "start_ms": 1_800_000, "end_ms": 2_400_000, "text": "I run the second session."},
        {"segment_index": 3, "speaker_label": "C", "start_ms": 2_400_000, "end_ms": 2_430_000, "text": "Yeah."},
    ]


def _valid_long_result(**overrides) -> dict:
    result = {
        "title": "Long Event",
        "start_at": "2026-04-27T14:00:00+00:00",
        "end_at": "2026-04-27T14:45:00+00:00",
        "participants": ["Alex Rivera", "Priya Narayan"],
        "speaker_map": [
            {"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
            {"speaker_label": "B", "speaker_name": "Priya Narayan", "confidence": 0.99, "evidence": "test"},
        ],
        "speaker_turns": [],
        "summary": "s" * 5_000,
        "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
    }
    result.update(overrides)
    return result


def test_validate_enrichment_result_flags_a_substantial_label_missing_from_speaker_map() -> None:
    segments = _long_session_segments()
    issues = validate_enrichment_result(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=segments,
        result=_valid_long_result(
            speaker_map=[
                {"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"},
            ]
        ),
    )

    # B speaks for ten minutes and is unmapped; C's single 30-second "Yeah." is not substantial.
    assert any("speaker_map is missing diarized labels ['B']" in issue for issue in issues)


def test_validate_enrichment_result_requires_a_summary_that_scales_with_a_long_recording() -> None:
    segments = _long_session_segments()  # 40.5 minutes
    short = validate_enrichment_result(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=segments,
        result=_valid_long_result(summary="A panel happened."),
    )
    long_enough = validate_enrichment_result(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=segments,
        result=_valid_long_result(summary="s" * 2_100),
    )

    assert any("summary is too short for a 40-minute recording" in issue for issue in short)
    assert not any("summary is too short" in issue for issue in long_enough)


def test_validate_enrichment_result_does_not_demand_a_long_summary_for_a_short_note() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "Remember to email Priya."},
        transcript_segments=[
            {"segment_index": 0, "speaker_label": "A", "start_ms": 0, "end_ms": 20_000, "text": "Remember to email Priya."}
        ],
        result=_valid_long_result(
            summary="Reminder to email Priya.",
            transcript="Alex Rivera: Remember to email Priya.",
            speaker_map=[{"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "test"}],
        ),
    )

    assert not any("summary is too short" in issue for issue in issues)


def test_enrichment_prompt_teaches_sessions_spans_and_sectioned_summaries() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)

    assert "speaker_turns" in prompt
    assert "sessions" in prompt
    assert "sectioned summary" in prompt
    assert "one speaker_turns entry per turn" in prompt
    assert "introduced by first name only" in prompt
    assert "recording owner" in prompt
    assert AGENT_ENRICHMENT_PROMPT_VERSION == "apple-voice-memo-enrichment-agent-v13"


def test_an_unresolved_label_is_not_named_after_someone_its_evidence_merely_mentions() -> None:
    # Measured on the 2026-10-03 benchmark: the agent marked the interviewer's
    # label unresolved with evidence "interviewer turns in <guest>'s session",
    # and local assembly printed every interviewer line as the guest.
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[
            {"segment_index": 0, "speaker_label": "C", "start_ms": 0, "end_ms": 5_000, "text": "What do you mean by that?"},
            {"segment_index": 1, "speaker_label": "D", "start_ms": 5_000, "end_ms": 9_000, "text": "I mean power."},
        ],
        result={
            "participants": ["Alex Rivera"],
            "speaker_map": [
                {
                    "speaker_label": "C",
                    "speaker_name": "Unresolved speaker C",
                    "confidence": 0.98,
                    "evidence": "Substantive interviewer turns in Alex Rivera's session; the introduced name is unclear.",
                },
                {"speaker_label": "D", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "long answers"},
            ],
            "speaker_turns": [],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": [],
        },
    )

    assert result["transcript"].splitlines() == [
        "Unresolved speaker C: What do you mean by that?",
        "Alex Rivera: I mean power.",
    ]


def test_mixed_or_unresolved_label_wording_is_not_flagged_as_an_ambiguous_name() -> None:
    issues = validate_enrichment_result(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[],
        result=_valid_long_result(
            speaker_map=[
                {"speaker_label": "A", "speaker_name": "Mixed or unresolved speakers A", "confidence": 0.98, "evidence": "x"},
                {"speaker_label": "B", "speaker_name": "Priya Narayan", "confidence": 0.99, "evidence": "x"},
            ]
        ),
    )

    assert not any("ambiguous speaker_name" in issue for issue in issues)


class _RunnerWarehouse:
    def __init__(self, current_transcript_id: str) -> None:
        self.current_transcript_id = current_transcript_id
        self.enrichment_rows: list[dict] = []

    def ensure_apple_voice_memos_tables(self) -> None:
        pass

    def insert_apple_voice_memos_enrichments(self, rows) -> None:
        self.enrichment_rows.extend(rows)


class _RunnerClient:
    model = "gpt-6.3-astra"

    def create_agentic_structured(self, **_kwargs):
        return {
            "calendar_event_id": "",
            "calendar_confidence": 0,
            "title": "A note",
            "start_at": "2026-10-03T19:00:00+00:00",
            "end_at": "2026-10-03T19:01:00+00:00",
            "participants": ["Zach Latta"],
            "speaker_map": [{"speaker_label": "A", "speaker_name": "Zach Latta", "confidence": 0.99, "evidence": "x"}],
            "speaker_turns": [],
            "transcript": "Zach Latta: Hello.",
            "summary": "A note.",
            "action_items": [],
            "evidence": [],
        }


class _Logger:
    def info(self, *args, **kwargs) -> None:
        pass

    def warning(self, *args, **kwargs) -> None:
        pass


def _run_enrichment_with_transcript_changing_to(monkeypatch, current_transcript_id: str) -> _RunnerWarehouse:
    from personal_data_warehouse import apple_voice_memos_enrichment as module

    candidate = {
        "source": "apple_voice_memos",
        "account": "zach",
        "recording_id": "memo-1",
        "content_sha256": "sha",
        "recorded_at": datetime(2026, 10, 3, 19, tzinfo=UTC),
        "title": "",
        "transcript_text": "Hello.",
        "provider_transcript_id": "tx-old",
    }
    warehouse = _RunnerWarehouse(current_transcript_id)
    monkeypatch.setattr(module, "load_enrichment_candidates", lambda *_a, **_k: [dict(candidate)])
    monkeypatch.setattr(module, "load_calendar_candidates", lambda *_a, **_k: [])
    monkeypatch.setattr(
        module,
        "load_transcript_segments",
        lambda *_a, **_k: [{"segment_index": 0, "speaker_label": "A", "start_ms": 0, "end_ms": 1000, "text": "Hello."}],
    )
    monkeypatch.setattr(module, "load_contact_alias_hints", lambda *_a, **_k: [])
    monkeypatch.setattr(module, "load_event_identity_hints", lambda *_a, **_k: {})
    monkeypatch.setattr(module, "current_provider_transcript_id", lambda wh, _recording: wh.current_transcript_id)
    summary = module.VoiceMemosEnrichmentRunner(warehouse=warehouse, client=_RunnerClient(), logger=_Logger()).sync(limit=1)
    warehouse.summary = summary
    return warehouse


def test_an_enrichment_is_not_written_when_the_recording_was_retranscribed_mid_run(monkeypatch) -> None:
    # 2026-10-04: an enrichment of the stage-talks recording started at 17:28 on
    # the old segments, the recording was re-transcribed at 17:35, and the stale
    # result would have landed after the new transcript and read as current.
    warehouse = _run_enrichment_with_transcript_changing_to(monkeypatch, "tx-new")

    assert warehouse.enrichment_rows == []
    assert warehouse.summary.recordings_enriched == 0
    assert warehouse.summary.recordings_failed == 0


def test_an_enrichment_is_written_when_its_transcript_is_still_current(monkeypatch) -> None:
    warehouse = _run_enrichment_with_transcript_changing_to(monkeypatch, "tx-old")

    assert len(warehouse.enrichment_rows) == 1
    assert warehouse.enrichment_rows[0]["status"] == "completed"
    assert warehouse.summary.recordings_enriched == 1


def test_enrichment_candidates_carry_the_transcript_they_were_read_from() -> None:
    queries = []

    class Warehouse:
        def _query(self, sql):
            queries.append(sql)
            return []

    load_enrichment_candidates(Warehouse(), provider="agent_codex", prompt_version="v", limit=1)

    assert "r.provider_transcript_id" in queries[0]


def test_name_canonicalization_never_turns_a_domain_word_into_a_name() -> None:
    # 2026-10-04: one verified name spelled "Zack" rewrote all 25 "Hack Club"
    # mentions in a transcript to "Zack Club" ("hack"/"zack" scored exactly the
    # 0.75 phonetic threshold although the first sounds differ).
    assert (
        canonicalize_text_verified_name_mentions(
            "We run Hack Club for teenagers.",
            verified_names=["Zack Rivera"],
        )
        == "We run Hack Club for teenagers."
    )


def test_name_canonicalization_leaves_another_verified_persons_first_name_alone() -> None:
    assert (
        canonicalize_text_verified_name_mentions(
            "Zach introduced Zack.",
            verified_names=["Zach Latta", "Zack Rivera"],
        )
        == "Zach introduced Zack."
    )


def test_name_canonicalization_still_maps_equivalent_first_sounds() -> None:
    assert (
        canonicalize_text_verified_name_mentions(
            "I met Kristen yesterday.",
            verified_names=["Cristen Doe"],
        )
        == "I met Cristen yesterday."
    )


def test_prompt_keeps_the_sources_name_spelling_without_warehouse_evidence() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)

    assert "your own memory of a public figure is not evidence" in prompt


def test_local_assembly_does_not_rewrite_hack_club_from_an_asr_variant_named_in_evidence() -> None:
    # 27 stored transcripts lost every "Hack Club" to "Hacker Club", "Jack Club"
    # or "Hackle Club": the agent's evidence named the mishearing it had
    # corrected, the capitalized pair was harvested as a person's name, and the
    # fuzzy first-name pass rewrote every "Hack" toward it.
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[
            {"segment_index": 0, "speaker_label": "A", "start_ms": 0, "end_ms": 4_000, "text": "Welcome to Hack Club."},
        ],
        result={
            "participants": ["Alex Rivera"],
            "speaker_map": [{"speaker_label": "A", "speaker_name": "Alex Rivera", "confidence": 0.99, "evidence": "x"}],
            "speaker_turns": [],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": [
                "The ASR rendered Hacker Club and Jack Club in places; warehouse mail verifies Hack Club.",
            ],
        },
    )

    assert result["transcript"] == "Alex Rivera: Welcome to Hack Club."


def test_name_canonicalization_leaves_ordinary_words_that_also_appear_lowercase() -> None:
    # "Congressional App Challenge" was stored as "Congressional App Charles"
    # because a participant was named Charles; a word the same text also uses in
    # lowercase is an ordinary word, not a misheard name.
    assert (
        canonicalize_text_verified_name_mentions(
            "Changes are coming. These changes matter.",
            verified_names=["Charles Rivera"],
        )
        == "Changes are coming. These changes matter."
    )


def test_local_assembly_merges_consecutive_segments_by_the_same_speaker_into_one_paragraph() -> None:
    # Long utterances are stored sentence by sentence so speaker_turns can split
    # people inside them; the reader still gets one paragraph per turn.
    result = apply_segment_preserving_transcript_fallback(
        recording={"transcript_text": "x" * 20_000},
        transcript_segments=[
            {"segment_index": 0, "speaker_label": "G", "start_ms": 0, "end_ms": 2_000, "text": "Why now?"},
            {"segment_index": 1, "speaker_label": "G", "start_ms": 2_000, "end_ms": 4_000, "text": "Because money moved."},
            {"segment_index": 2, "speaker_label": "G", "start_ms": 4_000, "end_ms": 6_000, "text": "And it keeps moving."},
        ],
        result={
            "participants": ["Alex Rivera", "Priya Narayan"],
            "speaker_map": [{"speaker_label": "G", "speaker_name": "Mixed/unresolved G", "confidence": 0.9, "evidence": "x"}],
            "speaker_turns": [
                {"start_segment_index": 0, "end_segment_index": 0, "speaker_name": "Alex Rivera", "confidence": 0.95, "evidence": "q"},
                {"start_segment_index": 1, "end_segment_index": 2, "speaker_name": "Priya Narayan", "confidence": 0.95, "evidence": "a"},
            ],
            "transcript": LOCAL_TRANSCRIPT_ASSEMBLY_SENTINEL,
            "evidence": [],
        },
    )

    assert result["transcript"].splitlines() == [
        "Alex Rivera: Why now?",
        "Priya Narayan: Because money moved. And it keeps moving.",
    ]


def test_segment_speaker_names_gives_one_resolved_name_per_segment() -> None:
    from personal_data_warehouse.apple_voice_memos_enrichment import segment_speaker_names

    names = segment_speaker_names(
        transcript_segments=[
            {"segment_index": 0, "speaker_label": "G", "text": "Why now?"},
            {"segment_index": 1, "speaker_label": "G", "text": "Because."},
            {"segment_index": 2, "speaker_label": "H", "text": "Next."},
        ],
        result={
            "participants": ["Alex Rivera"],
            "speaker_map": [{"speaker_label": "G", "speaker_name": "Mixed/unresolved G", "confidence": 0.9, "evidence": "x"}],
            "speaker_turns": [
                {"start_segment_index": 0, "end_segment_index": 0, "speaker_name": "Alex Rivera", "confidence": 0.95, "evidence": "q"},
            ],
        },
    )

    assert names == ["Alex Rivera", "Mixed/unresolved G", "Speaker H"]


def test_prompt_asks_for_turn_coverage_and_start_boundaries() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)

    assert "check the segment just before each range" in prompt
    assert "gaps" in prompt


def _session_segments() -> list[dict]:
    # One session: host on label A, the guest on label C, and the guest's
    # interviewer sharing label C for one question.
    return [
        {"segment_index": 0, "speaker_label": "A", "text": "Next up, our guest."},
        {"segment_index": 1, "speaker_label": "C", "text": "What brought you here?"},
        {"segment_index": 2, "speaker_label": "C", "text": "Curiosity, mostly."},
        {"segment_index": 3, "speaker_label": "A", "text": "Nice."},
        {"segment_index": 4, "speaker_label": "C", "text": "And stubbornness."},
    ]


def test_a_label_scoped_turn_names_every_segment_of_that_label_in_its_range() -> None:
    from personal_data_warehouse.apple_voice_memos_enrichment import segment_speaker_names

    names = segment_speaker_names(
        transcript_segments=_session_segments(),
        result={
            "participants": ["Riley Chen"],
            "speaker_map": [],
            "speaker_turns": [
                {"start_segment_index": 0, "end_segment_index": 4, "speaker_label": "C", "speaker_name": "Riley Chen", "confidence": 0.95, "evidence": "guest for the session"},
            ],
        },
    )

    assert names == ["Speaker A", "Riley Chen", "Riley Chen", "Speaker A", "Riley Chen"]


def test_an_exact_turn_outranks_a_label_scoped_one() -> None:
    from personal_data_warehouse.apple_voice_memos_enrichment import segment_speaker_names

    names = segment_speaker_names(
        transcript_segments=_session_segments(),
        result={
            "participants": ["Riley Chen", "Morgan Lee"],
            "speaker_map": [],
            "speaker_turns": [
                {"start_segment_index": 0, "end_segment_index": 4, "speaker_label": "C", "speaker_name": "Riley Chen", "confidence": 0.95, "evidence": "guest"},
                {"start_segment_index": 1, "end_segment_index": 1, "speaker_label": "", "speaker_name": "Morgan Lee", "confidence": 0.95, "evidence": "the question"},
            ],
        },
    )

    assert names[1] == "Morgan Lee"
    assert names[2] == "Riley Chen"


def test_a_label_scoped_turn_and_an_exact_turn_may_overlap_but_two_exact_turns_may_not() -> None:
    from personal_data_warehouse.apple_voice_memos_enrichment import speaker_turn_issues

    allowed = speaker_turn_issues(
        {
            "speaker_turns": [
                {"start_segment_index": 0, "end_segment_index": 4, "speaker_label": "C", "speaker_name": "Riley Chen", "confidence": 0.95, "evidence": "e"},
                {"start_segment_index": 1, "end_segment_index": 1, "speaker_label": "", "speaker_name": "Morgan Lee", "confidence": 0.95, "evidence": "e"},
            ]
        },
        _session_segments(),
    )
    clash = speaker_turn_issues(
        {
            "speaker_turns": [
                {"start_segment_index": 0, "end_segment_index": 4, "speaker_label": "C", "speaker_name": "Riley Chen", "confidence": 0.95, "evidence": "e"},
                {"start_segment_index": 2, "end_segment_index": 3, "speaker_label": "C", "speaker_name": "Morgan Lee", "confidence": 0.95, "evidence": "e"},
            ]
        },
        _session_segments(),
    )

    assert allowed == []
    assert any("overlap" in issue for issue in clash)


def test_prompt_teaches_one_label_scoped_turn_per_session() -> None:
    prompt = enrichment_user_prompt(input_file=AGENT_USER_PROMPT_INPUT_FILE)

    assert "one label-scoped speaker_turns entry" in prompt
