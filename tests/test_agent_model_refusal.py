"""Which failed agent runs mean "the provider will not run this model at all"."""

from __future__ import annotations

from datetime import UTC, datetime
import json

import pytest

from personal_data_warehouse.agent_model_refusal import agent_model_refused
from personal_data_warehouse.agent_runner import (
    AgentRunResult,
    agent_events_from_streams,
    agent_exit_error,
)

NOW = datetime(2026, 1, 2, tzinfo=UTC)
EXIT = "agent container exited with code 1: "
CODEX_REFUSAL = "The 'example-model-1' model is not supported when using Codex with a ChatGPT account."


def _result(error: str, *, exit_code: int = 1) -> AgentRunResult:
    return AgentRunResult(
        run_id="run-1",
        provider="codex",
        model="example-model-1",
        task_type="example",
        subject_id="s",
        prompt_version="v",
        input_sha256="",
        status="completed" if exit_code == 0 else "error",
        final_output_json={},
        error=error,
        exit_code=exit_code,
        started_at=NOW,
        completed_at=NOW,
        events=[],
    )


@pytest.mark.parametrize(
    "message",
    [
        CODEX_REFUSAL,
        "The 'another.model-9' model is not supported when using Codex with a ChatGPT account.",
        "The 'example-model-1' model requires a newer version of Codex."
        " Please upgrade to the latest app or CLI and try again.",
        "The model `example-model-1` does not exist or you do not have access to it.",
        "The requested model 'example-model-1' does not exist.",
        "There's an issue with the selected model (example-model-1). It may not exist or you may"
        " not have access to it. Run --model to pick a different model.",
        json.dumps({"type": "error", "message": CODEX_REFUSAL}),
        # Codex has also reported the provider's whole JSON body as the message.
        json.dumps(
            {
                "type": "error",
                "message": json.dumps(
                    {"type": "error", "status": 400, "error": {"type": "invalid_request_error", "message": CODEX_REFUSAL}},
                    indent=2,
                ),
            }
        ),
        json.dumps({"error": {"code": "model_not_found", "message": "Reworded by the provider."}}),
        'unexpected status 400 Bad Request: {"detail":"' + CODEX_REFUSAL + '"}, url: https://example.com/responses',
        "API Error: 404 " + json.dumps(
            {"type": "error", "error": {"type": "not_found_error", "message": "model: example-model-1"}}
        ),
    ],
)
def test_a_provider_refusing_the_model_is_recognised(message: str) -> None:
    assert agent_model_refused(_result(EXIT + message))


@pytest.mark.parametrize(
    "error",
    [
        "",
        "agent container exited with code 1",
        "agent container timed out after 1800s",
        # Transient: the same model answers the next request.
        EXIT + "Selected model is at capacity. Please try a different model.",
        EXIT + json.dumps({"type": "error", "message": "Selected model is at capacity. Please try a different model."}),
        EXIT + "You've hit your usage limit. Try again at 3:00 PM.",
        EXIT + "Rate limit reached for example-model-1. Please try again in 2s.",
        # The login, not the model.
        EXIT + "Your access token could not be refreshed. Please log out and sign in again.",
        EXIT + "unexpected status 401 Unauthorized: Missing bearer authentication",
        # This one request, not the model.
        EXIT + "Incomplete response returned, reason: max_output_tokens",
        EXIT + "stream disconnected before completion: Incomplete response returned, reason: content_filter",
        EXIT + "The 'example-model-1' model is not supported with image input.",
        EXIT + json.dumps(
            {"error": {"type": "invalid_request_error", "code": "invalid_json_schema", "message": "Invalid schema"}}
        ),
        EXIT + json.dumps({"error": {"type": "not_found_error", "message": "file: example"}}),
        # Text that quotes a refusal without being one.
        EXIT + f"The merchant's page says: {CODEX_REFUSAL}",
        EXIT + f"{CODEX_REFUSAL} That was the subject of the email I read.",
        EXIT + json.dumps({"type": "item.completed", "item": {"text": CODEX_REFUSAL}}),
        f"agent container exited with code 1; last diagnostic: {CODEX_REFUSAL}",
        CODEX_REFUSAL,
        EXIT + "{not json",
        EXIT + "[" * 5000,
    ],
)
def test_every_other_failure_is_not_a_refusal(error: str) -> None:
    assert not agent_model_refused(_result(error))


def test_a_run_that_succeeded_was_not_refused() -> None:
    assert not agent_model_refused(_result(EXIT + CODEX_REFUSAL, exit_code=0))


def _run_from_streams(*lines: dict, stderr: str = "") -> AgentRunResult:
    events = agent_events_from_streams(
        stdout="\n".join(json.dumps(line) for line in lines), stderr=stderr, created_at=NOW
    )
    return _result(agent_exit_error(exit_code=1, events=events))


def test_a_refusal_is_recognised_from_the_streams_codex_writes() -> None:
    assert agent_model_refused(
        _run_from_streams(
            {"type": "thread.started"},
            {"type": "turn.started"},
            {"type": "error", "message": CODEX_REFUSAL},
            {"type": "turn.failed", "error": {"message": CODEX_REFUSAL}},
            stderr="WARNING: could not create PATH aliases",
        )
    )


def test_an_agent_that_writes_about_a_refused_model_and_then_fails_is_not_a_refusal() -> None:
    assert not agent_model_refused(
        _run_from_streams(
            {"type": "item.completed", "item": {"type": "agent_message", "text": CODEX_REFUSAL}},
            {"type": "item.completed", "status": "failed", "item": {"aggregated_output": CODEX_REFUSAL}},
            stderr=CODEX_REFUSAL,
        )
    )
