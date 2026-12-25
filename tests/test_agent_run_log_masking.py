"""The ops log of an agent run stores no US personal tax ID; the reading keeps it.

Every number here is made up when the test runs.
"""
from __future__ import annotations

from collections.abc import Mapping
import copy
from datetime import UTC, datetime
import json
import random
import subprocess

import pytest

from personal_data_warehouse.agent_runner import (
    MAX_AGENT_RUN_ERROR_CHARS,
    MAX_AGENT_RUN_EVENT_JSON_CHARS,
    MAX_AGENT_RUN_EVENT_TEXT_CHARS,
    AgentContainerConfig,
    AgentRunRequest,
    AgentRunResult,
    ContainerAgentRunner,
    agent_events_from_streams,
    agent_run_event_rows,
    agent_run_row,
    agent_run_tool_call_rows,
    logged_output_is_masked,
)
from personal_data_warehouse.credential_redaction import TAX_ID_MARKER

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def _made_up_parts() -> tuple[str, str, str]:
    return str(random.randint(300, 599)), str(random.randint(10, 99)), str(random.randint(1000, 9999))


@pytest.fixture
def dashed() -> str:
    return "-".join(_made_up_parts())


@pytest.fixture
def plain() -> str:
    """Nine digits in a row: only a label tells it from any other number."""
    return "".join(_made_up_parts())


def _result(*, output: Mapping | None = None, error: str = "", stdout: list | None = None, stderr: str = "") -> AgentRunResult:
    return AgentRunResult(
        run_id="run-1", provider="claude", model="test", task_type="generic", subject_id="subject-1",
        prompt_version="v1", input_sha256="", status="error" if error else "completed",
        final_output_json=output or {}, error=error, exit_code=int(bool(error)), started_at=NOW, completed_at=NOW,
        events=agent_events_from_streams(
            stdout="\n".join(json.dumps(event) for event in stdout or []), stderr=stderr, created_at=NOW),
    )


def _codex_command(command: str, output: str) -> dict:
    return {"type": "item.completed", "item": {
        "type": "command_execution", "command": command, "aggregated_output": output, "status": "completed"}}


def _claude_call(arguments: dict, output: str) -> list[dict]:
    return [
        {"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": "tool-a", "name": "Read", "input": arguments}]}},
        {"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "tool-a", "content": output}]}},
    ]


def _assert_masked(stored: str, *numbers: str) -> None:
    assert all(number not in stored for number in numbers)
    assert stored.count(TAX_ID_MARKER) >= len(numbers)


def test_final_output_is_masked_in_the_log_and_untouched_in_memory(dashed: str, plain: str) -> None:
    output = {
        "summary": f"A form for {dashed}.",
        "visible_text": [f"SSN: {plain}", "Total 41.50"],
        "nested": {"ssn": int(plain), "count": 3},
        "fields": [{"label": "Social security number", "value": plain}],
    }
    before = copy.deepcopy(output)
    result = _result(output=output)

    stored = json.loads(agent_run_row(result)["final_output_json"])

    assert stored == {
        "summary": f"A form for {TAX_ID_MARKER}.",
        "visible_text": [f"SSN: {TAX_ID_MARKER}", "Total 41.50"],
        "nested": {"ssn": TAX_ID_MARKER, "count": 3},
        "fields": [{"label": "Social security number", "value": TAX_ID_MARKER}],
    }
    assert result.final_output_json is output
    assert output == before


def test_event_json_and_text_are_masked(dashed: str, plain: str) -> None:
    result = _result(
        stdout=[
            {"type": "agent_message", "text": f"Read {dashed}", "ssn": int(plain)},
            {"type": "field", "label": "SSN", "value": plain},
        ],
        stderr=f"warning: {dashed} (SSN {plain})",
    )
    before = copy.deepcopy(result.events)

    message, field, warning = agent_run_event_rows(result)

    for row, numbers in ((message, (dashed, plain)), (field, (plain,)), (warning, (dashed, plain))):
        _assert_masked(row["event_json"], *numbers)
        _assert_masked(row["text"], *numbers)
        assert isinstance(json.loads(row["event_json"]), dict)
    assert json.loads(message["text"])["ssn"] == TAX_ID_MARKER
    assert result.events == before


def test_masking_a_credential_does_not_hide_the_label_of_a_tax_id(plain: str) -> None:
    # Taking 'SSN' for the credential's value would leave nine unlabelled digits.
    row = agent_run_event_rows(_result(stderr=f"credentials: SSN {plain}"))[0]

    _assert_masked(row["event_json"], plain)
    _assert_masked(row["text"], plain)


@pytest.mark.parametrize("provider", ["codex", "claude"])
def test_tool_call_arguments_and_result_are_masked(provider: str, dashed: str, plain: str) -> None:
    if provider == "codex":
        events = [_codex_command(f"grep '{dashed}' form.txt # SSN {plain}", f"{dashed}\nSSN: {plain}")]
    else:
        events = _claude_call({"pattern": dashed, "ssn": plain}, f"{dashed}\nSSN: {plain}")

    (row,) = agent_run_tool_call_rows(_result(stdout=events))

    for column in ("arguments_json", "result_json"):
        _assert_masked(row[column], dashed, plain)
        assert isinstance(json.loads(row[column]), dict)


@pytest.mark.parametrize("structured", [False, True])
def test_tool_call_error_is_masked(structured: bool, dashed: str, plain: str) -> None:
    error = {"message": f"no row for {dashed}", "ssn": plain} if structured else f"no row for {dashed}, SSN {plain}"

    (row,) = agent_run_tool_call_rows(_result(stdout=[
        {"type": "mcp_tool_call", "tool_name": "query", "arguments": {}, "error": error}]))

    _assert_masked(row["error"], dashed, plain)


def test_run_error_is_masked(dashed: str, plain: str) -> None:
    row = agent_run_row(_result(error=f"could not read {dashed}, SSN {plain}"))

    _assert_masked(row["error"], dashed, plain)


@pytest.mark.parametrize("shift", range(16))
def test_a_number_on_a_truncation_edge_leaves_no_digit(shift: int, plain: str, dashed: str) -> None:
    # Copies end to end, so every cut goes through one; the shift moves the cut.
    text = "x" * shift + f" SSN {plain} or {dashed};" * 2_000
    result = _result(error=text, stdout=[{"type": "note", "message": text}], stderr=text)

    noted, raw = agent_run_event_rows(result)
    envelope = json.loads(noted["event_json"])
    assert envelope["_pdw_truncated"] is True
    assert len(noted["event_json"]) <= MAX_AGENT_RUN_EVENT_JSON_CHARS
    assert len(raw["text"]) <= MAX_AGENT_RUN_EVENT_TEXT_CHARS
    error = agent_run_row(result)["error"]
    assert len(error) <= MAX_AGENT_RUN_ERROR_CHARS
    for cut in (envelope["_pdw_preview"], noted["text"], raw["text"], error):
        head, _, rest = cut.partition("\n...[truncated; original length ")
        tail = rest.partition(" characters]...\n")[2]
        assert head and tail
        assert not any(c.isdigit() for c in head + tail)


@pytest.mark.parametrize("structured", [False, True])
@pytest.mark.parametrize("digits_kept", [4, 9])  # half a number, or all of it without its label
def test_the_error_taken_from_an_event_is_masked_before_it_is_shortened(
    digits_kept: int, structured: bool, tmp_path, plain: str
) -> None:
    message = f"SSN {plain}" + " " + "z" * (999 - digits_kept)

    def fake_run(command, **kwargs):
        if not ("--name" in command and "test-image" in command):
            return subprocess.CompletedProcess(command, 0, stdout="", stderr="")
        if structured:
            line = json.dumps({"type": "turn.failed", "error": {"message": message}})
            return subprocess.CompletedProcess(command, 1, stdout=line, stderr="")
        return subprocess.CompletedProcess(command, 1, stdout="", stderr=message)

    result = ContainerAgentRunner(
        AgentContainerConfig(image="test-image", runs_dir=tmp_path), runner=fake_run,
    ).run(AgentRunRequest(prompt="Return JSON", schema={"type": "object"}, run_id="run-1"))

    error = agent_run_row(result)["error"]
    assert error.endswith("zzz")
    assert plain[-digits_kept:] not in error


def test_ordinary_numbers_stay_in_the_log(plain: str) -> None:
    output = {"order_number": plain, "amount": 1234.5, "phone": "802-555-0100"}
    result = _result(output=output, stdout=[_codex_command(f"lookup order {plain}", f"order {plain} shipped")])

    assert json.loads(agent_run_row(result)["final_output_json"]) == output
    assert plain in agent_run_event_rows(result)[0]["event_json"]
    (call,) = agent_run_tool_call_rows(result)
    assert plain in call["arguments_json"] and plain in call["result_json"]


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_a_number_json_cannot_hold_keeps_the_log_valid_and_masked(value: float, plain: str) -> None:
    payload = {"type": "mcp_tool_call", "tool_name": "query", "ssn": int(plain), "x": [value],
               "arguments": {"ssn": int(plain), "x": value}, "result": {"ssn": int(plain), "x": value}}
    result = _result(output=payload, stdout=[payload])

    def strict(stored: str) -> dict:
        assert plain not in stored
        return json.loads(stored, parse_constant=lambda name: pytest.fail(f"{name} is not JSON"))

    final = strict(agent_run_row(result)["final_output_json"])
    assert final["ssn"] == TAX_ID_MARKER and final["x"] == [str(value)]
    (event,) = agent_run_event_rows(result)
    assert strict(event["event_json"])["arguments"] == {"ssn": TAX_ID_MARKER, "x": str(value)}
    (call,) = agent_run_tool_call_rows(result)
    assert strict(call["arguments_json"]) == strict(call["result_json"]) == {"ssn": TAX_ID_MARKER, "x": str(value)}
    assert result.final_output_json is payload


def test_masking_that_fails_withholds_the_log_instead_of_failing_the_run(monkeypatch, plain: str) -> None:
    def broken(_value: str) -> str:
        raise RecursionError

    monkeypatch.setattr("personal_data_warehouse.agent_runner.redact_credentials", broken)
    result = _result(output={"ssn": plain}, error=f"SSN {plain}", stdout=[
        {"type": "mcp_tool_call", "tool_name": "query", "arguments": {"ssn": plain}, "error": f"SSN {plain}"}])

    rows = [agent_run_row(result), *agent_run_event_rows(result), *agent_run_tool_call_rows(result)]

    assert plain not in json.dumps(rows, default=str)
    for row in rows:
        for column in ("final_output_json", "event_json", "arguments_json", "result_json"):
            json.loads(row.get(column, "{}"))
    assert logged_output_is_masked(rows[0]["final_output_json"])


@pytest.mark.parametrize("depth", [400, 1_200, 3_000])
def test_json_nested_too_deeply_for_the_masker_stays_valid(depth: int, plain: str) -> None:
    nested: dict = {"ssn": int(plain)}
    for _ in range(depth):
        nested = {"n": nested}
    result = _result(output=nested, stdout=[{"type": "note", "n": nested}])

    for stored in (agent_run_row(result)["final_output_json"], agent_run_event_rows(result)[0]["event_json"]):
        assert plain not in stored
        assert isinstance(json.loads(stored), dict)
