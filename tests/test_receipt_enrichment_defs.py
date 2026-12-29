from __future__ import annotations

import contextlib
from datetime import UTC, datetime, timedelta
import logging

from dagster import build_asset_context
import pytest

from personal_data_warehouse.agent_resource import AgentResource
from personal_data_warehouse.agent_runner import DEFAULT_AGENT_MODEL, AgentRunEvent
from personal_data_warehouse.receipt_enrichment import (
    DEFAULT_MAX_TRANSACTION_AGE_DAYS,
    DEFAULT_TRANSACTION_LIMIT,
    DECISION_FOUND,
    DECISION_INSUFFICIENT,
    DECISION_NOT_FOUND,
    PROMPT_VERSION,
    SOURCE_GMAIL_ATTACHMENT,
    SOURCE_GMAIL_MESSAGE,
    SOURCE_PHOTO,
    ReceiptEnrichmentRunner,
)

NOW = datetime(2026, 7, 26, 12, 0, tzinfo=UTC)


class FakeResult:
    def __init__(self, payload, *, exit_code=0, error=""):
        self.final_output_json = payload
        self.exit_code = exit_code
        self.error = error
        self.events = [
            AgentRunEvent(
                event_index=0,
                stream="stdout",
                event_type="turn.completed",
                event_json={
                    "type": "turn.completed",
                    "usage": {"input_tokens": 100, "output_tokens": 10},
                },
                text=(
                    '{"type":"turn.completed","usage":'
                    '{"input_tokens":100,"output_tokens":10}}'
                ),
                created_at=NOW,
            )
        ]
        # Fields agent_run_row() persists into ops.ai_processing_agent_runs.
        self.run_id = "agent-test"
        self.provider = "codex"
        self.model = "gpt-test"
        self.task_type = "receipt_transaction_match"
        self.subject_id = "ft_1"
        self.prompt_version = PROMPT_VERSION
        self.status = "completed" if exit_code == 0 else "error"
        self.input_sha256 = ""
        self.started_at = NOW
        self.completed_at = NOW


class FakeAgent:
    def __init__(self, result=None):
        self._result = result or {}
        self.requests = []

    def run(self, request):
        raise AssertionError("receipt matching must never run a separate non-PDW extraction step")

    def run_with_pdw(self, request, **kwargs):
        self.requests.append(request)
        payload = self._result(request) if callable(self._result) else self._result
        return FakeResult(payload)


class FakeWarehouse:
    def __init__(self, rows_by_marker):
        self.rows_by_marker = rows_by_marker
        self.rows = []
        self.queries = []
        self.ensured = False
        self.agent_runs = []
        self.agent_run_events = []
        self.agent_run_tool_calls = []

    def ensure_receipt_tables(self):
        self.ensured = True

    def ensure_agent_tables(self):
        pass

    def _query_dicts(self, sql, params=None):
        self.queries.append((sql, params))
        for marker, rows in self.rows_by_marker.items():
            if marker in sql:
                return rows(params) if callable(rows) else rows
        return []

    def insert_receipt_transaction_receipts(self, rows):
        self.rows.extend(rows)

    def insert_agent_runs(self, rows):
        self.agent_runs.extend(rows)

    def insert_agent_run_events(self, rows):
        self.agent_run_events.extend(rows)

    def insert_agent_run_tool_calls(self, rows):
        self.agent_run_tool_calls.extend(rows)


def _transaction(transaction_id="ft_1", **overrides):
    row = {
        "transaction_id": transaction_id,
        "account_id": "fa_1",
        "account_name": "Everyday Card",
        "account_kind": "credit",
        "institution": "Example Bank",
        "mask": "1234",
        "posted_at": NOW - timedelta(days=1),
        "amount": "-31.25",
        "currency": "USD",
        "merchant": "Example Cafe",
        "description": "EXAMPLE CAFE",
        "source": "plaid",
        "attempt_count": 0,
        "last_attempt_at": None,
    }
    row.update(overrides)
    return row


def _found_result():
    return {
        "decision": DECISION_FOUND,
        "sources_searched": [SOURCE_PHOTO, SOURCE_GMAIL_MESSAGE],
        "receipt": {
            "primary_source": SOURCE_PHOTO,
            "primary_native_id": "ph_1",
            "evidence": [
                {
                    "source": SOURCE_PHOTO,
                    "native_id": "ph_1",
                    "role": "primary",
                    "why": "exact total",
                }
            ],
            "merchant_name": "Example Cafe",
            "merchant_location": "",
            "purchased_at": "2026-07-25",
            "currency": "USD",
            "total": "31.25",
            "subtotal": "",
            "tax": "",
            "tip": "",
            "amount_charged_to_card": "",
            "card_last4": "1234",
            "order_id": "",
            "line_items": [],
            "summary": "Lunch.",
            "record_confidence": "high",
            "match_confidence": "high",
            "match_reason": "Exact merchant, date, and settled amount.",
        },
        "reasoning": "The image and transaction agree.",
    }


def _runner(warehouse, agent, **kwargs):
    return ReceiptEnrichmentRunner(
        warehouse=warehouse,
        agent=agent,
        logger=logging.getLogger("test"),
        now=NOW,
        **kwargs,
    )


def test_worklist_is_recent_posted_transactions_not_artifacts():
    captured = {}

    def capture(params):
        captured.update(params)
        return []

    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": capture})
    _runner(warehouse, FakeAgent()).sync()

    assert warehouse.ensured
    assert captured["since"] == NOW - timedelta(days=30)
    assert captured["posted_floor"] == NOW - timedelta(days=DEFAULT_MAX_TRANSACTION_AGE_DAYS)
    assert captured["limit"] == DEFAULT_TRANSACTION_LIMIT
    candidate_sql = next(sql for sql, _ in warehouse.queries if "FROM @finance_transactions AS t" in sql)
    # A transaction is due when it ARRIVED in the ledger recently, not only
    # when it posted recently: a statement transaction's
    # created_at can trail its posted_at by more than the 30-day window,
    # and it would never be attempted.
    assert "(t.posted_at >= %(since)s OR t.created_at >= %(since)s)" in candidate_sql
    assert "t.posted_at >= %(posted_floor)s" in candidate_sql
    assert "t.pending = 0" in candidate_sql
    assert "clean_photos" not in candidate_sql
    assert "gmail_messages" not in candidate_sql
    assert "receipt_triage" not in candidate_sql


def test_agent_runs_are_recorded_for_monitoring():
    # Every other agent-backed enrichment persists its runs into
    # ops.ai_processing_agent_runs; receipts silently didn't, so 197 decisions
    # over weeks were invisible to the shared agent-run failure monitoring.
    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": [_transaction()]})

    summary = _runner(warehouse, FakeAgent(_found_result())).sync()

    assert len(warehouse.agent_runs) == 1
    run = warehouse.agent_runs[0]
    assert run["task_type"] == "receipt_transaction_match"
    assert run["subject_id"] == "ft_1"
    assert run["status"] == "completed"
    assert len(warehouse.agent_run_events) == 1
    assert warehouse.agent_run_events[0]["run_id"] == run["run_id"]
    assert warehouse.agent_run_events[0]["event_index"] == 0
    assert summary.usage == {
        "input_tokens": 100,
        "cached_input_tokens": 0,
        "output_tokens": 10,
    }


def test_receipt_agent_tool_calls_are_recorded():
    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": [_transaction()]})

    class ToolCallAgent(FakeAgent):
        def run_with_pdw(self, request, **kwargs):
            result = super().run_with_pdw(request, **kwargs)
            result.events.append(
                AgentRunEvent(
                    event_index=1,
                    stream="stdout",
                    event_type="item.completed",
                    event_json={
                        "type": "item.completed",
                        "item": {
                            "type": "command_execution",
                            "command": "pdw search --priority self,noise 'Example Cafe'",
                            "aggregated_output": "1 hit",
                            "exit_code": 0,
                        },
                    },
                    text="pdw search --priority self,noise 'Example Cafe'",
                    created_at=NOW,
                )
            )
            return result

    _runner(warehouse, ToolCallAgent(_found_result())).sync()

    assert len(warehouse.agent_run_tool_calls) == 1
    assert warehouse.agent_run_tool_calls[0]["run_id"] == "agent-test"
    assert "pdw search" in warehouse.agent_run_tool_calls[0]["arguments_json"]


def test_one_pdw_agent_operation_per_transaction():
    transactions = [_transaction("ft_1"), _transaction("ft_2", amount="-12.00")]
    warehouse = FakeWarehouse(
        {
            "FROM @finance_transactions AS t": transactions,
            "FROM @clean_photos WHERE": lambda params: [
                {"native_id": native_id} for native_id in params[0] if native_id == "ph_1"
            ],
            "FROM @gmail_messages WHERE": [],
            "FROM @marts_files_attachments WHERE": [],
        }
    )
    agent = FakeAgent(_found_result())

    summary = _runner(warehouse, agent).sync()

    assert len(agent.requests) == 2
    assert {request.subject_id for request in agent.requests} == {"ft_1", "ft_2"}
    assert {request.task_type for request in agent.requests} == {"receipt_transaction_match"}
    assert all("pdw sql" in request.prompt for request in agent.requests)
    assert summary.researched == 2
    assert summary.receipts_found == 2
    assert len(warehouse.rows) == 2
    assert {row["transaction_id"] for row in warehouse.rows} == {"ft_1", "ft_2"}


def test_receipt_is_not_published_when_agent_invents_evidence():
    warehouse = FakeWarehouse(
        {
            "FROM @finance_transactions AS t": [_transaction()],
            "FROM @clean_photos WHERE": [],
            "FROM @gmail_messages WHERE": [],
            "FROM @marts_files_attachments WHERE": [],
        }
    )
    summary = _runner(warehouse, FakeAgent(_found_result())).sync()

    assert warehouse.rows[0]["decision"] == DECISION_INSUFFICIENT
    assert warehouse.rows[0]["record_id"] == ""
    assert summary.receipts_found == 0
    assert summary.insufficient == 1


def test_gmail_attachment_evidence_is_validated_by_attachment_id():
    result = _found_result()
    result["receipt"] = {
        **result["receipt"],
        "primary_source": SOURCE_GMAIL_ATTACHMENT,
        "primary_native_id": "att_1",
        "evidence": [
            {
                "source": SOURCE_GMAIL_ATTACHMENT,
                "native_id": "att_1",
                "role": "primary",
                "why": "The attached invoice shows the exact total.",
            }
        ],
    }
    warehouse = FakeWarehouse(
        {
            "FROM @finance_transactions AS t": [_transaction()],
            "FROM @marts_files_attachments WHERE": [{"native_id": "att_1"}],
        }
    )

    summary = _runner(warehouse, FakeAgent(result)).sync()

    assert summary.receipts_found == 1
    assert warehouse.rows[0]["primary_native_id"] == "att_1"
    attachment_sql = next(
        sql for sql, _ in warehouse.queries if "FROM @marts_files_attachments WHERE" in sql
    )
    assert "SELECT attachment_id AS native_id" in attachment_sql
    assert "WHERE attachment_id = ANY(%s)" in attachment_sql


def test_no_receipt_result_is_durable_and_retryable():
    result = {
        "decision": DECISION_NOT_FOUND,
        "sources_searched": [SOURCE_PHOTO, SOURCE_GMAIL_MESSAGE],
        "receipt": {},
        "reasoning": "No relevant source evidence found.",
    }
    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": [_transaction()]})
    summary = _runner(warehouse, FakeAgent(result)).sync()

    assert summary.not_found == 1
    assert warehouse.rows[0]["decision"] == DECISION_NOT_FOUND
    assert warehouse.rows[0]["settled"] == 0


def test_retry_window_and_budget_are_applied_to_the_transaction_row():
    captured = {}

    def capture(params):
        captured.update(params)
        return []

    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": capture})
    _runner(warehouse, FakeAgent(), retry_after_days=7, max_attempts=2).sync()
    assert captured["retry_before"] == NOW - timedelta(days=7)
    assert captured["max_attempts"] == 2


def test_prompt_change_requeues_recent_rows_before_unresearched_transactions():
    captured = {}

    def capture(params):
        captured.update(params)
        return []

    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": capture})
    _runner(warehouse, FakeAgent()).sync()
    candidate_sql = next(
        sql for sql, _ in warehouse.queries if "FROM @finance_transactions AS t" in sql
    )

    assert captured["prompt_version"] == PROMPT_VERSION
    assert captured["found_decision"] == DECISION_FOUND
    assert "brokerage" in captured["non_retail_account_kinds"]
    assert "r.decision IS DISTINCT FROM %(found_decision)s" in candidate_sql
    assert "a.kind = ANY(%(non_retail_account_kinds)s)" in candidate_sql
    assert (
        "r.transaction_id IS NOT NULL\n"
        "              AND r.ai_prompt_version IS DISTINCT FROM %(prompt_version)s\n"
        "              AND"
        in candidate_sql
    )


def test_prompt_change_starts_a_fresh_negative_retry_budget():
    result = {
        "decision": DECISION_NOT_FOUND,
        "sources_searched": [SOURCE_PHOTO, SOURCE_GMAIL_MESSAGE],
        "receipt": {},
        "reasoning": "No relevant source evidence found.",
    }
    warehouse = FakeWarehouse(
        {
            "FROM @finance_transactions AS t": [
                _transaction(
                    attempt_count=2,
                    prior_prompt_version="receipt-transaction-research-old",
                )
            ]
        }
    )
    _runner(warehouse, FakeAgent(result)).sync()

    assert warehouse.rows[0]["attempt_count"] == 1
    assert warehouse.rows[0]["settled"] == 0


def test_agent_failure_leaves_transaction_unwritten_for_next_run():
    class FailingAgent(FakeAgent):
        def run_with_pdw(self, request, **kwargs):
            self.requests.append(request)
            return FakeResult({}, exit_code=1, error="container exited 1")

    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": [_transaction()]})
    summary = _runner(warehouse, FailingAgent()).sync()
    assert summary.failed == 1
    assert warehouse.rows == []


def test_the_arrival_window_and_the_posted_floor_are_both_hard_caps():
    """Configuration can neither widen the arrival window nor lift the floor:
    a bulk statement backfill must not turn into an archive-wide receipt scan."""
    captured = {}

    def capture(params):
        captured.update(params)
        return []

    warehouse = FakeWarehouse({"FROM @finance_transactions AS t": capture})
    _runner(warehouse, FakeAgent(), lookback_days=730).sync()
    assert captured["since"] == NOW - timedelta(days=30)
    assert captured["posted_floor"] == NOW - timedelta(days=DEFAULT_MAX_TRANSACTION_AGE_DAYS)
    assert DEFAULT_MAX_TRANSACTION_AGE_DAYS == 90


def test_the_per_run_budget_drains_a_statement_backlog_within_days():
    """~500 late-arriving transactions at one agent call each, hourly."""
    assert 24 * DEFAULT_TRANSACTION_LIMIT >= 400
    assert DEFAULT_TRANSACTION_LIMIT <= 25


def test_defaults_are_a_hard_30_day_window(monkeypatch):
    from personal_data_warehouse.defs import receipt_enrichment as defs_module

    monkeypatch.setenv("RECEIPT_LOOKBACK_DAYS", "730")
    assert defs_module.receipt_lookback_days() == 30
    assert defs_module.receipt_transaction_limit() == DEFAULT_TRANSACTION_LIMIT
    assert defs_module.receipt_retry_after_days() == 7
    assert defs_module.receipt_max_attempts() == 2


def test_definitions_expose_asset_job_and_schedule():
    from personal_data_warehouse.defs import receipt_enrichment as defs_module

    definitions = defs_module.defs()
    assert [a.key.to_user_string() for a in definitions.assets] == ["receipt_enrichment"]
    assert [j.name for j in definitions.jobs] == ["receipt_enrichment_job"]
    assert [s.name for s in definitions.schedules] == ["receipt_enrichment_hourly"]


@pytest.mark.parametrize("value,expected", [("0", False), ("false", False), ("", True), ("1", True)])
def test_enabled_flag(monkeypatch, value, expected):
    from personal_data_warehouse.defs import receipt_enrichment as defs_module

    monkeypatch.setenv(defs_module.RECEIPT_ENABLED_ENV, value)
    assert defs_module.receipt_enrichment_enabled() is expected


# --- which model runs ---------------------------------------------------------

FLEET_MODEL = "example-fleet-model"


@pytest.fixture()
def agent_env(monkeypatch, tmp_path):
    """A deployment with an agent, and none of this machine's model settings."""
    for name in ("RECEIPT_ENRICHMENT_MODEL", "AGENT_MODEL", "AGENT_PROVIDER", "AGENT_REASONING_EFFORT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AGENT_DOCKER_IMAGE", "example-agent:test")
    monkeypatch.setenv("POSTGRES_DATABASE_URL", "postgresql://example.invalid/example")
    monkeypatch.setenv("SYNC_LOCK_DIR", str(tmp_path))
    return monkeypatch


def _configured_model(agent=None) -> str:
    from personal_data_warehouse.config import load_settings
    from personal_data_warehouse.defs import receipt_enrichment as defs_module

    runner = defs_module.receipt_enrichment_runner(
        settings=load_settings(require_gmail=False, require_agent=True),
        warehouse=FakeWarehouse({}),
        logger=logging.getLogger("test"),
        agent=agent,
    )
    return runner._agent.model


def test_receipts_use_the_shared_agent_model(agent_env):
    agent_env.setenv("AGENT_MODEL", FLEET_MODEL)
    assert _configured_model() == FLEET_MODEL
    # An unconfigured resource falls back to the deployment's settings.
    assert _configured_model(AgentResource.disabled()) == FLEET_MODEL
    # A configured one already carries the shared model.
    assert _configured_model(AgentResource(docker_image="img", model="injected")) == "injected"


def test_without_any_setting_receipts_use_the_shared_code_default(agent_env):
    assert _configured_model() == DEFAULT_AGENT_MODEL


def test_another_provider_keeps_its_own_default_model(agent_env):
    """A Codex model name must never reach a Claude login."""
    agent_env.setenv("AGENT_PROVIDER", "claude")
    assert _configured_model() == ""


@pytest.mark.parametrize("override,expected", [("example-override", "example-override"), ("", FLEET_MODEL), ("  ", FLEET_MODEL)])
def test_the_receipt_override_wins_and_a_blank_one_is_no_override(agent_env, override, expected):
    agent_env.setenv("AGENT_MODEL", FLEET_MODEL)
    agent_env.setenv("RECEIPT_ENRICHMENT_MODEL", override)
    assert _configured_model() == expected
    injected = AgentResource(docker_image="img", model=FLEET_MODEL)
    assert _configured_model(injected) == expected
    assert injected.model == FLEET_MODEL


# --- a batch whose model is refused -------------------------------------------

MODEL_REFUSED = (
    "agent container exited with code 1: The 'example-model' model is not supported"
    " when using Codex with a ChatGPT account."
)


class ScriptedAgent(FakeAgent):
    """Fails the subjects it has an error for, and answers the others."""

    def __init__(self, errors, *, model="example-model", provider="codex"):
        super().__init__()
        self._errors = errors
        self._model = model
        self._provider = provider

    def run_with_pdw(self, request, **kwargs):
        self.requests.append(request)
        error = self._errors.get(request.subject_id, "")
        result = FakeResult(
            {} if error else {"decision": DECISION_NOT_FOUND, "sources_searched": [], "receipt": {}, "reasoning": ""},
            exit_code=1 if error else 0,
            error=error,
        )
        result.subject_id = request.subject_id
        result.model = self._model
        result.provider = self._provider
        return result

    @property
    def subjects(self):
        return [request.subject_id for request in self.requests]


def _batch(count=4):
    return FakeWarehouse(
        {"FROM @finance_transactions AS t": [_transaction(f"ft_{n}") for n in range(1, count + 1)]}
    )


def test_a_refused_model_stops_the_batch_after_one_run(caplog):
    warehouse = _batch()
    agent = ScriptedAgent({f"ft_{n}": MODEL_REFUSED for n in range(1, 5)})
    summary = _runner(warehouse, agent).sync()

    assert agent.subjects == ["ft_1"]
    assert (summary.candidates, summary.failed, summary.researched, summary.not_attempted) == (4, 1, 0, 3)
    assert summary.model_refused == MODEL_REFUSED
    # The failed run is recorded, which is what the health row reads, and
    # nothing is written that would use up a transaction's attempt.
    assert [run["error"] for run in warehouse.agent_runs] == [MODEL_REFUSED]
    assert warehouse.rows == []
    assert "3 transactions left for the next run" in caplog.text


def test_a_model_refused_partway_keeps_what_was_researched():
    warehouse = _batch()
    agent = ScriptedAgent({"ft_2": MODEL_REFUSED})
    summary = _runner(warehouse, agent).sync()

    assert agent.subjects == ["ft_1", "ft_2"]
    assert [row["transaction_id"] for row in warehouse.rows] == ["ft_1"]
    assert (summary.researched, summary.failed, summary.not_attempted) == (1, 1, 2)


@pytest.mark.parametrize(
    "error",
    [
        "agent container timed out after 1800s",
        "agent container exited with code 1: Selected model is at capacity. Please try a different model.",
        "agent container exited with code 1: Incomplete response returned, reason: max_output_tokens",
        "agent container exited with code 1: You've hit your usage limit. Try again later.",
    ],
)
def test_one_transactions_failure_does_not_stop_the_batch(error):
    warehouse = _batch()
    agent = ScriptedAgent({"ft_1": error, "ft_3": error})
    summary = _runner(warehouse, agent).sync()

    assert agent.subjects == ["ft_1", "ft_2", "ft_3", "ft_4"]
    assert [row["transaction_id"] for row in warehouse.rows] == ["ft_2", "ft_4"]
    assert (summary.researched, summary.failed, summary.not_attempted) == (2, 2, 0)
    assert summary.model_refused == ""


def test_the_receipt_row_and_summary_record_the_model_that_ran():
    warehouse = _batch(1)
    summary = _runner(warehouse, ScriptedAgent({}, model="model-that-ran", provider="claude")).sync()

    assert warehouse.rows[0]["ai_model"] == "model-that-ran"
    assert warehouse.rows[0]["ai_provider"] == "claude"
    assert summary.model == "model-that-ran"


# --- the asset ----------------------------------------------------------------


def _materialize(monkeypatch, warehouse, agent):
    from personal_data_warehouse.defs import receipt_enrichment as defs_module

    warehouse.close = lambda: None
    monkeypatch.setattr(defs_module, "warehouse_from_settings", lambda settings: warehouse)
    monkeypatch.setattr(defs_module, "exclusive_sync_lock", lambda **kwargs: contextlib.nullcontext(True))
    monkeypatch.setattr(
        AgentResource, "run_with_pdw", lambda self, request, **kwargs: agent.run_with_pdw(request, **kwargs)
    )
    result = defs_module.receipt_enrichment(
        build_asset_context(), agent=AgentResource(docker_image="img", model=FLEET_MODEL)
    )
    return {key: value.value for key, value in result.metadata.items()}


def test_the_asset_reports_the_model_that_ran_and_a_batch_stopped_early(agent_env):
    metadata = _materialize(
        agent_env,
        _batch(),
        ScriptedAgent({"ft_1": MODEL_REFUSED}, model="model-that-ran"),
    )
    # It returns instead of raising: the asset's retry would only be refused again.
    assert metadata["model"] == "model-that-ran"
    assert metadata["model_refused"] == MODEL_REFUSED
    assert metadata["candidates"] == 4
    assert metadata["failed"] == 1
    assert metadata["not_attempted"] == 3


def test_the_asset_names_no_model_when_nothing_was_due(agent_env):
    metadata = _materialize(agent_env, FakeWarehouse({}), ScriptedAgent({}))
    assert metadata["candidates"] == 0
    assert "model" not in metadata
    assert "model_refused" not in metadata
