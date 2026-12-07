from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

from dagster import (
    DefaultScheduleStatus, Definitions, MaterializeResult, SkipReason, asset,
    define_asset_job, definitions, schedule,
)

from personal_data_warehouse.agent_resource import AgentResource
from personal_data_warehouse.answer_benchmark import (
    DEFAULT_QUESTION_TIMEOUT_SECONDS, ManagedAnswerAgent, run_recorded_benchmark,
)
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.schedule_guards import skip_if_job_active
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.warehouse import warehouse_from_settings

ANSWER_BENCHMARK_POSTGRES_LOCK_ID = 8_407_112_990
#: Evaluated daily; answer_benchmark_due keeps it to the weekly slot unless the
#: benchmark has fallen behind. Every weekly run from 2026-11-03 to 2026-12-01
#: failed or was cancelled by a deploy, and a weekly-only schedule left C16
#: without a result for five weeks.
ANSWER_BENCHMARK_CRON = "17 6 * * *"
#: Tuesday, the weekly slot.
ANSWER_BENCHMARK_WEEKDAY = 1
#: With no completed run in this long, every day is a run day until one completes.
#: Seven, not eight: a Tuesday run completes after the 06:17 tick, so the next
#: Wednesday tick is under eight days from the last completion and a missed
#: Tuesday would wait until Thursday.
ANSWER_BENCHMARK_CATCH_UP_AFTER = timedelta(days=7)


def benchmark_model() -> tuple[str, str]:
    return (
        os.getenv("ANSWER_BENCHMARK_AGENT_PROVIDER", "").strip() or "codex",
        os.getenv("ANSWER_BENCHMARK_AGENT_MODEL", "").strip() or "gpt-6.1-sol",
    )


def benchmark_agent_resource(settings) -> AgentResource:
    if settings.agent is None:
        raise RuntimeError("Agent runner is not configured")
    resource = AgentResource.from_config(settings.agent)
    # Keep deployment isolation/auth settings, but use the benchmark's own model
    # and the CLI's ten-minute per-question budget.
    provider, model = benchmark_model()
    return resource.model_copy(update={
        "provider": provider, "model": model,
        "timeout_seconds": DEFAULT_QUESTION_TIMEOUT_SECONDS,
    })


@asset(group_name="search")
def answer_benchmark(context) -> MaterializeResult:
    """Grade real questions with the managed agent and persist C16's results."""
    settings = load_settings(require_gmail=False, require_agent=True)
    warehouse = warehouse_from_settings(settings)
    try:
        with exclusive_sync_lock(
            name="answer_benchmark", postgres_lock_id=ANSWER_BENCHMARK_POSTGRES_LOCK_ID,
        ) as acquired:
            if not acquired:
                return MaterializeResult(metadata={"skipped": "another answer benchmark is active"})
            provider, model = benchmark_model()
            resource = benchmark_agent_resource(settings)
            summary, _ = run_recorded_benchmark(
                warehouse=warehouse,
                agent=ManagedAnswerAgent(runner=resource.runner(), provider=provider, model=model),
                provider=provider, model=model, logger_=context.log,
            )
            return MaterializeResult(metadata={
                "questions": summary.questions, "correct": summary.correct,
                "elapsed_p50_ms": summary.elapsed_p50_ms,
                "pdw_calls_p50": summary.pdw_calls_p50, "errors": summary.errors,
                "provider": provider, "model": model,
            })
    finally:
        warehouse.close()


answer_benchmark_job = define_asset_job(
    "answer_benchmark_job", selection=[answer_benchmark],
    tags={"dagster/max_runtime": "21600"},
)


def answer_benchmark_due(now: datetime, last_completed_at: datetime | None) -> bool:
    """The weekly slot, or any day once no run has completed in seven days."""
    if now.astimezone(UTC).weekday() == ANSWER_BENCHMARK_WEEKDAY:
        return True
    return last_completed_at is None or now - last_completed_at > ANSWER_BENCHMARK_CATCH_UP_AFTER


def latest_completed_run_at() -> datetime | None:
    warehouse = warehouse_from_settings(load_settings(require_gmail=False))
    try:
        return warehouse.latest_completed_answer_benchmark_at()
    finally:
        warehouse.close()


@schedule(
    cron_schedule=ANSWER_BENCHMARK_CRON, execution_timezone="UTC",
    job=answer_benchmark_job, default_status=DefaultScheduleStatus.RUNNING,
)
def answer_benchmark_weekly(context):
    active = skip_if_job_active(context, job_name="answer_benchmark_job")
    if isinstance(active, SkipReason):
        return active
    now = context.scheduled_execution_time or datetime.now(tz=UTC)
    last = latest_completed_run_at()
    if not answer_benchmark_due(now, last):
        return SkipReason(f"answer benchmark completed at {last.isoformat()}; next weekly slot is Tuesday")
    return active


@definitions
def defs() -> Definitions:
    return Definitions(
        assets=[answer_benchmark], jobs=[answer_benchmark_job],
        schedules=[answer_benchmark_weekly],
    )
