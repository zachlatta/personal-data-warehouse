"""One approved action that goes wrong never stops the others, and never ends as a guess.

Every test drives the real worker pass over a real Postgres queue; only the services the
executors write to are fakes.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

import psycopg2
import pytest

from personal_data_warehouse.defs import upstream_mutations as worker
from personal_data_warehouse.gmail_mutations import GmailMutationResult
from personal_data_warehouse.slack_mutations import SlackMutationExecutor
from tests.test_upstream_mutations_postgres import _seed_mutation_request, warehouse  # noqa: F401

pytestmark = pytest.mark.local_integration

ACCOUNT = "user@example.com"
OK = GmailMutationResult(status="succeeded", result_json={"id": "done"})


class WorkerKilled(BaseException):
    """What the process dying looks like from inside: nothing after it runs."""


class Service:
    """An executor that notes each write, then answers as the test says."""

    def __init__(self, answer: Callable[[dict], Any] = lambda mutation: OK, *, batch: Callable[..., Any] | None = None):
        self.answer = answer
        self.batch = batch or (lambda **kwargs: GmailMutationResult("succeeded", {}))
        self.wrote: list[str] = []
        self.batches: list[list[str]] = []

    def execute(self, mutation: dict) -> Any:
        self.wrote.append(str(mutation["id"]))
        answer = self.answer(mutation)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def execute_message_batch_modify(self, **kwargs) -> Any:
        self.batches.append(kwargs["message_ids"])
        answer = self.batch(**kwargs)
        if isinstance(answer, BaseException):
            raise answer
        return answer


def _executors(service: Any, **named: Any) -> worker.CloudMutationExecutors:
    names = ("gmail", "google_people", "calendar", "slack", "screen_timelapse", "resideo", "google_drive")
    return worker.CloudMutationExecutors(
        **{
            "on_gmail_settings_changed": lambda accounts: None,
            **{name: service for name in names},
            **named,
        }
    )


def _pass(wh, service: Any = None, **named: Any) -> worker.UpstreamMutationWorkerSummary:
    return worker.process_upstream_mutation_batch(
        warehouse=wh, executors=_executors(service, **named), limit=50, claimed_by="worker-1", ensure_tables=False
    )


def _row(kind: str, **payload: Any) -> dict[str, Any]:
    provider = {
        "calendar": "google_calendar",
        "contacts": "google_people",
        "screen_timelapse": "screen_timelapse",
    }.get(kind.split(".")[0], kind.split(".")[0])
    return {"provider": provider, "operation": kind, "account": ACCOUNT, "payload": payload}


EMAIL = _row("gmail.send_email", message={"to": ["guest@example.com"]})
SLACK = _row("slack.send_message", conversation_id="C1", text="Hello")
EVENT = _row("calendar.create_event", event={"summary": "Example"})
CONTACT = _row("contacts.batch_mutation", operations=[{"op": "create_contact"}])
FOLDER = _row("google_drive.create_folder", name="Example", parent_id="parent")
LABEL = _row("gmail.create_label", name="Example")
MARK_READ = _row("slack.mark_conversation_read", conversation_id="C1", message_ts="1.000001")
THERMOSTAT = _row("resideo.set_thermostat", device_id="DEV1", heat_setpoint=60)


def _archive(thread: str) -> dict[str, Any]:
    return _row("gmail.archive_threads", thread_ids=[thread])


def _seed(wh, *rows: dict[str, Any], request_id: str = "req") -> list[str]:
    _seed_mutation_request(wh, request_id=request_id, title="Example", mutations=rows)
    return [f"{request_id}_m{index}" for index in range(len(rows))]


def _state(wh, mutation_id: str) -> tuple[str, str]:
    row = wh.get_upstream_mutation(mutation_id)
    return row["status"], row["error"]


def _request_status(wh, request_id: str = "req") -> str:
    return wh._query_dicts("SELECT status FROM @upstream_mutation_requests WHERE id = %s", (request_id,))[0]["status"]


@pytest.fixture(autouse=True)
def _no_waiting(monkeypatch):
    monkeypatch.setattr(worker.time, "sleep", lambda seconds: None)


# --- (a) one action raises -----------------------------------------------------------


def test_a_slack_session_that_cannot_be_read_is_recorded_and_the_email_still_goes(warehouse, monkeypatch) -> None:  # noqa: F811
    slack, email = _seed(warehouse, SLACK, EMAIL)

    def unreadable(**kwargs):
        raise RuntimeError("the stored session cannot be read")

    monkeypatch.setattr(warehouse, "load_slack_session", unreadable)
    posts: list[str] = []
    service = Service()
    executor = SlackMutationExecutor(warehouse=warehouse, slack_post=lambda method, **kwargs: posts.append(method))

    _pass(warehouse, service, slack=executor)

    status, error = _state(warehouse, slack)
    assert status == "failed_retryable" and error.startswith("Nothing was sent")
    assert posts == []
    assert service.wrote == [email]
    assert _state(warehouse, email)[0] == "succeeded"


@pytest.mark.parametrize(
    ("row", "words"),
    [
        (EMAIL, "may have been sent"),
        (_row("gmail.send_email", delivery_mode="draft", message={}), "may have applied"),
        (EVENT, "may have been sent"),
        (_row("calendar.delete_event", event_id="e", send_updates="none"), "may have applied"),
        (CONTACT, "may have applied"),
        (FOLDER, "may have applied"),
        (LABEL, "may have applied"),
    ],
    ids=["email", "draft", "event", "quiet event", "contact", "folder", "label"],
)
def test_a_write_that_raises_says_it_may_have_happened_and_never_runs_again(warehouse, row, words) -> None:  # noqa: F811
    raising, after = _seed(warehouse, row, EMAIL)
    service = Service(lambda mutation: RuntimeError("secret detail") if mutation["id"] == raising else OK)

    for _ in range(3):
        _pass(warehouse, service)

    status, error = _state(warehouse, raising)
    assert status == "failed_terminal"
    assert words in error and "RuntimeError" in error and "secret detail" not in error
    assert warehouse.get_upstream_mutation(raising)["result_json"]["outcome"] == "unknown"
    assert service.wrote == [raising, after]
    assert _state(warehouse, after)[0] == "succeeded"
    assert _request_status(warehouse) == "failed_terminal"


@pytest.mark.parametrize("row", [MARK_READ, THERMOSTAT, _archive("t1")], ids=["mark read", "thermostat", "archive"])
def test_a_repeatable_write_that_raises_is_tried_again_by_a_later_pass(warehouse, row) -> None:  # noqa: F811
    raising, after = _seed(warehouse, row, EMAIL)
    answers = [RuntimeError("x"), OK]
    service = Service(lambda mutation: answers.pop(0) if mutation["id"] == raising else OK)

    first = _pass(warehouse, service)

    assert (first.succeeded, first.failed_retryable) == (1, 1)
    assert _state(warehouse, raising)[0] == "failed_retryable"
    assert _state(warehouse, after)[0] == "succeeded"
    _pass(warehouse, service)
    assert _state(warehouse, raising)[0] == "succeeded"
    assert service.wrote.count(after) == 1


def test_progress_an_executor_stored_survives_the_exception_after_it(warehouse) -> None:  # noqa: F811
    (purge,) = _seed(warehouse, _row("screen_timelapse.purge_moment", device="d"))

    def store_then_raise(mutation):
        warehouse._command(
            """UPDATE @upstream_mutations SET result_json = '{"phase": "rows_deleted"}' WHERE id = %s""", (purge,)
        )
        return RuntimeError("the file store is away")

    _pass(warehouse, Service(store_then_raise))

    row = warehouse.get_upstream_mutation(purge)
    assert (row["status"], row["result_json"]) == ("failed_retryable", {"phase": "rows_deleted"})


def test_an_approval_that_expires_after_an_unanswered_send_does_not_say_it_never_ran(warehouse) -> None:  # noqa: F811
    unanswered, untried = _seed(warehouse, SLACK, SLACK)
    warehouse._command("UPDATE @upstream_mutations SET not_after = now() - interval '1 minute'")
    warehouse._command(
        """UPDATE @upstream_mutations SET status = 'failed_retryable', result_json = '{"outcome": "unknown"}' WHERE id = %s""",
        (unanswered,),
    )
    service = Service()
    _pass(warehouse, service)
    assert service.wrote == []
    assert "may have been sent" in _state(warehouse, unanswered)[1]
    assert "before this ran" in _state(warehouse, untried)[1]


# --- (b) the process dies ------------------------------------------------------------


def test_a_worker_that_dies_strands_only_the_write_it_was_making(warehouse) -> None:  # noqa: F811
    dying, *waiting = _seed(warehouse, EMAIL, SLACK, EVENT, CONTACT, FOLDER, EMAIL)

    with pytest.raises(WorkerKilled):
        _pass(warehouse, Service(lambda mutation: WorkerKilled()))

    assert _state(warehouse, dying)[0] == "executing"
    assert {_state(warehouse, mutation_id)[0] for mutation_id in waiting} == {"approved"}

    service = Service()
    _pass(warehouse, service)
    assert service.wrote == waiting
    assert _state(warehouse, dying)[0] == "executing"


def test_repeatable_rows_a_dead_worker_held_are_reclaimed(warehouse) -> None:  # noqa: F811
    rows = _seed(warehouse, MARK_READ, MARK_READ, THERMOSTAT)
    with pytest.raises(WorkerKilled):
        _pass(warehouse, Service(lambda mutation: WorkerKilled()))
    warehouse._command("UPDATE @upstream_mutations SET claimed_at = claimed_at - interval '1 hour'")

    service = Service()
    assert _pass(warehouse, service).reclaimed == 3

    assert service.wrote == rows
    assert _request_status(warehouse) == "succeeded"


def test_a_claim_that_fails_leaves_no_row_executing(warehouse, monkeypatch) -> None:  # noqa: F811
    rows = _seed(warehouse, EMAIL, SLACK)
    refresh = warehouse._refresh_upstream_mutation_request_status

    def refuse(request_id):
        raise psycopg2.errors.InternalError_("refused")

    monkeypatch.setattr(warehouse, "_refresh_upstream_mutation_request_status", refuse)
    service = Service()
    try:
        _pass(warehouse, service)
    except psycopg2.Error:
        pass
    assert service.wrote == []
    assert {_state(warehouse, mutation_id)[0] for mutation_id in rows} == {"approved"}
    monkeypatch.setattr(warehouse, "_refresh_upstream_mutation_request_status", refresh)
    _pass(warehouse, service)
    assert service.wrote == rows


# --- (c) the database fails while an outcome is stored --------------------------------


def _drop_connection(wh) -> None:
    pid = wh._connection.info.backend_pid
    with psycopg2.connect(wh._database_url) as other, other.cursor() as cursor:
        cursor.execute("SELECT pg_terminate_backend(%s, 5000)", (pid,))


def test_an_outcome_is_stored_on_a_new_connection_when_the_old_one_drops(warehouse) -> None:  # noqa: F811
    first, second = _seed(warehouse, EMAIL, EMAIL)

    def send(mutation):
        if mutation["id"] == first:
            _drop_connection(warehouse)
        return OK

    service = Service(send)
    summary = _pass(warehouse, service)

    assert service.wrote == [first, second]
    assert (summary.succeeded, summary.unrecorded) == (2, 0)
    assert _state(warehouse, first) == ("succeeded", "")
    events = warehouse._query_dicts("SELECT event_type FROM @upstream_mutation_events WHERE mutation_id = %s", (first,))
    assert [event["event_type"] for event in events].count("executed") == 1


@pytest.mark.parametrize("error", [psycopg2.OperationalError("gone"), RuntimeError("refused")], ids=["lost", "refused"])
def test_an_outcome_that_cannot_be_stored_is_neither_a_failure_nor_a_second_send(warehouse, monkeypatch, error) -> None:  # noqa: F811
    lost, after = _seed(warehouse, EMAIL, EMAIL)
    complete = warehouse.complete_upstream_mutation

    def broken(mutation_id, **kwargs):
        if mutation_id == lost:
            raise error
        complete(mutation_id, **kwargs)

    monkeypatch.setattr(warehouse, "complete_upstream_mutation", broken)
    service = Service()
    summary = _pass(warehouse, service)
    for _ in range(2):
        _pass(warehouse, service)

    assert _state(warehouse, lost) == ("executing", "")
    assert _state(warehouse, after)[0] == "succeeded"
    assert service.wrote == [lost, after]
    assert (summary.succeeded, summary.failed_terminal, summary.unrecorded) == (1, 0, 1)


def test_a_result_postgres_refuses_still_leaves_the_right_outcome(warehouse) -> None:  # noqa: F811
    sent, contact, after = _seed(warehouse, EMAIL, CONTACT, EMAIL)
    unstorable = {"number": float("nan")}
    answers = {
        sent: GmailMutationResult("succeeded", unstorable),
        # A retry would make again what the refused result names.
        contact: GmailMutationResult("failed_retryable", unstorable, "try again"),
        after: OK,
    }

    _pass(warehouse, Service(lambda mutation: answers[mutation["id"]]))

    assert _state(warehouse, sent) == ("succeeded", "")
    assert _state(warehouse, contact)[0] == "failed_terminal"
    assert "may have applied" in _state(warehouse, contact)[1]
    assert _state(warehouse, after)[0] == "succeeded"


def test_a_request_whose_status_was_not_refreshed_does_not_say_running_for_good(warehouse) -> None:  # noqa: F811
    (email,) = _seed(warehouse, EMAIL)
    _pass(warehouse, Service())
    warehouse._command("UPDATE @upstream_mutation_requests SET status = 'executing'")

    _pass(warehouse, Service())

    assert _request_status(warehouse) == "succeeded"


# --- (d) every loop ------------------------------------------------------------------


def test_the_settings_loop_goes_on_after_one_raises_and_after_the_re_read_does(warehouse) -> None:  # noqa: F811
    bad, good, email = _seed(warehouse, LABEL, LABEL, EMAIL)
    service = Service(lambda mutation: RuntimeError("x") if mutation["id"] == bad else OK)

    def broken_sync(accounts):
        raise RuntimeError("no labels today")

    _pass(warehouse, service, on_gmail_settings_changed=broken_sync)

    assert service.wrote == [bad, good, email]
    assert [_state(warehouse, row)[0] for row in (bad, good, email)] == ["failed_terminal", "succeeded", "succeeded"]


@pytest.mark.parametrize("broken", ["lookup", "batch"])
def test_a_label_group_that_raises_is_run_row_by_row_and_the_next_group_as_usual(
    warehouse, monkeypatch, broken
) -> None:  # noqa: F811
    unlabelled = _row("gmail.unarchive_threads", thread_ids=["t3"])
    one, two, other, email = _seed(warehouse, _archive("t1"), _archive("t2"), unlabelled, EMAIL)

    def lookup(*, account, thread_ids, archive=None):
        if broken == "lookup" and archive:
            raise RuntimeError("x")
        return {thread: [f"m-{thread}"] for thread in thread_ids}

    def batch(**kwargs):
        archiving = kwargs["operation"] == "gmail.archive_threads"
        return RuntimeError("x") if broken == "batch" and archiving else GmailMutationResult("succeeded", {})

    monkeypatch.setattr(warehouse, "gmail_message_ids_for_thread_label_mutation", lookup)
    # One of the two is what breaks the batch.
    service = Service(lambda mutation: RuntimeError("x") if mutation["id"] == one else OK, batch=batch)

    _pass(warehouse, service)

    assert service.wrote == [one, two, email]
    assert service.batches[-1] == ["m-t3"]
    assert [_state(warehouse, row)[0] for row in (one, two, other, email)] == [
        "failed_retryable",
        "succeeded",
        "succeeded",
        "succeeded",
    ]


def test_threads_that_moved_are_stored_one_by_one_when_storing_them_together_fails(warehouse, monkeypatch) -> None:  # noqa: F811
    rows = _seed(warehouse, _archive("t1"), _archive("t2"))
    monkeypatch.setattr(
        warehouse, "gmail_message_ids_for_thread_label_mutation", lambda **kwargs: {"t1": ["m1"], "t2": ["m2"]}
    )
    complete = warehouse.complete_upstream_mutations

    def not_together(*, completions, **kwargs):
        if len(completions) > 1:
            raise RuntimeError("x")
        return complete(completions=completions, **kwargs)

    monkeypatch.setattr(warehouse, "complete_upstream_mutations", not_together)
    service = Service()

    assert _pass(warehouse, service).succeeded == 2
    assert service.wrote == [] and len(service.batches) == 1
    assert [_state(warehouse, row)[0] for row in rows] == ["succeeded", "succeeded"]


def test_a_precondition_that_cannot_be_checked_skips_its_step_and_nothing_else(warehouse, monkeypatch) -> None:  # noqa: F811
    step, after = _seed(warehouse, THERMOSTAT, EMAIL)
    warehouse._command(
        """UPDATE @upstream_mutations SET precondition_json = '{"kind": "not_home"}' WHERE id = %s""", (step,)
    )

    def broken(*args, **kwargs):
        raise RuntimeError("x")

    monkeypatch.setattr(worker, "precondition_failure", broken)
    service = Service()
    _pass(warehouse, service)

    status, error = _state(warehouse, step)
    assert status == "skipped_precondition" and "did not run" in error
    assert service.wrote == [after]


def test_a_row_that_cannot_be_claimed_does_not_hold_back_the_rest(warehouse, monkeypatch) -> None:  # noqa: F811
    bad, email, read_bad, read = _seed(warehouse, EMAIL, EMAIL, MARK_READ, MARK_READ)
    from personal_data_warehouse import postgres

    def recheck(query, candidate, **kwargs):
        if candidate["id"] in {bad, read_bad}:
            raise RuntimeError("x")

    monkeypatch.setattr(postgres, "policy_recheck_failure", recheck)
    service = Service()
    _pass(warehouse, service)

    assert service.wrote == [email, read]
    assert [_state(warehouse, row)[0] for row in (bad, read_bad)] == ["approved", "approved"]


def test_rows_run_in_the_order_they_were_approved(warehouse) -> None:  # noqa: F811
    rows = _seed(warehouse, MARK_READ, EMAIL, MARK_READ, THERMOSTAT, SLACK)
    service = Service()
    _pass(warehouse, service)
    assert service.wrote == rows


# --- a claim a person closed ----------------------------------------------------------


def _close(wh, mutation_id: str) -> None:
    wh._command(
        "UPDATE @upstream_mutations SET status = 'failed_terminal', error = 'closed' WHERE id = %s", (mutation_id,)
    )


def test_a_late_failure_never_queues_a_closed_row_again(warehouse) -> None:  # noqa: F811
    (email,) = _seed(warehouse, EMAIL)

    def closed_meanwhile(mutation):
        _close(warehouse, email)
        return GmailMutationResult("failed_retryable", {}, "try again")

    service = Service(closed_meanwhile)
    for _ in range(3):
        _pass(warehouse, service)

    assert _state(warehouse, email) == ("failed_terminal", "closed")
    assert service.wrote == [email]


def test_a_late_success_replaces_the_unknown_outcome(warehouse) -> None:  # noqa: F811
    (email,) = _seed(warehouse, EMAIL)

    def closed_meanwhile(mutation):
        _close(warehouse, email)
        return OK

    _pass(warehouse, Service(closed_meanwhile))
    assert _state(warehouse, email) == ("succeeded", "")


def test_a_claimed_row_closed_before_its_turn_is_not_run(warehouse) -> None:  # noqa: F811
    first, second = _seed(warehouse, MARK_READ, MARK_READ)

    def close_the_next(mutation):
        _close(warehouse, second)
        return OK

    service = Service(close_the_next)
    _pass(warehouse, service)
    assert service.wrote == [first]
    assert _state(warehouse, second) == ("failed_terminal", "closed")


# --- the resident worker's loop --------------------------------------------------------


@pytest.mark.parametrize(
    ("summary", "again"),
    [
        ({"claimed": 2, "succeeded": 1, "failed_retryable": 1}, True),
        ({"claimed": 1, "failed_retryable": 1}, False),
        ({"claimed": 1, "unrecorded": 1}, False),
        ({}, False),
    ],
)
def test_a_pass_that_only_has_retries_left_waits_for_the_next_poll(monkeypatch, summary, again) -> None:
    from contextlib import nullcontext

    from personal_data_warehouse import upstream_mutation_worker as resident

    processor = object.__new__(resident.CloudMutationProcessor)
    processor.warehouse = processor.executors = processor.claimed_by = None
    monkeypatch.setattr(resident, "exclusive_sync_lock", lambda **kwargs: nullcontext(True))
    monkeypatch.setattr(
        resident,
        "process_upstream_mutation_batch",
        lambda **kwargs: worker.UpstreamMutationWorkerSummary(**summary),
    )
    assert processor.process_pending() is again


def test_only_repeatable_kinds_are_claimed_ahead_of_their_turn(warehouse, monkeypatch) -> None:  # noqa: F811
    _seed(warehouse, EMAIL, SLACK, MARK_READ, THERMOSTAT, EVENT, _archive("t1"), _archive("t2"))
    claims: list[list[tuple[str, str]]] = []
    claim = warehouse.claim_approved_upstream_mutations

    def spy(**kwargs):
        rows = claim(**kwargs)
        claims.append([(row["provider"], row["operation"]) for row in rows])
        return rows

    monkeypatch.setattr(warehouse, "claim_approved_upstream_mutations", spy)
    _pass(warehouse, Service())

    assert sum(len(rows) for rows in claims) == 7
    for rows in claims:
        assert len(rows) == 1 or set(rows) <= set(worker.RECLAIMABLE_IDEMPOTENT_OPERATIONS)


def test_a_stale_send_is_never_reclaimed(warehouse) -> None:  # noqa: F811
    (email,) = _seed(warehouse, EMAIL)
    with pytest.raises(WorkerKilled):
        _pass(warehouse, Service(lambda mutation: WorkerKilled()))
    warehouse._command("UPDATE @upstream_mutations SET claimed_at = claimed_at - %s", (timedelta(days=2),))
    service = Service()
    _pass(warehouse, service)
    assert service.wrote == []
    assert _state(warehouse, email)[0] == "executing"
