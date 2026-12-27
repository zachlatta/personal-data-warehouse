"""The Gmail poll loop: one Dagster run holds the mailbox lock for a window and
asks each mailbox for its history every few seconds.

Consistency is the point, not just latency. The history cursor is the only
thing that says "everything before here is in the warehouse", so it advances
only after every change it covers has been written; a failed tick leaves it
where it was and the next tick re-reads the same history. A reconcile pass
lists recent mail independently of history and fetches anything missing, so a
change history never reported still converges.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime

import pytest
from googleapiclient.errors import HttpError
from httplib2 import Response

from personal_data_warehouse import gmail_sync
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.gmail_sync import GmailPollConfig, GmailSyncRunner, SyncState


class FakeLogger:
    def __init__(self) -> None:
        self.warnings: list[str] = []
        self.infos: list[str] = []

    def info(self, message, *args, **kwargs) -> None:
        self.infos.append(message % args if args else message)

    def warning(self, message, *args, **kwargs) -> None:
        self.warnings.append(message % args if args else message)


def _message(message_id: str, history_id: int) -> dict:
    return {
        "id": message_id,
        "threadId": f"thread-{message_id}",
        "historyId": str(history_id),
        "internalDate": "1713875400000",
        "labelIds": ["INBOX"],
        "snippet": f"snippet {message_id}",
        "payload": {"headers": [{"name": "Subject", "value": f"subject {message_id}"}], "body": {"data": ""}},
    }


@dataclass
class FakeMailbox:
    """A Gmail mailbox: messages, an ordered history log, and the request shapes the sync uses."""

    history_id: int = 100
    messages: dict[str, dict] = field(default_factory=dict)
    history: list[tuple[int, str]] = field(default_factory=list)
    fail_next_gets: int = 0
    history_calls: int = 0
    list_calls: int = 0
    #: Whose mailbox the login opens; empty when Gmail does not say.
    address: str = ""
    #: Ids per page of a listing, and the page (from 0) that ends it in an error.
    page_size: int = 500
    fail_page: int | None = None
    #: History before this is gone, as Gmail drops it after about a week.
    history_expired_before: int = 0
    #: Held by Gmail and left out of every listing.
    unlisted: set[str] = field(default_factory=set)
    #: What a get of one id answers instead.
    get_errors: dict[str, int] = field(default_factory=dict)
    gets: list[str] = field(default_factory=list)

    def deliver(self, message_id: str, *, record_history: bool = True) -> None:
        self.history_id += 1
        self.messages[message_id] = _message(message_id, self.history_id)
        if record_history:
            self.history.append((self.history_id, message_id))

    def purge(self, *message_ids: str) -> None:
        for message_id in message_ids:
            self.history_id += 1
            del self.messages[message_id]
            self.history.append((self.history_id, message_id))


class _Request:
    def __init__(self, fn: Callable[[], dict]) -> None:
        self._fn = fn

    def execute(self) -> dict:
        return self._fn()


def _http_error(status: int) -> HttpError:
    return HttpError(Response({"status": status}), b"{}")


class FakeService:
    def __init__(self, mailbox: FakeMailbox) -> None:
        self.mailbox = mailbox

    def users(self):
        return self

    def history(self):
        return _History(self.mailbox)

    def messages(self):
        return _Messages(self.mailbox)

    def getProfile(self, *, userId: str):  # noqa: N802 - Gmail API spelling
        return _Request(lambda: {"historyId": str(self.mailbox.history_id), "emailAddress": self.mailbox.address})


class _History:
    def __init__(self, mailbox: FakeMailbox) -> None:
        self.mailbox = mailbox

    def list(self, *, userId, startHistoryId, maxResults, pageToken):  # noqa: N803
        def run() -> dict:
            self.mailbox.history_calls += 1
            start = int(startHistoryId)
            if start < self.mailbox.history_expired_before:
                raise _http_error(404)
            records = [
                {"id": str(hid), "messagesAdded": [{"message": {"id": mid}}]}
                for hid, mid in self.mailbox.history
                if hid > start
            ]
            return {"history": records, "historyId": str(self.mailbox.history_id)}

        return _Request(run)


class _Messages:
    def __init__(self, mailbox: FakeMailbox) -> None:
        self.mailbox = mailbox

    def get(self, *, userId, id, format):  # noqa: A002
        def run() -> dict:
            self.mailbox.gets.append(id)
            if id in self.mailbox.get_errors:
                raise _http_error(self.mailbox.get_errors[id])
            if self.mailbox.fail_next_gets > 0:
                self.mailbox.fail_next_gets -= 1
                raise _http_error(403)
            if id not in self.mailbox.messages:
                raise _http_error(404)
            return self.mailbox.messages[id]

        return _Request(run)

    def list(self, *, userId, maxResults, pageToken, includeSpamTrash, q=None):  # noqa: N803
        def run() -> dict:
            self.mailbox.list_calls += 1
            page = int(pageToken or 0)
            if page == self.mailbox.fail_page:
                raise _http_error(403)
            ids = sorted(set(self.mailbox.messages) - self.mailbox.unlisted)
            start, end = page * self.mailbox.page_size, (page + 1) * self.mailbox.page_size
            more = {"nextPageToken": str(page + 1)} if end < len(ids) else {}
            return {"messages": [{"id": mid} for mid in ids[start:end]], **more}

        return _Request(run)


class FakeWarehouse:
    def __init__(self, cursors: dict[str, int]) -> None:
        self.state = {
            account: SyncState(
                account=account,
                last_history_id=history_id,
                last_sync_type="partial",
                status="ok",
                error="",
                updated_at=None,
            )
            for account, history_id in cursors.items()
        }
        self.messages: dict[tuple[str, str], dict] = {}
        self.ensure_calls = 0
        self.backfill_requests = 0
        self.observations: list[dict] = []
        self.attachments: list[dict] = []

    def record_source_upstream_observation(self, **observation) -> None:
        self.observations.append(observation)

    def ensure_tables(self) -> None:
        self.ensure_calls += 1

    def load_sync_state(self):
        return dict(self.state)

    def insert_sync_state(self, *, account, last_history_id, last_sync_type, status, error, updated_at) -> None:
        self.state[account] = SyncState(
            account=account,
            last_history_id=last_history_id,
            last_sync_type=last_sync_type,
            status=status,
            error=error,
            updated_at=updated_at,
        )

    def existing_attachment_keys(self, *, account, message_ids):
        parts = {"with-file": "1", "two-files": "12"}
        marked = {(row["message_id"], row["part_id"]) for row in self.attachments if row["is_deleted"]}
        return {
            (mid, part, "report.pdf") for mid in message_ids for part in parts.get(mid, "") if (mid, part) not in marked
        }

    def _query(self, sql, params):
        """The one query the full load makes itself: a page of an account's live ids."""
        assert "is_deleted = 0" in sql
        account, after = params
        return [
            (mid,)
            for (held_by, mid), row in sorted(self.messages.items())
            if held_by == account and mid > after and not row["is_deleted"]
        ]

    def existing_message_ids(self, *, account, message_ids):
        return {mid for mid in message_ids if (account, mid) in self.messages}

    def load_message_payloads(self, *, account, message_ids):
        return {}

    def insert_messages(self, rows) -> None:
        for row in rows:
            self.messages[(row["account"], row["message_id"])] = row

    def insert_attachments(self, rows) -> None:
        self.attachments.extend(rows)

    def load_attachment_backfill_candidate_messages(self, **_kwargs):
        self.backfill_requests += 1
        return []


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []
        self.on_sleep: list[Callable[[float], None]] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        for hook in self.on_sleep:
            hook(self.now)


ACCOUNT = "zach@example.com"
OTHER = "other@example.com"


@pytest.fixture
def settings(monkeypatch):
    monkeypatch.setenv("GMAIL_ACCOUNTS", f"{ACCOUNT},{OTHER}")
    monkeypatch.setenv("GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE", "10")
    return load_settings(require_postgres=False, require_gmail_client_secrets=False)


@pytest.fixture(autouse=True)
def _no_real_lock(monkeypatch):
    from contextlib import contextmanager

    @contextmanager
    def acquired():
        yield True

    monkeypatch.setattr(gmail_sync, "exclusive_gmail_sync_lock", acquired)


def _runner(settings, warehouse, mailboxes, *, clock, built=None, logger=None):
    def service_factory(*, account, settings):
        if built is not None:
            built.append(account.email_address)
        return FakeService(mailboxes[account.email_address])

    return GmailSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger or FakeLogger(),
        service_factory=service_factory,
        monotonic=clock.monotonic,
        sleep=clock.sleep,
    )


def _config(**overrides) -> GmailPollConfig:
    values = {
        "window_seconds": 60.0,
        "poll_interval_seconds": 15.0,
        "attachment_backfill_interval_seconds": 300.0,
        "reconcile_interval_seconds": 600.0,
        "reconcile_query": "newer_than:2d",
        "max_backoff_seconds": 300.0,
    }
    values.update(overrides)
    return GmailPollConfig(**values)


def test_a_message_delivered_between_ticks_lands_on_the_next_tick(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    clock = FakeClock()
    landed: list[float] = []
    clock.on_sleep.append(lambda now: mailboxes[ACCOUNT].deliver("m1") if now == 15.0 else None)

    summary = _runner(settings, warehouse, mailboxes, clock=clock).run(
        config=_config(window_seconds=30.0),
        on_messages_written=lambda: landed.append(clock.now),
    )

    assert (ACCOUNT, "m1") in warehouse.messages
    assert landed == [15.0], "the timeline is landed in the tick that wrote, not at window end"
    assert warehouse.state[ACCOUNT].last_history_id == 101
    assert warehouse.state[ACCOUNT].status == "ok"
    assert summary.ticks == 3
    assert summary.messages_written == 1
    assert clock.sleeps == [15.0, 15.0]


def test_the_cursor_does_not_advance_past_a_change_that_failed_to_write(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("m1")
    mailboxes[ACCOUNT].fail_next_gets = 1
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    clock = FakeClock()
    cursors: list[tuple[int, str]] = []
    clock.on_sleep.append(
        lambda _now: cursors.append((warehouse.state[ACCOUNT].last_history_id, warehouse.state[ACCOUNT].status))
    )

    _runner(settings, warehouse, mailboxes, clock=clock).run(config=_config(window_seconds=60.0))

    assert cursors[0] == (100, "failed"), "a failed tick leaves the cursor where it was"
    assert (ACCOUNT, "m1") in warehouse.messages
    assert warehouse.state[ACCOUNT].last_history_id == 101
    assert warehouse.state[ACCOUNT].status == "ok"


def test_a_failing_mailbox_backs_off_without_delaying_the_others(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("m1")
    mailboxes[ACCOUNT].fail_next_gets = 10**6
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    clock = FakeClock()

    with pytest.raises(RuntimeError, match=ACCOUNT):
        _runner(settings, warehouse, mailboxes, clock=clock).run(config=_config(window_seconds=300.0))

    assert mailboxes[OTHER].history_calls == 21, "the healthy mailbox is polled every tick"
    # 0, 15, 45, 105, 225: doubling from the poll interval.
    assert mailboxes[ACCOUNT].history_calls == 5
    assert warehouse.state[ACCOUNT].status == "failed"


def test_a_run_that_recovers_before_its_window_ends_succeeds(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("m1")
    mailboxes[ACCOUNT].fail_next_gets = 2
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})

    summary = _runner(settings, warehouse, mailboxes, clock=FakeClock()).run(config=_config(window_seconds=120.0))

    assert summary.failed_ticks == 2
    assert warehouse.state[ACCOUNT].status == "ok"


def test_a_mailbox_service_is_built_once_and_rebuilt_after_an_error(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("m1")
    mailboxes[ACCOUNT].fail_next_gets = 1
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    built: list[str] = []

    _runner(settings, warehouse, mailboxes, clock=FakeClock(), built=built).run(config=_config(window_seconds=90.0))

    assert built.count(OTHER) == 1
    assert built.count(ACCOUNT) == 2
    assert warehouse.ensure_calls == 1, "table DDL runs once per window, never per tick"


def test_reconcile_fetches_recent_mail_that_history_never_reported(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("ghost", record_history=False)
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    landed: list[int] = []

    summary = _runner(settings, warehouse, mailboxes, clock=FakeClock()).run(
        config=_config(window_seconds=30.0, reconcile_interval_seconds=600.0),
        on_messages_written=lambda: landed.append(1),
    )

    assert (ACCOUNT, "ghost") in warehouse.messages
    assert summary.reconciled_messages == 1
    assert landed == [1]
    assert mailboxes[ACCOUNT].list_calls == 1, "reconcile runs on its own interval, not every tick"


def test_reconcile_records_gmails_own_newest_message_before_writing(settings) -> None:
    """C11: the detector compares what Gmail lists first with what PDW holds."""
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("ghost", record_history=False)
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    order: list[str] = []
    original_insert = warehouse.insert_messages
    warehouse.insert_messages = lambda rows: (order.append("write"), original_insert(rows))
    original_record = warehouse.record_source_upstream_observation
    warehouse.record_source_upstream_observation = lambda **o: (order.append("observe"), original_record(**o))

    _runner(settings, warehouse, mailboxes, clock=FakeClock()).run(config=_config(window_seconds=30.0))

    by_scope = {o["scope"]: o for o in warehouse.observations}
    assert by_scope[ACCOUNT]["pipeline"] == "gmail"
    assert by_scope[ACCOUNT]["upstream_newest_id"] == "ghost"
    assert by_scope[ACCOUNT]["upstream_newest_at"] == datetime(2024, 4, 23, 12, 30, tzinfo=UTC)
    assert order.index("observe") < order.index("write")
    # An empty reconcile window is still a fresh look: nothing newer upstream.
    assert by_scope[OTHER]["upstream_newest_at"] is None


def test_a_failed_observation_never_fails_the_mailbox(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("ghost", record_history=False)
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})

    def broken(**_observation):
        raise RuntimeError("observation table unavailable")

    warehouse.record_source_upstream_observation = broken
    summary = _runner(settings, warehouse, mailboxes, clock=FakeClock()).run(config=_config(window_seconds=30.0))

    assert (ACCOUNT, "ghost") in warehouse.messages
    assert summary.failed_ticks == 0


def test_reconcile_and_attachment_backfill_run_on_their_own_intervals(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})

    summary = _runner(settings, warehouse, mailboxes, clock=FakeClock()).run(
        config=_config(window_seconds=900.0, attachment_backfill_interval_seconds=300.0, reconcile_interval_seconds=600.0)
    )

    assert summary.ticks == 61
    # Backfill at 0, 300, 600, 900; reconcile at 0 and 600; per mailbox.
    assert warehouse.backfill_requests == 2 * 4
    assert mailboxes[ACCOUNT].list_calls == 2


def test_a_slow_tick_does_not_sleep_on_top_of_its_own_duration(settings) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    clock = FakeClock()
    original = warehouse.load_sync_state

    def slow_load():
        clock.now += 10.0
        return original()

    warehouse.load_sync_state = slow_load

    _runner(settings, warehouse, mailboxes, clock=clock).run(config=_config(window_seconds=30.0))

    assert clock.sleeps[0] == 5.0


def test_a_stale_history_cursor_falls_back_to_a_full_sync(settings, monkeypatch) -> None:
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    mailboxes[ACCOUNT].deliver("m1")
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})

    def expired(*, service, start_history_id, page_size):
        if service.mailbox is mailboxes[ACCOUNT]:
            raise _http_error(404)
        return set(), start_history_id

    monkeypatch.setattr(gmail_sync, "load_incremental_message_ids", expired)

    _runner(settings, warehouse, mailboxes, clock=FakeClock()).run(config=_config(window_seconds=0.0))

    assert (ACCOUNT, "m1") in warehouse.messages
    assert warehouse.state[ACCOUNT].last_sync_type == "full"
    assert warehouse.state[ACCOUNT].last_history_id == 101


# --- a full load and what Gmail deleted ----------------------------------------


def _full_load(settings, *held: str, cursor=50, address=ACCOUNT):
    """A mailbox and a warehouse that both hold ``held``, with a cursor Gmail no longer answers for."""
    mailbox = FakeMailbox(address=address, history_expired_before=100)
    warehouse = FakeWarehouse({ACCOUNT: cursor, OTHER: 100})
    for message_id in held:
        mailbox.deliver(message_id)
        for account in (ACCOUNT, OTHER):
            warehouse.insert_messages(
                [
                    gmail_sync.message_to_row(
                        account=account, message=mailbox.messages[message_id], synced_at=datetime(2026, 1, 1, tzinfo=UTC)
                    )
                ]
            )
    logger = FakeLogger()

    def tick(**changes):
        runner = _runner(
            replace(settings, **changes), warehouse, {ACCOUNT: mailbox, OTHER: FakeMailbox()}, clock=FakeClock(), logger=logger
        )
        return runner.run(config=_config(window_seconds=0.0))

    return mailbox, warehouse, logger, tick


def _deleted(warehouse) -> set[tuple[str, str]]:
    return {key for key, row in warehouse.messages.items() if row["is_deleted"]}


def test_mail_purged_between_two_failed_passes_of_a_first_load_is_marked(settings) -> None:
    mailbox, warehouse, _logger, tick = _full_load(settings, cursor=0)
    for message_id in ("a", "b", "c"):
        mailbox.deliver(message_id)
    first_cursor = mailbox.history_id
    mailbox.page_size, mailbox.fail_page = 1, 2

    with pytest.raises(RuntimeError):
        tick()
    assert (ACCOUNT, "a") in warehouse.messages, "the first pass stored it"
    mailbox.purge("a")
    mailbox.fail_page = 1
    with pytest.raises(RuntimeError):
        tick()
    assert warehouse.state[ACCOUNT].status == "failed"
    mailbox.fail_page = None
    tick()

    assert warehouse.state[ACCOUNT].last_history_id == first_cursor, "history is read from the first pass on"
    assert warehouse.state[ACCOUNT].last_sync_type == "full"
    assert _deleted(warehouse) == {(ACCOUNT, "a")}
    tick()
    assert warehouse.state[ACCOUNT].last_sync_type == "partial"
    assert warehouse.state[ACCOUNT].last_history_id == mailbox.history_id


def test_a_pass_that_was_killed_leaves_its_cursor_and_no_usable_one(settings) -> None:
    mailbox, warehouse, _logger, tick = _full_load(settings, "a")
    first_cursor = mailbox.history_id

    def killed(rows):
        raise KeyboardInterrupt

    store, warehouse.insert_attachments = warehouse.insert_attachments, killed
    with pytest.raises(KeyboardInterrupt):
        tick()
    # An older version of this code must see a mailbox that was never loaded.
    assert warehouse.state[ACCOUNT].last_history_id == 0
    assert warehouse.state[ACCOUNT].updated_at is None, "an unfinished pass is not a heartbeat"
    warehouse.insert_attachments = store
    mailbox.deliver("b")
    tick()
    assert warehouse.state[ACCOUNT].last_history_id == first_cursor


def test_mail_deleted_while_the_cursor_expired_is_marked_like_any_deletion(settings) -> None:
    mailbox, warehouse, _logger, tick = _full_load(settings, "kept", "skipped", "with-file")
    mailbox.purge("with-file")
    mailbox.unlisted = {"skipped"}  # Gmail holds it: a listing can skip mail that changes under it

    summary = tick()

    assert _deleted(warehouse) == {(ACCOUNT, "with-file")}, "only the 404, and only in the mailbox that was listed"
    assert summary.deleted_messages == 1
    [file] = [row for row in warehouse.attachments if row["is_deleted"]]
    assert (file["message_id"], file["part_id"]) == ("with-file", "1")
    # What the listing lacked, then the reconcile pass's look at the newest message.
    assert mailbox.gets == ["skipped", "with-file", "kept"]


@pytest.mark.parametrize("table", ["insert_attachments", "insert_messages"])
def test_marks_that_were_cut_short_are_finished_by_the_next_pass(settings, table) -> None:
    mailbox, warehouse, _logger, tick = _full_load(settings, "kept", "two-files")
    mailbox.purge("two-files")
    store = getattr(warehouse, table)

    def cut_short(rows):
        if any(row["is_deleted"] for row in rows):
            store(rows[:1] if len(rows) > 1 else [])
            raise OSError("connection lost")
        store(rows)

    setattr(warehouse, table, cut_short)
    with pytest.raises(RuntimeError):
        tick()
    setattr(warehouse, table, store)
    tick()

    assert _deleted(warehouse) == {(ACCOUNT, "two-files")}
    # Each file once: the second pass marks what the first left, not what it did.
    assert sorted(row["part_id"] for row in warehouse.attachments if row["is_deleted"]) == ["1", "2"]


def test_a_mark_carries_the_time_it_was_made_and_not_the_time_the_pass_began(settings, monkeypatch) -> None:
    """The timeline reads forward by ``synced_at``, and a pass can take longer than it looks back."""
    mailbox, warehouse, _logger, tick = _full_load(settings, "kept", "two-files", "with-file")
    mailbox.purge("two-files", "with-file")
    answered: dict[str, datetime] = {}
    fetch = gmail_sync.fetch_message_or_none

    def timed(service, message_id, **kwargs):
        message = fetch(service, message_id, **kwargs)
        answered[message_id] = datetime.now(tz=UTC)
        return message

    monkeypatch.setattr(gmail_sync, "fetch_message_or_none", timed)
    tick()

    marks = [row for row in [*warehouse.messages.values(), *warehouse.attachments] if row["is_deleted"]]
    assert len(marks) == 5
    for mark in marks:
        assert mark["synced_at"] >= max(answered["two-files"], answered["with-file"])
        assert mark["sync_version"] == int(mark["synced_at"].timestamp() * 1000)


@pytest.mark.parametrize(
    "listing",
    [
        {"gmail_full_sync_query": "newer_than:30d"},
        {"gmail_include_spam_trash": False},
        {"address": OTHER},
        {"address": ""},
        {"fail_page": 1},
        {"get_errors": {"gone": 403}},
        {"get_errors": {"gone": 410}},
        {"get_errors": {"gone-too": 403}},
    ],
    ids=["filtered", "no-spam-or-trash", "another-mailbox", "unnamed-mailbox", "partial", "refused", "410", "one-refused"],
)
def test_nothing_is_marked_unless_the_listing_was_whole_and_every_answer_plain(settings, listing) -> None:
    mailbox, warehouse, _logger, tick = _full_load(settings, "a", "b", "gone", "gone-too")
    mailbox.purge("gone", "gone-too")
    mailbox.page_size = 1
    changes = {name: value for name, value in listing.items() if name.startswith("gmail_")}
    for name in listing.keys() - changes.keys():
        setattr(mailbox, name, listing[name])

    try:
        tick(**changes)
    except RuntimeError:
        assert "fail_page" in listing or "get_errors" in listing
        assert warehouse.state[ACCOUNT].last_history_id == 0, "the load is not done"

    assert _deleted(warehouse) == set()
    assert warehouse.messages[(ACCOUNT, "gone")]["snippet"] == "snippet gone"


def test_more_unlisted_mail_than_the_cap_is_reported_and_left_alone(settings, monkeypatch) -> None:
    monkeypatch.setattr(gmail_sync, "FULL_SYNC_DELETION_LIMIT", 2, raising=False)
    mailbox, warehouse, logger, tick = _full_load(settings, "a", "g1", "g2", "g3")
    mailbox.purge("g1", "g2", "g3")

    summary = tick()

    assert getattr(summary, "deletions_not_checked", None) == 3
    assert any("3 messages" in line and "limit" in line for line in logger.warnings)
    assert _deleted(warehouse) == set()
    assert not {"g1", "g2", "g3"} & set(mailbox.gets), "none is looked up"
    assert warehouse.state[ACCOUNT].last_sync_type == "full", "the load itself is done"


def test_the_run_is_a_no_op_when_another_run_holds_the_mailbox_lock(settings, monkeypatch) -> None:
    from contextlib import contextmanager

    @contextmanager
    def held():
        yield False

    monkeypatch.setattr(gmail_sync, "exclusive_gmail_sync_lock", held)
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})

    summary = _runner(settings, warehouse, mailboxes, clock=FakeClock()).run(config=_config())

    assert summary.lock_acquired is False
    assert summary.ticks == 0
    assert mailboxes[ACCOUNT].history_calls == 0


def test_poll_config_reads_its_knobs_from_the_environment(monkeypatch) -> None:
    for name in (
        "GMAIL_POLL_WINDOW_SECONDS",
        "GMAIL_POLL_INTERVAL_SECONDS",
        "GMAIL_ATTACHMENT_BACKFILL_INTERVAL_SECONDS",
        "GMAIL_RECONCILE_INTERVAL_SECONDS",
        "GMAIL_RECONCILE_QUERY",
    ):
        monkeypatch.delenv(name, raising=False)
    default = GmailPollConfig.from_env()
    assert default.poll_interval_seconds == 15.0
    assert default.window_seconds == 2700.0
    assert default.attachment_backfill_interval_seconds == 300.0
    assert default.reconcile_interval_seconds == 600.0
    assert default.reconcile_query == "newer_than:2d"

    monkeypatch.setenv("GMAIL_POLL_INTERVAL_SECONDS", "5")
    assert GmailPollConfig.from_env().poll_interval_seconds == 5.0

    monkeypatch.setenv("GMAIL_POLL_INTERVAL_SECONDS", "0")
    with pytest.raises(ValueError, match="GMAIL_POLL_INTERVAL_SECONDS"):
        GmailPollConfig.from_env()


def test_an_idle_tick_writes_no_log_line(settings) -> None:
    """The loop reads history every 15 s; a line per mailbox per idle tick was
    ~11.5k Dagster event-log rows a day saying nothing."""
    mailboxes = {ACCOUNT: FakeMailbox(), OTHER: FakeMailbox()}
    warehouse = FakeWarehouse({ACCOUNT: 100, OTHER: 100})
    logger = FakeLogger()
    clock = FakeClock()
    runner = _runner(settings, warehouse, mailboxes, clock=clock, logger=logger)

    runner.run(config=_config(window_seconds=60.0))

    assert logger.infos == []
