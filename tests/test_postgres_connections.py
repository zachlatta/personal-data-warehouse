"""The server must drop a vanished client's query and locks, and leave a live one alone."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import os
from pathlib import Path
import re
import select
import socket
import time

import psycopg2
from psycopg2 import extensions
import pytest

from personal_data_warehouse import postgres_connections

LOCK_CLASS = 7_301_442
# Linux's IP_MINTTL (the socket module does not name it).
IP_MINTTL = 21
# Production's settings, about 10 times faster.
FAST_SETTINGS = {
    "client_connection_check_interval": "100ms",
    "tcp_keepalives_idle": "1",
    "tcp_keepalives_interval": "1",
    "tcp_keepalives_count": "1",
    "tcp_user_timeout": "4s",
}
# More than the socket buffers on both sides hold, so the server blocks while sending.
BIG_RESULT = "SELECT repeat('x', 1000) FROM generate_series(1, {rows})"

# The protocol's last message of a statement that leaves a transaction open.
READY_IN_TRANSACTION = b"Z\x00\x00\x00\x05T"


def _url() -> str:
    return os.environ["POSTGRES_DATABASE_URL"]


class Client:
    """A session holding an advisory lock while it runs ``sql``; reads only when told to."""

    def __init__(self, key: int, sql: str) -> None:
        self.connection = postgres_connections.connect_postgres(
            _url(), application_name="pdw-test-vanish", async_=1
        )
        self.read_until_done()
        self.pid = self.connection.info.backend_pid
        self.cursor = self.connection.cursor()
        self.cursor.execute(f"BEGIN; SELECT pg_advisory_xact_lock({LOCK_CLASS}, {key}); {sql}")
        # Send the whole statement: from here on the client only reads.
        while self.connection.poll() == extensions.POLL_WRITE:
            time.sleep(0.01)

    def read_until_done(self) -> None:
        deadline = time.monotonic() + 30
        while (state := self.connection.poll()) != extensions.POLL_OK:
            assert time.monotonic() < deadline
            writing = [self.connection] if state == extensions.POLL_WRITE else []
            select.select([self.connection], writing, [], 1)

    def take(self, size: int | None = None) -> None:
        """Read ``size`` bytes past libpq, or everything until the server is ready again.

        libpq reads in small pieces, which hides how Linux counts the pauses between bursts.
        """
        with socket.socket(fileno=os.dup(self.connection.fileno())) as sock:
            sock.settimeout(30)
            tail = b""
            while size is None or size > 0:
                data = sock.recv(65536 if size is None else min(size, 65536))
                assert data, "the server cut a live client"
                if size is not None:
                    size -= len(data)
                tail = (tail + data)[-len(READY_IN_TRANSACTION):]
                if size is None and tail == READY_IN_TRANSACTION:
                    return

    def vanish(self) -> None:
        """Drop every arriving packet unacknowledged, as if the address were gone.

        The kernel discards packets below the socket's minimum TTL before TCP sees them, and
        no packet from another host arrives with 255.
        """
        with socket.socket(fileno=os.dup(self.connection.fileno())) as sock:
            sock.setsockopt(socket.IPPROTO_IP, IP_MINTTL, 255)


@contextmanager
def _clients(**statements: str) -> Iterator[dict[str, Client]]:
    clients: dict[str, Client] = {}
    try:
        # Another run may be using this database: take locks of our own.
        for key, (name, sql) in enumerate(statements.items(), start=os.getpid() * 10):
            clients[name] = Client(key, sql)
        yield clients
    finally:
        with psycopg2.connect(_url()) as admin, admin.cursor() as cursor:
            cursor.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = ANY(%s)",
                ([client.pid for client in clients.values()],),
            )
        admin.close()
        for client in clients.values():
            client.connection.close()


def _lock_holders(cursor, clients: dict[str, Client]) -> set[int]:
    cursor.execute(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND classid = %s AND granted"
        " AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
        " AND pid = ANY(%s)",
        (LOCK_CLASS, [client.pid for client in clients.values()]),
    )
    return {pid for (pid,) in cursor.fetchall()}


@pytest.fixture()
def observer() -> Iterator[extensions.cursor]:
    connection = psycopg2.connect(_url())
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            yield cursor
    finally:
        connection.close()


def test_a_vanished_client_loses_its_locks_and_a_live_one_keeps_working(monkeypatch, observer) -> None:
    monkeypatch.setattr(postgres_connections, "VANISHED_CLIENT_SETTINGS", FAST_SETTINGS)
    limit = 4
    # Linux may count two pauses of a live reader as one, so the longest safe pause is under half
    # the limit. This is close to it, and leaves half a second for a busy machine.
    pause, pauses = 1.5, 4
    with _clients(
        querying="SELECT pg_sleep(300)",
        sending=BIG_RESULT.format(rows=200_000),
        idle_in_transaction="SELECT 1",
        long_query=f"SELECT pg_sleep({1.5 * limit})",
        slow_reader=BIG_RESULT.format(rows=40_000),
    ) as clients:
        vanished = {clients[name].pid for name in ("querying", "sending", "idle_in_transaction")}
        live = {clients[name].pid for name in ("long_query", "slow_reader")}
        deadline = time.monotonic() + 30
        while _lock_holders(observer, clients) != vanished | live:
            assert time.monotonic() < deadline, "not every client got its lock"
            time.sleep(0.02)
        for name in ("querying", "sending", "idle_in_transaction"):
            clients[name].vanish()

        started = time.monotonic()
        for number in range(1, pauses + 1):
            time.sleep(max(0, started + number * pause - time.monotonic()))
            clients["slow_reader"].take(3_500_000)
        while _lock_holders(observer, clients) & vanished:
            assert time.monotonic() - started < 20, "a vanished client still holds its lock"
            clients["slow_reader"].take(100_000)
            time.sleep(0.1)

        # The server still has rows for the slow reader and waits for it.
        waiting = None
        while waiting != "ClientWrite":
            assert time.monotonic() - started < 20, f"the reader was too fast to test anything: {waiting}"
            observer.execute(
                "SELECT wait_event FROM pg_stat_activity WHERE pid = %s", (clients["slow_reader"].pid,)
            )
            (waiting,) = observer.fetchone()

        # Both outlived the limit, and finish.
        clients["long_query"].read_until_done()
        clients["slow_reader"].take()
        assert _lock_holders(observer, clients) == live


def test_a_client_that_closed_during_its_query_loses_its_locks(monkeypatch, observer) -> None:
    """A killed process closes its socket, but the server looks only when it has something to send."""
    monkeypatch.setattr(postgres_connections, "VANISHED_CLIENT_SETTINGS", FAST_SETTINGS)
    with _clients(killed="SELECT pg_sleep(300)") as clients:
        deadline = time.monotonic() + 20
        while not _lock_holders(observer, clients):
            assert time.monotonic() < deadline
            time.sleep(0.02)
        with socket.socket(fileno=os.dup(clients["killed"].connection.fileno())) as sock:
            sock.shutdown(socket.SHUT_RDWR)
        while _lock_holders(observer, clients):
            assert time.monotonic() < deadline, "a closed client still holds its lock"
            time.sleep(0.05)


def test_the_settings_reach_the_server_and_end_a_vanished_client_within_a_minute() -> None:
    connection = postgres_connections.connect_postgres(_url(), application_name="pdw-test-settings")
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT name, setting::bigint FROM pg_settings WHERE name = ANY(%s)",
                (list(postgres_connections.VANISHED_CLIENT_SETTINGS),),
            )
            live = dict(cursor.fetchall())
    finally:
        connection.close()
    check = live["client_connection_check_interval"] / 1000
    probes = live["tcp_keepalives_idle"] + live["tcp_keepalives_interval"] * live["tcp_keepalives_count"]
    sending = live["tcp_user_timeout"] / 1000
    # About a minute, whichever limit applies. (Linux uses the longer one for a silent client.)
    assert 0 < check and max(probes, sending) + check <= 60
    # A live reader that pauses for 20 s must be safe, and two pauses can count as one.
    assert sending / 2 > 20


@pytest.mark.parametrize("where", ["argument", "url", "environment"])
def test_options_given_elsewhere_are_kept_and_win(monkeypatch, where: str) -> None:
    given = "-c statement_timeout=1234 -c tcp_keepalives_idle=77"
    url, kwargs = _url(), {}
    if where == "argument":
        kwargs["options"] = given
    elif where == "url":
        url = extensions.make_dsn(url, options=given)
    else:
        monkeypatch.setenv("PGOPTIONS", given)
    connection = postgres_connections.connect_postgres(url, application_name="pdw-test-options", **kwargs)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT current_setting('statement_timeout'), current_setting('tcp_keepalives_idle'),"
                " current_setting('tcp_user_timeout')"
            )
            assert cursor.fetchone() == ("1234ms", "77", "45000")
    finally:
        connection.close()


def test_only_the_shared_function_opens_postgres_connections() -> None:
    """It also requires application_name, so pg_stat_activity can name every connection."""
    root = Path(__file__).resolve().parents[1] / "src"
    direct = re.compile(r"\bpsycopg2?\.connect\b|from psycopg2? import [^\n]*\bconnect\b")
    offenders = [
        str(path.relative_to(root))
        for path in sorted(root.rglob("*.py"))
        if path != Path(postgres_connections.__file__).resolve()
        and direct.search(path.read_text(encoding="utf-8"))
    ]
    assert not offenders, "use postgres_connections.connect_postgres in " + ", ".join(offenders)
