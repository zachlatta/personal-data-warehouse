"""The one place that opens a Postgres connection, so the server notices a client that is gone.

A deploy replaces the container: its processes are killed and its address disappears. By
default Postgres looks at the client only when it reads from or writes to it, and a write to
an address that no longer answers is retried by TCP for about 16 minutes. Until then the old
session keeps its locks, and new work queues behind them.

These are session settings of the server's side of the connection. A deploy cannot be made
to always close its connections, so the server has to find out by itself. See
docs/agents/pipeline-health/vanished-clients.md.
"""
from __future__ import annotations

import os
from typing import Any

import psycopg2

VANISHED_CLIENT_SETTINGS: dict[str, str] = {
    # While a query runs or waits for a lock, look every 5 s whether the socket is closed.
    "client_connection_check_interval": "5s",
    # A silent connection: probe it, so that a dead one becomes a closed socket. The client's
    # kernel answers, however busy the client's process is. Linux waits for tcp_user_timeout
    # and ignores the count when both are set, so these add up to the same time.
    "tcp_keepalives_idle": "15",
    "tcp_keepalives_interval": "10",
    "tcp_keepalives_count": "3",
    # Results on their way: keepalives do not run while data waits to be sent or acknowledged.
    # A live client whose buffers are full counts too, and Linux may count two pauses in its
    # reading as one, although it read in between. So a live client is safe only while each
    # pause is under HALF of this: 30 s cut clients that paused for 20 s.
    "tcp_user_timeout": "45s",
}


def connect_postgres(dsn: str, *, application_name: str, **kwargs: Any):
    """``psycopg2.connect`` whose server session ends soon after this client vanishes.

    ``options`` given by the caller, the URL or PGOPTIONS come after ours, so they win.
    """
    given = kwargs.pop("options", None)
    if given is None:
        given = psycopg2.extensions.parse_dsn(dsn).get("options", os.getenv("PGOPTIONS", ""))
    ours = " ".join(f"-c {name}={value}" for name, value in VANISHED_CLIENT_SETTINGS.items())
    return psycopg2.connect(
        dsn, application_name=application_name, options=f"{ours} {given}".strip(), **kwargs
    )
