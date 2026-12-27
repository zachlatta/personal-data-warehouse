"""Wait until a thread is blocked by a lock in Postgres, for tests of what waits for what.

A pause such as ``thread.join(0.5)`` proves nothing on a busy machine: it can end before the thread has
asked for the lock, and then a missing lock looks like a held one.
"""
from __future__ import annotations

import os
import threading
import time

import psycopg2


def waits_for_a_lock(thread: threading.Thread, *, limit_seconds: float = 60.0) -> bool:
    """True once a session of the test database waits for a lock, False if ``thread`` ends without waiting."""
    observer = psycopg2.connect(os.environ["POSTGRES_DATABASE_URL"])
    observer.autocommit = True
    try:
        with observer.cursor() as cursor:
            deadline = time.monotonic() + limit_seconds
            while time.monotonic() < deadline:
                running = thread.is_alive()
                cursor.execute(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity"
                    " WHERE datname = current_database() AND wait_event_type = 'Lock')"
                )
                if cursor.fetchone()[0]:
                    return True
                if not running:
                    return False
                time.sleep(0.01)
    finally:
        observer.close()
    raise AssertionError(f"after {limit_seconds:.0f} s the thread neither waited for a lock nor ended")
