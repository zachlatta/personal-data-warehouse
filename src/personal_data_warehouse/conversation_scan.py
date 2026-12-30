"""Read whole tables in parallel, read-only: one snapshot, disjoint block ranges.

Shared by the counting tools. Every range reads the same exported snapshot, so
a row a live writer moves to another block meanwhile is still read exactly once.
"""
from __future__ import annotations

from contextlib import contextmanager
import random
import threading

from personal_data_warehouse.postgres import default_postgres_application_name
from personal_data_warehouse.postgres_connections import connect_postgres

# Heap plus TOAST read by one range: a few seconds of work for one connection.
RANGE_BLOCKS = 12000
# The snapshot's connection has nothing else to do, and a network proxy may drop
# a silent connection and the snapshot with it.
KEEPALIVE_SECONDS = 60


@contextmanager
def block_ranges(warehouse, tables, *, name):
    """Yield (snapshot, [(table, first block, end block)]); the snapshot is held
    open until exit. Ranges are shuffled so tables finish together."""
    connection = connect_postgres(warehouse._database_url, application_name=default_postgres_application_name(name))
    try:
        connection.set_session(readonly=True, isolation_level='REPEATABLE READ')
        with connection.cursor() as cursor:
            cursor.execute('SET LOCAL idle_in_transaction_session_timeout = 0')
            cursor.execute('SELECT pg_export_snapshot()')
            snapshot = cursor.fetchone()[0]
            ranges = []
            for table in tables:
                relation = warehouse.sql_relation(table)
                cursor.execute("SELECT pg_relation_size(%s::regclass)/current_setting('block_size')::int, "
                               "pg_table_size(%s::regclass)/current_setting('block_size')::int", (relation, relation))
                heap, total = cursor.fetchone()
                step = int(heap / max(1, total / RANGE_BLOCKS)) + 1
                ranges += [(table, start, start + step) for start in range(0, max(heap, 1), step)]
        random.Random(0).shuffle(ranges)
        done = threading.Event()
        keepalive = threading.Thread(target=_keep_alive, args=(connection, done), daemon=True)
        keepalive.start()
        try:
            yield snapshot, ranges
        finally:
            done.set()
            keepalive.join()
    finally:
        connection.close()


def _keep_alive(connection, done):
    while not done.wait(KEEPALIVE_SECONDS):
        with connection.cursor() as cursor:
            cursor.execute('SELECT 1')


@contextmanager
def range_reader(database_url, snapshot, *, name):
    """One worker's read-only connection inside the shared snapshot."""
    connection = connect_postgres(database_url, application_name=default_postgres_application_name(name))
    try:
        connection.set_session(readonly=True, isolation_level='REPEATABLE READ')
        with connection.cursor() as cursor:
            cursor.execute('SET TRANSACTION SNAPSHOT %s', (snapshot,))
            cursor.execute('SET LOCAL jit = off')
            cursor.execute('SET LOCAL max_parallel_workers_per_gather = 0')
        yield connection
    finally:
        connection.close()
