"""Read-only credential count over stored conversation rows. Counts only.

The before/after gate for ``scrub_conversation_cards --scope credentials``:
it applies the storage boundary's credential masker to every AI conversation
source table (and, with ``--derived``, the agent rows of timeline_events and
search_chunks) and reports matches by table, column, role and kind. A clean
warehouse reports zero matches. Rows are prefiltered in SQL with the same
superset the scrub uses, then confirmed in Python.

Never prints a matched value. ``--examples`` writes a hand-check sample to a new
0600 file; keep it out of the repository. Per kind it holds up to N distinct
secrets (deduplicated by marker), drawn round-robin across tables, each table's
draw being the markers whose SHA-256 sorts lowest (a deterministic random
sample), with a masked, truncated context and the secret's length and classes.

    python -m personal_data_warehouse.credential_scrub_report --since 2026-11-16T00:00:00Z
    python -m personal_data_warehouse.credential_scrub_report --derived --examples .factory-scratch/examples.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
import multiprocessing

import psycopg2

from personal_data_warehouse.card_prefilter import default_workers, sql_prefilter
from personal_data_warehouse.credential_redaction import (SHARE_LINK_KIND, TAX_ID_KIND, _SHARE_PREFIX, credential_edits,
                                                          might_contain_credential)
from personal_data_warehouse.postgres import POSTGRES_TABLES, PostgresWarehouse, _AI_CONVERSATION_EVENT_TABLES, default_postgres_application_name

DERIVED = ('timeline_events', 'search_chunks')
SCAN_BATCH_ROWS = 64
SCAN_BATCH_BYTES = 8 * 1024 * 1024
# A tax ID's marker has no hash: a few hash characters would narrow down nine digits.
_KIND = re.compile(r'\[REDACTED:([a-z0-9_]+)(?::[0-9a-f]{6})?\]')
CONTEXT = 40
# A tax ID is judged by a label that may stand well before it.
TAX_CONTEXT = 200
_SHARE_LINK_END = re.compile(_SHARE_PREFIX + r'\Z')
_MARKER = re.compile(r'\[REDACTED:[a-z0-9_:]+\]|[0-9]')


def _hide_digits(context):
    """A context may cut or neighbour another number; only markers keep theirs."""
    return _MARKER.sub(lambda m: m[0] if len(m[0]) > 1 else 'X', context)


def _link_form(before):
    """How a share link was written, from the text that ends where its secret starts."""
    link = _SHARE_LINK_END.search(before)
    if not link:
        return 'other escape'
    link = link[0].lower()
    form = 'https' if link.startswith('https') else 'http' if link.startswith('http') else 'no scheme'
    return form + (', URL-encoded' if '%' in link else ', escaped' if '\\' in link else '')


def _shape(secret):
    classes = ''.join(label for label, test in (('A', str.isupper), ('a', str.islower), ('0', str.isdigit))
                      if any(c.isascii() and test(c) for c in secret))
    if any(not (c.isascii() and c.isalnum()) for c in secret):
        classes += '+'
    return f'len={len(secret)} classes={classes}'


def row_matches(row):
    """[(column, kind, masked context, secret shape, marker, link form)] for one row; no raw values."""
    found = []
    for column, value in row.items():
        if isinstance(value, (dict, list)):
            value = json.dumps(value)
        if not isinstance(value, str) or not might_contain_credential(value):
            continue
        edits = credential_edits(value)
        if not edits:
            continue
        masked = []
        cursor = 0
        for start, end, replacement in edits:
            masked.append(value[cursor:start])
            masked.append(replacement)
            cursor = end
        masked.append(value[cursor:])
        cleaned = ''.join(masked)
        offset = 0
        for start, end, replacement in edits:
            at = start + offset
            offset += len(replacement) - (end - start)
            kind = _KIND.search(replacement)[1]
            reach = TAX_CONTEXT if kind == TAX_ID_KIND else CONTEXT
            context = cleaned[max(0, at - reach):at + len(replacement) + reach]
            found.append((column, kind, _hide_digits(context), _shape(value[start:end]), replacement,
                          _link_form(value[max(0, start - 120):start]) if kind == SHARE_LINK_KIND else ''))
    return found


def _rank(marker):
    return hashlib.sha256(marker.encode()).hexdigest()


def _draw(pool, marker, size, example):
    """Keep the ``size`` markers with the lowest rank seen in one (kind, table)."""
    if marker in pool:
        return
    pool[marker] = example
    if len(pool) > 4 * size:
        for drop in sorted(pool, key=_rank)[size:]:
            del pool[drop]


def _stratified(drawn, size):
    """Per kind, round-robin across tables in rank order, one example per marker."""
    result = {}
    for kind in sorted({k for k, _ in drawn}):
        queues = [sorted(drawn[k, t].items(), key=lambda item: _rank(item[0]))[:size]
                  for k, t in sorted(drawn) if k == kind]
        picked, seen = [], set()
        while len(picked) < size and any(queues):
            for queue in queues:
                while queue and queue[0][0] in seen:
                    queue.pop(0)
                if queue and len(picked) < size:
                    marker, example = queue.pop(0)
                    seen.add(marker)
                    picked.append(dict(example, marker=marker))
        result[kind] = picked
    return result


def _scope_sql(table, since, until):
    where, params = [], []
    if table in DERIVED:
        where.append("adapter IN ('agent_session', 'agent_session_turn')")
    if since:
        where.append('occurred_at >= %s::timestamptz')
        params.append(since)
    if until:
        where.append('occurred_at < %s::timestamptz')
        params.append(until)
    return (' AND '.join(where) or 'TRUE'), params


def scan(database_url, schema, *, tables, since=None, until=None, workers=1, page_size=500, examples=0, progress=None):
    warehouse = PostgresWarehouse(database_url, schema=schema, initialize=False)
    warehouse._connection.set_session(readonly=True, autocommit=True)
    connection = psycopg2.connect(
        warehouse._database_url,
        application_name=default_postgres_application_name("credential-scrub"),
    )
    connection.set_session(readonly=True, autocommit=True)
    started = time.monotonic()
    counts = Counter()
    rows_with = Counter()
    scanned = Counter()
    prefiltered = Counter()
    drawn = {}
    distinct = {}
    link_forms = Counter()
    matched_rows = Counter()
    session_rows = {}
    pool = (ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context('spawn'), max_tasks_per_child=512)
            if workers > 1 else None)
    try:
        for table in tables:
            where, params = _scope_sql(table, since, until)
            keys = POSTGRES_TABLES[table].primary_key
            with connection.cursor() as cursor:
                cursor.execute('SET jit = off')
                cursor.execute('SET max_parallel_workers_per_gather = %s', (min(workers, 4) if workers > 1 else 0,))
                if workers > 1:
                    cursor.execute('SET min_parallel_table_scan_size = 0')
                    cursor.execute('SET parallel_setup_cost = 0')
                    cursor.execute('SET parallel_tuple_cost = 0')
                cursor.execute(warehouse._expand_relations(f'SELECT count(*) FROM @{table} WHERE {where}'), params)
                scanned[table] = cursor.fetchone()[0]
                cursor.execute(warehouse._expand_relations(
                    f'SELECT {",".join(keys)}, octet_length(to_jsonb(candidate)::text) FROM @{table} candidate WHERE {where} AND '
                    + sql_prefilter('to_jsonb(candidate)::text', scope='credentials')), params)
                identities = cursor.fetchall()
            prefiltered[table] = len(identities)
            max_batch_rows = max(1, min(page_size, SCAN_BATCH_ROWS))
            done = 0
            idx = 0
            while idx < len(identities):
                batch = []
                batch_bytes = 0
                while idx < len(identities):
                    item = identities[idx]
                    key = item[:-1]
                    size = int(item[-1] or 0)
                    if batch and (len(batch) >= max_batch_rows or batch_bytes + size > SCAN_BATCH_BYTES):
                        break
                    batch.append(key)
                    batch_bytes += size
                    idx += 1
                placeholders = ','.join('(' + ','.join('%s' for _ in keys) + ')' for _ in batch)
                with connection.cursor() as cursor:
                    cursor.execute(warehouse._expand_relations(
                        f'SELECT * FROM @{table} WHERE ({",".join(keys)}) IN ({placeholders})'),
                        tuple(v for key in batch for v in key))
                    columns = [d[0] for d in cursor.description]
                    rows = [dict(zip(columns, values)) for values in cursor.fetchall()]
                chunksize = max(1, min(8, (len(rows) + workers - 1) // workers)) if workers > 1 else 1
                results = list(pool.map(row_matches, rows, chunksize=chunksize)) if pool and len(rows) > 1 else list(map(row_matches, rows))
                for row, found in zip(rows, results, strict=True):
                    if not found:
                        continue
                    if table not in DERIVED:
                        matched_rows[table] += 1
                        session_rows.setdefault(table, {})[row['source'], row['session_id']] = 0
                    role = 'derived' if table in DERIVED else (row.get('role') or 'unknown')
                    location = {k: row[k] for k in (*keys, 'seq') if k in row}
                    for n, (column, kind, context, shape, marker, form) in enumerate(found):
                        counts[table, role, column, kind] += 1
                        if form:
                            link_forms[form] += 1
                        if kind == TAX_ID_KIND:
                            # Its marker is the same for every number, so each place is its own example.
                            marker = f"{marker} {hashlib.sha256(repr((table, sorted(location.items()), column, n)).encode()).hexdigest()[:12]}"
                        else:
                            distinct.setdefault(kind, set()).add(marker)
                        if examples:
                            _draw(drawn.setdefault((kind, table), {}), marker, examples,
                                  dict(table=table, role=role, column=column, context=context, secret=shape, row=location))
                    for kind in {f[1] for f in found}:
                        rows_with[table, role, kind] += 1
                done += len(batch)
                if progress:
                    progress(dict(table=table, done=done, prefiltered=len(identities)))
            # Size the backfill: every row of an affected session is regenerated.
            sessions = sorted(session_rows.get(table, {}))
            for offset in range(0, len(sessions), 500):
                batch = sessions[offset:offset + 500]
                with connection.cursor() as cursor:
                    cursor.execute(warehouse._expand_relations(
                        f'SELECT source, session_id, count(*) FROM @{table} WHERE (source, session_id) IN ('
                        + ','.join('(%s,%s)' for _ in batch) + ') GROUP BY 1, 2'), tuple(v for key in batch for v in key))
                    for source, session, n in cursor.fetchall():
                        session_rows[table][source, session] = n
    finally:
        if pool:
            pool.shutdown(cancel_futures=True)
        connection.close()
        warehouse.close()
    report = dict(
        scope=dict(since=since, until=until, tables=list(tables)),
        rows_scanned=dict(scanned), rows_prefiltered=dict(prefiltered),
        matches=sum(counts.values()),
        source_rows_matched=dict(matched_rows),
        sessions=dict(
            affected=sum(len(v) for v in session_rows.values()),
            canonical_rows=sum(sum(v.values()) for v in session_rows.values()),
            largest_rows=max((n for v in session_rows.values() for n in v.values()), default=0),
            over_10000_rows=sum(n > 10000 for v in session_rows.values() for n in v.values()),
        ),
        seconds=round(time.monotonic() - started, 1),
    )
    by_kind, by_role, by_column, by_table = Counter(), Counter(), Counter(), Counter()
    for (table, role, column, kind), n in counts.items():
        by_kind[kind] += n
        by_role[role] += n
        by_column[column] += n
        by_table[table] += n
    report.update(by_kind=dict(by_kind), by_role=dict(by_role), by_column=dict(by_column), by_table=dict(by_table),
                  rows_by_table_role_kind=[dict(table=t, role=r, kind=k, rows=n) for (t, r, k), n in sorted(rows_with.items())],
                  matches_by_table_role_column_kind=[dict(table=t, role=r, column=c, kind=k, matches=n)
                                                     for (t, r, c, k), n in sorted(counts.items())])
    report['share_link_forms'] = dict(link_forms.most_common())
    report['distinct_secrets_by_kind'] = {k: len(v) for k, v in sorted(distinct.items())}
    return report, _stratified(drawn, examples)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--since', help='inclusive occurred_at lower bound (ISO 8601)')
    parser.add_argument('--until', help='exclusive occurred_at upper bound (ISO 8601)')
    parser.add_argument('--table', action='append', choices=(*_AI_CONVERSATION_EVENT_TABLES, *DERIVED),
                        help='repeatable; default every source table')
    parser.add_argument('--derived', action='store_true', help='also count timeline_events and search_chunks agent rows')
    parser.add_argument('--workers', type=int, default=default_workers())
    parser.add_argument('--examples', help='new 0600 file for masked, truncated contexts')
    parser.add_argument('--examples-per-kind', type=int, default=30)
    parser.add_argument('--database-url-env', default='POSTGRES_DATABASE_URL')
    parser.add_argument('--schema', default=os.environ.get('POSTGRES_SCHEMA', 'public'))
    args = parser.parse_args()
    tables = tuple(args.table or _AI_CONVERSATION_EVENT_TABLES) + (DERIVED if args.derived else ())
    report, samples = scan(os.environ[args.database_url_env], args.schema, tables=tables, since=args.since,
                           until=args.until, workers=max(1, args.workers),
                           examples=args.examples_per_kind if args.examples else 0,
                           progress=lambda p: print(json.dumps(p), file=__import__('sys').stderr, flush=True))
    if args.examples:
        fd = os.open(args.examples, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, 'w') as stream:
            json.dump(samples, stream, indent=1)
    print(json.dumps(report, indent=1))
    if report['matches']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
