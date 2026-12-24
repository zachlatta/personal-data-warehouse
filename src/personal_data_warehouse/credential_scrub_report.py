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

from personal_data_warehouse.card_prefilter import default_workers, sql_prefilter
from personal_data_warehouse.credential_redaction import (CONVERSATION_KINDS, SHARE_LINK_KIND, TAX_ID_KIND, _SHARE_PREFIX,
                                                          credential_edits, might_contain_conversation_kind,
                                                          might_contain_credential)
from personal_data_warehouse.postgres import POSTGRES_TABLES, PostgresWarehouse, _AI_CONVERSATION_EVENT_TABLES

DERIVED = ('timeline_events', 'search_chunks')
# A tax ID's marker has no hash: a few hash characters would narrow down nine digits.
_KIND = re.compile(r'\[REDACTED:([a-z0-9_]+)(?::[0-9a-f]{6})?\]')
CONTEXT = 40
# A tax ID is judged by a label that may stand well before it.
TAX_CONTEXT = 200
_SHARE_LINK_END = re.compile(_SHARE_PREFIX + r'\Z')
_MARKER = re.compile(r'\[REDACTED:[a-z0-9_:]+\]|[0-9]')


# A shortened link ('first...last') keeps its last characters after the marker.
_LINK_TAIL = re.compile(r'(\[REDACTED:' + SHARE_LINK_KIND + r':[0-9a-f]{6}\][^\sA-Za-z0-9\\]{1,4})([A-Za-z0-9_-]+)')


def _hide(context):
    """A context may cut or neighbour another number; only markers keep theirs."""
    context = _LINK_TAIL.sub(lambda m: m[1] + 'X' * len(m[2]), context)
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


def row_matches(row, kinds=()):
    """[(column, kind, masked context, secret shape, marker, link form)] for one row; no raw values."""
    found = []
    gate = might_contain_conversation_kind if kinds else might_contain_credential
    for column, value in row.items():
        if isinstance(value, (dict, list)):
            value = json.dumps(value)
        if not isinstance(value, str) or not gate(value):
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
            if kinds and kind not in kinds:
                continue
            reach = TAX_CONTEXT if kind == TAX_ID_KIND else CONTEXT
            context = cleaned[max(0, at - reach):at + len(replacement) + reach]
            found.append((column, kind, _hide(context), _shape(value[start:end]), replacement,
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


def _scan_range(job):
    """One block range in one worker process: (table, rows, prefiltered, [(role, session, location, matches)])."""
    from personal_data_warehouse.conversation_scan import range_reader

    database_url, snapshot, relation, (table, start, stop), since, until, kinds = job
    where, params = _scope_sql(table, since, until)
    where += ' AND ctid >= %s::tid AND ctid < %s::tid'
    params += [f'({start},0)', f'({stop},0)']
    found, prefiltered = [], 0
    with range_reader(database_url, snapshot, name='credential-scrub') as connection:
        with connection.cursor() as cursor:
            cursor.execute(f'SELECT count(*) FROM {relation} candidate WHERE {where}', params)
            scanned = cursor.fetchone()[0]
        # A server-side cursor: one row can be tens of megabytes.
        with connection.cursor(name='rows') as cursor:
            cursor.itersize = 8
            cursor.execute(f'SELECT * FROM {relation} candidate WHERE {where} AND '
                           + sql_prefilter('to_jsonb(candidate)::text', scope='conversation' if kinds else 'credentials'), params)
            for values in cursor:
                prefiltered += 1
                row = dict(zip((d[0] for d in cursor.description), values))
                matches = row_matches(row, kinds)
                if matches:
                    derived = table in DERIVED
                    found.append(('derived' if derived else (row.get('role') or 'unknown'),
                                  None if derived else (row['source'], row['session_id']),
                                  {k: row[k] for k in (*POSTGRES_TABLES[table].primary_key, 'seq') if k in row}, matches))
    return table, scanned, prefiltered, found


def scan(database_url, schema, *, tables, since=None, until=None, kinds=(), workers=1, examples=0, progress=None):
    """(report, examples). Every table is read once, in one snapshot, by ``workers`` processes.
    ``kinds``, a subset of ``CONVERSATION_KINDS``, counts only those, several times faster."""
    from personal_data_warehouse.conversation_scan import block_ranges

    if not set(kinds) <= set(CONVERSATION_KINDS):
        raise ValueError('only the conversation kinds can be counted alone')

    warehouse = PostgresWarehouse(database_url, schema=schema, initialize=False)
    warehouse._connection.set_session(readonly=True, autocommit=True)
    started = time.monotonic()
    counts, rows_with, link_forms, matched_rows = Counter(), Counter(), Counter(), Counter()
    scanned, prefiltered = Counter(dict.fromkeys(tables, 0)), Counter(dict.fromkeys(tables, 0))
    drawn, distinct, session_rows = {}, {}, {}
    pool = (ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context('spawn'))
            if workers > 1 else None)
    try:
        with block_ranges(warehouse, tables, name='credential-scrub') as (snapshot, ranges):
            jobs = [(warehouse._database_url, snapshot, warehouse.sql_relation(item[0]), item, since, until, tuple(kinds)) for item in ranges]
            for done, (table, n, candidates, found) in enumerate((pool.map if pool else map)(_scan_range, jobs), 1):
                scanned[table] += n
                prefiltered[table] += candidates
                for role, session, location, matches in found:
                    if session:
                        matched_rows[table] += 1
                        session_rows.setdefault(table, {})[session] = 0
                    for n, (column, kind, context, shape, marker, form) in enumerate(matches):
                        counts[table, role, column, kind] += 1
                        if form:
                            link_forms[form] += 1
                        if kind == TAX_ID_KIND:
                            # Its marker is the same for every number, so each place is its own example.
                            place = repr((table, sorted(location.items()), column, n))
                            marker = f"{marker} {hashlib.sha256(place.encode()).hexdigest()[:12]}"
                        else:
                            distinct.setdefault(kind, set()).add(marker)
                        if examples:
                            _draw(drawn.setdefault((kind, table), {}), marker, examples,
                                  dict(table=table, role=role, column=column, context=context, secret=shape, row=location))
                    for kind in {m[1] for m in matches}:
                        rows_with[table, role, kind] += 1
                if progress and (done % 100 == 0 or done == len(jobs)):
                    progress(dict(done=done, ranges=len(jobs), rows=sum(scanned.values()), matches=sum(counts.values())))
        # Size the backfill: every row of an affected session is regenerated.
        # On a new connection: the first one may have sat silent for an hour.
        warehouse.close()
        warehouse = PostgresWarehouse(database_url, schema=schema, initialize=False)
        warehouse._connection.set_session(readonly=True, autocommit=True)
        for table, affected in session_rows.items():
            sessions = sorted(affected)
            for offset in range(0, len(sessions), 500):
                batch = sessions[offset:offset + 500]
                for source, session, n in warehouse._query(
                        f'SELECT source, session_id, count(*) FROM @{table} WHERE (source, session_id) IN ('
                        + ','.join('(%s,%s)' for _ in batch) + ') GROUP BY 1, 2', tuple(v for key in batch for v in key)):
                    affected[source, session] = n
    finally:
        if pool:
            pool.shutdown(cancel_futures=True)
        warehouse.close()
    report = dict(
        scope=dict(since=since, until=until, tables=list(tables), kinds=list(kinds) or 'all'),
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
    parser.add_argument('--kind', action='append', choices=CONVERSATION_KINDS, default=[],
                        help='count only this kind (the two masked in conversations only); repeatable, and several times faster')
    parser.add_argument('--workers', type=int, default=default_workers())
    parser.add_argument('--examples', help='new 0600 file for masked, truncated contexts')
    parser.add_argument('--examples-per-kind', type=int, default=30)
    parser.add_argument('--database-url-env', default='POSTGRES_DATABASE_URL')
    parser.add_argument('--schema', default=os.environ.get('POSTGRES_SCHEMA', 'public'))
    args = parser.parse_args()
    tables = tuple(args.table or _AI_CONVERSATION_EVENT_TABLES) + (DERIVED if args.derived else ())
    report, samples = scan(os.environ[args.database_url_env], args.schema, tables=tables, since=args.since,
                           until=args.until, kinds=args.kind, workers=max(1, args.workers),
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
