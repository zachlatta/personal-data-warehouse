"""Known copies of ONE tax ID: find them, count them, mask them. IDs and counts only.

The general rule (credential_redaction) masks a number by its shape and label.
A number that already leaked is also stored in forms no rule can tell from an
order number: nine plain digits with no label. This module starts from the
value instead. It is read inside the program, from rows named by primary key
(``--seed-row``), is never an argument, never printed, and never written, not
even as a hash: nine digits can be guessed back from one.

Seed rows. Several rows may be named; the value is the one plausible tax ID
present in every one of them, and anything but exactly one is refused. Name an
untouched private original (``ORIGINAL_TABLES``, read only, never masked) and
the value stays readable after every conversation copy is gone, so the same
command counts a copy that comes back months later. Seeds taken only from
conversation rows can no longer be read once those rows are masked.

What a copy is: the nine digits in order, whatever separates them (nothing,
spaces, dashes, dots, slashes, underscores, line ends, their JSON or URL
escapes, up to four between two digits), with no further digit touching either
end. A value split by letters, misread by OCR, inside an image or encoded
(base64, compressed) is not found.

    python -m personal_data_warehouse.tax_id_copies --seed-row 'file_attachment_enrichments:{...}'

counts every copy in stored AI conversations, their agent timeline rows and
their search chunks, lists the rows by source, session and seq, and exits 1
while any is left. It reads all of them, new rows and unlabelled forms
included, so it needs no list of what changed since the masking.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
import random
import re
import sys
import time

from personal_data_warehouse import card_redaction as _cr
from personal_data_warehouse.credential_redaction import TAX_ID_MARKER, _blank_unit, _tax_id_candidates

# Private originals the value may be read from. Never written by any scrub.
ORIGINAL_TABLES = ('file_attachment_enrichments', 'apple_messages')
SCOPE = 'tax-id'
_UNIT = re.compile(r'%(?:25)*[0-9a-fA-F]{2}|\\+u[0-9a-fA-F]{4}')
_BARE_UNIT = re.compile(r'%(?:25)*[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}')
_GAP = r'(?:[\s_./+\-\u00a0\u2010-\u2015\u2212\u200b]|\\+[nrt]|\x01\x02+){0,4}'
# The same separators once backslashes are gone, as a PostgreSQL pattern
# (\u0025 is '%', which a query with parameters would read as a placeholder).
_SQL_GAP = (r'([[:space:]_./+\u00a0\u2010-\u2015\u2212\u200b-]|[nrt]|\u0025(25)*2[0d]|u00(20|2d|a0|0a|0d|09)|u20(1[0-5]|0b)|u2212){0,4}')
SQL_PREFILTER = '[0-9](' + _SQL_GAP + '[0-9]){8}|u003[0-9]'
# One maximal chain of digits and separators, with the start of an escape
# that touches it, so that escape's own digits are not read as the number's.
_SQL_CHAIN = r'[\u0025u]?[0-9](?:' + _SQL_GAP.replace('(', '(?:') + '[0-9]){8,}'


def _blank(match):
    if match[0][0] == '%':
        return _blank_unit(match)
    if match[0][-4:].lower() in ('0020', '002d', '00a0', '000a', '000d', '0009', '2010', '2011', '2012', '2013', '2014',
                                 '2015', '2212', '200b'):
        return '\x01' + '\x02' * (len(match[0]) - 1)
    return '\x03' * len(match[0])


def _pattern(digits):
    return re.compile('(?<![0-9])' + _GAP.join(digits) + '(?![0-9])')


def _bare_pattern(digits):
    """``_pattern`` for text whose backslashes were removed (``\\n`` is ``n``)."""
    return re.compile('(?<![0-9])' + _GAP.replace('[nrt]', '').replace('(?:[', '(?:[nrt', 1).join(digits) + '(?![0-9])')


def might_hold(value: str, digits: str) -> bool:
    """Cheap superset gate for ``copy_edits``: any separators, digits escaped or not."""
    gap = r'(?:%(?:25)*[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|[nrt]|[^0-9A-Za-z]){0,4}'
    return bool(re.search(gap.join(f'(?:{d}|u003{d}|%(?:25)*3{d})' for d in digits), value.replace('\\', '')))


def _text_spans(value, pattern):
    decoded, bounds = _cr._decode_escapes(value)
    text = _UNIT.sub(_blank, decoded) if '%' in decoded or '\\' in decoded else decoded
    for match in pattern.finditer(text):
        yield (bounds[match.start()], bounds[match.end()]) if bounds else match.span()


def copy_edits(value: str, digits: str):
    """(start, end, replacement) for each copy of ``digits``, JSON leaf by leaf."""
    return _edits(value, _pattern(digits)) if might_hold(value, digits) else []


def _edits(value, pattern):
    tokens = _cr._json_tokens(value)
    if tokens is None:
        return [(a, b, TAX_ID_MARKER) for a, b in _text_spans(value, pattern)]
    edits = []
    for token in tokens:
        raw = token[0]
        if raw.startswith('"'):
            inner = _edits(json.loads(raw), pattern)
            if inner:
                bounds = _cr._json_string_bounds(raw)
                edits.extend((token.start() + bounds[a], token.start() + bounds[b], json.dumps(mark)[1:-1])
                             for a, b, mark in inner)
        elif raw[0] in '-0123456789' and len(raw) >= 9:
            inner = [(a, b, TAX_ID_MARKER) for a, b in _text_spans(raw, pattern)]
            if inner:
                # A number becomes a string, so the document stays valid JSON.
                edits.append((token.start(), token.end(), json.dumps(_cr._apply_edits(raw, inner))))
    return edits


def plausible_values(value) -> set:
    """Every tax ID-shaped number in one stored value (held in memory only)."""
    if isinstance(value, (dict, list)):
        value = json.dumps(value)
    if not isinstance(value, str):
        return set()
    tokens = _cr._json_tokens(value)
    if tokens is not None:
        return set().union(*(plausible_values(json.loads(t[0]) if t[0][0] == '"' else t[0])
                             for t in tokens if t[0][0] in '"-0123456789')) if tokens else set()
    decoded, _ = _cr._decode_escapes(value)
    return {''.join(c for c in _UNIT.sub('', decoded[a:b]) if '0' <= c <= '9') for a, b, _ in _tax_id_candidates(decoded)}


def shared_value(rows_by_seed) -> str:
    """The single value every seed row holds, or an error naming counts only."""
    found = [set().union(*(plausible_values(v) for row in rows for v in row.values())) if rows else set()
             for rows in rows_by_seed]
    if any(not values for values in found):
        raise ValueError('a seed row is missing, already masked, or holds no tax ID')
    common = set.intersection(*found)
    if len(common) != 1:
        raise ValueError(f'the seed rows share {len(common)} possible values, not one; name another row that holds it')
    return common.pop()


def seed_fingerprint(rows_by_seed) -> list:
    """What a plan may remember of its seed rows: their text with every digit
    removed. A digest over the digits could be searched for the value."""
    return [[{k: re.sub(r'[0-9]+', '#', json.dumps(v, default=str, sort_keys=True)) for k, v in row.items()
              if isinstance(v, (str, dict, list))} for row in rows] for rows in rows_by_seed]


def count_copies(warehouse, selector, *, tables, workers=4, connect=None, progress=None):
    """{'scanned': {table: rows}, 'rows': [{table, source, session, seq, copies}]}.

    PostgreSQL returns only chains of digits and separators, compared here in
    memory; the value itself never reaches a query, a log or the output.
    """
    import psycopg2

    from personal_data_warehouse.postgres import POSTGRES_TABLES, default_postgres_application_name

    pattern = _bare_pattern(selector.seeds[0])
    jobs = []
    for table in tables:
        blocks = warehouse._query("SELECT COALESCE(pg_relation_size(%s::regclass),0)/current_setting('block_size')::int",
                                  (warehouse.sql_relation(table),))[0][0]
        toast = warehouse._query("SELECT COALESCE(pg_table_size(%s::regclass),0)/current_setting('block_size')::int",
                                 (warehouse.sql_relation(table),))[0][0]
        step = max(1, int(blocks / max(1, toast / 12000)) + 1)
        jobs += [(table, start, start + step) for start in range(0, max(blocks, 1), step)]
    random.Random(0).shuffle(jobs)

    def scan(job):
        table, start, stop = job
        keys = POSTGRES_TABLES[table].primary_key
        derived = table in ('timeline_events', 'search_chunks')
        names = ('source', 'event_id') if derived else ('source', 'session_id', 'seq')
        agent = "adapter IN ('agent_session','agent_session_turn') AND " if derived else ''
        connection = (connect or (lambda: psycopg2.connect(
            warehouse._database_url, application_name=default_postgres_application_name('tax-id-count'))))()
        try:
            connection.set_session(readonly=True, autocommit=True)
            with connection.cursor() as cursor:
                cursor.execute('SET jit = off')
                cursor.execute('SET max_parallel_workers_per_gather = 0')
                # A window opened on the last block also reads rows added since.
                last = stop if stop < limits[table] else 2**32 - 1
                cursor.execute(warehouse._expand_relations(
                    f"SELECT {','.join(names)}, chains FROM (SELECT {','.join(dict.fromkeys((*names, *keys)))}, "
                    f"(SELECT array_agg(m[1]) FROM regexp_matches(translate(to_jsonb(candidate)::text, chr(92), ''), %s, 'gi') m) AS chains "
                    f"FROM @{table} candidate WHERE {agent}ctid >= %s::tid AND ctid < %s::tid) scanned"),
                    ('(' + _SQL_CHAIN + ')', f'({start},0)', f'({last},0)'))
                rows = cursor.fetchall()
        finally:
            connection.close()
        found = []
        for *identity, chains in rows:
            # Backslashes are gone, so 'u0020' may be an escape or a word's end.
            copies = sum(max(len(pattern.findall(_BARE_UNIT.sub(_blank, chain))), len(pattern.findall(chain)))
                         for chain in chains or ())
            if copies:
                found.append(dict(zip(('source', 'event_id') if derived else ('source', 'session', 'seq'), identity),
                                  table=table, copies=copies))
        return table, len(rows), found

    limits = Counter()
    for table, _, stop in jobs:
        limits[table] = max(limits[table], stop)
    scanned, rows, done = Counter(), [], 0
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for table, n, found in pool.map(scan, jobs):
            scanned[table] += n
            rows += found
            done += 1
            if progress and (done % 100 == 0 or done == len(jobs)):
                progress(dict(done=done, jobs=len(jobs), rows=sum(scanned.values()), copies_in=len(rows)))
    return dict(scanned=dict(scanned), rows=sorted(rows, key=lambda r: json.dumps(r, sort_keys=True, default=str)))


def main():
    from personal_data_warehouse.card_scrub_selector import resolve_selector
    from personal_data_warehouse.postgres import PostgresWarehouse, _AI_CONVERSATION_EVENT_TABLES

    derived = ('timeline_events', 'search_chunks')
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--seed-row', action='append', required=True,
                        help='logical_table:JSON primary-key object holding the value; repeatable, IDs only')
    parser.add_argument('--table', action='append', choices=(*_AI_CONVERSATION_EVENT_TABLES, *derived),
                        help='repeatable; default every conversation table and both derived ones')
    parser.add_argument('--workers', type=int, default=4, help='concurrent bounded range scans')
    parser.add_argument('--database-url-env', default='POSTGRES_DATABASE_URL')
    args = parser.parse_args()
    warehouse = PostgresWarehouse(os.environ[args.database_url_env], initialize=False)
    warehouse._connection.set_session(readonly=True, autocommit=True)
    started = time.monotonic()
    try:
        selector = resolve_selector(warehouse, SCOPE, args.seed_row)
        report = count_copies(warehouse, selector, tables=args.table or (*_AI_CONVERSATION_EVENT_TABLES, *derived),
                              workers=args.workers,
                              progress=lambda p: print(json.dumps(p), file=sys.stderr, flush=True))
    finally:
        warehouse.close()
    by_table = Counter()
    for row in report['rows']:
        by_table[row['table']] += 1
    print(json.dumps(dict(rows_with_a_copy=len(report['rows']), by_table=dict(by_table), rows=report['rows'],
                          rows_scanned=report['scanned'], seconds=round(time.monotonic() - started, 1)), indent=1))
    if report['rows']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
