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
any run of spaces, dashes, '+', dots, slashes, backslashes, underscores, line ends
and their JSON or URL escapes between two digits), with no further digit touching
either end. A value split by letters, misread by OCR, inside an image or encoded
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
import re
import sys
import time

from personal_data_warehouse import card_redaction as _cr
from personal_data_warehouse.credential_redaction import TAX_ID_MARKER, _tax_id_candidates

# Private originals the value may be read from. Never written by any scrub.
ORIGINAL_TABLES = ('file_attachment_enrichments', 'apple_messages')
SCOPE = 'tax-id'
# Whatever may stand between two digits: white space, dashes and any of '+./\_', as
# written, as \uXXXX, or URL-encoded (up to U+00A0). Every pattern below holds the same
# characters, listed one by one because the white space classes of Python and
# PostgreSQL differ.
_CLASS = (r'\u0009-\u000d\u001c-\u0020\u002b\u002d-\u002f\u005c\u005f\u0085\u00a0\u1680\u2000-\u200b\u2010-\u2015'
          r'\u2028\u2029\u202f\u205f\u2212\u3000')
_ASCII_GAP = '09|0[a-dA-D]|1[c-fC-F]|2[0bBdDeEfF]|5[cCfF]'
_PERCENT_GAP = '(?:' + _ASCII_GAP + '|[cC]2%(?:25)*(?:85|[aA]0))'
_UNICODE_GAP = ('(?:00(?:' + _ASCII_GAP + '|85|[aA]0)|1680|20(?:0[0-9aAbB]|1[0-5]|2[89fF]|5[fF])|2212|3000)')
_UNIT = re.compile(r'(%(?:25)*' + _PERCENT_GAP + r'|\\+u' + _UNICODE_GAP + r')|%(?:25)*[0-9a-fA-F]{2}|\\+u[0-9a-fA-F]{4}')
# The same once backslashes are gone: '\n' is 'n', and a JSON-escaped '%' 'u0025'.
_BARE_PERCENT = r'(?:%|u0025)(?:25)*'
_BARE_UNIT = re.compile('(' + _BARE_PERCENT + _PERCENT_GAP + '|u' + _UNICODE_GAP + ')|' + _BARE_PERCENT +
                        '[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}')
# No character has two readings, and '*+' keeps what it took: linear at any length.
_GAP = '(?:[' + _CLASS + r']|(?<=\\)[nrtf]|\x01\x02+)*+'
_BARE_GAP = '(?:[nrtf' + _CLASS + r']|\x01\x02+)*+'
# The bare forms as a PostgreSQL pattern (\u0025 is '%', which a query with
# parameters would read as a placeholder).
_SQL_GAP = ('([nrtf' + _CLASS + ']|' +
            (_BARE_PERCENT + _PERCENT_GAP + '|u' + _UNICODE_GAP).replace('%', r'\u0025').replace('(?:', '(') + ')*')
SQL_PREFILTER = '[0-9](' + _SQL_GAP + '[0-9]){8}|u003[0-9]'
# One maximal chain of digits and separators, with the start of an escape
# that touches it, so that escape's own digits are not read as the number's.
_SQL_CHAIN = r'[\u0025u]?[0-9](?:' + _SQL_GAP.replace('(', '(?:') + '[0-9]){8,}'


def _blank(match):
    return '\x01' + '\x02' * (len(match[0]) - 1) if match[1] else '\x03' * len(match[0])


def _pattern(digits):
    return re.compile('(?<![0-9])' + _GAP.join(digits) + '(?![0-9])')


def _bare_pattern(digits):
    """``_pattern`` for text whose backslashes were removed."""
    return re.compile('(?<![0-9])' + _BARE_GAP.join(digits) + '(?![0-9])')


# Any escape but a digit's. Dropped before the search: the hex digits in a long
# run of them would each start a search of their own.
_ENCODED = re.compile(r'%(?:25)*+(?!3[0-9])[0-9a-fA-F]{2}|\\u(?!003[0-9])[0-9a-fA-F]{4}')


def might_hold(value: str, digits: str) -> bool:
    """Cheap superset gate for ``copy_edits``: any separators, digits escaped or not."""
    if 'u0025' in value:
        value = value.replace('\\u0025', '%')
    if '%' in value or '\\u' in value:
        value = _ENCODED.sub(' ', value)
    gap = r'(?:[^0-9A-Za-z]|[nrtf]|u(?!003[0-9])[0-9a-fA-F]{4})*+'
    return bool(re.search(gap.join(f'(?:{d}|u003{d})' for d in digits), value.replace('\\', '')))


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


def count_copies(warehouse, selector, *, tables, workers=4, progress=None):
    """{'scanned': {table: rows}, 'rows': [{table, source, session, seq, copies}]}.

    PostgreSQL returns only chains of digits and separators, compared here in
    memory; the value itself never reaches a query, a log or the output.
    """
    from personal_data_warehouse.conversation_scan import block_ranges, range_reader

    pattern = _bare_pattern(selector.seeds[0])

    def scan(job):
        snapshot, (table, start, stop) = job
        derived = table in ('timeline_events', 'search_chunks')
        names = ('source', 'event_id') if derived else ('source', 'session_id', 'seq')
        agent = "adapter IN ('agent_session','agent_session_turn') AND " if derived else ''
        with range_reader(warehouse._database_url, snapshot, name='tax-id-count') as connection, connection.cursor() as cursor:
            cursor.execute(warehouse._expand_relations(
                f"SELECT {','.join(names)}, (SELECT array_agg(m[1]) FROM "
                f"regexp_matches(replace(to_jsonb(candidate)::text, chr(92), ''), %s, 'g') m) "
                f"FROM @{table} candidate WHERE {agent}ctid >= %s::tid AND ctid < %s::tid"),
                ('(' + _SQL_CHAIN + ')', f'({start},0)', f'({stop},0)'))
            rows = cursor.fetchall()
        found = []
        for *identity, chains in rows:
            # Backslashes are gone, so 'u0020' may be an escape or a word's end.
            copies = sum(max(len(pattern.findall(_BARE_UNIT.sub(_blank, chain))), len(pattern.findall(chain)))
                         for chain in chains or ())
            if copies:
                found.append(dict(zip(('source', 'event_id') if derived else ('source', 'session', 'seq'), identity),
                                  table=table, copies=copies))
        return table, len(rows), found

    scanned, rows, done = Counter(), [], 0
    with block_ranges(warehouse, tables, name='tax-id-count') as (snapshot, ranges), \
            ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for table, n, found in pool.map(scan, [(snapshot, item) for item in ranges]):
            scanned[table] += n
            rows += found
            done += 1
            if progress and (done % 100 == 0 or done == len(ranges)):
                progress(dict(done=done, ranges=len(ranges), rows=sum(scanned.values()), rows_with_a_copy=len(rows)))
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
