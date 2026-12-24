"""Masking the known copies of one tax ID, and proving they do not come back.

Every number is built here at run time; the source holds none.
"""
import argparse
import gzip
import json
import os
import random
import re
import time
from contextlib import nullcontext
from pathlib import Path

import pytest
import zstandard

from personal_data_warehouse import credential_redaction
from personal_data_warehouse import scrub_conversation_cards as cards
from personal_data_warehouse import scrub_conversation_objects as objects
from personal_data_warehouse import tax_id_copies
from personal_data_warehouse.card_prefilter import sql_prefilter
from personal_data_warehouse.card_scrub_selector import ScrubSelector, resolve_selector, validate_specification
from personal_data_warehouse.credential_redaction import TAX_ID_MARKER
from personal_data_warehouse.schema import AGENT_SESSION_EVENT_COLUMNS
from personal_data_warehouse.scrub_conversation_jsonl import scrub_jsonl
from tests.test_card_scrub_discovery import MemoryArchive
from tests.test_conversation_card_storage import event, warehouse

PARTS = ('2' + '19', '0' + '7', '3' * 3 + '1')
DIGITS = ''.join(PARTS)
OTHER = ''.join(('4' + '51', '3' + '8', '6' * 3 + '2'))
FORMS = {
    'plain': DIGITS,
    'dashed': '-'.join(PARTS),
    'spaced': ' '.join(PARTS),
    'dotted': '.'.join(PARTS),
    'each digit': ' '.join(DIGITS),
    'mixed': PARTS[0] + '-' + PARTS[1] + ' ' + PARTS[2],
    'other groups': DIGITS[:4] + '-' + DIGITS[4:],
    'wide dash': '\u2011'.join(PARTS),
    'line end': PARTS[0] + '\n' + PARTS[1] + '\n' + PARTS[2],
    'URL space': '%20'.join(PARTS),
    'escaped dash': '\\u002d'.join(PARTS),
    '26 spaces': (' ' * 26).join(PARTS),
    '300 spaces': (' ' * 300).join(PARTS),
    'tabs': ('\t' * 6).join(PARTS),
    'line break and indent': ('\r\n' + ' ' * 11).join(PARTS),
    'no-break spaces': ('\u00a0' * 10).join(PARTS),
    'each digit far apart': (' ' * 7).join(DIGITS),
    'escaped line break': ('\\n' + ' ' * 11).join(PARTS),
    'escaped no-break spaces': ('\\u00a0' * 10).join(PARTS),
    'escaped slash': '\\/'.join(PARTS),
    'URL no-break spaces': ('%C2%A0' * 6).join(PARTS),
    'URL line break': ('%0D%0A' + '%09' * 6).join(PARTS),
    'URL slash': '%2F'.join(PARTS),
    'plus signs': ('+' * 10).join(PARTS),
}
SESSION = 'test-session'
SEED_ROW = 'file_attachment_enrichments:' + json.dumps(
    dict(content_sha256='c' * 64, ai_provider='test', ai_model='test', ai_prompt_version='1'))


def selector():
    return ScrubSelector('tax-id', (SEED_ROW,), (DIGITS,), {'salt': 'a' * 64, 'digest': 'b' * 64})


def store(warehouse, *rows):
    """Rows as they were stored before the boundary knew these kinds."""
    warehouse._insert_rows('claude_code_events', list(rows), AGENT_SESSION_EVENT_COLUMNS)


def row(seq, text, **fields):
    return dict(event(), event_uuid=f'event-{seq}', seq=seq, text=text, raw_json=json.dumps({'text': text}), **fields)


def original(warehouse, text):
    """An untouched private original outside the conversations."""
    warehouse.ensure_file_attachment_enrichment_tables()
    keys = dict(content_sha256='c' * 64, ai_provider='test', ai_model='test', ai_prompt_version='1')
    columns = {r[0]: r[1] for r in warehouse._query(
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema || '.' || table_name = %s "
        "AND column_default IS NULL AND is_nullable = 'NO'",
        (warehouse.sql_relation('file_attachment_enrichments').replace('"', ''),))}
    blank = {'text': '', 'jsonb': '{}', 'bigint': 0, 'boolean': False, 'timestamp with time zone': '2000-01-01T00:00:00Z'}
    values = {**{c: blank.get(t, 0) for c, t in columns.items()}, **keys, 'text': text}
    warehouse._command(f"INSERT INTO @file_attachment_enrichments ({','.join(values)}) VALUES ({','.join(['%s'] * len(values))})",
                       tuple(values.values()))
    return 'file_attachment_enrichments:' + json.dumps(keys)


@pytest.mark.parametrize('form', FORMS)
@pytest.mark.parametrize('depth', range(4))
def test_every_separator_variant_is_masked_at_any_json_depth(form, depth):
    value = 'before ' + FORMS[form] + ' after ' + OTHER
    expected = 'before ' + TAX_ID_MARKER + ' after ' + OTHER
    for _ in range(depth):
        value, expected = json.dumps({'text': value}), json.dumps({'text': expected})
    assert selector().redact(value) == expected
    assert selector().count(expected) == 0


def test_only_the_whole_value_is_a_copy():
    for value in ('1' + DIGITS, DIGITS + '1', OTHER, DIGITS[:8], DIGITS[:3] + 'x' + DIGITS[3:], ''.join(reversed(DIGITS))):
        assert selector().count(value) == 0, value
    assert json.loads(selector().redact(json.dumps({'n': int(DIGITS), 'other': int(OTHER)}))) == {
        'n': TAX_ID_MARKER, 'other': int(OTHER)}


def test_the_cheap_gate_never_hides_a_copy():
    rng = random.Random(20260101)
    pieces = [' ' * 40, '\t' * 9, '\r\n    ', '\\t' * 6, '%09%0A', '%C2%A0' * 8, '%25C2%25A0', '\\u00a0' * 8, '\\/', '\\', '+', '%35',
              '\\u0035', 'u', '', ' ', '-', '--', '\n', '\\n', '%2D', '%2520', '\\u00a0', '\u2212', '. ', '/', 'x', '1']
    hits = 0
    for _ in range(4000):
        value = 'id ' + ''.join(d + (rng.choice(pieces) if rng.random() < .4 else '') for d in DIGITS) + ' end'
        for _ in range(rng.randrange(4)):
            value = json.dumps(value)
        if tax_id_copies._edits(value, tax_id_copies._pattern(DIGITS)):
            hits += 1
            assert tax_id_copies.might_hold(value, DIGITS)
    assert hits > 200


def test_one_value_is_searched_in_linear_time():
    seconds = {}
    for name, unit in {'spaces': ' ', 'one digit': DIGITS[0], 'digit and gap': DIGITS[0] + ' ' * 50, 'pairs': DIGITS[:2] + '   ',
                       'no-break spaces': '%C2%A0', 'percent signs': '%25', 'encoded digits': '%32', 'units': '\\u00a0',
                       'escaped digits': '\\u0032', 'line ends': '\\n', 'backslash pairs': '\\ '}.items():
        for size in (40_000, 320_000):
            value = DIGITS[:3] + unit * (size // len(unit)) + 'x'
            best = 9
            for _ in range(3):
                started = time.process_time()
                tax_id_copies.might_hold(value, DIGITS)
                tax_id_copies._edits(value, tax_id_copies._pattern(DIGITS))
                best = min(best, time.process_time() - started)
            seconds[name, size] = best
        # Eight times the text: about 8 times the work, 64 if any part were quadratic.
        assert seconds[name, 320_000] < 24 * max(seconds[name, 40_000], 0.004), (name, seconds)


def test_a_form_that_spreads_the_number_out_can_be_the_seed():
    text = "Form  a  Employee's social security number    " + FORMS['26 spaces'] + '\n   ' + DIGITS[:4]
    assert tax_id_copies.shared_value([[{'text': text}], [{'text': FORMS['dashed'] + ' ' + OTHER}]]) == DIGITS


def test_sql_prefilter_and_count_see_every_form(warehouse):
    values = list(FORMS.values())
    for _ in range(3):
        values += [json.dumps({'t': v}) for v in values[-len(FORMS):]]
    assert warehouse._query('SELECT bool_and(' + sql_prefilter('v', scope='tax-id') + ') FROM unnest(%s::text[]) v', (values,))[0][0]
    rows = [row(i, v) for i, v in enumerate(values)] + [row(900, OTHER), row(901, '1' + DIGITS), row(902, 'nothing')]
    store(warehouse, *rows)
    report = tax_id_copies.count_copies(warehouse, selector(), tables=cards.TABLES, workers=3)
    assert report['scanned']['claude_code_events'] == len(rows)
    assert [r['seq'] for r in sorted(report['rows'], key=lambda r: r['seq'])] == list(range(len(values)))
    assert all(r['session'] == SESSION and r['source'] == 'claude_code' for r in report['rows'])
    assert DIGITS not in json.dumps(report)


def test_sql_prefilter_and_count_see_every_separator_the_masker_accepts(warehouse):
    gap = re.compile(tax_id_copies._GAP)
    accepted = [chr(n) for n in range(0x10000) if not 0xD800 <= n < 0xE000 and gap.fullmatch(chr(n))]
    assert set('\t\n\x0b\x0c\r\x1c\x1d\x1e\x1f \x85\u00a0\u1680\u2028\u202f\u3000-+./_\\') <= set(accepted)
    names, values = [], []
    for char in accepted:
        for run in (1, 4, 12):
            written = {'raw': char * run, 'escape': f'\\u{ord(char):04x}' * run, 'escape, capitals': f'\\u{ord(char):04X}' * run}
            if ord(char) < 0x100:
                written['URL escape'] = ''.join(f'%{byte:02x}' for byte in char.encode()) * run
            for form, separator in written.items():
                text = 'id ' + separator.join(PARTS) + ' end'
                for wrapper, value in {'text': text, 'JSON': json.dumps({'t': text}), 'UTF-8 JSON': json.dumps({'t': text}, ensure_ascii=False),
                                       'JSON in JSON': json.dumps({'a': json.dumps({'t': text})})}.items():
                    names.append(f'U+{ord(char):04X} x{run}, {form}, {wrapper}')
                    values.append(value)
    assert [n for n, v in zip(names, values) if len(tax_id_copies.copy_edits(v, DIGITS)) != 1] == []
    passed = warehouse._query('SELECT ' + sql_prefilter('v', scope='tax-id') + ' FROM unnest(%s::text[]) WITH ORDINALITY x(v, n) ORDER BY n', (values,))
    assert [n for n, (ok,) in zip(names, passed) if not ok] == []
    # One form per row, in one column, so no other copy can stand in for it.
    store(warehouse, *[dict(row(i, v), raw_json='{}') for i, v in enumerate(values)])
    counted = {r['seq'] for r in tax_id_copies.count_copies(warehouse, selector(), tables=('claude_code_events',))['rows']}
    assert [n for i, n in enumerate(names) if i not in counted] == []


def test_the_value_is_read_from_a_private_original_and_never_saved(warehouse, tmp_path):
    seed = original(warehouse, 'Statement 12 ' + FORMS['dashed'] + ' for 2000')
    store(warehouse, row(1, 'plain ' + DIGITS))
    resolved = resolve_selector(warehouse, 'tax-id', (seed,))
    assert resolved.seeds == (DIGITS,)
    plan = cards.discover_named(warehouse, resolved, {('claude_code', SESSION): {1}})
    path = tmp_path / 'plan.json'
    cards.write_plan(path, plan)
    assert DIGITS not in ''.join(filter(str.isalnum, path.read_text())).replace('"', '')
    assert DIGITS not in repr(resolved)
    # The digest covers the text without its digits, so it cannot be searched.
    warehouse._command('UPDATE @file_attachment_enrichments SET text=replace(text,%s,%s)', (FORMS['dashed'], '-'.join((OTHER[:3], OTHER[3:5], OTHER[5:]))))
    other = resolve_selector(warehouse, 'tax-id', (seed,), expected=resolved.specification)
    assert other.seed_revision == resolved.seed_revision
    warehouse._command("UPDATE @file_attachment_enrichments SET text='gone'")
    with pytest.raises(ValueError, match='already masked'):
        resolve_selector(warehouse, 'tax-id', (seed,))


def test_an_ambiguous_seed_is_refused_and_a_second_row_settles_it(warehouse):
    both = original(warehouse, FORMS['dashed'] + ' and ' + OTHER)
    store(warehouse, row(1, 'SSN ' + FORMS['spaced']))
    with pytest.raises(ValueError, match='2 possible'):
        resolve_selector(warehouse, 'tax-id', (both,))
    keys = json.dumps({'source': 'claude_code', 'session_id': SESSION, 'event_uuid': 'event-1'})
    assert resolve_selector(warehouse, 'tax-id', (both, 'claude_code_events:' + keys)).seeds == (DIGITS,)


def test_scope_needs_a_seed_and_only_this_scope_reads_originals():
    with pytest.raises(ValueError, match='seed-row'):
        ScrubSelector('tax-id')
    spec = selector().specification
    validate_specification(spec)
    with pytest.raises(ValueError, match='invalid seed table'):
        validate_specification(dict(spec, scope='seed'))


def named_plan(warehouse, tmp_path, resolved, targets):
    plan = cards.discover_named(warehouse, resolved, targets)
    plan['session_bytes'] = cards.session_bytes_entries(warehouse, plan, 'tax-id')
    path = tmp_path / 'plan.json'
    cards.write_plan(path, plan)
    return plan, path


@pytest.fixture
def without_the_general_rule(monkeypatch):
    """Part 1 must not lean on the ingest rule: turn that rule off."""
    monkeypatch.setattr(credential_redaction, '_text_tax_id_edits', lambda *a, **k: [])


def test_named_rows_with_their_timeline_and_search_rows(warehouse, tmp_path, without_the_general_rule):
    from personal_data_warehouse.search_index import SearchChunkBuilder
    from personal_data_warehouse.timeline import TimelineSyncEngine
    seed = original(warehouse, FORMS['dashed'])
    link = 'share.1password' + '.com/s#' + 'Ab3' * 14
    rows = [row(1, 'number ' + DIGITS + ' ' + link, role='user'), row(2, 'nothing here'),
            row(3, 'again ' + FORMS['spaced'], tool_result_json=json.dumps({'n': int(DIGITS)}))]
    store(warehouse, *rows, dict(row(1, 'other ' + OTHER), session_id='another'))
    # The derived copies are written as they were before the boundary knew the kind.
    warehouse._command("""INSERT INTO @timeline_events (adapter,event_id,occurred_at,source,kind,source_table,source_pk,title,snippet,search_text,priority,seq)
        VALUES ('agent_session_turn','claude_code|test-session|event-1','2000-01-01T00:00:00Z','claude_code','turn','ai_conversation_events',%s,'t',%s,%s,'self',1)""",
        (json.dumps(dict(source='claude_code', session_id=SESSION, event_uuid='event-1')), DIGITS, DIGITS))
    warehouse._command("""INSERT INTO @search_chunks (chunk_id,adapter,event_id,anchor,source,context,text,text_sha256)
        VALUES ('chunk-1','agent_session_turn','claude_code|test-session|event-1','agent_session_turn|claude_code|test-session|event-1','claude_code','claude_code|test-session',%s,'old-sha')""", (DIGITS,))
    before = warehouse._query_dicts("SELECT * FROM @claude_code_events WHERE session_id='another'")
    resolved = resolve_selector(warehouse, 'tax-id', (seed,))
    plan, path = named_plan(warehouse, tmp_path, resolved, {('claude_code', SESSION): {1, 3}})
    matched = cards.matching_rows(warehouse, plan)
    assert [(r['table'], r.get('seq')) for r in matched if 'seq' in r] == [('claude_code_events', 1), ('claude_code_events', 3)]
    assert {r['table'] for r in matched if 'event' in r} == {'timeline_events', 'search_chunks'}
    cards.apply_batches(warehouse, path, window=lambda _: nullcontext(), selector=resolved, gap_seconds=0, planned_only=True)
    report = tax_id_copies.count_copies(warehouse, resolved, tables=cards.TABLES, workers=2)
    assert report['rows'] == []
    stored = {r['seq']: r for r in warehouse._query_dicts("SELECT * FROM @claude_code_events WHERE session_id='test-session'")}
    # Only the value went: Part 1 leaves every other secret to Part 2.
    assert stored[1]['text'] == 'number ' + TAX_ID_MARKER + ' ' + link
    assert json.loads(stored[3]['tool_result_json']) == {'n': TAX_ID_MARKER}
    assert stored[2]['text'] == 'nothing here'
    assert warehouse._query_dicts("SELECT * FROM @claude_code_events WHERE session_id='another'") == before
    assert warehouse._query("SELECT count(*) FROM @search_chunks WHERE text_sha256='old-sha'")[0][0] == 0
    # The untouched original still answers, so the count works after the masking.
    again = resolve_selector(warehouse, 'tax-id', (seed,))
    store(warehouse, row(50, 'came back ' + DIGITS))
    assert [r['seq'] for r in tax_id_copies.count_copies(warehouse, again, tables=cards.TABLES)['rows']] == [50]


def test_unnamed_and_missing_rows_stop_the_plan(warehouse):
    store(warehouse, row(1, DIGITS), row(2, FORMS['dashed']))
    with pytest.raises(ValueError, match=f'not named: claude_code:{SESSION}:2'):
        cards.discover_named(warehouse, selector(), {('claude_code', SESSION): {1}})
    with pytest.raises(ValueError, match=f'not found: claude_code:{SESSION}:7'):
        cards.discover_named(warehouse, selector(), {('claude_code', SESSION): {1, 2, 7}})
    assert cards.parse_target_rows(['codex:abc:1,2', 'codex:abc:3']) == {('codex', 'abc'): {1, 2, 3}}
    for bad in ('gmail:abc:1', 'codex:abc', 'codex:abc:x'):
        with pytest.raises(ValueError, match='SOURCE:SESSION:SEQ'):
            cards.parse_target_rows([bad])


def test_a_row_added_after_the_plan_stops_the_apply(warehouse, tmp_path):
    store(warehouse, row(1, DIGITS))
    plan, path = named_plan(warehouse, tmp_path, selector(), {('claude_code', SESSION): {1}})
    store(warehouse, row(2, DIGITS))
    with pytest.raises(RuntimeError, match='new candidates require discovery'):
        cards.apply_batches(warehouse, path, window=lambda _: nullcontext(), selector=selector(), gap_seconds=0, planned_only=True)
    assert warehouse._query('SELECT count(*) FROM @claude_code_events WHERE text=%s', (DIGITS,))[0][0] == 2


def test_command_lines_plan_apply_verify_and_count(warehouse, tmp_path, monkeypatch, capsys):
    import sys
    from personal_data_warehouse import postgres
    seed = original(warehouse, FORMS['dashed'])
    store(warehouse, row(1, 'x ' + DIGITS))
    for module in (cards, postgres):
        monkeypatch.setattr(module, 'PostgresWarehouse', lambda *a, **k: warehouse)
    monkeypatch.setattr(warehouse, 'close', lambda: warehouse._connection.set_session(readonly=False, autocommit=True))
    plan = tmp_path / 'plan.json'

    def run(module, *args):
        monkeypatch.setattr(sys, 'argv', ['tool', '--seed-row', seed, '--workers', '1', *args])
        module.main()

    scope = ('--scope', 'tax-id', '--plan', str(plan))
    with pytest.raises(SystemExit):
        run(cards, *scope)  # no --target-row
    with pytest.raises(SystemExit) as found:
        run(tax_id_copies)
    assert found.value.code == 1
    run(cards, *scope, '--target-row', f'claude_code:{SESSION}:1')
    with pytest.raises(SystemExit, match='copies remain'):
        run(cards, *scope, '--verify')
    run(cards, *scope, '--apply', '--session-batches', '--planned-only', '--writers-paused')
    run(cards, *scope, '--verify')
    run(tax_id_copies)
    output = capsys.readouterr()
    assert DIGITS not in ''.join(filter(str.isalnum, output.out + output.err))


def test_archive_batches_by_exact_export_tag(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    archive = MemoryArchive(['card: 4111111111111111', FORMS['mixed'], 'n ' + DIGITS, FORMS['line break and indent']])
    listing = archive.list_objects

    tag = '2000-01-02T00:00:00.123456+00:00'

    def tagged(properties=None, **kw):
        found = listing(**kw)
        for item in found:
            item.app_properties['exported_at'] = tag
        return [item for item in found if (properties or {}).items() <= item.app_properties.items()]
    monkeypatch.setattr(archive, 'list_objects', tagged)
    scope = dict(max_objects=2, max_bytes=10**6)
    with pytest.raises(ValueError, match='no batch has'):
        objects.discover_objects(archive, selector=selector(), scan_scope=dict(scope, exported_at=[tag.replace('02T', '03T')]))
    scope['exported_at'] = [tag]
    plan = objects.discover_objects(archive, selector=selector(), scan_scope=scope)
    assert plan['counts'] == {'objects': 1, 'lines': 3, 'matches': 3}
    objects.scrub_objects(archive, apply=True, plan=plan, selector=selector())
    assert set(archive.objects) == {'replacement'}
    clean = gzip.decompress(archive.objects['replacement']).decode()
    assert clean.count(TAX_ID_MARKER) == 3 and '4111111111111111' in clean and clean.count('\n') == 3 + clean.endswith('\n')
    assert objects.discover_objects(archive, selector=selector(), scan_scope=plan['scan_scope'])['counts']['matches'] == 0
    for bad in (['soon'], ['2000-01-02T00:00:00'], []):
        with pytest.raises(ValueError, match='exported_at'):
            objects.validate_scan_scope(dict(scope, exported_at=bad))


TRANSCRIPT = [
    {'sessionId': SESSION, 'text': 'no number'},
    {'sessionId': SESSION, 'text': 'a ' + FORMS['dashed'] + ' \u00e9 ' + FORMS['wide dash']},
    {'sessionId': SESSION, 'n': int(DIGITS), 'nested': json.dumps({'n': int(DIGITS), 'deep': json.dumps({'n': int(DIGITS)})})},
    {'sessionId': SESSION, 'text': 'last'},
]


def test_a_transcript_of_a_form_keeps_its_length(tmp_path):
    path = tmp_path / (SESSION + '.jsonl')
    raw = ''.join(json.dumps({'sessionId': SESSION, 'text': 'a ' + form + ' b', 'deep': json.dumps({'t': form})}, ensure_ascii=ascii) + '\n'
                  for form in FORMS.values() for ascii in (True, False)).encode()
    path.write_bytes(raw)
    assert scrub_jsonl(tmp_path, SESSION, apply=True, selector=selector())['matches'] == 4 * len(FORMS)
    clean = path.read_bytes()
    assert [len(line) for line in clean.splitlines()] == [len(line) for line in raw.splitlines()]
    assert all(set(json.loads(line)['text']) == set('a* b') for line in clean.splitlines())
    assert scrub_jsonl(tmp_path, SESSION, selector=selector())['matches'] == 0


def test_a_live_transcript_is_masked_in_place(tmp_path):
    path = tmp_path / 'project' / (SESSION + '.jsonl')
    path.parent.mkdir()
    raw = ''.join(json.dumps(line, ensure_ascii=False) + '\n' for line in TRANSCRIPT).encode()
    path.write_bytes(raw)
    path.chmod(0o640)
    inode = path.stat().st_ino
    with open(path, 'ab') as agent:  # the agent keeps its handle and appends after the scrub
        assert scrub_jsonl(tmp_path, SESSION, selector=selector())['matches'] == 5
        assert path.read_bytes() == raw
        scrub_jsonl(tmp_path, SESSION, apply=True, selector=selector())
        agent.write(b'{"sessionId": "test-session", "text": "next"}\n')
    clean = path.read_bytes()
    assert path.stat().st_ino == inode and path.stat().st_mode & 0o777 == 0o640
    assert [len(l) for l in clean.splitlines()[:4]] == [len(l) for l in raw.splitlines()]
    lines = [json.loads(l) for l in clean.decode().splitlines()]
    assert lines[0] == TRANSCRIPT[0] and lines[3] == TRANSCRIPT[3] and lines[4]['text'] == 'next'
    assert lines[2]['n'] == '*' * 7
    assert json.loads(json.loads(lines[2]['nested'])['deep'])['n'].strip('*') == ''
    assert scrub_jsonl(tmp_path, SESSION, selector=selector())['matches'] == 0


@pytest.mark.parametrize('folder', ['sessions/2000/01/01', 'archived_sessions'])
def test_a_compressed_rollout_is_replaced_with_the_same_lines(tmp_path, folder):
    path = tmp_path / folder / f'rollout-{SESSION}.jsonl.zst'
    path.parent.mkdir(parents=True)
    raw = ''.join(json.dumps(line) + '\n' for line in TRANSCRIPT).encode()
    path.write_bytes(zstandard.ZstdCompressor().compress(raw[:40]) + zstandard.ZstdCompressor().compress(raw[40:]))
    path.chmod(0o600)
    os.utime(path, ns=(10**18, 10**18))
    (tmp_path / 'link.jsonl.zst').symlink_to(path)
    assert scrub_jsonl(tmp_path, SESSION, apply=True, selector=selector())['files'] == 1
    assert (path.stat().st_mtime_ns, path.stat().st_mode & 0o777) == (10**18, 0o600)
    clean = zstandard.ZstdDecompressor().decompressobj().decompress(path.read_bytes())
    assert len(clean) == len(raw) and clean.count(b'\n') == raw.count(b'\n')
    assert scrub_jsonl(tmp_path, SESSION, selector=selector())['matches'] == 0
    assert [p.name for p in path.parent.iterdir()] == [path.name]


def test_other_sessions_stay_and_a_shared_history_file_is_masked_line_by_line(tmp_path):
    other = tmp_path / 'other.jsonl'
    other.write_text(json.dumps({'sessionId': 'other', 'text': DIGITS}) + '\n')
    history = tmp_path / 'history.jsonl'
    history.write_text(json.dumps({'session_id': 'other', 'text': DIGITS}) + '\n' + json.dumps({'session_id': SESSION, 'text': DIGITS}) + '\n')
    scrub_jsonl(tmp_path, SESSION, apply=True, selector=selector())
    assert DIGITS in other.read_text()
    first, second = map(json.loads, history.read_text().splitlines())
    assert first['text'] == DIGITS and second['text'] == '*' * 9


def test_a_rewritten_transcript_is_left_alone(tmp_path):
    from personal_data_warehouse import scrub_conversation_jsonl as m
    path = tmp_path / 'a.jsonl'
    path.write_bytes(b'0123456789')
    with pytest.raises(RuntimeError, match='changed under'):
        m._patch_live(path, b'9999999999', [(0, b'***')])
    assert path.read_bytes() == b'0123456789'


# --- what a scrub may select -------------------------------------------------

def test_scrubs_select_conversation_tables_only():
    """Mail, files, messages, contacts and money tables are out of scope."""
    from personal_data_warehouse.postgres import _AI_CONVERSATION_EVENT_TABLES, _AI_EVENT_TABLE_BY_SOURCE
    allowed = {*_AI_CONVERSATION_EVENT_TABLES, 'timeline_events', 'search_chunks'}
    assert set(cards.TABLES) == allowed
    assert set(_AI_EVENT_TABLE_BY_SOURCE.values()) <= set(_AI_CONVERSATION_EVENT_TABLES)
    assert not allowed & {*tax_id_copies.ORIGINAL_TABLES, 'gmail_messages', 'google_drive_files', 'contacts', 'slack_messages'}


def test_derived_scans_read_agent_rows_only(warehouse):
    for adapter, event_id in (('gmail', 'mail-1'), ('agent_session_turn', 'claude_code|s|e')):
        warehouse._command("""INSERT INTO @search_chunks (chunk_id,adapter,event_id,source,context,text,text_sha256)
            VALUES (%s,%s,%s,'x','x',%s,%s)""", (adapter, adapter, event_id, 'SSN ' + FORMS['dashed'], adapter))
    report = tax_id_copies.count_copies(warehouse, selector(), tables=('search_chunks',))
    assert [r['event_id'] for r in report['rows']] == ['claude_code|s|e']
    found = cards.discover(warehouse, selector=ScrubSelector('credentials'), include_related=False)
    assert [c['key'] for c in found['candidates']] == [['agent_session_turn']]


def test_the_new_kinds_stop_at_the_conversation_boundary():
    from personal_data_warehouse.timeline import TIMELINE_ADAPTERS, adapter_by_name
    assert {a.name for a in TIMELINE_ADAPTERS if a.is_ai_conversation} == {'agent_session', 'agent_session_turn'}
    text = 'SSN ' + FORMS['dashed']
    assert credential_redaction.redact_credentials(text) == 'SSN ' + TAX_ID_MARKER
    assert credential_redaction.redact_credentials(text, conversation=False) == text


# --- a masked row does not come back -----------------------------------------

def _desktop_batches(text):
    """What the Claude Desktop poller sends for one conversation, from the poller itself."""
    from personal_data_warehouse_claude_desktop.state import ClaudeDesktopSyncState
    from tests.test_claude_desktop_sync import FakeBatchUploader, FakeClient, _msg, _runner, _tree
    uploader = FakeBatchUploader()
    updated = '2000-01-02T00:00:00Z'
    tree = _tree('desktop-session', updated, [_msg('m-1', 'human', text)])

    def poll(state):
        _runner(FakeClient([{'uuid': 'desktop-session', 'updated_at': updated}], {'desktop-session': tree}), uploader, state).sync()
        return len(uploader.batches)
    return uploader, poll, ClaudeDesktopSyncState


def _line_batches(tool, text):
    at = '2000-01-02T00:00:00Z'
    line = {
        'claude_code': {'type': 'user', 'uuid': 'u-1', 'timestamp': at, 'message': {'role': 'user', 'content': text}},
        'codex': {'type': 'response_item', 'timestamp': at, 'payload': {
            'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': text}]}},
        'argon': {'type': 'USER_INPUT', 'source': 'USER_EXPLICIT', 'status': 'DONE', 'created_at': at, 'step_index': 0, 'content': text},
    }[tool]
    return [[{'schema_version': 1, 'source': 'agent_sessions', 'account': 'a', 'device': 'd', 'exported_at': '2000-01-02T00:00:00+00:00',
              'record_type': f'{tool}_event', 'record': {'tool': tool, 'session_id': SESSION, 'seq': 1, 'line': line}}]]


@pytest.mark.parametrize('tool', ['claude_code', 'codex', 'argon', 'claude_desktop'])
def test_a_replayed_raw_batch_lands_masked(warehouse, tool):
    """Old raw text sent again (uploader state lost, a machine back online, a
    replayed inbox or library batch) overwrites the masked row with masked text."""
    import logging
    from personal_data_warehouse.agent_sessions_drive_ingest import AgentSessionsDriveIngestRunner
    from personal_data_warehouse.postgres import _AI_EVENT_TABLE_BY_SOURCE
    text = 'my SSN is ' + FORMS['dashed']
    if tool == 'claude_desktop':
        uploader, poll, state_class = _desktop_batches(text)
        poll(None)
        batches = uploader.batches
    else:
        batches = _line_batches(tool, text)
    assert DIGITS in json.dumps(batches).replace('-', '')
    seen = []
    for _ in range(2):
        AgentSessionsDriveIngestRunner(
            warehouse=warehouse, logger=logging.getLogger('test'),
            batch_source=lambda: [{'batch_file': {}, 'records': records} for records in batches]).sync()
        rows = warehouse._query_dicts(f'SELECT source,session_id,seq,text,raw_json FROM @{_AI_EVENT_TABLE_BY_SOURCE[tool]} ORDER BY seq')
        assert any(TAX_ID_MARKER in r['text'] and TAX_ID_MARKER in r['raw_json'] for r in rows)
        assert tax_id_copies.count_copies(warehouse, selector(), tables=cards.TABLES)['rows'] == []
        seen.append(rows)
    assert seen[0] == seen[1]


def test_the_desktop_poller_resends_only_after_its_state_is_lost(tmp_path):
    uploader, poll, state_class = _desktop_batches('my SSN is ' + FORMS['dashed'])
    state = state_class.open(tmp_path / 'state.sqlite', account='account@example.com')
    assert poll(state) == 1
    assert poll(state) == 1  # unchanged on the server: nothing sent
    assert poll(state_class.open(tmp_path / 'lost.sqlite', account='account@example.com')) == 2


def test_an_unlabelled_plain_copy_comes_back_and_the_count_finds_it(warehouse):
    """The limit of the ingest rule, and why Part 1 masks the source files too."""
    warehouse.insert_agent_session_events([row(1, 'value ' + DIGITS)])
    assert [r['seq'] for r in tax_id_copies.count_copies(warehouse, selector(), tables=cards.TABLES)['rows']] == [1]


# --- the count report and the controller -------------------------------------

def test_conversation_prefilter_covers_the_generated_corpus(warehouse):
    from tests.credential_redaction_properties import conversation_corpus
    values = [v for v in conversation_corpus() if credential_redaction.credential_count(v)]
    assert len(values) > 1000
    missed = warehouse._query('SELECT count(*) FROM unnest(%s::text[]) v WHERE NOT ' + sql_prefilter('v', scope='credentials'), (values,))
    assert missed[0][0] == 0


def test_the_conversation_kind_gates_cover_the_generated_corpus(warehouse):
    from tests.credential_redaction_properties import conversation_corpus, wide_gap_corpus
    kinds = credential_redaction.CONVERSATION_KINDS
    corpus = conversation_corpus() + [value for _, value, _ in wide_gap_corpus()]
    texts = [form for v in corpus for form in (v, json.dumps({'a': json.dumps(v)}))]
    values = [v for v in texts if any(credential_redaction.credential_kinds(v)[k] for k in kinds)]
    assert len(values) > 1000
    assert all(map(credential_redaction.might_contain_credential, values))
    assert all(map(credential_redaction.might_contain_conversation_kind, values))
    for scope in ('conversation', 'credentials'):
        missed = warehouse._query('SELECT count(*) FROM unnest(%s::text[]) v WHERE NOT ' + sql_prefilter('v', scope=scope), (values,))
        assert missed[0][0] == 0


def test_the_conversation_kind_gate_passes_every_escaped_form_and_drops_plain_text():
    gate, count = credential_redaction.might_contain_conversation_kind, credential_redaction.credential_count
    digits = FORMS['dashed'].replace('-', '')
    escaped = [''.join(rf'\u{ord(c):04x}' if n % k == 0 else c for n, c in enumerate(FORMS['dashed'])) for k in (1, 2, 3)]
    gaps = ['\t', '\u00a0', '\u2013', ' - ', '+', '%20', '%2D', '%2520', '%25252D', '%20-%20']
    values = [FORMS['dashed'], *escaped, ' '.join(digits), 'x%20' + digits, digits + '%20x']
    values += [g.join((digits[:3], digits[3:5], digits[5:])) for g in gaps]
    seen = 0
    for value in values:
        text = 'SSN ' + value + ' end'
        percent = json.dumps(text).replace('%', r'\u0025').replace('SSN ', r'\u0053SN\u2013')
        for form in (text, json.dumps(text), json.dumps({'a': json.dumps({'b': text})}), percent, json.dumps(percent),
                     json.dumps({'a': json.dumps(text)}, ensure_ascii=False)):
            if count(form):
                seen += 1
                assert gate(form), form
    assert seen > 80
    link = 'https://share.1password' + '.com/s#' + 'Ab3' * 14
    hidden = '"' + ''.join(rf'\u{ord(c):04x}' for c in link) + '"'
    assert count(hidden) == 1 and gate(hidden) and gate(json.dumps(hidden))
    assert not any(map(gate, ('an SSN goes here', 'tax ID and W-9, 2020-01-02 10:11:12.123456', r'"\u003cb>SSN\u003c/b>"')))


def test_prefilters_pass_a_label_beside_escaped_punctuation(warehouse):
    """'SSN\u2014' and curly quotes, stored as escapes, leave letters on both sides of the label."""
    from personal_data_warehouse.credential_redaction import might_contain_credential
    values = [json.dumps(json.dumps({'t': text + ' ' + FORMS['spaced']})) if nested else json.dumps({'t': text + ' ' + FORMS['spaced']})
              for text in ('SSN\u2014', '\u201cSSN\u201d', '\u2018ITIN\u2019', '\u2022TIN\u2022', '\u201cW-9\u201d', '\u201ctax ID\u201d')
              for nested in (False, True)]
    assert [credential_redaction.credential_count(v) for v in values] == [1] * len(values)
    assert all(map(might_contain_credential, values)) and all(map(credential_redaction.might_contain_conversation_kind, values))
    for scope in ('credentials', 'conversation', 'all'):
        assert warehouse._query('SELECT bool_and(' + sql_prefilter('v', scope=scope) + ') FROM unnest(%s::text[]) v', (values,)) == [(True,)]


def test_a_report_of_chosen_kinds_counts_only_those(warehouse):
    from personal_data_warehouse.credential_scrub_report import scan
    slack = 'xoxb-' + '1234567890-' + 'aB3dE5' * 4
    store(warehouse, row(1, 'SSN ' + FORMS['dashed'] + ' ' + slack), row(2, slack), row(3, 'https://share.1password' + '.com/s#' + 'aB3' * 14))
    def counts(**options):
        return scan(warehouse._database_url, warehouse._schema, tables=('claude_code_events',), **options)[0]['by_kind']
    everything = counts()
    assert everything.pop('slack_token') == 4
    assert counts(kinds=credential_redaction.CONVERSATION_KINDS) == everything == {'us_tax_id': 2, 'onepassword_share_link': 2}
    assert counts(kinds=('us_tax_id',)) == {'us_tax_id': 2}


def test_report_counts_both_kinds_and_shows_no_digit(warehouse):
    from personal_data_warehouse.credential_scrub_report import _hide, scan
    secret = 'aB3' * 14
    link = 'share.1password' + '.com/s'
    texts = ['SSN ' + FORMS['dashed'] + ' order 5551234', 'ITIN: ' + OTHER, 'https://' + link + '#' + secret, link + '#' + secret,
             'https%3A%2F%2F' + link.replace('/', '%2F') + '%23' + secret]
    store(warehouse, *[dict(row(i, t), raw_json='{}') for i, t in enumerate(texts)])
    report, samples = scan(warehouse._database_url, warehouse._schema, tables=('claude_code_events',), examples=10)
    assert report['by_kind'] == {'us_tax_id': 2, 'onepassword_share_link': 3}
    assert report['share_link_forms'] == {'https': 1, 'no scheme': 1, 'https, URL-encoded': 1}
    assert report['distinct_secrets_by_kind'] == {'onepassword_share_link': 1}
    assert [e['row']['seq'] for e in sorted(samples['us_tax_id'], key=lambda e: e['row']['seq'])] == [0, 1]
    assert not any(c.isdigit() for e in samples['us_tax_id'] for c in e['context'])
    assert secret not in json.dumps(samples)
    shown = _hide('s#[REDACTED:onepassword_share_link:0123ab]...Zq9k> next [REDACTED:onepassword_share_link:0123ab]\\nword')
    assert shown == 's#[REDACTED:onepassword_share_link:0123ab]...XXXX> next [REDACTED:onepassword_share_link:0123ab]\\nword'


def test_parallel_report_equals_the_serial_one(warehouse):
    from personal_data_warehouse.credential_scrub_report import scan
    store(warehouse, *[row(i, ('SSN ' + FORMS['dashed'] if i % 7 == 0 else 'nothing') + ' x' * 400) for i in range(300)])
    serial, parallel = (scan(warehouse._database_url, warehouse._schema, tables=('claude_code_events',), examples=9, workers=n)
                        for n in (1, 2))
    assert serial[0]['rows_scanned'] == {'claude_code_events': 300} and serial[0]['source_rows_matched'] == {'claude_code_events': 43}
    for report, _ in (serial, parallel):
        del report['seconds']
    assert serial == parallel


def test_a_parallel_report_outlives_many_ranges(warehouse, monkeypatch):
    """A pool that retires its workers after N tasks can hang (CPython gh-115634)."""
    from personal_data_warehouse import conversation_scan
    from personal_data_warehouse.credential_scrub_report import scan
    monkeypatch.setattr(conversation_scan, 'RANGE_BLOCKS', 1)
    store(warehouse, *[row(i, 'SSN ' + FORMS['dashed'] + ' ' + random.Random(i).randbytes(900).hex()) for i in range(900)])
    seen = []
    report, _ = scan(warehouse._database_url, warehouse._schema, tables=('claude_code_events',), workers=2, progress=seen.append)
    assert seen[-1]['ranges'] > 140 and report['source_rows_matched'] == {'claude_code_events': 900}


def test_no_worker_pool_retires_its_workers():
    source = Path(cards.__file__).parent
    assert [p.name for p in source.rglob('*.py') if 'max_tasks_per_child=' in p.read_text()] == []


def test_block_ranges_read_each_row_once_while_rows_move(warehouse, monkeypatch):
    from personal_data_warehouse import conversation_scan
    monkeypatch.setattr(conversation_scan, 'RANGE_BLOCKS', 3)
    store(warehouse, *[row(i, 'x' * 900) for i in range(200)])
    seen = []
    with conversation_scan.block_ranges(warehouse, ('claude_code_events', 'codex_events'), name='test') as (snapshot, ranges):
        assert len(ranges) > 5 and ('codex_events', 0, 1) in ranges
        for table, start, stop in ranges:
            # Every row is rewritten into new blocks while the ranges are read.
            warehouse._command("UPDATE @claude_code_events SET text = text || 'y'")
            with conversation_scan.range_reader(warehouse._database_url, snapshot, name='test') as reader, reader.cursor() as cursor:
                cursor.execute(f'SELECT seq FROM {warehouse.sql_relation(table)} WHERE ctid >= %s::tid AND ctid < %s::tid',
                               (f'({start},0)', f'({stop},0)'))
                seen += [seq for seq, in cursor.fetchall()]
                with pytest.raises(Exception, match='read-only'):
                    cursor.execute(f'DELETE FROM {warehouse.sql_relation(table)}')
    assert sorted(seen) == list(range(200))


def test_a_long_count_keeps_its_snapshot_connection_busy(warehouse, monkeypatch):
    """A proxy drops a connection that stays silent, and the snapshot goes with it."""
    from personal_data_warehouse import conversation_scan
    monkeypatch.setattr(conversation_scan, 'KEEPALIVE_SECONDS', 0.05)
    store(warehouse, row(1, 'hello'))
    last_query = "SELECT query, query_start FROM pg_stat_activity WHERE datname = current_database() AND application_name LIKE '%%keepalive-test%%'"
    with conversation_scan.block_ranges(warehouse, ('claude_code_events',), name='keepalive-test') as (snapshot, _):
        seen = set()
        deadline = time.monotonic() + 30
        while len(seen) < 3 and time.monotonic() < deadline:
            seen |= {row for row in warehouse._query(last_query) if row[0] == 'SELECT 1'}
            time.sleep(0.05)
        assert len(seen) >= 3
        with conversation_scan.range_reader(warehouse._database_url, snapshot, name='test') as reader, reader.cursor() as cursor:
            cursor.execute(f"SELECT count(*) FROM {warehouse.sql_relation('claude_code_events')}")
            assert cursor.fetchone() == (1,)
    # The server drops a closed connection's entry a moment later.
    deadline = time.monotonic() + 30
    while warehouse._query(last_query) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert warehouse._query(last_query) == []


def test_controller_fixes_the_scope_and_rows_in_the_plan(tmp_path, monkeypatch):
    from personal_data_warehouse import scrub_conversation_window as m
    calls = []

    def docker(args, **kwargs):
        calls.append(args)
        if args[0] == 'inspect':
            return json.dumps([{'Id': 'c', 'Image': 'i', 'Name': '/w', 'Config': {'Env': ['A=1']},
                                'HostConfig': {'NetworkMode': 'n'}, 'State': {'Running': True}}])
        return 'c\n' if args[:2] == ['ps', '-q'] else ''
    monkeypatch.setattr(m, 'docker', docker)
    monkeypatch.setattr(m, 'snapshot', lambda state: {'schedules': [], 'runs': []})
    monkeypatch.setattr(m, 'assert_current', lambda state: None)

    def last(module):
        return next(c for c in reversed(calls) if 'personal_data_warehouse.scrub_conversation_' + module in c)
    m.plan(tmp_path / 'db', scope='tax-id', seed_rows=[SEED_ROW], target_rows=['codex:abc:1,2'])
    command = last('cards')
    assert command[command.index('--scope') + 1] == 'tax-id' and command[command.index('--target-row') + 1] == 'codex:abc:1,2'
    for step in (m.apply, m.verify):
        calls.clear()
        step(tmp_path / 'db')
        command = last('cards')
        assert command[command.index('--scope') + 1] == 'tax-id' and command[command.index('--seed-row') + 1] == SEED_ROW
        assert '--target-row' not in command
    m.plan(tmp_path / 'archive', ['--exported-at', '2000-01-02T00:00:00+00:00'], scope='tax-id', seed_rows=[SEED_ROW])
    assert '2000-01-02T00:00:00+00:00' in last('objects')
    m.archive(tmp_path / 'archive', 'apply')
    assert SEED_ROW in last('objects')
    for bad in (dict(scope='tax-id'), dict(seed_rows=[SEED_ROW]), dict(scope='tax-id', seed_rows=[SEED_ROW])):
        with pytest.raises(ValueError):
            m.plan(tmp_path / 'bad', **bad)
