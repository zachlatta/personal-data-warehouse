"""Credential masking at the conversation storage boundary (shared corpus with Go)."""
import json
import re

import pytest

from personal_data_warehouse import card_redaction as cr
from personal_data_warehouse.credential_redaction import (credential_count, credential_edits, credential_kinds, marker,
                                                          might_contain_conversation_kind, might_contain_credential,
                                                          redact_credentials)
from tests.credential_redaction_properties import (DISTINCT_APPROVAL, DISTINCT_INTELLIGENCE, FIXTURE, MARKER,
                                                   conversation_corpus, corpus, corpus_digest, distinct_corpus, expand,
                                                   secret, wide_gap_corpus)


def test_generated_corpus_matches_the_go_corpus():
    assert corpus_digest(corpus()) == FIXTURE['property']['corpus_sha256']


@pytest.mark.parametrize('case', FIXTURE['cases'], ids=lambda c: c['name'])
def test_each_shape_masks_only_the_secret(case):
    value = expand(case['input'])
    expected = expand(case.get('expected', case['input']))
    assert redact_credentials(value) == expected
    assert credential_count(value) == len(MARKER.findall(expected)) - len(MARKER.findall(value))
    assert credential_count(expected) == 0
    assert redact_credentials(expected) == expected


def test_generated_wrappers_mask_identically():
    for name, value, expected in corpus():
        assert redact_credentials(value) == expected, name
        assert redact_credentials(expected) == expected, name


def test_the_prefilter_passes_every_masked_shape():
    # derived_redaction skips the masker when the prefilter says no, so an
    # anchor missing here leaves that kind in clear text in every derived copy.
    for name, value, expected in corpus():
        if value != expected:
            assert might_contain_credential(value), name


def test_kinds_name_each_masked_shape():
    kinds = {}
    for case in FIXTURE['cases']:
        for kind, n in credential_kinds(expand(case['input'])).items():
            kinds[kind] = kinds.get(kind, 0) + n
    assert set(kinds) == {'url_password', 'slack_token', 'github_token', 'hack_club_cdn_key', 'apx_key', 'openai_key',
                          'anthropic_key', 'aws_secret_key', 'private_key', 'pdw_token', 'bearer_token',
                          'password', 'secret', 'labelled', 'intelligence_run_token', 'intelligence_gateway_token',
                          'intelligence_agent_token', 'intelligence_agent_claim', 'intelligence_sql_token',
                          'pdw_approval_token', 'pdw_approval_claim', 'us_tax_id', 'onepassword_share_link'}


def test_card_and_credential_boundaries_compose():
    card = 'card: 4111111111111111 CVV: 987'
    slack = expand('<<slack>>')
    value = json.dumps({'text': card + ' ' + slack})
    cleaned = cr.redact(value)
    assert '[card ****1111]' in cleaned and '[redacted]' in cleaned
    assert slack not in cleaned and expand('<<mask:slack_token:slack>>') in cleaned
    assert cr.sensitive_count(cleaned) == 0
    assert cr.sensitive_count(value) == 2


def test_a_digit_run_inside_a_credential_is_not_a_card():
    value = 'password=Pw4111111111111111x'
    edits = credential_edits(value)
    assert len(edits) == 1
    assert '[card' not in cr.redact(value, card_context=True)


def test_redact_row_masks_every_column():
    slack = expand('<<slack>>')
    row = {'text': 'use ' + slack, 'tool_input_json': json.dumps({'command': 'echo ' + slack}),
           'raw_json': {'message': {'content': [{'text': slack}]}}, 'seq': 3}
    cleaned = cr.redact_row(row)
    assert slack not in json.dumps(cleaned)
    assert cleaned['seq'] == 3
    assert all(re.search(r'\[REDACTED:slack_token:[0-9a-f]{6}\]', json.dumps(cleaned[k])) for k in ('text', 'tool_input_json', 'raw_json'))


def test_long_identifier_runs_are_linear():
    import time
    blob = ('aB3dE5_token.Secret-' * 50000) + ' password'
    # Processor time stands still while a busy machine runs something else.
    started = time.process_time()
    for value in (blob, json.dumps({'tool_result': blob}), 'token=' + blob):
        credential_edits(value)
    assert time.process_time() - started < 3


def test_generated_v2_and_approval_credentials_mask_in_place_identically_to_go():
    import hashlib
    items = distinct_corpus()
    kinds = {kind for _, kind in DISTINCT_INTELLIGENCE + DISTINCT_APPROVAL}
    assert {kind for _, _, kind, masked in items if masked} == kinds
    assert {kind for _, _, kind, masked in items if not masked} == kinds
    assert len({credential for _, credential, _, _ in items}) == len(items)
    digest = hashlib.sha256()
    for index, (value, credential, kind, masked) in enumerate(items):
        cleaned = redact_credentials(value)
        digest.update(cleaned.encode() + b'\x00')
        if masked:
            assert credential not in cleaned and marker(kind, credential) in cleaned, (index, kind)
            assert credential_count(value) == 1, (index, kind)
            assert might_contain_credential(value), (index, kind)
            assert redact_credentials(cleaned) == cleaned, (index, kind)
        else:
            assert cleaned == value, (index, kind)
    assert digest.hexdigest() == FIXTURE['distinct']['redacted_sha256']


def test_generated_credentials_mask_the_same_inside_one_long_input():
    values = [value for value, *_ in distinct_corpus()]
    assert redact_credentials(' '.join(values)) == ' '.join(redact_credentials(v) for v in values)
    assert redact_credentials('\n'.join(values * 20)) == '\n'.join(redact_credentials(v) for v in values * 20)


def test_v2_prefixes_inside_long_encoded_payloads_stay_and_are_linear():
    import time
    # One URL-safe base64 run dense with prefixes, and space-separated runs
    # one character too long: neither is a complete credential.
    unit = 'Qx9-irt_' + 'aB3_' * 11 + 'igt_isql_iaptc_pdwat_' + 'abcdefghijklmnop_' + '0a' * 32
    blob = unit * 500
    spaced = ' '.join('irt_' + 'aB3_' * 11 for _ in range(2000))
    # Processor time stands still while a busy machine runs something else.
    started = time.process_time()
    for value in (blob, json.dumps({'tool_result': blob}), spaced, 'payload=' + blob):
        assert redact_credentials(value) == value
    assert time.process_time() - started < 3


def test_only_an_approval_stub_with_its_own_marker_survives_a_second_pass():
    # Built at test time; failures name the case, never the value.
    stub = 'pdw' + 'at_' + 'fakeidfakeid2345' + '_'
    claim_stub = 'pdw' + 'ac_' + 'fakeidfakeid2345' + '_'
    own = marker('pdw_approval_token', 'x')
    kept = {'token own marker': stub + own, 'claim own marker': claim_stub + marker('pdw_approval_claim', 'x')}
    masked = {'claim marker on token stub': stub + marker('pdw_approval_claim', 'x'),
              'unrelated marker': stub + marker('secret', 'x'), 'marker opening': stub + '[REDACTED:',
              'malformed marker': stub + own[:-2] + ']', 'stub in a longer value': 'z' + stub + own}
    for label in ('Authorization: Bearer ', 'token=', 'password: '):
        for name, tail in kept.items():
            value = label + tail
            assert credential_count(value) == 0, (label, name)
            assert redact_credentials(value) == value, (label, name)
        for name, tail in masked.items():
            value = label + tail
            assert credential_count(value) == 1, (label, name)
            cleaned = redact_credentials(value)
            assert redact_credentials(cleaned) == cleaned, (label, name)


def test_prose_labelled_two_tokens_is_idempotent():
    k1 = expand('<<prose32>>')
    k2 = expand('<<prose43>>')
    h1 = expand('<<prosehex32>>')
    cases = (
        f'the api key is {k1} {k2}',
        f'api key {k1} is {k2}',
        f'use this secret token `{k1}` and `{k2}`',
        f'API secret key - "{h1}" / {k1}',
    )
    for value in cases:
        pass1 = redact_credentials(value)
        assert pass1 != value
        assert redact_credentials(pass1) == pass1
        assert credential_count(pass1) == 0


TAX_CASES = [case for case in FIXTURE['cases'] if case['name'].startswith('tax id: ')]
SHARE_CASES = [case for case in FIXTURE['cases'] if case['name'].startswith('share link: ') and 'expected' in case]


def test_generated_conversation_text_masks_identically_to_go_and_only_once():
    import hashlib
    digest = hashlib.sha256()
    masked = 0
    for index, value in enumerate(conversation_corpus()):
        cleaned = redact_credentials(value)
        digest.update(cleaned.encode() + b'\x00')
        masked += cleaned != value
        assert redact_credentials(cleaned) == cleaned, index
        assert might_contain_credential(value) or cleaned == value, index
        both = cr.redact(value)
        assert cr.redact(both) == both, index
    assert masked > len(conversation_corpus()) // 4
    assert digest.hexdigest() == FIXTURE['conversation']['redacted_sha256']


def test_digit_groups_far_apart_need_a_label_and_nothing_else():
    masked = 0
    for name, value, expected in wide_gap_corpus():
        # As plain text, as a JSON string, and as JSON inside JSON.
        for _ in range(3):
            assert redact_credentials(value) == expected, name
            assert redact_credentials(expected) == expected, name
            assert credential_count(value) == (value != expected), name
            assert value == expected or might_contain_credential(value) and might_contain_conversation_kind(value), name
            assert redact_credentials(value, conversation=False) == value, name
            masked += value != expected
            value, expected = json.dumps({'text': value}), json.dumps({'text': expected})
    assert masked > 5000


def test_a_field_holding_only_a_number_far_apart_is_named_by_its_key():
    for name, value, expected in wide_gap_corpus():
        if value[0].isdigit() and value[-1].isdigit():
            wide = name.split(' / ')[0] in FIXTURE['wide_gaps']['gaps']
            for ascii_only in (True, False):
                field = json.dumps({'ssn': value, 'n': 1}, ensure_ascii=ascii_only)
                assert json.loads(redact_credentials(field)) == {'ssn': '[REDACTED:us_tax_id]' if wide else value, 'n': 1}, name
                assert redact_credentials(json.dumps({'total': value})) == json.dumps({'total': value}), name


def test_masking_a_number_far_apart_never_moves_another_into_reach():
    gaps = [''.join(unit * count for unit, count in gap) for gap in FIXTURE['wide_gaps']['gaps'].values()]
    for gap in gaps:
        for between in (gap.join(('512', '34', '5678')), gap.join(('000', '34', '5678'))):
            for padding in range(340, 402, 7):
                value = 'SSN ' + 'x' * padding + ' ' + between + ' ' + secret('taxspace')
                once = redact_credentials(value)
                assert redact_credentials(once) == once, (gap, padding)


def test_a_tax_id_marker_carries_no_hash_and_a_share_link_marker_does():
    assert marker('us_tax_id', secret('taxrun')) == marker('us_tax_id', secret('itin')) == '[REDACTED:us_tax_id]'
    cleaned = redact_credentials('https://share.1password.com/s#' + secret('sharesecret'))
    assert re.fullmatch(r'https://share\.1password\.com/s#\[REDACTED:onepassword_share_link:[0-9a-f]{6}\]', cleaned)


@pytest.mark.parametrize('case', TAX_CASES + SHARE_CASES, ids=lambda c: c['name'])
def test_only_conversation_text_masks_tax_ids_and_share_links(case):
    value = expand(case['input'])
    if 'password' in value.replace('1password', ''):
        return  # a labelled password is masked everywhere
    assert redact_credentials(value, conversation=False) == value
    assert cr.redact(value, conversation=False) == value


def test_json_fields_holding_only_the_number():
    number = secret('taxrun')
    masked = '[REDACTED:us_tax_id]'
    # A numeric field becomes a string, so the document stays valid JSON.
    assert json.loads(redact_credentials('{"ssn":' + number + ',"n":1}')) == {'ssn': masked, 'n': 1}
    nested = json.dumps({'body': json.dumps({'ssn': int(number)})})
    assert json.loads(json.loads(redact_credentials(nested))['body']) == {'ssn': masked}
    form = [{'element': 'Social security number field', 'ref': 'e12', 'text': number}]
    assert json.loads(redact_credentials(json.dumps(form)))[0]['text'] == masked
    for untouched in ({'text': 'about SSN rules', 'duration': {'nanos': int(number)}},
                      {'ssn': None, 'routing_number': number}, {'ssn': '', 'ein': number}, {'taxID': number},
                      {'id': int(number)}, {'phone': '512-345-' + '6789', 'ssn': None}):
        assert redact_credentials(json.dumps(untouched)) == json.dumps(untouched)


def test_masking_one_value_never_moves_another_into_reach_of_a_label():
    # Distances skip what masking replaces: a long secret or a spaced-out
    # number between a label and a number counts the same before and after.
    long_secret = 'password=' + 'Ab3' * 200
    filler = 'lorem ipsum ' * 17
    for between in (long_secret, secret('taxdigits'), secret('taxwide'), 'card 4111 1111 1111 1111'):
        for padding in range(0, 40, 3):
            value = 'SSN ' + filler + 'x' * padding + ' ' + between + ' ' + secret('taxrun')
            once = cr.redact(value)
            assert cr.redact(once) == once


def test_a_cut_copy_of_masked_text_holds_no_value_and_no_broken_marker():
    from personal_data_warehouse.derived_redaction import mask_cut, mask_window
    text = 'SSN ' + secret('taxspace') + ' then https://share.1password.com/s#' + secret('sharesecret') + ' end'
    masked = redact_credentials(text)
    for end in range(len(masked) + 1):
        cut = mask_cut(masked[:end], cut_end=end < len(masked))
        assert MARKER.sub('', cut).count('[') == 0, end
        assert mask_cut(cut) == cut
    for start in range(0, len(masked)):
        window = mask_window(masked, start, start + 40)
        assert '[' not in MARKER.sub('', window) and ']' not in MARKER.sub('', window)
    # A copy cut from text stored before masking keeps no whole value either.
    assert secret('taxdash') not in mask_cut('Title ' + secret('taxdash') + ' and mo', cut_end=True)
    assert secret('sharecut')[:8] not in mask_cut('share.1password.com/s#' + secret('sharecut'), cut_end=True)
    window = mask_window(text, 0, len(text))
    assert secret('taxspace') not in window and secret('sharesecret') not in window


def test_number_heavy_text_beside_labels_is_linear():
    import time
    table = 'SSN report\n' + '\n'.join('%09d, 5 6 7 8, 17%%2020-01-02' % (n * 7919 % 10**9) for n in range(60000))
    # Processor time stands still while a busy machine runs something else.
    started = time.process_time()
    for value in (table, json.dumps({'text': table}), json.dumps(['SSN'] + ['%09d' % n for n in range(20000)])):
        credential_edits(value)
    assert time.process_time() - started < 12


# Input that makes a careless pattern read the same characters again and again:
# long gaps that never end in a number, and units with more than one reading.
WORST_CASES = {
    'spaces': lambda n: 'SSN 512' + ' ' * n,
    'a group, then spaces': lambda n: 'SSN 512 34' + ' ' * n + 'x',
    'groups between long gaps': lambda n: 'SSN ' + ('512' + ' ' * 199) * (n // 202),
    'two groups between long gaps': lambda n: 'SSN ' + ('512' + ' ' * 199 + '34' + ' ' * 199) * (n // 403),
    'single digits between long gaps': lambda n: 'SSN ' + ('5' + ' ' * 199) * (n // 200),
    'single digits': lambda n: 'SSN ' + '5 ' * (n // 2),
    'one digit run': lambda n: 'SSN ' + '5' * n,
    'numbers under a label': lambda n: 'SSN ' + '512   34   5678 ' * (n // 16),
    'line breaks': lambda n: 'SSN 512' + '\n' * n + '34',
    'encoded spaces': lambda n: 'SSN 512' + '%20' * (n // 3),
    'encoded twice': lambda n: 'SSN 512' + '%2520' * (n // 5) + '34',
    'encoded percent signs': lambda n: 'SSN 512' + '%25' * (n // 3),
    'encoded no-break spaces': lambda n: 'SSN 512' + '%C2%A0' * (n // 6) + 'x',
    'encoded digits': lambda n: 'SSN 512' + '%35' * (n // 3),
    'escaped spaces': lambda n: 'SSN 512' + r'\u0020' * (n // 6),
    'escaped digits': lambda n: 'SSN 512' + r'\u0035' * (n // 6),
    'escaped percent signs': lambda n: 'SSN 512' + r'\u002520' * (n // 8),
    'escaped tabs': lambda n: 'SSN 512' + r'\t' * (n // 2),
}


@pytest.mark.parametrize('name', WORST_CASES)
def test_long_runs_of_separators_and_digits_are_linear(name):
    import time

    def seconds(size):
        value = WORST_CASES[name](size)
        started = time.process_time()
        credential_edits(value)
        might_contain_conversation_kind(value)
        return time.process_time() - started

    small, large = (min(seconds(n) for _ in range(3)) for n in (40_000, 320_000))
    # Eight times the text: about 8 times the work, 64 if any part were quadratic.
    assert large < 1 and large < 24 * max(small, 0.004), (small, large)
