"""Fixed-seed credential corpus, mirrored in app/internal/redaction/credential_redaction_property_test.go.

Secrets are joined from parts at test time so the public fixture holds no
token-shaped string. Both languages build the same corpus (pinned by
``corpus_sha256``) and must produce exactly the expected masked text.
"""
import base64
import hashlib
import json
import re
from pathlib import Path

FIXTURE = json.loads((Path(__file__).parent / 'fixtures' / 'credential_redaction_cases.json').read_text())
_TEMPLATE = re.compile(r'<<(?:mask:([a-z_]+):)?([a-z0-9]+)>>')
MARKER = re.compile(r'\[REDACTED:(?:[a-z_]+:[0-9a-f]{6}|us_tax_id)\]')


def secret(name):
    return ''.join(FIXTURE['secrets'][name])


def expand(template):
    def replace(match):
        value = secret(match[2])
        if match[1] is None:
            return value
        if match[1] == 'us_tax_id':
            return '[REDACTED:us_tax_id]'
        return '[REDACTED:' + match[1] + ':' + hashlib.sha256(value.encode()).hexdigest()[:6] + ']'
    return _TEMPLATE.sub(replace, template)


def json_quote(value):
    out = ['"']
    for char in value:
        if char == '\\':
            out.append('\\\\')
        elif char == '"':
            out.append('\\"')
        elif char == '\n':
            out.append('\\n')
        elif char == '\t':
            out.append('\\t')
        elif char == '\r':
            out.append('\\r')
        elif ord(char) < 0x20:
            out.append('\\u%04x' % ord(char))
        else:
            out.append(char)
    out.append('"')
    return ''.join(out)


def escape_letters(value, keep_markers):
    """JSON string body with every ASCII letter written as a \\u00XX escape."""
    parts = []
    cursor = 0
    spans = [m.span() for m in MARKER.finditer(value)] if keep_markers else []
    for start, end in spans + [(len(value), len(value))]:
        parts.extend('\\u%04x' % ord(c) if c.isascii() and c.isalpha() else json_quote(c)[1:-1]
                     for c in value[cursor:start])
        parts.append(value[start:end])
        cursor = end
    return ''.join(parts)


def wrap(kind, text, expected):
    if kind == 'plain':
        return text
    if kind == 'json_text':
        return '{"type":"tool_result","text":' + json_quote(text) + '}'
    if kind == 'nested_json':
        return '{"message":' + json_quote(wrap('json_text', text, expected)) + '}'
    if kind == 'escaped_json':
        return '{"text":"' + escape_letters(text, keep_markers=expected) + '"}'
    raise ValueError(kind)


def corpus():
    """(case name, wrapped input, wrapped expected) in a fixed order."""
    config = FIXTURE['property']
    state = config['seed']

    def rand(n):
        nonlocal state
        state = (1664525 * state + 1013904223) % 2**32
        return state % n

    result = []
    for case in FIXTURE['cases']:
        raw = expand(case['input'])
        want = expand(case.get('expected', case['input']))
        for kind in config['wrappers']:
            if kind == 'escaped_json' and '[REDACTED' in raw:
                continue
            for _ in range(config['iterations']):
                prefix = config['prefixes'][rand(len(config['prefixes']))]
                suffix = config['suffixes'][rand(len(config['suffixes']))]
                result.append((case['name'], wrap(kind, prefix + raw + suffix, False),
                               wrap(kind, prefix + want + suffix, True)))
    return result


DISTINCT_INTELLIGENCE = (('irt_', 'intelligence_run_token'), ('igt_', 'intelligence_gateway_token'),
                         ('isql_', 'intelligence_sql_token'), ('iapt_', 'intelligence_agent_token'),
                         ('iaptc_', 'intelligence_agent_claim'))
DISTINCT_APPROVAL = (('pdwat_', 'pdw_approval_token'), ('pdwac_', 'pdw_approval_claim'))


def distinct_corpus():
    """(input, secret, kind, masked) for generated V2 and approval credentials.

    Each credential is built from LCG bytes in the minting format (32 bytes of
    unpadded URL-safe base64, or a 10-byte base32 id and 32 bytes of hex), so
    the shapes are real and no value is stored. ``secret`` is what the marker
    hashes: the whole V2 credential, or an approval credential's hex part.
    """
    config = FIXTURE['distinct']
    state = config['seed']

    def rand(n):
        # The high bits: an LCG's low byte repeats every 256 steps.
        nonlocal state
        state = (1664525 * state + 1013904223) % 2**32
        return (state >> 16) % n

    def random_bytes(n):
        return bytes(rand(256) for _ in range(n))

    kinds = DISTINCT_INTELLIGENCE + DISTINCT_APPROVAL
    contexts = [(c, True) for c in config['masked']] + [(c, False) for c in config['lookalike']]
    items = []
    for _ in range(config['count']):
        prefix, kind = kinds[rand(len(kinds))]
        if prefix.startswith('pdwa'):
            public = base64.b32encode(random_bytes(10)).decode().lower()
            secret = random_bytes(32).hex()
            credential = prefix + public + '_' + secret
        else:
            credential = prefix + base64.urlsafe_b64encode(random_bytes(32)).decode().rstrip('=')
            secret = credential
        context, masked = contexts[rand(len(contexts))]
        items.append((context.replace('{t}', credential), secret, kind, masked))
    return items


_PIECE = re.compile(r'\{(n|s)(?::([a-z]+))?\}')
_SECRET_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-'


def conversation_corpus():
    """Generated text around tax IDs and share links, mostly lookalikes.

    Numbers and secrets are invented from the LCG; nothing value-shaped is
    stored in the fixture.
    """
    config = FIXTURE['conversation']
    state = config['seed']

    def rand(n):
        nonlocal state
        state = (1664525 * state + 1013904223) % 2**32
        return (state >> 16) % n

    items = []
    for _ in range(config['count']):
        parts = []
        for _ in range(1 + rand(config['max_pieces'])):
            piece = config['pieces'][rand(len(config['pieces']))]

            def fill(match):
                if match[1] == 's':
                    return ''.join(_SECRET_ALPHABET[rand(64)] for _ in range(43))
                return ''.join(str(rand(10)) if c == 'd' else c for c in config['shapes'][match[2]])
            parts.append(_PIECE.sub(fill, piece))
        text = ''.join(parts)
        wrapper = config['wrappers'][rand(len(config['wrappers']))]
        if wrapper == 'json_text':
            text = '{"type":"tool_result","text":' + json_quote(text) + '}'
        elif wrapper == 'field':
            number = ''.join(str(rand(10)) for _ in range(9))
            quoted = json_quote(number) if rand(2) else '1' + number[1:]
            text = '{"label":' + json_quote(text) + ',"value":' + quoted + '}'
        elif wrapper == 'list':
            text = '[' + ','.join(json_quote(part) for part in parts) + ']'
        items.append(text)
    return items


def wide_gap_corpus():
    """(name, text, expected) for tax IDs whose groups stand far apart: every pair of gaps in every context."""
    config = FIXTURE['wide_gaps']
    state = config['seed']

    def number():
        """Three groups of an issuable number (no zero, area under 666)."""
        nonlocal state
        digits = []
        for _ in range(9):
            state = (1664525 * state + 1013904223) % 2**32
            digits.append(str(1 + (state >> 16) % 5))
        return ''.join(digits[:3]), ''.join(digits[3:5]), ''.join(digits[5:])

    def build(gap):
        return ''.join(unit * count for unit, count in gap)

    items = []
    for kind in ('gaps', 'stay'):
        for first, a in config[kind].items():
            for second, b in config['gaps'].items():
                for context in config['masked'] + config['alone']:
                    x, y, z = number()
                    masked = kind == 'gaps' and context in config['masked']
                    text = context.replace('{n}', x + build(a) + y + build(b) + z)
                    items.append((first + ' / ' + second + ': ' + context, text,
                                  context.replace('{n}', '[REDACTED:us_tax_id]') if masked else text))
    return items


def corpus_digest(items):
    digest = hashlib.sha256()
    for _, value, _ in items:
        digest.update(value.encode() + b'\x00')
    return digest.hexdigest()
