"""Payment data boundary for conversation storage. Never logs candidate values.

Credentials share this boundary through credential_redaction: ``redact`` and
``sensitive_count`` cover both, and a credential owns its whole span even when
it contains card-like digits.
"""
from __future__ import annotations

import base64
import binascii
import json
import re
from pathlib import Path
from decimal import Decimal, InvalidOperation
from typing import Any

CARD_POLICY = json.loads(Path(__file__).with_name('card_policy.json').read_text())
_ATTACHED_LABELS = frozenset(CARD_POLICY['attached_labels'])
_LITERAL_ATTACHED_LABELS = frozenset(CARD_POLICY['literal_attached_labels'])
_PAYMENT_LABELS = '(?:' + '|'.join(re.escape(label) for label in CARD_POLICY['attached_labels']) + '|' + CARD_POLICY['payment_label_pattern'] + ')'
_FIELD_SEPARATOR = CARD_POLICY['payment_field_separator_pattern']
_PAYMENT_AFTER = re.compile(r'(?i)^(?:[\s/|;#=&+,:\-\x22\x27]{1,24}|-[A-Za-z]{1,16}[ \t]+)'+_PAYMENT_LABELS+_FIELD_SEPARATOR+r'[0-9]')
_PAYMENT_BEFORE = re.compile(r'(?i)(?:^|[^A-Za-z0-9_])'+_PAYMENT_LABELS+_FIELD_SEPARATOR+'$')
_WORD_CHARS = frozenset('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_')
_ENCODED_CHARS = _WORD_CHARS | frozenset('+/=-')
_ISSUER_RULES_BY_LEN: dict[int, tuple[tuple[str, tuple[tuple[int, str, str], ...]], ...]] = {}
for _rule in CARD_POLICY['issuers']:
    _ranges = tuple((len(low), low, high) for low, high in _rule['ranges'])
    for _length in _rule['lengths']:
        _ISSUER_RULES_BY_LEN[_length] = _ISSUER_RULES_BY_LEN.get(_length, ()) + ((_rule['name'], _ranges),)
_ISSUER_RANGES_BY_LEN: dict[int, tuple[tuple[int, str, str], ...]] = {
    _length: tuple(r for _, ranges in _rules for r in ranges)
    for _length, _rules in _ISSUER_RULES_BY_LEN.items()
}


def card_brands(digits):
    rules = _ISSUER_RULES_BY_LEN.get(len(digits))
    if not rules:
        return set()
    return {name for name, ranges in rules if any(low <= digits[:plen] <= high for plen, low, high in ranges)}


def _has_card_brand(digits):
    ranges = _ISSUER_RANGES_BY_LEN.get(len(digits))
    if not ranges:
        return False
    for plen, low, high in ranges:
        if low <= digits[:plen] <= high:
            return True
    return False


def _word_char(char):
    return char in _WORD_CHARS


def _encoded_char(char):
    return char in _ENCODED_CHARS


def encoded_token(value):
    """Require a canonical standard/URL-safe encoding, not just its alphabet.

    A candidate spanning whitespace cannot belong to one encoded token. Strict
    round trips also reject invalid padding and nonzero unused trailing bits.
    """
    if not (any(c.isascii() and c.isalpha() for c in value) and
            any('0' <= c <= '9' for c in value)):
        return False
    urlsafe = '-' in value or '_' in value
    if urlsafe and ('+' in value or '/' in value):
        return False
    try:
        raw = base64.b64decode(value+'='*(-len(value)%4), altchars=b'-_' if urlsafe else None, validate=True)
        canonical = (base64.urlsafe_b64encode(raw) if urlsafe else base64.b64encode(raw)).decode()
        return value == (canonical if '=' in value else canonical.rstrip('='))
    except (ValueError, binascii.Error):
        return False


def card_token_boundary(value,start,end):
    # Payment fields establish context; path segments such as /pan/ do not.
    n = len(value)
    encoded_chars = _ENCODED_CHARS
    left=start
    while left and value[left-1] in encoded_chars:left-=1
    right=end
    while right<n and value[right] in encoded_chars:right+=1
    payment_after=bool(_PAYMENT_AFTER.search(value[end:end+128]))
    prefix=value[left:start].lower()
    attached=prefix in _ATTACHED_LABELS
    if prefix in _LITERAL_ATTACHED_LABELS and (right==end or payment_after):return True
    if payment_after and (left==start or attached or prefix.rstrip('/-') in _ATTACHED_LABELS):return True
    if _PAYMENT_BEFORE.search(value[max(0,start-128):start]):return True
    # Ordinary identifiers still need protection even when they are not base64.
    # Only exact recognised labels may be attached to a card value.
    if (attached and right==end or
            left==start and value[end:right].lower() in _ATTACHED_LABELS):
        return not encoded_token(value[left:right])
    if start and value[start-1] in _WORD_CHARS or end<n and value[end] in _WORD_CHARS:return False
    return not encoded_token(value[left:right])

_LABEL = r'(?:cvv2?|cvc2?|cid|csc|cvd|cvn|(?:security|card)[ _-]*code)'
_CODE = re.compile(r'(?i)(\b' + _LABEL + r'\b(?:\s+is)?[\s\\\x22\x27:=,-]{0,24})([0-9]{3,4})(?![0-9])')
_CODE_KEY = re.compile(r'(?i)^' + _LABEL + '$')
_CODE_SCALAR = re.compile(r'[0-9]{3,4}(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?')
_ESCAPE = re.compile(r'\\+u(003[0-9]|0020|002[dD])')
_DIGITS = re.compile(r'[0-9]+')
_SEPARATOR = re.compile(r'[ -]{1,3}')
_ADJACENT_CODE = re.compile(r'(?:[ -]{1,3}|[:=] {0,3})([0-9]{3,4})(?![0-9])')
# Unrolled quoted-string loop: identical language to "(?:[^"\\]|\\.)*" without
# per-character NFA mark-stack frames (~150 bytes/char on multi-MB JSON strings).
_JSON_TOKEN = re.compile(r'"[^"\\]*(?:\\.[^"\\]*)*"|-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|[{}\[\]:,]|true|false|null')
# Explicit storage policy, mirrored in Go and pinned by shared fixtures.
# A contiguous PAN is one whole run; grouped PANs must match one of these
# layouts. Independent identifiers are never joined by length/Luhn alone.
_CARD_LAYOUTS = frozenset(
    [(n,) for n in range(13, 20)] +
    [(4,4,4,4), (4,6,5), (4,6,4), (4,4,5), (5,5,5), (5,5,6)] +
    [(4,4,4,n) for n in range(1,4)] +
    [(4,4,4,4,n) for n in range(1,4)]
)
_CARD_LAYOUT_PREFIXES = frozenset(
    layout[:k] for layout in _CARD_LAYOUTS for k in range(1, len(layout) + 1)
)
_VALID_SEPS = frozenset(
    a + b + c for a in (' ', '-') for b in ('', ' ', '-') for c in ('', ' ', '-')
)
_LUHN_DOUBLE = (0, 2, 4, 6, 8, 1, 3, 5, 7, 9)
_CARD_FIRST_LENS = frozenset(layout[0] for layout in _CARD_LAYOUTS)
_CARD_SINGLE_LENS = frozenset(range(13, 20))


def _luhn_digits(digits: str) -> bool:
    total = 0
    double = False
    luhn = _LUHN_DOUBLE
    for ch in reversed(digits):
        d = ord(ch) - 48
        total += luhn[d] if double else d
        double = not double
    return total % 10 == 0


def standalone_end(value: str, end: int) -> bool:
    if end == len(value):
        return True
    next_char = value[end]
    return not (next_char.isalnum() or next_char in '_-/:' or
                (next_char == '.' and end + 1 < len(value) and value[end + 1].isdigit()))


def card_spans(value: str, *, merge=True):
    """Enumerate complete runs/layouts at every start, then check Luhn.

    Separators may mix 1–3 spaces/dashes. A complete valid layout wins over
    neighbouring phone/date/time interpretations. No speculative token veto
    may suppress it, and no layout-free concatenation may invent a card.
    """
    atoms = [(*m.span(), m[0]) for m in _DIGITS.finditer(value)]
    if not atoms:
        return
    n_atoms = len(atoms)
    readings = set()
    first_lens = _CARD_FIRST_LENS
    single_lens = _CARD_SINGLE_LENS
    layouts = _CARD_LAYOUTS
    prefixes = _CARD_LAYOUT_PREFIXES
    valid_seps = _VALID_SEPS
    for i in range(n_atoms):
        start_i, end_i, tok_i = atoms[i]
        len_i = end_i - start_i
        if len_i not in first_lens:
            continue
        if len_i in single_lens:
            if _has_card_brand(tok_i) and _luhn_digits(tok_i) and card_token_boundary(value, start_i, end_i):
                readings.add((start_i, end_i))
            continue
        groups = (len_i,)
        digits = tok_i
        prev_end = end_i
        for j in range(i + 1, n_atoms):
            start_j, end_j, tok_j = atoms[j]
            if start_j - prev_end > 3 or value[prev_end:start_j] not in valid_seps:
                break
            groups += (end_j - start_j,)
            if groups not in prefixes:
                break
            digits += tok_j
            prev_end = end_j
            if (groups in layouts and _has_card_brand(digits) and _luhn_digits(digits)
                    and card_token_boundary(value, start_i, end_j)):
                readings.add((start_i, end_j))
    if not readings:
        return
    valid = sorted(readings)
    codes = []
    for start,end in valid:
        code = _ADJACENT_CODE.match(value,end)
        if not code or not standalone_end(value,code.end()):
            continue
        size = sum(c.isdigit() for c in value[start:end])
        # Do not mistake the end of another, equally complete overlapping PAN
        # for this reading's bare code (e.g. a preceding four-digit token).
        if any(s>start and e==code.end() and sum(c.isdigit() for c in value[s:e])>=size for s,e in valid):
            continue
        codes.append((code.start(1),code.end()))
    valid = [(a,b) for a,b in valid if not any(a<d and b>c for c,d in codes)]
    if not merge:
        yield from valid
        return
    # Mask the union of overlapping valid readings: ambiguity never exposes a
    # complete alternative PAN. Only explicit layouts reached this point.
    merged = []
    for start,end in valid:
        if merged and start<merged[-1][1]:
            merged[-1] = (merged[-1][0],max(end,merged[-1][1]))
        else:
            merged.append((start,end))
    yield from merged

def _apply_edits(value, edits):
    if not edits:
        return value
    output = []
    cursor = 0
    for start, end, replacement in edits:
        output.extend((value[cursor:start], replacement))
        cursor = end
    output.append(value[cursor:])
    return ''.join(output)


def _decode_escapes(value):
    """Decode escaped digits, spaces and dashes; (text, offsets back or None).

    Unmasked escapes must survive, so edits are made at original offsets.
    """
    if '\\' not in value or not _ESCAPE.search(value):
        return value, None
    chars = []; bounds = [0]; pos = 0
    while pos < len(value):
        match = _ESCAPE.match(value, pos) if value[pos] == '\\' else None
        chars.append(chr(int(match[1], 16)) if match else value[pos])
        pos = match.end() if match else pos + 1
        bounds.append(pos)
    return ''.join(chars), bounds


def _text_edits(value, *, require_card=False):
    decoded, bounds = _decode_escapes(value)
    spans = list(card_spans(decoded))
    if require_card and not spans:
        return []
    edits = []
    for start, end in spans:
        digits = decoded[start:end].replace(' ', '').replace('-', '')
        edits.append((start, end, '[card ****'+digits[-4:]+']'))
        while (code := _ADJACENT_CODE.match(decoded, end)) and standalone_end(decoded, code.end()):
            edits.append((code.start(1), code.end(), '[redacted]'))
            end = code.end()
    for match in _CODE.finditer(decoded):
        start, end = match.span(2)
        if not card_token_boundary(decoded,start,end):continue
        if not any(start < b and end > a for a, b, _ in edits):
            edits.append((start, end, '[redacted]'))
    # Adjacent-code chains can reach a later card reading. Merge their spans
    # before applying edits so covered bytes cannot reappear behind the cursor.
    merged = []
    for start, end, replacement in sorted(edits):
        if merged and start < merged[-1][1]:
            previous_start, previous_end, previous_replacement = merged[-1]
            if not previous_replacement.startswith('[card ') and replacement.startswith('[card '):
                previous_replacement = replacement
            merged[-1] = (previous_start, max(end, previous_end), previous_replacement)
        else:
            merged.append((start, end, replacement))
    if bounds is None:
        return merged
    return [(bounds[a], bounds[b], replacement) for a, b, replacement in merged]


def _json_string_bounds(token):
    """Map decoded character boundaries to offsets in an original JSON string."""
    bounds = [1]; pos = 1
    while pos < len(token)-1:
        if token[pos] != '\\':
            pos += 1
        elif token[pos+1] != 'u':
            pos += 2
        else:
            high = int(token[pos+2:pos+6], 16)
            pos += 6
            if (0xD800 <= high <= 0xDBFF and token[pos:pos+2] == '\\u' and
                    0xDC00 <= int(token[pos+2:pos+6], 16) <= 0xDFFF):
                pos += 6
        bounds.append(pos)
    return bounds


def _code_token(token):
    if token.startswith('"'):
        return bool(_CODE_SCALAR.fullmatch(json.loads(token).strip()))
    try:
        number = Decimal(token)
        return number.is_finite() and 0 <= number <= 9999 and number == number.to_integral_value()
    except InvalidOperation:
        return False


def _reject_constant(_):
    raise ValueError('non-JSON constant')


def _json_tokens(value):
    if value.lstrip().startswith(('{', '[', '"')):
        try:
            # Validate only; these objects are never serialized or stored.
            # Callbacks avoid binary floats and Python's integer digit limit.
            json.loads(value, parse_float=str, parse_int=str, parse_constant=_reject_constant)
        except (ValueError, RecursionError):
            pass
        else:
            return list(_JSON_TOKEN.finditer(value))
    return None


def _redaction_edits(value, context, conversation=True):
    """Credential spans win; card spans overlapping one are dropped."""
    credentials = credential_redaction.credential_edits(value, conversation=conversation)
    cards = [e for e in _card_edits(value, context)
             if not any(e[0] < b and e[1] > a for a, b, _ in credentials)]
    return sorted(credentials + cards)


def _card_edits(value, context):
    tokens = _json_tokens(value)
    if tokens is None:
        return _text_edits(value, require_card=not context)
    if not context and not card_count(value):
        return []
    codes = set()
    for index, token in enumerate(tokens[:-2]):
        if (token[0].startswith('"') and tokens[index+1][0] == ':' and
                _CODE_KEY.fullmatch(json.loads(token[0])) and _code_token(tokens[index+2][0])):
            codes.add(index+2)
    edits = []
    for index, token in enumerate(tokens):
        raw = token[0]
        if index in codes:
            edits.append((token.start(), token.end(), '"[redacted]"'))
        elif raw.startswith('"'):
            inner = _card_edits(json.loads(raw), True)
            if inner:
                bounds = _json_string_bounds(raw)
                edits.extend((token.start()+bounds[a], token.start()+bounds[b],
                              json.dumps(replacement, ensure_ascii=True)[1:-1])
                             for a, b, replacement in inner)
        elif raw[0] in '-0123456789':
            inner = _text_edits(raw)
            if inner:
                edits.append((token.start(), token.end(), json.dumps(_apply_edits(raw, inner))))
    return edits

def is_card(value: str) -> bool:
    digits = value.replace(' ', '').replace('-', '') if (' ' in value or '-' in value) else value
    if not 13 <= len(digits) <= 19 or not digits.isascii() or not digits.isdigit():
        return False
    total = 0
    double = False
    for ch in reversed(digits):
        d = ord(ch) - 48
        total += _LUHN_DOUBLE[d] if double else d
        double = not double
    return total % 10 == 0


def card_count(value: str) -> int:
    """Count leaf readings using the same decoded JSON traversal as masking.

    A raw escape regex is not a safe negative filter: Unicode can encode the
    escape backslashes themselves. Count leaves once, not at every wrapper.
    """
    tokens = _json_tokens(value)
    if tokens is not None:
        return sum(card_count(json.loads(raw)) if raw.startswith('"') else card_count(raw)
                   for token in tokens if (raw := token[0])[0] in '"-0123456789')
    decoded = _ESCAPE.sub(lambda m: chr(int(m[1], 16)), value) if '\\' in value else value
    return sum(1 for _ in card_spans(decoded))


def redact(value: str, *, card_context: bool = False, conversation: bool = True) -> str:
    """Replace only sensitive spans, preserving every other JSON/text byte.

    JSON numeric card/code fields become strings, so the result stays valid JSON.
    A code is masked only when this value (or its containing row) holds a card.
    Text that is not an AI conversation passes ``conversation=False``: tax IDs
    and 1Password share links stay in files, photos and mail.
    """
    return _apply_edits(value, _redaction_edits(value, card_context, conversation))


def sensitive_count(value: str) -> int:
    return card_count(value) + credential_redaction.credential_count(value)


def redact_row(row: dict[str, Any]) -> dict[str, Any]:
    context = any(card_count(v if isinstance(v, str) else json.dumps(v)) for v in row.values() if isinstance(v, (str, dict, list)))
    return {key: redact(value, card_context=context) if isinstance(value, str)
            else json.loads(redact(json.dumps(value), card_context=context)) if isinstance(value, (dict, list))
            else value for key, value in row.items()}


from personal_data_warehouse import credential_redaction  # noqa: E402  (mutual import)
