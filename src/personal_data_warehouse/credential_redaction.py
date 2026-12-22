"""Credential boundary for conversation storage. Never logs candidate values.

Mirrored byte-for-byte in app/internal/server/credential_redaction.go and
pinned by tests/fixtures/credential_redaction_cases.json. Each secret becomes
``[REDACTED:<kind>:<first 6 hex of sha256(secret)>]`` so one leaked value stays
matchable across rows without being stored. Masking is not revocation: a secret
that reached a transcript must still be rotated.

Rules run in priority order; a lower-priority edit that overlaps an accepted
one is dropped. Valid JSON is walked leaf by leaf (decoded strings, at every
nesting level), and a ``"password": "<value>"``-style field masks its value.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter

from personal_data_warehouse import card_redaction as _cr

_WS = ' \t\n\r\f\v'
_HWS = ' \t\f\v'
_URL = re.compile(r'(?i)(?:postgres(?:ql)?|mysql|mariadb|rediss?|amqps?|mongodb(?:\+srv)?|https?)://'
                  r'([^ \t\n\r\f\v/@:?#\'"<>\[\]\\]*):([^ \t\n\r\f\v/@?#\'"<>\[\]\\]+)@')
_PDW = re.compile(r'(pdw_[a-z0-9]{12,24}_)([A-Za-z0-9_-]{30,})')
# Intelligence V2 credentials: the prefix and exactly 32 random bytes as
# unpadded URL-safe base64 (43 characters). The run is taken whole, so a
# prefix inside a longer encoded value never matches a slice of it.
_INTELLIGENCE = re.compile(r'(irt|igt|isql|iaptc?)_[A-Za-z0-9_-]{43,}')
_INTELLIGENCE_KINDS = {'irt': 'intelligence_run_token', 'igt': 'intelligence_gateway_token',
                       'isql': 'intelligence_sql_token', 'iapt': 'intelligence_agent_token',
                       'iaptc': 'intelligence_agent_claim'}
_INTELLIGENCE_BODY = 43
# 32 bytes leave the last character's two low bits zero (strict decoding).
_INTELLIGENCE_LAST = frozenset('AEIMQUYcgkosw048')
# PDW mutation approval tokens and claim secrets: the prefix, a 16-character
# lowercase base32 public id, '_' and 64 lowercase hex. The id is kept.
_PDW_APPROVAL = re.compile(r'pdwa([tc])_[a-z2-7]{16}_([0-9a-f]{64})')
_BASE64URL = frozenset('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-')
_SLACK = re.compile(r'xox[abcdepr](?:\.xox[a-z])?-[A-Za-z0-9%-]{10,}')
_GITHUB = re.compile(r'gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{22,}')
# Hack Club CDN API keys: the prefix alone is distinctive, so no boundary check,
# and 16 hex characters mask a copy cut short (a title or a log truncation).
_CDN = re.compile(r'sk_cdn_[0-9a-f]{16,}')
_SK = re.compile(r'sk-[A-Za-z0-9_-]{20,}')
_AWS_ID = re.compile(r'(?:AKIA|ASIA)[A-Z0-9]{16}')
_AWS_RUN = re.compile(r'[A-Za-z0-9/+=]+')
_PEM_HEAD = re.compile(r'-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----')
_PEM_FOOT = re.compile(r'-----END [A-Z0-9 ]*PRIVATE KEY-----')
_PEM_TAIL = re.compile(r'[A-Za-z0-9+/=\r\n\\]*')
_BASE64_CHAR = re.compile(r'[A-Za-z0-9+/]')
_BEARER = re.compile(r'(?i)bearer[ \t]+([A-Za-z0-9._~+/=-]{16,})')
_LABEL = (r'(?:secret[ _-]?access[ _-]?key|client[ _-]?secret|secret[ _-]?key|private[ _-]?key|'
          r'api[ _-]?key|apikey|passphrase|password|passwd|secret|token)')
_PROSE_LABEL_PATTERN = r'(?:access[ _-]?key|' + _LABEL + r')'
_PROSE_LABEL = re.compile(r'(?i)' + _PROSE_LABEL_PATTERN)
_PROSE_MIN = 24
_PROSE_MAX_WORDS = 6
_PROSE_MAX_CHUNK = 512
_UUID = re.compile(r'(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
_PROSE_TOKEN_CHARS = frozenset('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-')
_HEX_CHARS = frozenset('0123456789abcdefABCDEF')
# The label is matched alone and its identifier found by a bounded walk back:
# a lazy identifier prefix in the pattern is quadratic on long base64 runs.
_LABELLED = re.compile(r'(?i)(' + _LABEL + r')[ \t]*\\*["\']?[ \t]*[:=][ \t]*\\*["\']?[ \t]*'
                       r'([^ \t\n\r\f\v"\'\\`,;&|<>(){}\[\]]+)')
_LABEL_KEY = re.compile(r'(?i)[A-Za-z0-9_. -]*?' + _LABEL)
_NOT_SECRET_LABEL = re.compile(r'(?i)(?:^|[_. 0-9-])(?:page|next|prev|previous|continuation|sync|cursor|csrf|xsrf|'
                               r'idempotency|pagination|max|min|num|total|input|output|cache|count|reasoning|'
                               r'completion|prompt|email|visit|client|set)[ _-]?token$')
# camelCase identifiers (nextPageToken) are split before the check above; a
# digit may precede the word too (an escaped '&' reads as \u0026email_token).
_CAMEL = re.compile(r'([a-z0-9])([A-Z])')
# RFC 2606 example hosts: a URL pointing at one is an example, not a login.
_URL_HOST = re.compile(r'[^:/?#@ \t\n\r\f\v\'"<>\[\]\\]*')
_EXAMPLE_HOSTS = ('example', 'example.com', 'example.net', 'example.org')
# Real Slack tokens are 40+ characters; shorter ones are test or doc fakes.
_SLACK_MIN = 40
_ENV_CHARS = frozenset('ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_')
_PLACEHOLDER_WORDS = ('...', '***', 'xxxx', 'redacted', 'example', 'placeholder', 'changeme', 'your', 'dummy')
_PLACEHOLDER_PASSWORDS = frozenset(('password', 'pass', 'passwd', 'pwd', 'secret', 'changeme', 'admin', 'root', 'guest'))
_WORD = frozenset('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_')
_IDENTIFIER = _WORD | frozenset('.-')
_IDENTIFIER_WALK = 128
# A backslash ends a run too: escaped JSON quoted inside non-JSON text.
_DELIMITERS = frozenset(' \t\n\r\f\v"\'=:,;()[]{}<>|`\\')
_MARKER_KIND = re.compile(r'\[REDACTED:([a-z_]+):[0-9a-f]{6}\]')
# A second pass leaves exactly one public stub alone: an approval credential's
# kept prefix and id, followed by its own kind's well-formed marker.
_APPROVAL_STUB = re.compile(r'pdwa([tc])_[a-z2-7]{16}_')
_APPROVAL_MARKER = re.compile(r'\[REDACTED:pdw_approval_(token|claim):[0-9a-f]{6}\]')


# Maintenance scan prefilters: a case-insensitive superset of every rule's
# anchor, applied after removing all backslashes. JSON can escape any byte: an
# escaped tab leaves 't' and a \uXXXX unit leaves 'u00XX'. Only units for
# characters an anchor can contain are kept (tab and printable ASCII except
# '&', '<', '>' and '?', which Go escapes routinely and no anchor uses). An sk-
# key's left boundary may be an escape letter or unit. Python confirms each row.
# Intelligence V2 and PDW approval credentials keep no boundary here: an escape
# letter can stand before one, and their bodies hold no character JSON escapes.
_PREFILTER_DISTINCT = r"(irt|igt|isql|iaptc?)_[a-z0-9_-]{43}|pdwa[tc]_[a-z2-7]{16}_[0-9a-f]{64}"
_PREFILTER_HEAD = (r"pdw_|u00(0[9a-d]|2[0-57-9a-f]|3[0-9abd]|[4-7][0-9a-f]|a0)|xox[abcdepr]|gh[pousr]_|github_pat_|sk_cdn_|"
                   r"(^|[^a-z0-9_-]|[ntrbf]|u00[0-9a-f]{2})sk-[a-z0-9_-]{20}|private key|bearer|"
                   r"(akia|asia)[a-z0-9]{16}|" + _PREFILTER_DISTINCT + r"|")
SQL_PREFILTER = (
    _PREFILTER_HEAD + r"://[^[:space:]/]*@|" + _LABEL + r"""[[:space:]"'t]*[:=]|""" +
    _PROSE_LABEL_PATTERN +
    r"""(?:[]),"'`]+|(?:[^[:alnum:]_.:=/(!?;[:space:]-]|t)[^[:space:]]*)?"""
    r"""(?:[ \t\f\v]+[^[:space:]]+){0,6}(?:[][ \t\f\v"'`(,)[]+|t)[a-z0-9_-]{24}"""
)
_PRE_U00 = re.compile(r'(?i)u00(?:0[9a-d]|2[0-57-9a-f]|3[0-9abd]|[4-7][0-9a-f]|a0)')
_PRE_XOX = re.compile(r'(?i)xox[abcdepr]')
_PRE_GH = re.compile(r'(?i)gh[pousr]_')
_PRE_SK = re.compile(r'(?i)(?:^|[^a-z0-9_-]|[ntrbf]|u00[0-9a-f]{2})sk-[a-z0-9_-]{20}')
_PRE_AWS = re.compile(r'(?i)(?:akia|asia)[a-z0-9]{16}')
_PRE_DISTINCT = re.compile(r'(?i)' + _PREFILTER_DISTINCT)
_PRE_URL = re.compile(r'://[^\s/]*@')
_PRE_LABEL_KV = re.compile(r'(?i)' + _LABEL + r"""[\s"'t]*[:=]""")
_PRE_PROSE = re.compile(
    '(?i)' + _PROSE_LABEL_PATTERN +
    r"""(?:[,)\]"\'`]+|(?:[^a-z0-9_.:=/(!?;\s-]|t)\S*)?"""
    r"""(?:[ \t\f\v\u00a0]+\S+){0,6}(?:[ \t\f\v\u00a0"'`(\[,)\]]+|t)[a-z0-9_-]{24}"""
)


def might_contain_credential(value: str) -> bool:
    s = value.replace('\\', '')
    lower = s.lower()
    if ('pdw_' in lower or 'github_pat_' in lower or 'sk_cdn_' in lower or
            'private key' in lower or 'bearer' in lower):
        return True
    if 'u00' in lower and _PRE_U00.search(s):
        return True
    if 'xox' in lower and _PRE_XOX.search(s):
        return True
    if 'gh' in lower and _PRE_GH.search(s):
        return True
    if 'sk-' in lower and _PRE_SK.search(s):
        return True
    if ('akia' in lower or 'asia' in lower) and _PRE_AWS.search(s):
        return True
    if (('irt_' in lower or 'igt_' in lower or 'isql_' in lower or 'iapt' in lower or 'pdwa' in lower) and
            _PRE_DISTINCT.search(s)):
        return True
    if '://' in s and _PRE_URL.search(s):
        return True
    if 'key' in lower or 'pass' in lower or 'secret' in lower or 'token' in lower:
        return bool(_PRE_LABEL_KV.search(s) or _PRE_PROSE.search(s))
    return False


def marker(kind: str, value: str) -> str:
    digest = hashlib.sha256(value.encode('utf-8', 'surrogatepass')).hexdigest()[:6]
    return '[REDACTED:' + kind + ':' + digest + ']'


def _has_letter_and_digit(value):
    return (any('a' <= c <= 'z' or 'A' <= c <= 'Z' for c in value) and
            any('0' <= c <= '9' for c in value))


def _placeholder(value):
    lower = value.lower()
    return (value[0] in '$%<{*[.~/=#' or len(set(value)) == 1 or
            any(word in lower for word in _PLACEHOLDER_WORDS))


def _secret_value(value):
    return (len(value) >= 8 and _has_letter_and_digit(value) and not _placeholder(value) and
            not ('_' in value and all(c in _ENV_CHARS for c in value)))


def _is_prose_secret_token(value):
    if (len(value) < _PROSE_MIN or not all(c in _PROSE_TOKEN_CHARS for c in value) or
            _placeholder(value) or ('_' in value and all(c in _ENV_CHARS for c in value)) or
            _UUID.match(value)):
        return False
    has_upper = any('A' <= c <= 'Z' for c in value)
    has_lower = any('a' <= c <= 'z' for c in value)
    has_digit = any('0' <= c <= '9' for c in value)
    if has_upper and has_lower and has_digit:
        return True
    return (len(value) >= 32 and len(value) not in (40, 64) and
            all(c in _HEX_CHARS for c in value) and _has_letter_and_digit(value))


def _not_secret_label(label):
    return bool(_NOT_SECRET_LABEL.search(_CAMEL.sub(r'\1_\2', label)))


def _example_host(host):
    host = host.lower()
    return host in _EXAMPLE_HOSTS or host.endswith(tuple('.' + h for h in _EXAMPLE_HOSTS))


def _boundary(value, start, extra=''):
    return start == 0 or value[start - 1] not in _WORD and value[start - 1] not in extra


def _encoded_start(value, start):
    """Not inside a longer URL-safe base64 run; a JSON escape letter (\\n) ends one."""
    return (start == 0 or value[start - 1] not in _BASE64URL or
            value[start - 1] in 'nrtbf' and start >= 2 and value[start - 2] == '\\')


def _encoded_end(value, end):
    return end == len(value) or value[end] not in _BASE64URL


def _masked_approval_stub(value, start, end):
    """value[start:end] is a kept approval stub whose own marker follows it."""
    stub = _APPROVAL_STUB.fullmatch(value, start, end)
    mark = stub and _APPROVAL_MARKER.match(value, end)
    return bool(mark) and (mark[1] == 'token') == (stub[1] == 't')


def _distinct_credential_edits(value):
    """Unlabelled Intelligence V2 and PDW approval credentials, complete formats only."""
    candidates = []
    if 'irt_' in value or 'igt_' in value or 'isql_' in value or 'iapt' in value:
        for m in _INTELLIGENCE.finditer(value):
            body = m[0][len(m[1]) + 1:]
            if (len(body) == _INTELLIGENCE_BODY and body[-1] in _INTELLIGENCE_LAST and len(set(body)) > 1 and
                    _encoded_start(value, m.start())):
                candidates.append((m.start(), m.end(), _INTELLIGENCE_KINDS[m[1]]))
    if 'pdwa' in value:
        for m in _PDW_APPROVAL.finditer(value):
            if _encoded_start(value, m.start()) and _encoded_end(value, m.end()) and len(set(m[2])) > 1:
                candidates.append((m.start(2), m.end(2), 'pdw_approval_token' if m[1] == 't' else 'pdw_approval_claim'))
    return candidates


def _text_edits(value):
    candidates = []
    lower = value.lower()
    if 'private key-----' in lower:
        for head in _PEM_HEAD.finditer(value):
            foot = _PEM_FOOT.search(value, head.end())
            end = foot.start() if foot else _PEM_TAIL.match(value, head.end()).end()
            body = value[head.end():end]
            if len(_BASE64_CHAR.findall(body)) >= 64:
                candidates.append((head.end(), end, 'private_key'))
    candidates.extend(_distinct_credential_edits(value))
    if '://' in value:
        for m in _URL.finditer(value):
            user, password = m[1], m[2]
            if (len(password) >= 6 and password != user and not _placeholder(password) and
                    password.lower() not in _PLACEHOLDER_PASSWORDS and not _example_host(_URL_HOST.match(value, m.end())[0])):
                candidates.append((m.start(2), m.end(2), 'url_password'))
    if 'pdw_' in value:
        for m in _PDW.finditer(value):
            candidates.append((m.start(2), m.end(2), 'pdw_token'))
    if 'xox' in value:
        for m in _SLACK.finditer(value):
            if (len(m[0]) >= _SLACK_MIN and _boundary(value, m.start()) and _has_letter_and_digit(m[0][5:]) and
                    not _placeholder(m[0])):
                candidates.append((m.start(), m.end(), 'slack_token'))
    if 'gh' in value or 'github_pat_' in value:
        for m in _GITHUB.finditer(value):
            if _boundary(value, m.start(), '-') and _has_letter_and_digit(m[0]) and not _placeholder(m[0]):
                candidates.append((m.start(), m.end(), 'github_token'))
    if 'sk_cdn_' in value:
        for m in _CDN.finditer(value):
            candidates.append((m.start(), m.end(), 'hack_club_cdn_key'))
    if 'sk-' in value:
        for m in _SK.finditer(value):
            # OpenSSH security-key algorithms (sk-ssh-ed25519@openssh.com) are names.
            if (_boundary(value, m.start(), '-/.') and value[m.end():m.end() + 1] != '@' and
                    _has_letter_and_digit(m[0][3:]) and not _placeholder(m[0])):
                candidates.append((m.start(), m.end(), 'anthropic_key' if m[0].startswith('sk-ant-') else 'openai_key'))
    if ('AKIA' in value or 'ASIA' in value) and any(
            _boundary(value, m.start()) and (m.end() == len(value) or value[m.end()] not in _WORD)
            for m in _AWS_ID.finditer(value)):
        for m in _AWS_RUN.finditer(value):
            run = m[0]
            # The run must stand alone: one cut out of a URL path or encoding
            # (.com/..., -2B..., %2F...) is part of a longer value.
            if (len(run) == 40 and '=' not in run and
                    (m.start() == 0 or value[m.start() - 1] in _DELIMITERS) and
                    (m.end() == len(value) or value[m.end()] in _DELIMITERS) and any(c.isascii() and c.isupper() for c in run) and
                    any(c.isascii() and c.islower() for c in run) and any('0' <= c <= '9' for c in run) and
                    not _placeholder(run)):
                candidates.append((m.start(), m.end(), 'aws_secret_key'))
    if 'bearer' in lower:
        for m in _BEARER.finditer(value):
            if _boundary(value, m.start()) and _secret_value(m[1]) and not _masked_approval_stub(value, m.start(1), m.end(1)):
                candidates.append((m.start(1), m.end(1), 'bearer_token'))
    if 'key' in lower or 'pass' in lower or 'secret' in lower or 'token' in lower:
        for m in _LABELLED.finditer(value):
            start = m.start(1)
            while start > max(0, m.start(1) - _IDENTIFIER_WALK) and value[start - 1] in _IDENTIFIER:
                start -= 1
            label, secret = value[start:m.end(1)], m[2]
            # A label ending a path component (/etc/passwd:) names a file.
            if (_not_secret_label(label) or not _secret_value(secret) or start > 0 and value[start - 1] == '/' or
                    m.end() < len(value) and value[m.end()] == '(' or _masked_approval_stub(value, m.start(2), m.end(2))):
                continue
            candidates.append((m.start(2), m.end(2), 'password' if 'pass' in label.lower() else 'secret'))
        for m in _PROSE_LABEL.finditer(value):
            if m.end() < len(value) and (value[m.end()] in _IDENTIFIER or value[m.end()] in ':=/(!?;'):
                continue
            if not _boundary(value, m.start(), '-./'):
                continue
            check_start = m.start()
            if check_start > 0 and value[check_start - 1] == ' ':
                w = check_start - 1
                while w > max(0, check_start - 1 - _IDENTIFIER_WALK) and value[w - 1] in _IDENTIFIER:
                    w -= 1
                if w < check_start - 1:
                    check_start = w
            if _not_secret_label(value[check_start:m.end()]):
                continue
            pos = m.end()
            while pos < len(value) and value[pos] in ',)]"\'`':
                pos += 1
            for _ in range(_PROSE_MAX_WORDS + 1):
                while pos < len(value) and value[pos] in _HWS:
                    pos += 1
                if pos >= len(value) or value[pos] in '\n\r':
                    break
                raw_start = pos
                limit = min(len(value), raw_start + _PROSE_MAX_CHUNK)
                while pos < limit and value[pos] not in _WS:
                    pos += 1
                if pos == limit and pos < len(value) and value[pos] not in _WS:
                    break
                raw_end = pos
                if '[REDACTED:' in value[raw_start:raw_end]:
                    break
                tok_start, tok_end = raw_start, raw_end
                while tok_start < tok_end and value[tok_start] in '"\'`([':
                    tok_start += 1
                sentence_end = False
                while tok_end > tok_start and value[tok_end - 1] in '"\'`)],;!?':
                    if value[tok_end - 1] in ';!?':
                        sentence_end = True
                    tok_end -= 1
                if tok_end > tok_start and value[tok_end - 1] == '.':
                    sentence_end = True
                    tok_end -= 1
                    while tok_end > tok_start and value[tok_end - 1] in '"\'`)]':
                        tok_end -= 1
                if tok_start < tok_end and _is_prose_secret_token(value[tok_start:tok_end]):
                    candidates.append((tok_start, tok_end, 'labelled'))
                    break
                if sentence_end:
                    break
    accepted = []
    for start, end, kind in candidates:
        if not any(start < b and end > a for a, b, _ in accepted):
            accepted.append((start, end, marker(kind, value[start:end])))
    return sorted(accepted)


def credential_edits(value: str):
    """(start, end, replacement) spans; JSON lexemes outside them are untouched."""
    tokens = _cr._json_tokens(value)
    if tokens is None:
        return _text_edits(value)
    edits = []
    for index, token in enumerate(tokens):
        raw = token[0]
        if not raw.startswith('"'):
            continue
        decoded = json.loads(raw)
        inner = credential_edits(decoded)
        if not inner and index >= 2 and tokens[index - 1][0] == ':' and tokens[index - 2][0].startswith('"'):
            key = json.loads(tokens[index - 2][0])
            if (len(key) <= _IDENTIFIER_WALK and _LABEL_KEY.fullmatch(key) and not _not_secret_label(key) and
                    not any(c in _WS for c in decoded) and _secret_value(decoded)):
                inner = [(0, len(decoded), marker('password' if 'pass' in key.lower() else 'secret', decoded))]
        if inner:
            bounds = _cr._json_string_bounds(raw)
            edits.extend((token.start() + bounds[a], token.start() + bounds[b], replacement)
                         for a, b, replacement in inner)
    return edits


def credential_count(value: str) -> int:
    return len(credential_edits(value))


def credential_kinds(value: str) -> Counter:
    return Counter(_MARKER_KIND.match(replacement)[1] for _, _, replacement in credential_edits(value))


def redact_credentials(value: str) -> str:
    return _cr._apply_edits(value, credential_edits(value))
