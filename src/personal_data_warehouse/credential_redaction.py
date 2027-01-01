"""Credential boundary for conversation storage. Never logs candidate values.

Mirrored byte-for-byte in app/internal/redaction/credential_redaction.go and
pinned by tests/fixtures/credential_redaction_cases.json. Each secret becomes
``[REDACTED:<kind>:<first 6 hex of sha256(secret)>]`` so one leaked value stays
matchable across rows without being stored. Masking is not revocation: a secret
that reached a transcript must still be rotated.

Rules run in priority order; a lower-priority edit that overlaps an accepted
one is dropped. Valid JSON is walked leaf by leaf (decoded strings, at every
nesting level), and a ``"password": "<value>"``-style field masks its value.

Two kinds belong to AI conversations only and are left out with
``conversation=False``: US personal tax IDs (SSN, ITIN), whose fixed marker
``[REDACTED:us_tax_id]`` carries no hash because nine digits can be guessed
back from one, and the secret part of a 1Password share link, whose host and
path stay in front of the marker.
"""
from __future__ import annotations

import bisect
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
# `apx_` API keys: random URL-safe base64. Mixed case and a digit are required,
# so a name such as apx_client_configuration_value stays; 20 characters mask a
# copy cut short.
_APX = re.compile(r'apx_[A-Za-z0-9_-]{20,}')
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
# A tax ID marker is the one marker without a hash.
MARKER_PATTERN = r'\[REDACTED:(?:[a-z0-9_]+:[0-9a-f]{6}|us_tax_id)\]'
_MARKER_KIND = re.compile(r'\[REDACTED:([a-z0-9_]+)(?::[0-9a-f]{6})?\]')
# A second pass leaves exactly one public stub alone: an approval credential's
# kept prefix and id, followed by its own kind's well-formed marker.
_APPROVAL_STUB = re.compile(r'pdwa([tc])_[a-z2-7]{16}_')
_APPROVAL_MARKER = re.compile(r'\[REDACTED:pdw_approval_(token|claim):[0-9a-f]{6}\]')

# 1Password share links. Everything after '#' is the secret: it is never sent
# to the server, so whoever holds it can read the item. The host names the
# link, so no label is needed. The separators may be JSON-escaped inside
# non-JSON text or URL-encoded (once or twice); a chat client's Markdown can
# put a backslash before '_' or '-' inside the secret.
SHARE_LINK_KIND = 'onepassword_share_link'
_SHARE_PREFIX = (r'(?i:(?:https?(?::|%(?:25)?3a)(?:\\*/|%(?:25)?2f){2})?share\.1password\.com)'
                 r'(?:\\*/|%(?:25)?2[fF])[A-Za-z0-9_.~/\\%?&=-]{0,64}?(?:#|%(?:25)?23|\\+u0023|&#35;)')
_SHARE = re.compile('(' + _SHARE_PREFIX + r')((?:[A-Za-z0-9_+/=~#-]|\\+[_~-]|%(?:25)?(?:2[3bBdDfF]|3[dD]|5[fF]|7[eE])|'
                    r'\\+u00(?:2[3bBdDfF]|3[0-9dD]|5[fF]|7[eE]))+)')
_SHARE_STUB = re.compile(_SHARE_PREFIX)
_SHARE_MARKED = '[REDACTED:' + SHARE_LINK_KIND + ':'
_SHARE_MIN = 8

# US personal tax IDs: nine digits in one run, one by one, or grouped 3-2-4
# with up to three spaces, tabs, dashes, '+' or their escapes between the
# groups. In text taken from a form the groups can stand far apart: up to 200
# of those or of line breaks, but only beside a label that names a personal
# number. Company numbers (EIN, 2-7) are another shape and stay; a form spreads
# their digits out one by one as well, so that shape stays close together.
TAX_ID_KIND = 'us_tax_id'
# Masked in AI conversations only, never in Zach's own mail, files or finance.
CONVERSATION_KINDS = (TAX_ID_KIND, SHARE_LINK_KIND)
TAX_ID_MARKER = '[REDACTED:' + TAX_ID_KIND + ']'
# Escapes are first overwritten in place, one filler per character, so their
# own hex digits never join a number: a separator's escape becomes one gap.
_TAX_UNIT = re.compile(r'(?P<gap>%(?:25)*(?:20|2[dD]|09|[cC]2%(?:25)*[aA]0)|\\+u(?:0009|0020|002[dD]|00[aA]0|201[0-5]|2212))|'
                       r'(?P<line>%(?:25)*0[aAdD]|\\+u000[aAdD])|%(?:25)*[0-9a-fA-F]{2}|\\+u[0-9a-fA-F]{4}')
_TAX_GAP = r'(?:[ \t\u00a0\u2010-\u2015\u2212+-]|\x01\x02+){1,3}'
# The '+' after each repeat keeps what it took: a long run is read once.
_TAX_FAR_MAX = 200
_TAX_FAR = r'(?:[ \t\u00a0\u2010-\u2015\u2212+-]|\x01\x02+|[\r\n]\x02*|\\+[nrt]){1,' + str(_TAX_FAR_MAX) + '}+'
_TAX_NUMBER = re.compile('(?<![0-9])(?:([0-9]{9})|([0-9]{3}' + _TAX_FAR + '[0-9]{2}' + _TAX_FAR + '[0-9]{4})|'
                         '([0-9](?:' + _TAX_GAP + '[0-9](?![0-9]))++))(?![0-9])')
_TAX_CLOSE = re.compile('[0-9]{3}' + _TAX_GAP + '[0-9]{2}' + _TAX_GAP + '[0-9]{4}')
_TAX_DASHED = re.compile('[0-9]{3}-[0-9]{2}-[0-9]{4}')
# Numbers everyone uses as an example: counting up, counting down, the range
# reserved for advertisements, and two printed on historic sample cards.
_TAX_EXAMPLES = ('123' '45' '6789', '987' '65' '432', '078' '05' '1120', '219' '09' '9999')
_TAX_WS = r'(?:[ \t\r\n_+\u00a0-]|%(?:25)*20|\\+[nrt]){0,4}'
# These name a personal number. The others also head company numbers or prose,
# so nine digits in a row, the shape every other ID has, and groups far apart,
# the shape of a table's columns, do not accept them.
_TAX_LABEL = re.compile(
    '(?ai)(?P<strong>ssns?|itins?|social' + _TAX_WS + 'security' + _TAX_WS + '(?:numbers?|num|nbr|no|#)|tax' + _TAX_WS +
    "payer(?:['\u2019]?s)?" + _TAX_WS + '(?:identification|ident|id)|(?-i:TINs?))|'
    'social' + _TAX_WS + 'security|tax' + _TAX_WS + '(?:identification|id)|w-?9')
_TAX_LABEL_QUICK = ('ssn', 'itin', 'security', 'tax', 'tin', 'w9', 'w-9')
# How far a label reaches, either way (see _tax_near): on a form it can stand
# most of a page column away. Nine digits in a row need it closer, and a JSON
# field holding only the number closer still (a number: its own key).
_TAX_REACH = {'spaced': 400, 'dashed': 400, 'far': 400, 'run': 200}
_TAX_ANY_LABEL = ('spaced', 'dashed')
_TAX_FIELD_REACH = 100
_TAX_NUMERIC_FIELD_REACH = 20
# Two of the longest gaps, each character a six-character escape, and the digits.
_TAX_FIELD_MAX = 12 * _TAX_FAR_MAX + 11
_TAX_NOT_DIGIT = re.compile('[^0-9]+')
_TAX_ENCODED_END = re.compile(r'(?:%[0-9a-fA-F]{2}|\\u[0-9a-fA-F]{4})\Z')
_DIGITS = frozenset('0123456789')
# Not counted in that distance: anything masking can change or a layout pads.
_TAX_UNCOUNTED = re.compile(r'\[REDACTED:[a-z0-9_]+(?::[0-9a-f]{6})?\]|\[card \*{4}[0-9]{4}\]|\[redacted\]|%(?:25)*2[0dD]|'
                            r'["\\0-9 \t\u00a0\u2010-\u2015\u2212+-]+')
# A number named as something else directly in front is that, not a tax ID: nine
# digits in a row even near a tax label, a dashed 3-2-4 only without one. The
# name starts a word or a camel-case part ('Klein' does not end in 'EIN').
_TAX_NAMED = (r"(?:(?:^|[^A-Za-z]|\\[nrt])(?i:{0})|[a-z](?:{1}))(?i:(?:[ \t_-]{{0,3}}identification)?"
              r"(?:[ \t_-]{{0,3}}(?:id|numbers?|num|nbr|no|#)){2}(?:[ \t]{{1,3}}(?:is|was))?)[^A-Za-z0-9\x03]{{0,8}}\Z")


def _tax_named(names, number_word):
    camel = '|'.join(name[0].upper() + name[1:] + '|' + name.upper() for name in names.split('|') if name.isalpha())
    return _TAX_NAMED.format(names, camel, number_word)


_TAX_NAMES = r'account|acct|case|confirmation|fax|invoice|isbn(?:[ -]?1[03])?|licen[sc]e|order|phone|policy|ref|reference|routing|rtn|serial|ticket|tracking'
# These also stand before a person's own number ('please check', 'customer'),
# so for a dashed one they need a number word. 'tel' is left out there: a chat
# app links any dashed number as 'tel:'.
_TAX_WEAK_NAMES = 'aba|check|cheque|customer|cusip|duns|ein|employer|member|zip'
_TAX_OTHER_DASHED = re.compile(_tax_named(_TAX_NAMES, '?') + '|' + _tax_named(_TAX_WEAK_NAMES, ''))
# After a state nine digits are a ZIP+4 (Idaho is left out: 'ID' also ends labels).
_TAX_OTHER = re.compile(
    _tax_named(_TAX_NAMES + '|' + _TAX_WEAK_NAMES + '|tel', '?') +
    r'|(?:^|[^A-Za-z])(?:A[KLRZ]|C[AOT]|D[CE]|FL|GA|HI|I[ALN]|K[SY]|LA|M[ADEINOST]|N[CDEHJMVY]|O[HKR]|P[AR]|RI|'
    r'S[CD]|T[NX]|UT|V[AT]|W[AIVY])[ ,.]{1,4}\Z')


# Maintenance scan prefilters: a case-insensitive superset of every rule's
# anchor, applied after removing all backslashes. JSON can escape any byte: an
# escaped tab leaves 't' and a \uXXXX unit leaves 'u00XX'. Only units for
# characters an anchor can contain are kept (tab and printable ASCII except
# '&', '<', '>' and '?', which Go escapes routinely and no anchor uses). An sk-
# key's left boundary may be an escape letter or unit. Python confirms each row.
# Intelligence V2 and PDW approval credentials keep no boundary here: an escape
# letter can stand before one, and their bodies hold no character JSON escapes.
_PREFILTER_DISTINCT = r"(irt|igt|isql|iaptc?)_[a-z0-9_-]{43}|pdwa[tc]_[a-z2-7]{16}_[0-9a-f]{64}"
_PREFILTER_HEAD = (r"pdw_|u00(0[9a-d]|2[0-57-9a-f]|3[0-9abd]|[4-7][0-9a-f]|a0)|xox[abcdepr]|gh[pousr]_|github_pat_|sk_cdn_|apx_[a-z0-9_-]{20}|"
                   r"(^|[^a-z0-9_-]|[ntrbf]|u00[0-9a-f]{2})sk-[a-z0-9_-]{20}|private key|bearer|"
                   r"(akia|asia)[a-z0-9]{16}|" + _PREFILTER_DISTINCT + r"|")
# Share links by host; dashed tax IDs by shape; every other tax ID by its
# label. Boundaries only drop hits inside words and encoded runs: an escape
# letter or unit may stand on either side once backslashes are gone.
_PREFILTER_GAP = r"([^a-z]|[nrt]|u00a0){0,12}"
_PREFILTER_CONVERSATION = (
    r"share\.1password\.com|[0-9]{3}-[0-9]{2}-[0-9]{4}|"
    r"(^|[^a-z]|[ntrbf]|(u[0-9a-f]{2}|\u0025)[0-9a-f]{2})(ssns?|t?itins?|tins?|w-?9|tax" + _PREFILTER_GAP + r"id(entification)?)"
    r"([^a-z]|[ntrbf]|u[0-9a-f]{4}|$)|"
    r"ssns?[]['\":=_ \t]|social" + _PREFILTER_GAP + r"security|tax" + _PREFILTER_GAP + r"payer")
# For a count of those two kinds alone; a unit may hide a dash or a letter.
CONVERSATION_SQL_PREFILTER = r"u00(0[9a-d]|2[0-57-9a-f]|3[0-9abd]|[4-7][0-9a-f]|a0)|" + _PREFILTER_CONVERSATION
SQL_PREFILTER = (
    _PREFILTER_HEAD + _PREFILTER_CONVERSATION + "|" + r"://[^[:space:]/]*@|" + _LABEL + r"""[[:space:]"'t]*[:=]|""" +
    _PROSE_LABEL_PATTERN +
    r"""(?:[]),"'`]+|(?:[^[:alnum:]_.:=/(!?;[:space:]-]|t)[^[:space:]]*)?"""
    r"""(?:[ \t\f\v]+[^[:space:]]+){0,6}(?:[][ \t\f\v"'`(,)[]+|t)[a-z0-9_-]{24}"""
)
_PRE_U00 = re.compile(r'(?i)u00(?:0[9a-d]|2[0-57-9a-f]|3[0-9abd]|[4-7][0-9a-f]|a0)')
_PRE_XOX = re.compile(r'(?i)xox[abcdepr]')
_PRE_GH = re.compile(r'(?i)gh[pousr]_')
_PRE_APX = re.compile(r'(?i)apx_[a-z0-9_-]{20}')
_PRE_SK = re.compile(r'(?i)(?:^|[^a-z0-9_-]|[ntrbf]|u00[0-9a-f]{2})sk-[a-z0-9_-]{20}')
_PRE_AWS = re.compile(r'(?i)(?:akia|asia)[a-z0-9]{16}')
_PRE_DISTINCT = re.compile(r'(?i)' + _PREFILTER_DISTINCT)
_PRE_TAX_LABEL = re.compile(
    r"(?i)(?:^|[^a-z]|[ntrbf]|(?:u[0-9a-f]{2}|%)[0-9a-f]{2})(?:ssns?|t?itins?|tins?|w-?9|tax(?:[^a-z]|[nrt]|u00a0){0,12}id(?:entification)?)"
    r"(?:[^a-z]|[ntrbf]|u[0-9a-f]{4}|$)|ssns?[]['\":=_ \t]|social(?:[^a-z]|[nrt]|u00a0){0,12}security|tax(?:[^a-z]|[nrt]|u00a0){0,12}payer")
_PRE_UNIT = re.compile(r'u00([0-9a-fA-F]{2})')
# Every tax ID shape once backslashes are gone: a tab is 't' then, a line break
# 'n' or 'r', and a \uXXXX unit 'uXXXX', a digit or a separator. A unit may end
# right before it. The first digit is matched before what stands in front of it
# is checked, so the search skips from digit to digit; the last digit of '%A0'
# or 'u00a0' is no start.
_PRE_DIGIT = r'(?:[0-9]|u003[0-9])'
# As long as the rule's longest gap: the hex digits of an escape can look like
# the start of a number, so an unbounded gap would be read once from each.
_PRE_PERCENT = r'(?:%|u0025)(?:25)*+'
_PRE_GAP = (r'(?:[ \t\r\n\u00a0\u2010-\u2015\u2212+-]|[nrt]|' + _PRE_PERCENT + '(?:[cC]2' + _PRE_PERCENT +
            '[aA]0|[0-9a-fA-F]{2})|u(?!003[0-9])[0-9a-fA-F]{4}){1,' + str(_TAX_FAR_MAX) + '}+')
_PRE_CUT = re.compile(r'\\+(?=[0-9])')
_PRE_NINE = re.compile(
    r'(?s)[0-9u](?:(?<=[0-9])(?:(?<![0-9].)(?<![0-9%][ac-eAC-E].)|(?<=u[0-9a-fA-F]{4}.)|(?<=[%5][0-9a-fA-F]{2}.))|(?<=u)003[0-9])(?:' +
    _PRE_DIGIT + '{8}|' + _PRE_DIGIT + '{2}' + _PRE_GAP + _PRE_DIGIT + '{2}' + _PRE_GAP + _PRE_DIGIT + '{4}|(?:' +
    _PRE_GAP + _PRE_DIGIT + '){8})(?![0-9])')
_PRE_URL = re.compile(r'://[^\s/]*@')
_PRE_LABEL_KV = re.compile(r'(?i)' + _LABEL + r"""[\s"'t]*[:=]""")
_PRE_PROSE = re.compile(
    '(?i)' + _PROSE_LABEL_PATTERN +
    r"""(?:[,)\]"\'`]+|(?:[^a-z0-9_.:=/(!?;\s-]|t)\S*)?"""
    r"""(?:[ \t\f\v\u00a0]+\S+){0,6}(?:[ \t\f\v\u00a0"'`(\[,)\]]+|t)[a-z0-9_-]{24}"""
)


def _might_hold_conversation_kind(s, lower):
    return bool('share.1password.com' in lower or '-' in s and _TAX_DASHED.search(s) or
                any(label in lower for label in _TAX_LABEL_QUICK) and _PRE_TAX_LABEL.search(s))


def might_contain_conversation_kind(value: str) -> bool:
    """Cheap superset gate for ``CONVERSATION_KINDS`` alone.

    A tax ID also needs nine digits in one of its shapes, which few texts that
    name one hold, so a count skips the masker on most candidate rows.
    """
    s = value.replace('\\', '')
    lower = s.lower()
    units = 'u00' in lower and bool(_PRE_U00.search(s))
    if not (units or _might_hold_conversation_kind(s, lower)):
        return False
    # An escape can hide the backslash or 'u' of another: leave those to the masker.
    if 'share.1password.com' in lower or 'u005c' in lower or 'u0075' in lower:
        return True
    if '\\' in value:
        # A backslash right before a digit still ends the number in front of it.
        s = _PRE_CUT.sub('\x00', value).replace('\\', '')
    if _PRE_NINE.search(s):
        return True
    if not units:
        return False
    s = _PRE_UNIT.sub(lambda m: chr(int(m[1], 16)), s)
    return 'share.1password.com' in s.lower() or bool(_PRE_NINE.search(s))


def might_contain_credential(value: str, *, conversation: bool = True) -> bool:
    s = value.replace('\\', '')
    lower = s.lower()
    if conversation and _might_hold_conversation_kind(s, lower):
        return True
    if ('pdw_' in lower or 'github_pat_' in lower or 'sk_cdn_' in lower or
            'private key' in lower or 'bearer' in lower):
        return True
    if 'u00' in lower and _PRE_U00.search(s):
        return True
    if 'xox' in lower and _PRE_XOX.search(s):
        return True
    if 'gh' in lower and _PRE_GH.search(s):
        return True
    if 'apx_' in lower and _PRE_APX.search(s):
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
    if kind == TAX_ID_KIND:
        return TAX_ID_MARKER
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


def _masked_stub(value, start, end):
    """A kept public prefix: an approval stub, or a share link up to its '#'."""
    return (_masked_approval_stub(value, start, end) or value.startswith(_SHARE_MARKED, end) or
            bool(_SHARE_STUB.fullmatch(value, start, end)))


def _share_link_edits(value):
    candidates = []
    if '1password' in value.lower():
        for m in _SHARE.finditer(value):
            secret = m[2]
            # Fewer characters than this are a cut copy's harmless start; words
            # ('your-secret-here') are placeholders. A real secret mixes cases.
            classes = sum(any(low <= c <= high for c in secret) for low, high in (('a', 'z'), ('A', 'Z'), ('0', '9')))
            if len(secret) >= _SHARE_MIN and classes > 1 and not _placeholder(secret):
                candidates.append((m.start(2), m.end(2), SHARE_LINK_KIND))
    return candidates


def _tax_id_digits(digits):
    """A number the agencies issue: an SSN, or an ITIN (9xx, limited groups)."""
    area, group, serial = int(digits[:3]), int(digits[3:5]), int(digits[5:])
    if area in (0, 666) or group == 0 or serial == 0 or len(set(digits)) == 1 or digits.startswith(_TAX_EXAMPLES):
        return False
    return area < 900 or 50 <= group <= 65 or 70 <= group <= 88 or 90 <= group <= 92 or 94 <= group <= 99


def _blank_unit(match):
    size = len(match[0])
    if match['gap'] or match['line']:
        return ('\x01' if match['gap'] else '\n') + '\x02' * (size - 1)
    return '\x03' * size


def _tax_id_candidates(value):
    """(start, end, shape) for every number that could be issued.

    Shapes: ``run`` (nine digits), ``dashed`` (3-2-4 with single dashes),
    ``spaced`` (any other separators, or digit by digit; a longer row of single
    digits is a table) and ``far`` (3-2-4 with a longer gap or a line break).
    """
    text = _TAX_UNIT.sub(_blank_unit, value) if '%' in value or '\\' in value else value
    for m in _TAX_NUMBER.finditer(text):
        digits = _TAX_NOT_DIGIT.sub('', m[0])
        if len(digits) == 9 and _tax_id_digits(digits):
            yield (m.start(), m.end(),
                   'run' if m[1] else 'dashed' if m[2] and _TAX_DASHED.fullmatch(m[2]) else
                   'spaced' if m[3] or _TAX_CLOSE.fullmatch(m[2]) else 'far')


def _letter(char):
    return char != '' and ('a' <= char <= 'z' or 'A' <= char <= 'Z')


def _tax_labels(value):
    """(start, end, names a personal number) for each label standing as a word."""
    lower = value.lower()
    if not any(label in lower for label in _TAX_LABEL_QUICK):
        return []
    labels = []
    for m in _TAX_LABEL.finditer(value):
        start, end = m.span()
        after = value[end:end + 1]
        if after and (_letter(after) or m[0][-1] == '9' and '0' <= after <= '9'):
            continue
        if start and _letter(value[start - 1]):
            escaped = (value[start - 1] in 'nrtbf' and value[start - 2:start - 1] == '\\' or
                       _TAX_ENCODED_END.search(value[max(0, start - 6):start]))
            camel = 'a' <= value[start - 1] <= 'z' and 'A' <= m[0][0] <= 'Z' and after and after in '[]\'":=_ \t'
            if not escaped and not (camel and m[0].lower() in ('ssn', 'ssns')):
                continue
        # The scans' prefilter reads text without backslashes: a word split
        # only by one ('path\\ITIN') is one word here too.
        elif value[start - 1:start] == '\\' and _letter(value[max(0, start - 9):start].rstrip('\\')[-1:]):
            continue
        if after == '\\' and _letter(joined := value[end:end + 9].lstrip('\\')[:1]) and joined not in 'nrtbfu':
            continue
        if value.endswith('[REDACTED:us_', 0, start):
            continue
        labels.append((start, end, m['strong'] is not None))
    return labels


def _tax_id_edges(value, start, end, shape, labelled, attached, masked_next):
    """The number stands alone: not a slice of a longer ID, path or URL.

    ``attached`` is whether a label touches it in front (one character may join
    them) and behind; ``masked_next`` is where the next masked number starts.
    """
    before = value[max(0, start - 6):start]
    if before and not attached[0]:
        char = before[-1]
        if unit := _TAX_ENCODED_END.search(before):
            # %2D and %2F are the dash and slash they encode.
            if unit[0][0] == '%' and (not labelled or unit[0][1:].lower() in ('2d', '2f')):
                return False
        elif (char in _WORD and not (char in 'nrtbf' and before[-2:-1] == '\\') or char in '/%.-+' or
                char == '=' and not labelled or shape == 'run' and char in '#$*'):
            return False
    char, following = value[end:end + 1], value[end + 1:end + 2]
    if not char:
        return True
    if char in _WORD:
        return attached[1]
    if char == '%':
        return labelled and value[end + 1:end + 3].lower() not in ('2d', '2f')
    return not (char in '-./+=~@' and following and following in _WORD and end + 1 != masked_next)


def _tax_near(value, masked, numbers, labels, reaches):
    """{number: (label touches its front, its end)} for the numbers a label reaches.

    The distance counts characters a reader would: digits, separators, quotes,
    markers, the numbers and the spans being masked are zero, so masking one value
    never moves another into or out of reach and a second pass decides as the first.
    """
    points = sorted({p for a, b, _ in numbers for p in (a, b)} | {p for a, b, _ in labels for p in (a, b)} |
                    {p for span in masked for p in span})
    inside = {**dict(masked), **{a: b for a, b, _ in numbers}}
    counted, total, previous = {}, 0, points[0]
    for point in points:
        if inside.get(previous) != point:
            total += len(_TAX_UNCOUNTED.sub('', value[previous:point]))
        counted[point] = total
        previous = point
    starts = [a for a, _, _ in labels]
    near = {}
    for (start, end, shape), reach in zip(numbers, reaches):
        split = bisect.bisect_left(starts, start)
        found = front = behind = False
        for index in range(split - 1, -1, -1):
            _, b, strong = labels[index]
            if counted[start] - counted[b] > reach:
                break
            front = front or b >= start - 1
            if strong or shape in _TAX_ANY_LABEL:
                found = True
                break
        for a, _, strong in labels[split:]:
            if counted[a] - counted[end] > reach:
                break
            behind = behind or a == end
            if strong or shape in _TAX_ANY_LABEL:
                found = True
                break
        if found:
            near[start, end] = front, behind
    return near


def _tax_id_spans(value, masked, whole=None):
    """Spans of US personal tax IDs in ``value``.

    ``masked`` are the spans other rules mask. ``whole`` (JSON text) limits the
    numbers to fields holding nothing else, {span: quoted}, with labels
    anywhere around them: ``{"label": "SSN", "text": "<digits>"}``.
    """
    # What another rule masks is gone on the next pass, so it is not read here.
    if masked:
        value = _cr._apply_edits(value, [(a, b, '\x03' * (b - a)) for a, b in sorted(masked)])
    labels = _tax_labels(value)
    if not labels and (whole is not None or '-' not in value or not _TAX_DASHED.search(value)):
        return []
    numbers = [n for n in _tax_id_candidates(value) if whole is None or n[:2] in whole]
    if not numbers:
        return []
    reaches = [_TAX_REACH[shape] if whole is None else
               _TAX_FIELD_REACH if whole[start, end] else _TAX_NUMERIC_FIELD_REACH for start, end, shape in numbers]
    near = _tax_near(value, masked, numbers, labels, reaches) if labels else {}
    spans = []
    masked_next = -1
    for start, end, shape in reversed(numbers):
        named = value[max(0, start - 64):start]
        labelled = (start, end) in near and not (shape == 'run' and _TAX_OTHER.search(named))
        if whole is not None:
            accepted = labelled
        else:
            accepted = ((labelled or shape == 'dashed' and not _TAX_OTHER_DASHED.search(named)) and
                        _tax_id_edges(value, start, end, shape, labelled, near.get((start, end), (False, False)),
                                      masked_next))
        if accepted:
            spans.append((start, end))
            masked_next = start
    return spans[::-1]


def _text_tax_id_edits(value, masked):
    # Escaped digits and separators are decoded first, and offsets mapped back.
    decoded, bounds = _cr._decode_escapes(value)
    if bounds:
        inside = [(bisect.bisect_left(bounds, a), bisect.bisect_left(bounds, b)) for a, b in masked]
    else:
        inside, bounds = masked, range(len(value) + 1)
    return [(bounds[a], bounds[b], TAX_ID_MARKER) for a, b in _tax_id_spans(decoded, inside)]


def _mixed_case_and_digit(value):
    return (any('a' <= c <= 'z' for c in value) and any('A' <= c <= 'Z' for c in value) and
            any('0' <= c <= '9' for c in value))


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


def _text_edits(value, conversation=True):
    candidates = []
    lower = value.lower()
    if 'private key-----' in lower:
        for head in _PEM_HEAD.finditer(value):
            foot = _PEM_FOOT.search(value, head.end())
            end = foot.start() if foot else _PEM_TAIL.match(value, head.end()).end()
            body = value[head.end():end]
            if len(_BASE64_CHAR.findall(body)) >= 64:
                candidates.append((head.end(), end, 'private_key'))
    if conversation:
        candidates.extend(_share_link_edits(value))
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
    if 'apx_' in value:
        for m in _APX.finditer(value):
            if _encoded_start(value, m.start()) and _mixed_case_and_digit(m[0][4:]) and not _placeholder(m[0]):
                candidates.append((m.start(), m.end(), 'apx_key'))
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
            if _boundary(value, m.start()) and _secret_value(m[1]) and not _masked_stub(value, m.start(1), m.end(1)):
                candidates.append((m.start(1), m.end(1), 'bearer_token'))
    if 'key' in lower or 'pass' in lower or 'secret' in lower or 'token' in lower:
        for m in _LABELLED.finditer(value):
            start = m.start(1)
            while start > max(0, m.start(1) - _IDENTIFIER_WALK) and value[start - 1] in _IDENTIFIER:
                start -= 1
            label, secret = value[start:m.end(1)], m[2]
            # A label ending a path component (/etc/passwd:) names a file.
            if (_not_secret_label(label) or not _secret_value(secret) or start > 0 and value[start - 1] == '/' or
                    m.end() < len(value) and value[m.end()] == '(' or _masked_stub(value, m.start(2), m.end(2))):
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
    if conversation:
        accepted.extend(_text_tax_id_edits(value, [(a, b) for a, b, _ in accepted]))
    return sorted(accepted)


def credential_edits(value: str, *, conversation: bool = True):
    """(start, end, replacement) spans; JSON lexemes outside them are untouched.

    ``conversation=False`` leaves out the two kinds that belong to AI
    conversations only (tax IDs and 1Password share links).
    """
    tokens = _cr._json_tokens(value)
    if tokens is None:
        return _text_edits(value, conversation)
    edits = []
    numbers = {}
    for index, token in enumerate(tokens):
        raw = token[0]
        if not raw.startswith('"'):
            if conversation and len(raw) == 9 and raw.isdigit():
                numbers[token.span()] = False
            continue
        decoded = json.loads(raw)
        inner = credential_edits(decoded, conversation=conversation)
        key = None
        if index >= 2 and tokens[index - 1][0] == ':' and tokens[index - 2][0].startswith('"'):
            key = json.loads(tokens[index - 2][0])
        if inner and key and _TAX_DASHED.fullmatch(decoded) and _TAX_OTHER_DASHED.search(key[-64:]):
            inner = []  # its key names it; a tax label beside the field still counts below
        if not inner and key is not None:
            if (len(key) <= _IDENTIFIER_WALK and _LABEL_KEY.fullmatch(key) and not _not_secret_label(key) and
                    not any(c in _WS for c in decoded) and _secret_value(decoded)):
                inner = [(0, len(decoded), marker('password' if 'pass' in key.lower() else 'secret', decoded))]
        if inner:
            bounds = _cr._json_string_bounds(raw)
            edits.extend((token.start() + bounds[a], token.start() + bounds[b],
                          json.dumps(replacement, ensure_ascii=True)[1:-1])
                         for a, b, replacement in inner)
        elif conversation and len(raw) <= _TAX_FIELD_MAX and raw[1:2] in _DIGITS and raw[-2:-1] in _DIGITS:
            numbers[token.start() + 1, token.end() - 1] = True
    if numbers:
        # A field holding nothing but the number is named by its key, or by
        # the text of the fields beside it.
        found = _tax_id_spans(value, [(a, b) for a, b, _ in edits], numbers)
        if found:
            edits.extend((a, b, TAX_ID_MARKER if numbers[a, b] else json.dumps(TAX_ID_MARKER)) for a, b in found)
            edits.sort()
    return edits


def credential_count(value: str, *, conversation: bool = True) -> int:
    return len(credential_edits(value, conversation=conversation))


def credential_kinds(value: str) -> Counter:
    return Counter(_MARKER_KIND.search(replacement)[1] for _, _, replacement in credential_edits(value))


def redact_credentials(value: str, *, conversation: bool = True) -> str:
    return _cr._apply_edits(value, credential_edits(value, conversation=conversation))
