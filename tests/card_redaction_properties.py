"""Independent fixed-seed corpus generator, mirrored in Go, configured by JSON."""
import base64
import binascii
import json
import re
from pathlib import Path


_LUHN_DOUBLE = (0, 2, 4, 6, 8, 1, 3, 5, 7, 9)
_DIGITS_RE = re.compile(r'[0-9]+')
_VALID_SEPS = frozenset(
    a + b + c for a in (' ', '-') for b in ('', ' ', '-') for c in ('', ' ', '-')
)


def checksum_valid(value):
    total = 0
    double = False
    for ch in reversed(value):
        d = ord(ch) - 48
        total += _LUHN_DOUBLE[d] if double else d
        double = not double
    return total % 10 == 0


def render_groups(number,grouping,variant):
    separators = {'plain':[''], 'space':[' '], 'dash':['-'], 'double':['  '], 'triple':['   '],
                  'mixed':['-',' '], 'mixed_runs':[' -','- ',' - ']}
    result='';pos=0
    for i,n in enumerate(grouping):
        if i:
            options=separators[variant]
            result+=options[(i-1)%len(options)]
        result+=number[pos:pos+n];pos+=n
    return result


def canonical_url_token(value):
    """Independent stdlib proof for the fieldless URL-safe insertion context."""
    if not re.fullmatch(r'[A-Za-z0-9_-]+',value):return False
    try:
        decoded=base64.b64decode(value+'='*(-len(value)%4),altchars=b'-_',validate=True)
        return base64.urlsafe_b64encode(decoded).decode().rstrip('=')==value
    except (ValueError,binascii.Error):return False


def unambiguous_insertion(context, pan, following, layouts, *, _layout_sets=None):
    """Independent exhaustive checksum oracle for known insertion ground truth.

    Prefix numbers can accidentally form a SECOND valid PAN with inserted
    digits. Such inherently ambiguous cases have explicit conservative fixtures;
    exact-preservation properties construct one valid reading, without consulting
    the redactor or filtering the safe prose through it.
    """
    if _layout_sets is None:
        layout_tuples = frozenset(tuple(g) for g in layouts)
        layout_prefixes = frozenset(g[:k] for g in layout_tuples for k in range(1, len(g) + 1))
    else:
        layout_tuples, layout_prefixes = _layout_sets
    value = context + pan + following
    expected_start = len(context)
    expected_end = expected_start + len(pan)
    atoms = [(*m.span(), m[0]) for m in _DIGITS_RE.finditer(value)]
    n_atoms = len(atoms)
    found_expected = False
    valid_seps = _VALID_SEPS
    for i in range(n_atoms):
        start_i, end_i, tok_i = atoms[i]
        groups = (end_i - start_i,)
        if groups not in layout_prefixes:
            continue
        if groups in layout_tuples:
            if checksum_valid(tok_i):
                if start_i == expected_start and end_i == expected_end and not found_expected:
                    found_expected = True
                else:
                    return False
            continue
        digits = tok_i
        prev_end = end_i
        for j in range(i + 1, n_atoms):
            start_j, end_j, tok_j = atoms[j]
            if start_j - prev_end > 3 or value[prev_end:start_j] not in valid_seps:
                break
            groups += (end_j - start_j,)
            if groups not in layout_prefixes:
                break
            digits += tok_j
            prev_end = end_j
            if groups in layout_tuples and checksum_valid(digits):
                if start_i == expected_start and end_j == expected_end and not found_expected:
                    found_expected = True
                else:
                    return False
    return found_expected


def encoded_document(pan, replacement, depth, mixed, encoded_slash):
    encoded = ''.join('\\u%04x'%ord(c) if c.isdigit() and (not mixed or i%2==0) else c
                      for i,c in enumerate(pan))
    value = '{ "text":"'+encoded+' CVV2: 987", "keep":1e400, "dup":1,"dup":2, "u":"\\u00e9" }'
    expected = value.replace(encoded,replacement).replace(' CVV2: 987',' CVV2: [redacted]') if replacement else value
    if encoded_slash:
        value=value.replace('\\',r'\u005c');expected=expected.replace('\\',r'\u005c')
    for _ in range(depth-1):
        value=json.dumps({'payload':value},separators=(',',':'))
        expected=json.dumps({'payload':expected},separators=(',',':'))
        if encoded_slash:
            value=value.replace('\\\\',r'\u005c');expected=expected.replace('\\\\',r'\u005c')
    return value,expected


def property_cases():
    config = json.loads((Path(__file__).parent/'fixtures/card_redaction_cases.json').read_text())['property']
    state = config['seed']
    def rand(n):
        nonlocal state
        state = (1664525*state + 1013904223) & 0xffffffff
        return state % n
    def digits(n):
        return ''.join(str(rand(10)) for _ in range(n))
    def valid_number(n):
        prefix = ('4' if n in (13,16,19) else '6') + digits(n-2)
        return next(prefix+str(i) for i in range(10) if checksum_valid(prefix+str(i)))
    formats = [(g,s) for g in config['groupings'] for s in (['plain'] if len(g)==1 else config['separator_variants'])]
    layout_tuples = frozenset(tuple(g) for g in config['groupings'])
    layout_sets = (layout_tuples, frozenset(g[:k] for g in layout_tuples for k in range(1, len(g) + 1)))
    for i in range(config['iterations']):
        area = str(200+rand(700)); exchange=str(200+rand(700)); line=digits(4)
        phone = area+'-'+exchange+'-'+line
        phone2 = '(202) '+str(200+rand(700))+'-'+digits(4)
        date = f'{1000+rand(2000):04}-{1+rand(12):02}-{1+rand(28):02}'
        time = f'{rand(24):02}:{rand(60):02}:{rand(60):02}'
        uuid = '-'.join(''.join('0123456789abcdef'[rand(16)] for _ in range(n)) for n in (8,4,4,4,12))
        valid_order = valid_number(16)
        order = valid_order[:-1] + str((int(valid_order[-1])+1)%10)
        # Layout-free joining would corrupt these independent identifiers.
        # Exercise both valid and invalid aggregate checksums, never filtering
        # preservation cases through the production redactor.
        quantity=next(str(n) for n in range(10,100) if checksum_valid(order+str(n)))
        aggregate=valid_number(18)
        aggregate_bad=aggregate[:-1]+str((int(aggregate[-1])+1)%10)
        non_layout_groups = [6,6,6] if i%3==0 else [4,4,4,5+i%3]
        non_layout=render_groups(valid_number(sum(non_layout_groups)), non_layout_groups, config['separator_variants'][i%6])
        tokens = [phone, '+1-'+phone, phone2, date+'T'+time+'Z', date.replace('-','/'), time,
                  uuid, order, '9'*(40+rand(40)), digits(3)+'.'+digits(2),
                  order+' '+quantity, ' '.join((aggregate[:12],aggregate[12:16],aggregate[16:])),
                  ' '.join((aggregate_bad[:12],aggregate_bad[12:16],aggregate_bad[16:])), 'id='+non_layout+';']
        # Fisher-Yates uses the same unsigned LCG in both language tests.
        for j in range(len(tokens)-1,0,-1):
            k=rand(j+1);tokens[j],tokens[k]=tokens[k],tokens[j]
        joiner = [' ','; ','\n',' | ','\t'][rand(5)]
        safe = joiner.join(tokens)
        yield f'preserve-{i}', safe, safe
        grouping, variant = formats[i%len(formats)]
        context = config['preceding_contexts'][(i//len(formats))%len(config['preceding_contexts'])]
        # A checksum-valid four-digit line plus a 13-digit PAN is invariably
        # another valid 17-digit layout. Construct unambiguous phone context
        # independently; the unfiltered safe prose above keeps the original.
        context_line = line
        while checksum_valid(context_line) or checksum_valid(context_line+'0'):
            context_line = context_line[:-1]+str((int(context_line[-1])+1)%10)
        context_phone = area+'-'+exchange+'-'+context_line
        context = {'$four_digits ': context_line+' ', '$phone ': context_phone+' ', '$phone_prefix ': area+' '+exchange+' ',
                   '$date ': date+' ', '$order ': order+' '}.get(context, context)
        following = config['following_contexts'][(i//(len(formats)*len(config['preceding_contexts'])))%len(config['following_contexts'])]
        for attempt in range(1000):
            number=valid_number(sum(grouping))
            pan=render_groups(number,grouping,variant)
            if unambiguous_insertion(context,pan,following['input'],config['groupings'],_layout_sets=layout_sets):
                break
        else:
            raise AssertionError(f'could not construct unambiguous synthetic PAN at {i}, layout {grouping}, variant {variant}')
        replacement='[card ****'+number[-4:]+']'
        at=rand(len(tokens)+1)
        prefix=joiner.join(tokens[:at])+' | '+context
        suffix=' | '+joiner.join(tokens[at:])
        value=prefix+pan+following['input']+suffix
        # Keep the original input. Only an independent canonical codec round
        # trip can justify excluding a complete fieldless encoded token.
        expected=value if following['input']=='-end' and canonical_url_token(pan+'-end') else prefix+replacement+following['expected']+suffix
        yield f'insert-{i}', value, expected
    tokens = config['permutation_tokens']
    for i,a in enumerate(tokens):
        for j,b in enumerate(tokens):
            for k,c in enumerate(tokens):
                if len({i,j,k})!=3:
                    continue
                for n,joiner in enumerate(config['permutation_joiners']):
                    value=joiner.join((a,b,c))
                    yield f'permutation-preserve-{i}-{j}-{k}-{n}', value, value
                    yield f'permutation-insert-{i}-{j}-{k}-{n}', '4111111111111111 | '+value, '[card ****1111] | '+value
    for i in range(config['encoding_iterations']):
        grouping,variant=formats[i%len(formats)]
        for attempt in range(1000):
            number=valid_number(sum(grouping));pan=render_groups(number,grouping,variant)
            if unambiguous_insertion('',pan,' CVV2: 987',config['groupings'],_layout_sets=layout_sets):
                break
        else:
            raise AssertionError('could not construct unambiguous encoded PAN')
        options=(1+i%3, bool((i//6)%2), bool((i//3)%2))
        value,expected=encoded_document(pan,'[card ****'+number[-4:]+']',*options)
        yield f'encoded-insert-{i}',value,expected
        value,expected=encoded_document('4111111111111112',None,*options)
        yield f'encoded-preserve-{i}',value,expected
