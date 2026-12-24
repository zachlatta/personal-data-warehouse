"""Cheap, deliberately permissive candidate discovery; never a Luhn or credential decision."""
from concurrent.futures import ProcessPoolExecutor
import json
import multiprocessing
import os
import re
import threading

from personal_data_warehouse.card_redaction import CARD_POLICY, card_count, redact_row
from personal_data_warehouse.credential_redaction import (CONVERSATION_SQL_PREFILTER, SQL_PREFILTER, credential_count,
                                                          might_contain_credential)
from personal_data_warehouse.tax_id_copies import SQL_PREFILTER as TAX_ID_COPY_PREFILTER

DEFAULT_MAX_WORKERS = 4
UNICODE_UNIT = r'u[0-9a-fA-F]{4}'
UNIT_DIGITS = '0000'
MIN_CARD_DIGITS = min(n for issuer in CARD_POLICY['issuers'] for n in issuer['lengths'])
DIGIT_WINDOW = r'[0-9]([ -]{0,3}[0-9]){'+str(MIN_CARD_DIGITS-1)+'}'
_UNIT = re.compile(UNICODE_UNIT)
_WINDOW = re.compile(DIGIT_WINDOW)


def sql_prefilter(expression, *, scope='all'):
    """Parallel-safe SQL expression, requiring no installed function or DDL.

    Remove backslashes (replace(), about twice as fast as translate() here);
    replace each possible Unicode unit by FOUR digits.
    A bare 'u' can introduce ordinary prose digits, so one sentinel would lose
    up to four literal PAN digits. Four preserves BOTH possible readings: at
    most four literal digits or one decoded character. No possible PAN digit
    is lost; escape syntax introduces only extra digits, including when the
    backslashes or the escape's own 'u' are encoded at further JSON levels.
    Every remaining PAN separator is at most three spaces/dashes. Thus a PAN
    implies 13 digits within 49 normalized characters at any escaping depth.
    This is an upper bound, not an escape decoder or a card decision.
    False positives are always confirmed in Python.
    The expression is supplied by code, never by CLI input.
    """
    if scope == 'conversation':
        # The two kinds masked in AI conversations only.
        return (f"(replace(COALESCE(({expression})::text, ''), chr(92), '') ~* "
                f"'{_sql_literal(CONVERSATION_SQL_PREFILTER)}')")
    if scope == 'credentials':
        # Credential literals survive backslash removal; Unicode escapes leave
        # 'u00'. Python confirmation makes the final decision.
        return (f"(replace(COALESCE(({expression})::text, ''), chr(92), '') ~* "
                f"'{_sql_literal(SQL_PREFILTER)}')")
    if scope == 'tax-id':
        # Nine digits with any separators; the value itself stays out of SQL.
        return (f"(replace(COALESCE(({expression})::text, ''), chr(92), '') ~* "
                f"'{_sql_literal(TAX_ID_COPY_PREFILTER)}')")
    # Credential literals survive the unit rewrite (no rule needs a 'u'+hex
    # run), and rewritten units already match the four-digit sentinel.
    return (f"(regexp_replace(replace(COALESCE(({expression})::text, ''), chr(92), ''), "
            f"'{UNICODE_UNIT}', '{UNIT_DIGITS}', 'g') ~* '({DIGIT_WINDOW}|{UNIT_DIGITS}|{_sql_literal(SQL_PREFILTER)})')")


def _sql_literal(pattern):
    return pattern.replace("'", "''")


def might_contain_card(value):
    if 'u00' in value:
        return True
    if '\\' not in value and 'u' not in value:
        return bool(_WINDOW.search(value))
    return bool(_WINDOW.search(_UNIT.sub(UNIT_DIGITS, value.replace('\\', ''))))


def might_contain_sensitive(value):
    return might_contain_credential(value) or might_contain_card(value)


def available_cpus():
    return max(1,len(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else os.cpu_count() or 1)


def default_workers(cap=DEFAULT_MAX_WORKERS):
    return max(1, min(available_cpus(), cap))


def count_row(row):
    total = 0
    for v in row.values():
        if isinstance(v, (dict, list)):
            v = json.dumps(v)
        if not isinstance(v, str):
            continue
        if might_contain_card(v):
            total += card_count(v)
        total += credential_count(v)
    return total


class _CountWithTally:
    """Compute (selected_count, left_alone_count) in one pass and one IPC trip."""
    def __init__(self, selector):
        self.selector = selector

    def __call__(self, row):
        selected = 0
        left_alone = 0
        scope = self.selector.scope
        for v in row.values():
            if isinstance(v, (dict, list)):
                v = json.dumps(v)
            if not isinstance(v, str):
                continue
            creds = credential_count(v)
            cards = card_count(v) if might_contain_card(v) else 0
            if scope == 'credentials':
                sel = creds if (creds and might_contain_credential(v)) else 0
            elif scope == 'tax-id':
                # A copy is often one the general rule masks as well.
                sel = self.selector.count(v)
                left_alone += max(0, cards + creds - sel)
                selected += sel
                continue
            else:
                sel = self.selector.count(v) if cards else 0
            selected += sel
            left_alone += (cards + creds) - sel
        return selected, left_alone


class ConfirmationPool:
    """Bounded in-memory IPC; spawned children never inherit DB connections."""
    def __init__(self, workers, selector=None, *, tally=True):
        """``tally=False`` skips the left-alone statistic: a second, full
        sensitive count of every row. Discovery reports it; a timed maintenance
        window must not pay for it."""
        self.workers = max(1,workers)
        self.selector = selector
        self.tally = tally
        self.left_alone = 0
        self._pool = None
        self._lock = threading.Lock()
        self._inflight = threading.Semaphore(max(1, min(self.workers, 2)))

    def counts(self, rows, *, statistics=None, offload=False):
        if self.tally and self.selector and self.selector.scope != "all":
            pairs = self._map(_CountWithTally(self.selector), rows, offload=offload)
            counts = [selected for selected, _ in pairs]
            left_alone = sum(other for _, other in pairs)
            if left_alone:
                with self._lock: self.left_alone += left_alone
                if statistics is not None: statistics['left_alone'] += left_alone
            return counts
        return self._map(self.selector.count_row if self.selector else count_row, rows, offload=offload)

    def redacted(self, rows):
        return self._map(self.selector.redact_row if self.selector else redact_row,rows)

    def _map(self,function,rows,*,offload=False):
        if self.workers == 1 or len(rows) < 2 or (len(rows) < 64 and not offload):
            return list(map(function,rows))
        with self._lock:
            if self._pool is None:
                # No max_tasks_per_child: a pool that retires its workers can
                # hang (CPython gh-115634), here with the writers stopped.
                self._pool = ProcessPoolExecutor(
                    max_workers=self.workers,
                    mp_context=multiprocessing.get_context('spawn'),
                )
        chunksize = max(1, min(8, (len(rows) + self.workers - 1) // self.workers))
        with self._inflight:
            try:
                return list(self._pool.map(function,rows,chunksize=chunksize))
            except TimeoutError:
                raise
            except Exception:
                raise RuntimeError('candidate confirmation worker failed') from None

    def __enter__(self): return self

    def __exit__(self,exc_type,*args):
        if self._pool is None: return
        if exc_type is not None:
            # Python 3.12 has no public terminate_workers API. An aborted
            # maintenance deadline must not wait for queued confirmations.
            for process in (self._pool._processes or {}).values():
                process.terminate()
            self._pool.shutdown(wait=False,cancel_futures=True)
        else:
            self._pool.shutdown(cancel_futures=True)
