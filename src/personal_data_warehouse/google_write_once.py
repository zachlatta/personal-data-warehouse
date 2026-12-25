"""Send a write to Google once, and find out what became of it when the answer is lost.

A timeout, a closed connection or a 5xx does not say whether Google acted, so repeating
the request can send a second email or make a second event. Two layers used to repeat it:
the ``execute_*_request`` loops, and ``httplib2`` itself, whose ``Http._conn_request``
sends a request again when the server closes the connection without a reply.
:func:`send_once` leaves out both, for its one request only. Reads, labels and archive
keep their own client and their retries.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import http.client
import logging
import ssl
import time
from typing import Any, TypeVar

import google_auth_httplib2
from google.auth.exceptions import TransportError
from googleapiclient.errors import HttpError
from googleapiclient.http import HttpRequest
import httplib2

logger = logging.getLogger(__name__)

T = TypeVar("T")

SEND_ATTEMPTS = 5
#: Waits before each look for a write whose answer was lost: a search index can lag it.
LOOKUP_DELAYS_SECONDS = (0, 2, 5, 10)

_TRANSPORT_ERRORS = (OSError, ssl.SSLError, http.client.HTTPException, httplib2.HttpLib2Error, TransportError)
#: Transport errors that can only happen before a request leaves.
_NEVER_SENT_ERRORS = (ConnectionRefusedError, httplib2.ServerNotFoundError)


class WriteOutcomeUnknown(Exception):
    """Google may or may not have made this write. Never send it again."""


class WriteNotSent(ConnectionError):
    """The request never reached Google, so sending it later is safe."""


class _SingleSendHttp(httplib2.Http):
    """An ``httplib2`` client that puts each request on the wire once."""

    def __init__(self, base: httplib2.Http) -> None:
        super().__init__(
            timeout=base.timeout,
            proxy_info=base.proxy_info,
            ca_certs=base.ca_certs,
            disable_ssl_certificate_validation=base.disable_ssl_certificate_validation,
            tls_maximum_version=base.tls_maximum_version,
            tls_minimum_version=base.tls_minimum_version,
        )
        self.follow_redirects = False
        #: Whether Google may have acted on the last request.
        self.may_have_acted = False

    def _conn_request(self, conn, request_uri, method, body, headers):
        # A kept-alive connection may already be dead at the other end, which is
        # what httplib2 resends for. A new one has no such doubt.
        conn.close()
        conn.connect()
        self.may_have_acted = True
        try:
            conn.request(method, request_uri, body, headers)
            raw = conn.getresponse()
            content = raw.read()
        finally:
            conn.close()
        response = httplib2.Response(raw)
        self.may_have_acted = not _refused(response.status)
        return response, httplib2._decompressContent(response, content, self.limit_kwargs)


class _SingleSendAuthorizedHttp(google_auth_httplib2.AuthorizedHttp):
    """The same credentials over a single-send client.

    A 401 is a refusal, so the refresh and second try it causes stay. The refresh goes
    through the ordinary client: it is not the write, and may be repeated.
    """

    def __init__(self, base: google_auth_httplib2.AuthorizedHttp, single: _SingleSendHttp) -> None:
        super().__init__(base.credentials, http=single)
        self._request = google_auth_httplib2.Request(base.http)


def _refused(status: int) -> bool:
    """A 4xx says Google did not act. 408 is a timeout, which says nothing."""
    return 400 <= status < 500 and status != 408


def _single_send(request: HttpRequest) -> _SingleSendHttp:
    base = request.http
    if isinstance(base, google_auth_httplib2.AuthorizedHttp):
        single = _SingleSendHttp(base.http)
        request.http = _SingleSendAuthorizedHttp(base, single)
    elif isinstance(base, httplib2.Http):
        single = _SingleSendHttp(base)
        request.http = single
    else:
        raise TypeError(f"cannot send once through {type(base).__name__}")
    return single


def send_once(build_request: Callable[[], Any]) -> Any:
    """Execute a write without ever repeating one Google may have acted on.

    What Google certainly did not act on is tried again with a backoff: a 429, and a
    connection that was never made. When the tries run out, the 429 is raised as it is
    and the other as :class:`WriteNotSent`; both are safe for a later worker pass. Every
    other error after the request left raises :class:`WriteOutcomeUnknown`.
    """
    for attempt in range(1, SEND_ATTEMPTS + 1):
        try:
            return _send(build_request())
        except HttpError as exc:
            if exc.resp.status != 429 or attempt == SEND_ATTEMPTS:
                raise
        except WriteNotSent:
            if attempt == SEND_ATTEMPTS:
                raise
        time.sleep(2 ** (attempt - 1))
    raise RuntimeError("unreachable single-send state")


def _send(request: Any) -> Any:
    single = _single_send(request) if isinstance(request, HttpRequest) else None
    try:
        return request.execute()
    except HttpError as exc:
        if _refused(exc.resp.status):
            raise
        raise WriteOutcomeUnknown(f"HTTP {exc.resp.status}") from exc
    except Exception as exc:
        transport = isinstance(exc, _TRANSPORT_ERRORS)
        acted = single.may_have_acted if single else transport and not isinstance(exc, _NEVER_SENT_ERRORS)
        if acted:
            raise WriteOutcomeUnknown(type(exc).__name__) from exc
        if transport:
            raise WriteNotSent(f"could not reach Google: {type(exc).__name__}") from exc
        raise


def send_once_or_find(build_request: Callable[[], Any], find: Callable[[], Mapping[str, Any] | None]) -> dict[str, Any]:
    """:func:`send_once`, and when the answer is lost, what `find` sees Google holds.

    `find` returns the written item in the shape the write answers with, or None. When
    it sees nothing, or cannot look, :class:`WriteOutcomeUnknown` stands.
    """
    try:
        return dict(send_once(build_request) or {})
    except WriteOutcomeUnknown as lost:
        for delay in LOOKUP_DELAYS_SECONDS:
            if delay:
                time.sleep(delay)
            try:
                found = find()
            except Exception as exc:  # noqa: BLE001 - whatever stopped the look, the write is still unknown
                logger.warning("could not look for a write after %s: %s", lost, type(exc).__name__)
                continue
            if found is not None:
                return dict(found)
        raise


def unknown_outcome_error(what: str, exc: WriteOutcomeUnknown, *, sent: bool = False) -> str:
    """What the reviewer reads: whether mail may have gone out, and what to do now."""
    happened = "may have been sent" if sent else "may have applied"
    return (
        f"The {what} {happened}: Google's answer was lost ({exc}) and PDW could not confirm it. "
        "PDW will not try again. Check Google before proposing it again."
    )
