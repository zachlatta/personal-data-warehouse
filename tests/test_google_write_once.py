"""The single-send client, over a real socket, and what it leaves alone."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import socket

from google.oauth2.credentials import Credentials
import google_auth_httplib2
from googleapiclient.errors import HttpError
import httplib2
import pytest

from personal_data_warehouse import google_write_once
from personal_data_warehouse.google_write_once import WriteNotSent, WriteOutcomeUnknown, send_once, send_once_or_find
from tests.google_lost_reply import google_loopback


@pytest.fixture(autouse=True)
def slept(monkeypatch) -> list[float]:
    waits: list[float] = []
    monkeypatch.setattr(google_write_once.time, "sleep", waits.append)
    return waits


def _send(service):
    return service.users().messages().send(userId="me", body={"raw": "eA=="})


def _credentials() -> Credentials:
    expiry = (datetime.now(tz=UTC) + timedelta(hours=1)).replace(tzinfo=None)
    return Credentials(token="example", expiry=expiry)


@pytest.mark.parametrize("authorized", [False, True], ids=["plain", "authorized"])
def test_a_write_is_sent_once_and_the_shared_client_still_resends(authorized) -> None:
    before = (httplib2.RETRIES, httplib2.Http._conn_request)
    with google_loopback("gmail", "v1") as (service, server):
        if authorized:
            service._http = google_auth_httplib2.AuthorizedHttp(_credentials(), http=service._http)
        with pytest.raises(WriteOutcomeUnknown):
            send_once(lambda: _send(service))
        assert len(server.writes) == 1
        assert (httplib2.RETRIES, httplib2.Http._conn_request) == before
        # The very same service, used without send_once, does what it always did.
        with pytest.raises(ConnectionError):
            _send(service).execute()
        assert len(server.writes) == 3


def test_a_write_does_not_reuse_a_connection_that_may_be_dead() -> None:
    with google_loopback("gmail", "v1") as (service, server):
        server.read = lambda path: (200, {})
        service.users().messages().list(userId="me").execute()
        server.replies = [(200, {"id": "x"})]
        assert send_once(lambda: _send(service)) == {"id": "x"}
        assert len(server.writes) == 1


def test_an_expired_token_is_refreshed_and_the_refused_write_sent_again(monkeypatch) -> None:
    refreshed = []
    monkeypatch.setattr(Credentials, "refresh", lambda self, request: refreshed.append(request.http))
    with google_loopback("gmail", "v1") as (service, server):
        shared = service._http
        service._http = google_auth_httplib2.AuthorizedHttp(_credentials(), http=shared)
        server.replies = [(401, {}), (200, {"id": "x"})]
        assert send_once(lambda: _send(service)) == {"id": "x"}
        assert len(server.writes) == 2
    assert refreshed == [shared]


def test_a_write_that_never_left_is_tried_again_and_stays_retryable(slept) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        closed_port = probe.getsockname()[1]
    with google_loopback("gmail", "v1") as (service, server):
        service._baseUrl = f"http://127.0.0.1:{closed_port}/"
        with pytest.raises(WriteNotSent):
            send_once(lambda: _send(service))
        assert server.writes == []
    assert slept == [1, 2, 4, 8]


@pytest.mark.parametrize(
    "status,unknown", [(400, False), (404, False), (408, True), (500, True), (502, True), (504, True)]
)
def test_which_answers_leave_the_outcome_unknown(status, unknown) -> None:
    with google_loopback("gmail", "v1") as (service, server):
        server.replies = [(status, {})]
        with pytest.raises(WriteOutcomeUnknown if unknown else HttpError):
            send_once(lambda: _send(service))
        assert len(server.writes) == 1


def test_a_lookup_waits_for_a_late_item_and_survives_a_failed_look(slept) -> None:
    looks = [ConnectionResetError(), None, {"id": "late"}]

    def find():
        look = looks.pop(0)
        if isinstance(look, Exception):
            raise look
        return look

    with google_loopback("gmail", "v1") as (service, server):
        assert send_once_or_find(lambda: _send(service), find) == {"id": "late"}
        assert len(server.writes) == 1
    assert slept == [2, 5]
