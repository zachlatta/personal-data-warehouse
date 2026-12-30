"""Unit tests for the WHOOP private-API client.

The private API is undocumented, so several of these tests exist to pin down
behaviour that was expensive to discover and is easy to "simplify" back into a
broken state. Each such test says which discovery it protects.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any
import json
import re
import threading
import time

import pytest

from personal_data_warehouse.whoop_private_api import (
    RENEWAL_REQUEST_FORM,
    WHOOP_PRIVATE_VALID_STEPS,
    WHOOP_WEB_CLIENT_ID,
    WhoopPrivateApiError,
    WhoopPrivateAuthError,
    WhoopPrivateClient,
    WhoopPrivateRateLimitedError,
    WhoopPrivateRefreshRefusedError,
    WhoopPrivateSession,
)

NOW = datetime(2026, 8, 23, 12, 0, 0, tzinfo=UTC)


class FakeResponse:
    def __init__(self, status_code: int, payload: Any = None, *, headers: dict[str, str] | None = None, text: str = ""):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {"content-type": "application/json"}
        self.text = text or json.dumps(payload if payload is not None else {})

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeHttp:
    """Records requests and replays queued responses."""

    def __init__(self, responses: list[FakeResponse]):
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"method": method, "url": url, **kwargs})
        if not self._responses:
            raise AssertionError(f"unexpected extra request: {method} {url}")
        return self._responses.pop(0)


def make_session(*, access_expires_in: int = 86_400) -> WhoopPrivateSession:
    return WhoopPrivateSession(
        account="zach@example.com",
        access_token="access-1",
        refresh_token="refresh-1",
        access_expires_at=NOW + timedelta(seconds=access_expires_in),
        refresh_expires_at=NOW + timedelta(days=30),
    )


def make_client(responses: list[FakeResponse], **kwargs: Any) -> tuple[WhoopPrivateClient, FakeHttp]:
    http = FakeHttp(responses)
    client = WhoopPrivateClient(
        session=kwargs.pop("session", make_session()),
        http=http,
        now=lambda: kwargs.pop("now_value", NOW),
        **kwargs,
    )
    return client, http


REFRESH_PAYLOAD = {
    "AuthenticationResult": {
        "AccessToken": "access-2",
        "ExpiresIn": 86_400,
        "RefreshToken": "refresh-2",
        "TokenType": "Bearer",
    },
    "ChallengeParameters": {},
}


def test_refresh_sends_the_request_whoops_own_web_login_sends() -> None:
    """Cognito's InitiateAuth, through WHOOP's v3 proxy.

    The trailing slash is what the web login library puts on the wire. The
    headers are compared where they are sent, in the local-server tests below.
    """
    client, http = make_client([FakeResponse(200, REFRESH_PAYLOAD)])

    client.refresh()

    [call] = http.calls
    assert call["method"] == "POST"
    assert call["url"] == "https://api.prod.whoop.com/auth-service/v3/whoop/"
    assert " " not in call["data"]
    assert json.loads(call["data"]) == {
        "AuthFlow": "REFRESH_TOKEN_AUTH",
        "AuthParameters": {"REFRESH_TOKEN": "refresh-1"},
        "ClientId": WHOOP_WEB_CLIENT_ID,
    }


def test_refresh_returns_a_rotated_session_with_both_expiries() -> None:
    client, _ = make_client([FakeResponse(200, REFRESH_PAYLOAD)])

    rotated = client.refresh()

    assert rotated.access_token == "access-2"
    assert rotated.refresh_token == "refresh-2"
    assert rotated.access_expires_at == NOW + timedelta(seconds=86_400)
    assert rotated.refresh_expires_at == NOW + timedelta(seconds=2_592_000)
    assert client.session == rotated


def test_refresh_keeps_the_refresh_token_and_its_expiry_when_whoop_returns_no_new_one() -> None:
    """Cognito leaves RefreshToken out while the old one stays valid, on its old clock."""
    result = {"AccessToken": "access-2", "ExpiresIn": 3_600}
    session = replace(make_session(), refresh_expires_at=NOW + timedelta(days=9))
    client, _ = make_client([FakeResponse(200, {"AuthenticationResult": result})], session=session)

    rotated = client.refresh()

    assert rotated.access_token == "access-2"
    assert rotated.access_expires_at == NOW + timedelta(seconds=3_600)
    assert rotated.refresh_token == "refresh-1"
    assert rotated.refresh_expires_at == NOW + timedelta(days=9)


def test_a_refresh_answer_without_tokens_is_an_error_and_keeps_the_session() -> None:
    client, _ = make_client([FakeResponse(200, {"ChallengeName": "SMS_MFA"})])

    with pytest.raises(WhoopPrivateApiError, match="AuthenticationResult"):
        client.refresh()
    assert client.session == make_session()


@pytest.mark.parametrize(
    ("payload", "headers"),
    [
        ({"__type": "NotAuthorizedException", "message": "Refresh Token has expired"}, None),
        (
            {"__type": "com.amazonaws.cognitoidentityprovider#NotAuthorizedException", "Message": "Refresh Token has expired"},
            None,
        ),
        ({"message": "Refresh Token has expired"}, {"x-amzn-ErrorType": "NotAuthorizedException:"}),
    ],
)
def test_a_rejected_refresh_says_why_whoop_refused(payload, headers) -> None:
    client, _ = make_client([FakeResponse(400, payload, headers=headers)])

    with pytest.raises(WhoopPrivateAuthError, match=r"HTTP 400, NotAuthorizedException: Refresh Token has expired"):
        client.refresh()


@pytest.mark.parametrize("status", [400, 500])
def test_a_refresh_error_never_carries_a_token(status) -> None:
    unknown_token = "eyJ" + "a1B2-_" * 20
    client, _ = make_client(
        [FakeResponse(status, {"__type": "refresh-1", "message": f"bad refresh-1 access-1 {unknown_token} given"})]
    )

    with pytest.raises(WhoopPrivateApiError) as excinfo:
        client.refresh()

    text = str(excinfo.value)
    assert "bad [redacted] [redacted] [redacted] given" in text
    assert not any(secret in text for secret in ("refresh-1", "access-1", unknown_token))


def test_a_rejection_without_a_readable_reason_is_still_an_auth_error() -> None:
    for payload in (None, ["nope"], {"message": {"nested": 1}}):
        client, _ = make_client([FakeResponse(401, payload)])
        with pytest.raises(WhoopPrivateAuthError, match="HTTP 401, no reason given"):
            client.refresh()


@pytest.mark.parametrize("error_type", ["TooManyRequestsException", "ThrottlingException"])
def test_a_throttled_refresh_is_not_a_dead_session(error_type) -> None:
    """Cognito throttles with HTTP 400, the status it also rejects a token with."""
    client, _ = make_client([FakeResponse(400, {"__type": error_type, "message": "Rate exceeded"})])

    with pytest.raises(WhoopPrivateRateLimitedError):
        client.refresh()


def test_a_refusal_carries_what_tells_cognito_from_a_proxy() -> None:
    client, _ = make_client(
        [
            FakeResponse(
                400,
                {"__type": "NotAuthorizedException", "message": "Incorrect username or password."},
                headers={
                    "x-amzn-ErrorType": "NotAuthorizedException:",
                    "x-amzn-RequestId": "11111111-2222-3333-4444-555555555555",
                    "Server": "istio-envoy",
                    "Via": "1.1 0123456789abcdef0123456789abcdef.cloudfront.net (CloudFront)",
                },
            )
        ]
    )

    with pytest.raises(WhoopPrivateRefreshRefusedError) as excinfo:
        client.refresh()

    assert excinfo.value.refusal == (
        "HTTP 400, NotAuthorizedException: Incorrect username or password.; "
        "x-amzn-errortype=NotAuthorizedException, x-amzn-requestid=11111111-2222-3333-4444-555555555555, "
        "server=istio-envoy, via=1.1 0123456789abcdef0123456789abcdef.cloudfront.net (CloudFront), "
        'body={"__type": "NotAuthorizedException", "message": "Incorrect username or password."}'
    )
    assert excinfo.value.refusal in str(excinfo.value)


def test_a_refusal_that_is_not_json_says_so_and_is_cut_short() -> None:
    page = "<html><title>403 Forbidden</title>\n" + "blocked here " * 5_000 + "\x00</html>"
    client, _ = make_client([FakeResponse(403, None, headers={"server": "cloudflare"}, text=page)])

    with pytest.raises(WhoopPrivateRefreshRefusedError) as excinfo:
        client.refresh()

    head, _, body = excinfo.value.refusal.partition(", body=")
    assert head == "HTTP 403, no reason given; x-amzn-errortype=none, x-amzn-requestid=none, server=cloudflare, via=none"
    assert body.startswith("<html><title>403 Forbidden</title> blocked here")
    assert len(body) == 300


#: Shaped like a JWT, and put together here so that no secret scan has to ask.
JWT = ".".join(("ey" + "Ab3" * 8, "ey" + "Cd4" * 8, "Ef5" * 6))
SUB = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"


@pytest.mark.parametrize("status", [400, 429, 500])
@pytest.mark.parametrize(
    ("payload", "text"),
    [
        ({"message": f"no {JWT} for zach@example.com"}, ""),
        ({"message": "ACCESS-1 Refresh-1 ZACH@example.com"}, ""),
        ({"user_id": 42, "id": 7654321, "sub": SUB, "seen": [SUB]}, ""),
        ({"RefreshToken": "short-1", "echo": '{"token":"short-2"}'}, ""),
        ({"set-cookie": "whoop-auth-token=short-1; sid=short-2; Path=/"}, ""),
        (None, '{"message": "no zach\\u0040example.com'),
        (None, "Cookie: sid=short-1; other=short-2\r\nAuthorization: Bearer short-1\r\n"),
        (None, "<p>user=short-1</p><p>zach%40example.com 7654321</p>"),
    ],
)
def test_a_refusal_never_carries_a_token_a_cookie_or_the_account(status, payload, text) -> None:
    client, _ = make_client(
        [
            FakeResponse(
                status,
                payload,
                headers={
                    "server": f"refresh-1 {JWT * 2}",
                    "via": "zach@example.com",
                    "x-amzn-requestid": "access-1",
                    "set-cookie": "sid=short-1",
                },
                text=text,
            )
        ]
    )

    with pytest.raises(WhoopPrivateApiError) as excinfo:
        client.refresh()

    said = str(excinfo.value).lower()
    assert "[redacted]" in said
    for private in (JWT, SUB, "access-1", "refresh-1", "example.com", "7654321", "short-1", "short-2", '"user_id": 42'):
        assert private.lower() not in said


def test_redacting_a_huge_page_is_quick() -> None:
    client, _ = make_client([FakeResponse(403, None, text="word " + "a" * 2_000_000)])
    # Processor time stands still while a busy machine runs something else.
    started = time.process_time()

    with pytest.raises(WhoopPrivateRefreshRefusedError, match="body=word"):
        client.refresh()
    assert time.process_time() - started < 5


def test_a_throttled_refresh_says_who_throttled_it() -> None:
    client, _ = make_client([FakeResponse(400, {"__type": "TooManyRequestsException"}, headers={"server": "edge"})])

    with pytest.raises(WhoopPrivateRateLimitedError, match="HTTP 400, TooManyRequestsException; .*server=edge"):
        client.refresh()


def test_a_refused_refresh_token_is_not_offered_again_before_expiry() -> None:
    refused = FakeResponse(400, {"__type": "NotAuthorizedException"})
    client, http = make_client([refused, FakeResponse(200, {"ok": True}), FakeResponse(401, None)])

    with pytest.raises(WhoopPrivateRefreshRefusedError):
        client.refresh()
    assert client.get_json("/x") == {"ok": True}
    with pytest.raises(WhoopPrivateAuthError, match="already refused"):
        client.get_json("/x")
    assert [call["method"] for call in http.calls] == ["POST", "GET", "GET"]


def test_a_rejected_refresh_is_an_auth_error_needing_a_new_browser_login() -> None:
    for status in (400, 401, 403):
        client, _ = make_client([FakeResponse(status, {"error": "nope"})])
        with pytest.raises(WhoopPrivateAuthError):
            client.refresh()


def test_requests_carry_a_lowercase_bearer_and_the_api_version() -> None:
    """WHOOP's app sends `bearer`, not `Bearer`, and every call carries apiVersion=7."""
    client, http = make_client([FakeResponse(200, {"ok": True})])

    client.get_json("/users-service/v2/bootstrap/")

    call = http.calls[0]
    assert call["headers"]["authorization"] == "bearer access-1"
    assert call["params"]["apiVersion"] == "7"


def test_an_expired_access_token_refreshes_once_and_retries() -> None:
    client, http = make_client(
        [FakeResponse(401, None, text="unauthorized"), FakeResponse(200, REFRESH_PAYLOAD), FakeResponse(200, {"ok": True})]
    )

    assert client.get_json("/users-service/v2/bootstrap/") == {"ok": True}
    assert http.calls[1]["url"].endswith("/auth-service/v3/whoop/")
    assert http.calls[2]["headers"]["authorization"] == "bearer access-2"


def test_a_second_401_after_refreshing_stops_rather_than_looping() -> None:
    client, _ = make_client(
        [FakeResponse(401, None, text="unauthorized"), FakeResponse(200, REFRESH_PAYLOAD), FakeResponse(401, None, text="still no")]
    )

    with pytest.raises(WhoopPrivateAuthError):
        client.get_json("/users-service/v2/bootstrap/")


def test_a_near_expiry_token_refreshes_before_the_call_rather_than_after_a_401() -> None:
    client, http = make_client(
        [FakeResponse(200, REFRESH_PAYLOAD), FakeResponse(200, {"ok": True})],
        session=make_session(access_expires_in=30),
    )

    client.get_json("/users-service/v2/bootstrap/")

    assert http.calls[0]["url"].endswith("/auth-service/v3/whoop/")


def test_rate_limiting_surfaces_retry_after() -> None:
    client, _ = make_client([FakeResponse(429, None, headers={"retry-after": "42", "content-type": "text/plain"})])

    with pytest.raises(WhoopPrivateRateLimitedError) as excinfo:
        client.get_json("/users-service/v2/bootstrap/")
    assert excinfo.value.retry_after == 42


def test_heart_rate_rejects_a_step_the_api_does_not_support() -> None:
    """metrics-service accepts only 6, 60 and 600; everything else is a 400.

    Failing client-side turns a silent empty series into a loud programming
    error, and documents the constraint where the caller can see it.
    """
    client, _ = make_client([])

    assert WHOOP_PRIVATE_VALID_STEPS == (6, 60, 600)
    with pytest.raises(ValueError, match="step"):
        client.heart_rate(user_id="1", start=NOW - timedelta(hours=1), end=NOW, step=300)


def test_heart_rate_requests_the_documented_shape() -> None:
    client, http = make_client([FakeResponse(200, {"name": "heart_rate", "start": 0, "values": []})])

    client.heart_rate(user_id="42", start=NOW - timedelta(hours=1), end=NOW, step=60)

    call = http.calls[0]
    assert call["url"].endswith("/metrics-service/v1/metrics/user/42")
    assert call["params"]["name"] == "heart_rate"
    assert call["params"]["step"] == 60
    assert call["params"]["order"] == "t"
    assert call["params"]["start"] == "2026-08-23T11:00:00.000Z"


def test_cycles_details_pages_by_time_range() -> None:
    client, http = make_client([FakeResponse(200, {"records": []})])

    client.cycles_details(user_id="42", start=NOW - timedelta(days=7), end=NOW, limit=10)

    call = http.calls[0]
    assert call["url"].endswith("/core-details-bff/v0/cycles/details")
    assert call["params"]["id"] == "42"
    assert call["params"]["limit"] == 10


def test_sleep_events_and_journal_use_their_discovered_paths() -> None:
    client, http = make_client([FakeResponse(200, []), FakeResponse(200, {"journal": {}})])

    client.sleep_events(activity_id="abc-123")
    client.journal_entries(day="2026-08-23")

    assert http.calls[0]["params"]["activityId"] == "abc-123"
    assert http.calls[0]["url"].endswith("/sleep-service/v1/sleep-events")
    # v3 drafts is the day's entries; the v2 "behaviors" path is only the catalog.
    assert http.calls[1]["url"].endswith("/journal-service/v3/journals/drafts/mobile/2026-08-23")


def test_a_server_error_is_reported_not_swallowed() -> None:
    client, _ = make_client([FakeResponse(500, None, headers={"content-type": "text/plain"}, text="boom")])

    with pytest.raises(WhoopPrivateApiError):
        client.get_json("/users-service/v2/bootstrap/")


def test_bootstrap_extracts_the_user_id_and_timezone_offset() -> None:
    payload = {"profile": {"user_id": 7654321, "timezone_offset": "-04:00"}, "user": {"first_name": "Z"}}
    client, _ = make_client([FakeResponse(200, payload)])

    identity = client.bootstrap()

    assert identity.user_id == "7654321"
    assert identity.timezone_offset == "-04:00"
    assert identity.raw == payload


@pytest.mark.parametrize(
    ("call", "path", "params"),
    [
        # The Healthspan screen is one call per week; `date` picks the week and
        # the bare path answers 404, so the date is not optional.
        (lambda c: c.healthspan(day="2026-10-11"), "/healthspan-service/v1/healthspan/bff", {"date": "2026-10-11"}),
        (
            lambda c: c.healthspan_bloodwork_insights(pillar="SLEEP"),
            "/healthspan-service/v1/healthspan/bff/bloodwork-insights",
            {"healthspanPillar": "SLEEP"},
        ),
        (lambda c: c.health_monitor(day="2026-10-01"), "/coaching-service/v1/health/bff/monitor", {"date": "2026-10-01"}),
        (lambda c: c.advanced_labs_home(), "/advanced-labs-service/v1/advanced-labs", {}),
        (
            lambda c: c.advanced_labs_biomarkers_summary(),
            "/advanced-labs-service/v1/advanced-labs/biomarkers/summary",
            {},
        ),
        (
            lambda c: c.advanced_labs_test_history(),
            "/advanced-labs-service/v1/advanced-labs/tests/history/paginated",
            {},
        ),
        (lambda c: c.advanced_labs_test(test_id="t-1"), "/advanced-labs-service/v1/advanced-labs/tests/t-1", {}),
        (lambda c: c.biomarker_test(test_id="t-1"), "/advanced-labs-service/v1/biomarker-tests/t-1", {}),
        (
            lambda c: c.advanced_labs_biomarker(biomarker_id="potassium"),
            "/advanced-labs-service/v1/advanced-labs/biomarkers/potassium",
            {},
        ),
        (
            lambda c: c.advanced_labs_biomarker_recordings(biomarker_id="potassium"),
            "/advanced-labs-service/v1/advanced-labs/all_recordings/potassium",
            {},
        ),
        (
            lambda c: c.achievements_hub(tab="HEALTHSPAN"),
            "/milestones-service/v1/bff/milestones/hub",
            {"selectedTab": "HEALTHSPAN"},
        ),
        (lambda c: c.weekly_plan(), "/progression-service/v1/weekly-plan", {}),
        (lambda c: c.coach_conversations(), "/ai-conversation-service/v1/conversations", {}),
        (
            lambda c: c.coach_conversations(next_token="abc"),
            "/ai-conversation-service/v1/conversations",
            {"next_token": "abc"},
        ),
        (
            lambda c: c.coach_conversation(conversation_id="c-1"),
            "/ai-conversation-service/v2/conversation/c-1",
            {},
        ),
    ],
)
def test_healthspan_labs_and_coach_use_their_discovered_paths(call, path, params) -> None:
    client, http = make_client([FakeResponse(200, {})])

    call(client)

    assert http.calls[0]["method"] == "GET"
    assert http.calls[0]["url"] == f"https://api.prod.whoop.com{path}"
    assert {k: v for k, v in http.calls[0]["params"].items() if k != "apiVersion"} == params


# ---- what goes on the wire, read by a server on this machine ----------------


class EchoServer(HTTPServer):
    """Keeps every request's headers as sent; its data and renewal answers each set a cookie."""

    def __init__(self) -> None:
        self.received: list[tuple[str, dict[str, str]]] = []
        super().__init__(("127.0.0.1", 0), EchoHandler)


class EchoHandler(BaseHTTPRequestHandler):
    server: EchoServer

    def _answer(self) -> None:
        self.rfile.read(int(self.headers.get("content-length", 0)))
        self.server.received.append((self.command, {name.lower(): value for name, value in self.headers.items()}))
        body = json.dumps({**REFRESH_PAYLOAD, "profile": {"user_id": 1}}).encode()
        self.send_response(200)
        self.send_header("content-length", str(len(body)))
        cookie = "renewal" if self.command == "POST" else "edge"
        self.send_header("set-cookie", f"{cookie}=made-up; Path=/")
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = _answer

    def log_message(self, *_args: Any) -> None:
        pass


#: What libcurl adds to plain HTTP only, to offer HTTP/2; WHOOP is reached over TLS.
PLAIN_HTTP_ONLY = {"host", "connection", "upgrade", "http2-settings", "content-length"}
CHROME_131 = {
    "sec-ch-ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"macOS"',
    "user-agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "accept-encoding": "gzip, deflate, br, zstd",
    "accept-language": "en-US,en;q=0.9",
}


@pytest.fixture
def sent():
    """The headers of a data request, two renewals and a data request, with the real transport."""
    server = EchoServer()
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        client = WhoopPrivateClient(
            session=make_session(), base_url=f"http://127.0.0.1:{server.server_port}", now=lambda: NOW
        )
        client.bootstrap()
        client.refresh()
        client.refresh()
        client.bootstrap()
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
    assert [method for method, _ in server.received] == ["GET", "POST", "POST", "GET"]
    return [
        {name: value for name, value in headers.items() if name not in PLAIN_HTTP_ONLY}
        for _, headers in server.received
    ]


def test_a_renewal_is_sent_as_the_web_pages_script_sends_it(sent) -> None:
    renewals = sent[1:3]
    invocations = [renewal.pop("amz-sdk-invocation-id") for renewal in renewals]

    # The whole list of both: a page-visit header fails here, and so does a cookie
    # from the data answer before them or from the first renewal's own answer.
    script = {
        **CHROME_131,
        "x-amz-user-agent": (
            "aws-sdk-js/3.848.0 ua/2.1 os/macOS#10.15.7 lang/js md/browser#Chrome_131.0.0.0 "
            "api/cognito-identity-provider#3.848.0 m/N,E"
        ),
        "x-amz-target": "AWSCognitoIdentityProviderService.InitiateAuth",
        "amz-sdk-request": "attempt=1; max=3",
        "content-type": "application/x-amz-json-1.1",
        "accept": "*/*",
        "origin": "https://id.whoop.com",
        "referer": "https://id.whoop.com/",
        "sec-fetch-site": "same-site",
        "sec-fetch-mode": "cors",
        "sec-fetch-dest": "empty",
        "priority": "u=1, i",
    }
    assert renewals == [script, script]
    for invocation in invocations:
        assert re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", invocation)
    assert invocations[0] != invocations[1]


def test_a_data_request_is_sent_as_it_always_was(sent) -> None:
    page_visit = {
        **CHROME_131,
        "accept": "application/json",
        "upgrade-insecure-requests": "1",
        "sec-fetch-site": "none",
        "sec-fetch-mode": "navigate",
        "sec-fetch-user": "?1",
        "sec-fetch-dest": "document",
        "priority": "u=0, i",
    }
    assert sent[0] == {**page_visit, "authorization": "bearer access-1"}
    assert sent[3] == {**page_visit, "authorization": "bearer access-2", "cookie": "edge=made-up"}


def test_a_refusal_names_the_request_form_that_was_refused() -> None:
    client, _ = make_client([FakeResponse(401, {"__type": "NotAuthorizedException"})])
    with pytest.raises(WhoopPrivateRefreshRefusedError) as refused:
        client.refresh()
    assert f"; request form={RENEWAL_REQUEST_FORM})" in str(refused.value)
