"""Client for WHOOP's private (app) API.

This is the API ``app.whoop.com`` itself calls. It is undocumented, so the
behaviours encoded here were established by probing the live service on
2026-08-23; see ``docs/whoop-private-api.md`` for the full reconnaissance,
including the dead ends that published write-ups will send you down.

Three things in here are load-bearing and look wrong until you know why:

* **Refresh is Cognito's ``InitiateAuth``, sent to WHOOP's own v3 proxy.** The
  body is the one WHOOP's web login library sends, and the headers imitate the
  script that sends it (``_renewal_headers``), not the page visit every data
  request imitates (``_default_http``). That is an experiment: nothing shows
  that WHOOP looks at the headers. Cognito itself refuses the call: the app
  client has a secret that only the proxy holds.
* **``bearer`` is lowercase** and every request carries ``apiVersion=7``, which
  is what the app sends.
* **``metrics-service`` accepts only ``step`` 6, 60 or 600.** Anything else is
  an HTTP 400, so the client rejects it up front rather than returning a
  confusingly empty series.

The client never logs a token and never raises an exception carrying one.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any
import json
import logging
import re
import time
import uuid

LOGGER = logging.getLogger(__name__)

DEFAULT_BASE_URL = "https://api.prod.whoop.com"
DEFAULT_TIMEOUT_SECONDS = 30.0
API_VERSION = "7"
#: The trailing slash is part of what the web login library sends.
REFRESH_PATH = "/auth-service/v3/whoop/"
#: The web app's Cognito app client. Public: WHOOP ships it in its login JavaScript.
WHOOP_WEB_CLIENT_ID = "37365lrcda1js3fapqfe2n40eh"

#: metrics-service validates this server-side; 1, 10, 30 and 300 all return 400.
WHOOP_PRIVATE_VALID_STEPS = (6, 60, 600)

#: Refresh this many seconds before the access token actually expires, so a long
#: paging run does not die halfway through.
ACCESS_TOKEN_REFRESH_SKEW_SECONDS = 300

#: Cognito does not say when a refresh token expires; WHOOP's web login library
#: assumes 30 days from the refresh that issued it.
REFRESH_TOKEN_LIFETIME_SECONDS = 2_592_000

#: Token-endpoint statuses that mean the credential itself was rejected. No
#: retry clears these; only a fresh browser login does.
AUTH_REJECTED_STATUSES = frozenset({400, 401, 403})

_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

#: The form of the renewal request, stored with its result so that a later reader
#: knows which one WHOOP answered. Rename it with every change to the request. A
#: result stored without a form is of the first one, a page visit in Chrome 131.
RENEWAL_REQUEST_FORM = "web_script"
#: The version of the AWS SDK in WHOOP's login JavaScript.
_AWS_SDK_VERSION = "3.848.0"
#: What that SDK makes of ``_USER_AGENT``; ``m/N,E`` is its own list of the features in use.
_AWS_SDK_USER_AGENT = (
    f"aws-sdk-js/{_AWS_SDK_VERSION} ua/2.1 os/macOS#10.15.7 lang/js md/browser#Chrome_131.0.0.0 "
    f"api/cognito-identity-provider#{_AWS_SDK_VERSION} m/N,E"
)
#: The page that loads the login library.
_LOGIN_PAGE_ORIGIN = "https://id.whoop.com"
#: Chrome's HTTP/2 weight for a script's request. A page visit has 256.
_SCRIPT_STREAM_WEIGHT = 220


def _renewal_headers() -> dict[str, str]:
    """All headers of one renewal, in Chrome's order; docs/whoop-login-renewal.md has each one's source.

    The user agent, the ``sec-ch-ua`` hints, the SDK's browser name and the TLS
    imitation in ``_renewal_http`` all name one browser: change them together.
    """
    return {
        "x-amz-user-agent": _AWS_SDK_USER_AGENT,
        "sec-ch-ua-platform": '"macOS"',
        "sec-ch-ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
        "sec-ch-ua-mobile": "?0",
        "amz-sdk-request": "attempt=1; max=3",
        "amz-sdk-invocation-id": str(uuid.uuid4()),
        "x-amz-target": "AWSCognitoIdentityProviderService.InitiateAuth",
        "user-agent": _USER_AGENT,
        "content-type": "application/x-amz-json-1.1",
        "accept": "*/*",
        "origin": _LOGIN_PAGE_ORIGIN,
        "sec-fetch-site": "same-site",
        "sec-fetch-mode": "cors",
        "sec-fetch-dest": "empty",
        "referer": f"{_LOGIN_PAGE_ORIGIN}/",
        "accept-encoding": "gzip, deflate, br, zstd",
        "accept-language": "en-US,en;q=0.9",
        "priority": "u=1, i",
    }


class WhoopPrivateApiError(RuntimeError):
    """A private-API call failed."""


class WhoopPrivateAuthError(WhoopPrivateApiError):
    """The session was rejected and needs a new browser login.

    This is the ``action_required`` case: the pipeline should record it, stop
    retrying, and surface it on /pipelines rather than generating red runs.
    """


class WhoopPrivateRefreshRefusedError(WhoopPrivateAuthError):
    """WHOOP refused the refresh token. ``refusal`` is its answer, safe to store."""

    def __init__(self, refusal: str) -> None:
        super().__init__(
            f"WHOOP private session rejected ({refusal}; request form={RENEWAL_REQUEST_FORM}); "
            "re-publish it with `pdw whoop publish-session` after logging in to app.whoop.com"
        )
        self.refusal = refusal


class WhoopPrivateRateLimitedError(WhoopPrivateApiError):
    def __init__(self, *, retry_after: int, refusal: str = "") -> None:
        super().__init__(
            f"WHOOP private API rate limited; retry after {retry_after}s" + (f" ({refusal})" if refusal else "")
        )
        self.retry_after = retry_after


class WhoopPrivateTokenExpiringError(WhoopPrivateApiError):
    """The access token is due for the refresh that only the main sync performs."""


@dataclass(frozen=True)
class WhoopPrivateSession:
    """One account's captured browser session.

    ``refresh_expires_at`` is the one that matters operationally: it moves
    forward only when a refresh issues a new refresh token, and once it passes a
    person has to log in again.
    """

    account: str
    access_token: str
    refresh_token: str
    access_expires_at: datetime
    refresh_expires_at: datetime
    #: No refresh has been stored since `pdw whoop publish-session` wrote it.
    as_published: bool = False
    #: WHOOP already refused this refresh token, so it is not offered again
    #: before the access token is due.
    refresh_refused: bool = False

    def access_token_expired(self, *, now: datetime, skew_seconds: int = ACCESS_TOKEN_REFRESH_SKEW_SECONDS) -> bool:
        return self.access_expires_at - timedelta(seconds=skew_seconds) <= now

    def refresh_token_expired(self, *, now: datetime) -> bool:
        return self.refresh_expires_at <= now


@dataclass(frozen=True)
class WhoopPrivateIdentity:
    user_id: str
    timezone_offset: str
    raw: dict[str, Any]


def rfc3339_millis(moment: datetime) -> str:
    """The timestamp format the private API expects (millis + literal Z)."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def epoch_millis_text(moment_ms: int) -> str:
    """``rfc3339_millis`` for an instant whose milliseconds matter."""
    seconds, millis = divmod(moment_ms, 1_000)
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{millis:03d}Z"


#: A field named like a credential or an identity, up to the end of its value.
_PRIVATE_FIELD = re.compile(
    r"""([\w-]{0,40}(?:token|cookie|secret|password|session|authorization|user|account|email|sub)[\w-]{0,40}"""
    r"""[\\"']*\s*[:=]\s*[\\"']*)[^\\"\r\n<}]+""",
    re.IGNORECASE,
)
_EMAIL = re.compile(r"""[^\s"'<>=:,;]{1,100}(?:@|%40)[^\s"'<>,;]+""")
_LONG_RUN = re.compile(r"\S{60,}")
#: UUIDs, account numbers and anything shaped like a token.
_OPAQUE_ID = re.compile(
    r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
    r"|(?=[\w+/=.~%-]*\d)[\w+/=.~%-]{20,}|[\w+/=.~%-]{40,}|\d{5,}",
    re.IGNORECASE,
)
REFUSAL_BODY_MAX_CHARS = 300
REFUSAL_HEADER_MAX_CHARS = 120
#: As much of an error page as is searched for private text: the excerpt is far shorter.
REDACT_MAX_CHARS = 20_000


def redact_private(text: str, session: WhoopPrivateSession, *, opaque_ids: bool = True) -> str:
    """``text`` on one line without tokens, cookies or the account's identity.

    ``opaque_ids=False`` is for response headers, where a request id or a CDN
    host is the diagnosis and looks exactly like an account id.
    """
    if len(text) > REDACT_MAX_CHARS:
        # Without the last word, which may be half a token.
        whole_words = text[:REDACT_MAX_CHARS].rsplit(maxsplit=1)
        text = whole_words[0] if len(whole_words) == 2 else ""
    # JSON may spell an "@" as an escape.
    text = re.sub(r"\\u([0-9a-fA-F]{4})", lambda escape: chr(int(escape[1], 16)), text)
    for secret in sorted((session.access_token, session.refresh_token, session.account), key=len, reverse=True):
        if secret:
            text = re.sub(re.escape(secret), "[redacted]", text, flags=re.IGNORECASE)
    text = _PRIVATE_FIELD.sub(r"\1[redacted]", text)
    for pattern in (_EMAIL, _LONG_RUN, *((_OPAQUE_ID,) if opaque_ids else ())):
        text = pattern.sub("[redacted]", text)
    # Postgres stores neither a NUL nor half a surrogate pair.
    text = re.sub(r"[\x00-\x1f\x7f]", " ", text).encode("utf-8", "replace").decode()
    return " ".join(text.split())


class WhoopPrivateClient:
    def __init__(
        self,
        *,
        session: WhoopPrivateSession,
        http: Any | None = None,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        now: Callable[[], datetime] | None = None,
        on_session_rotated: Callable[[WhoopPrivateSession], None] | None = None,
    ) -> None:
        self._session = session
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._now = now or (lambda: datetime.now(UTC))
        self._on_session_rotated = on_session_rotated
        self._http = http if http is not None else self._default_http()
        self._refresh_http = http if http is not None else self._renewal_http()
        #: When each recent request was sent, on the monotonic clock.
        self._sent: deque[float] = deque(maxlen=2_000)

    @staticmethod
    def _default_http() -> Any:
        # api.prod.whoop.com does not bot-challenge a plain client, but the
        # project already depends on curl_cffi and impersonation costs nothing.
        from curl_cffi import requests as cffi_requests

        http = cffi_requests.Session(impersonate="chrome131")
        http.headers.update({"user-agent": _USER_AGENT, "accept": "application/json"})
        return http

    @staticmethod
    def _renewal_http() -> Any:
        """Chrome's TLS without the page-visit headers curl_cffi adds to it.

        No renewal sends a cookie, because the web page's script sends none. Its own
        session keeps out those of data answers, and ``discard_cookies`` those of
        earlier renewal answers.
        """
        from curl_cffi import CurlOpt, requests as cffi_requests

        return cffi_requests.Session(
            impersonate="chrome131",
            default_headers=False,
            discard_cookies=True,
            # Not ``extra_fp``, which also resets parts of Chrome's TLS hello.
            curl_options={CurlOpt.STREAM_WEIGHT: _SCRIPT_STREAM_WEIGHT},
        )

    @property
    def session(self) -> WhoopPrivateSession:
        return self._session

    # ---- authentication -------------------------------------------------

    def refresh(self) -> WhoopPrivateSession:
        """Renew the session. See the module docstring for where the request comes from."""
        response = self._refresh_http.request(
            "POST",
            f"{self._base_url}{REFRESH_PATH}",
            headers=_renewal_headers(),
            data=json.dumps(
                {
                    "AuthFlow": "REFRESH_TOKEN_AUTH",
                    "AuthParameters": {"REFRESH_TOKEN": self._session.refresh_token},
                    "ClientId": WHOOP_WEB_CLIENT_ID,
                },
                separators=(",", ":"),
            ),
            timeout=self._timeout,
        )
        status = response.status_code
        if status != 200:
            error_type, refusal = self._refusal(response)
            # Cognito throttles with a 400, which must not read as a dead session.
            if error_type in ("TooManyRequestsException", "ThrottlingException"):
                raise WhoopPrivateRateLimitedError(retry_after=self._retry_after(response), refusal=refusal)
            if status in AUTH_REJECTED_STATUSES:
                self._session = replace(self._session, refresh_refused=True)
                raise WhoopPrivateRefreshRefusedError(refusal)
            raise WhoopPrivateApiError(f"WHOOP private token refresh failed ({refusal})")
        try:
            payload = response.json()
        except Exception as error:  # noqa: BLE001
            raise WhoopPrivateApiError("WHOOP private token refresh returned a non-JSON body") from error

        result = payload.get("AuthenticationResult") if isinstance(payload, dict) else None
        if not isinstance(result, dict) or not result.get("AccessToken"):
            raise WhoopPrivateApiError("WHOOP private token refresh returned no AuthenticationResult")

        now = self._now()
        rotated = replace(
            self._session,
            access_token=str(result["AccessToken"]),
            access_expires_at=now + timedelta(seconds=int(result.get("ExpiresIn") or 86_400)),
            as_published=False,
            refresh_refused=False,
        )
        # Left out while the old refresh token stays valid, on its old clock.
        if result.get("RefreshToken"):
            rotated = replace(
                rotated,
                refresh_token=str(result["RefreshToken"]),
                refresh_expires_at=now + timedelta(seconds=REFRESH_TOKEN_LIFETIME_SECONDS),
            )
        self._session = rotated
        if self._on_session_rotated is not None:
            self._on_session_rotated(rotated)
        return rotated

    def _refusal(self, response: Any) -> tuple[str, str]:
        """Cognito's error type, and what tells one refusal from another, safe to store.

        The headers say who answered: Cognito names itself in ``x-amzn-*``, a
        proxy or firewall in front of it only in ``server`` and ``via``.
        """
        try:
            payload = response.json()
        except Exception:  # noqa: BLE001 - a proxy's HTML page has no reason to read
            payload = None
        body = payload if isinstance(payload, dict) else {}
        headers = {str(key).lower(): value for key, value in dict(response.headers or {}).items()}
        raw_type = headers.get("x-amzn-errortype") or body.get("__type")
        # Either "Type", "namespace#Type" or "Type:url".
        error_type = raw_type.split(":")[0].split("#")[-1] if isinstance(raw_type, str) else ""
        message = body.get("message") or body.get("Message")
        parts = [error_type, message if isinstance(message, str) else ""]
        # Each on its own: "UserNotFoundException: ..." is not a field named "user".
        reason = ": ".join(redact_private(part, self._session) for part in parts if part)

        def header(name: str) -> str:
            value = str(headers.get(name) or "")
            if name == "x-amzn-errortype":
                value = value.split(":")[0]
            return redact_private(value, self._session, opaque_ids=False)[:REFUSAL_HEADER_MAX_CHARS] or "none"

        text = str(getattr(response, "text", "") or "") if payload is None else json.dumps(payload, ensure_ascii=False)
        excerpt = redact_private(text, self._session)[:REFUSAL_BODY_MAX_CHARS] or "none"
        described = ", ".join(
            f"{name}={header(name)}" for name in ("x-amzn-errortype", "x-amzn-requestid", "server", "via")
        )
        return error_type, (
            f"HTTP {response.status_code}, {reason[:REFUSAL_BODY_MAX_CHARS] or 'no reason given'}; "
            f"{described}, body={excerpt}"
        )

    # ---- transport ------------------------------------------------------

    def get_json(
        self, path: str, params: dict[str, Any] | None = None, *, not_found_ok: bool = False
    ) -> Any:
        if self._session.access_token_expired(now=self._now()):
            self.refresh()
        response = self._request(path, params)
        if response.status_code == 401 and self._session.refresh_refused:
            raise WhoopPrivateAuthError(
                "WHOOP private API returned 401 before the access token was due to expire, "
                "and WHOOP had already refused to refresh it"
            )
        if response.status_code == 401:
            # Either the token aged out mid-run or the server disagrees with our
            # expiry arithmetic. Refresh once, then believe a second 401.
            self.refresh()
            response = self._request(path, params)
            if response.status_code == 401:
                raise WhoopPrivateAuthError(
                    "WHOOP private API still returned 401 after a successful refresh; "
                    "the session needs a new browser login"
                )
        if response.status_code == 429:
            raise WhoopPrivateRateLimitedError(retry_after=self._retry_after(response))
        if response.status_code == 404 and not_found_ok:
            return None
        if response.status_code != 200:
            raise WhoopPrivateApiError(f"WHOOP private API {path} returned HTTP {response.status_code}")
        try:
            return response.json()
        except Exception as error:  # noqa: BLE001
            raise WhoopPrivateApiError(f"WHOOP private API {path} returned a non-JSON body") from error

    def _request(self, path: str, params: dict[str, Any] | None) -> Any:
        merged = dict(params or {})
        merged.setdefault("apiVersion", API_VERSION)
        self._sent.append(time.monotonic())
        return self._http.request(
            "GET",
            f"{self._base_url}{path}",
            params=merged,
            headers={"authorization": f"bearer {self._session.access_token}"},
            timeout=self._timeout,
        )

    @staticmethod
    def _retry_after(response: Any) -> int:
        raw = dict(getattr(response, "headers", {}) or {}).get("retry-after")
        try:
            return max(1, int(str(raw)))
        except (TypeError, ValueError):
            return 60

    # ---- tier 1: data endpoints ----------------------------------------

    def bootstrap(self) -> WhoopPrivateIdentity:
        payload = self.get_json("/users-service/v2/bootstrap/", {"accountType": "users"})
        profile = (payload or {}).get("profile") or {}
        user_id = profile.get("user_id")
        if user_id in (None, ""):
            raise WhoopPrivateApiError("WHOOP bootstrap did not carry profile.user_id")
        return WhoopPrivateIdentity(
            user_id=str(user_id),
            timezone_offset=str(profile.get("timezone_offset") or ""),
            raw=payload,
        )

    def cycles_details(self, *, user_id: str, start: datetime, end: datetime, limit: int = 25) -> Any:
        return self.get_json(
            "/core-details-bff/v0/cycles/details",
            {"id": user_id, "startTime": rfc3339_millis(start), "endTime": rfc3339_millis(end), "limit": limit},
        )

    def sleep_events(self, *, activity_id: str) -> Any:
        return self.get_json("/sleep-service/v1/sleep-events", {"activityId": activity_id})

    def heart_rate(self, *, user_id: str, start: datetime, end: datetime, step: int) -> Any:
        if step not in WHOOP_PRIVATE_VALID_STEPS:
            raise ValueError(
                f"unsupported heart-rate step {step!r}; metrics-service accepts only {WHOOP_PRIVATE_VALID_STEPS}"
            )
        return self.get_json(
            f"/metrics-service/v1/metrics/user/{user_id}",
            {
                "name": "heart_rate",
                "start": rfc3339_millis(start),
                "end": rfc3339_millis(end),
                "step": step,
                "order": "t",
            },
        )

    def requests_sent_within(self, seconds: float) -> int:
        """GETs this client sent in the last ``seconds``, for a caller that must leave room."""
        since = time.monotonic() - seconds
        return sum(1 for sent in self._sent if sent > since)

    def heart_rate_grid(self, *, user_id: str, start_ms: int, end_ms: int) -> dict[int, int]:
        """One ``step=6`` walk as ``{epoch ms: bpm}``, zeros kept.

        The backfill's own request, and the one that NEVER refreshes the login:
        the optional work must not be what rotates, or loses, the session every
        other collection depends on. So a token due for refresh, a 401 and a 429
        each raise at once instead of being repaired here.
        """
        if self._session.access_token_expired(now=self._now()):
            raise WhoopPrivateTokenExpiringError("the access token is due for refresh; left to the next sync")
        path = f"/metrics-service/v1/metrics/user/{user_id}"
        response = self._request(
            path,
            {
                "name": "heart_rate",
                "start": epoch_millis_text(start_ms),
                "end": epoch_millis_text(end_ms),
                "step": min(WHOOP_PRIVATE_VALID_STEPS),
                "order": "t",
            },
        )
        if response.status_code == 401:
            raise WhoopPrivateAuthError("WHOOP answered the heart-rate backfill with HTTP 401")
        if response.status_code == 429:
            raise WhoopPrivateRateLimitedError(retry_after=self._retry_after(response))
        if response.status_code != 200:
            raise WhoopPrivateApiError(f"WHOOP private heart rate returned HTTP {response.status_code}")
        try:
            values = response.json()["values"]
            return {int(point["time"]): int(point["data"] or 0) for point in values}
        except Exception as error:  # noqa: BLE001 - never read a changed shape as an empty hour
            raise WhoopPrivateApiError("WHOOP private heart rate has an unexpected shape") from error

    def sports_catalog(self, *, country_code: str = "US") -> Any:
        return self.get_json("/activities-service/v1/sports/history", {"countryCode": country_code})

    def journal_entries(self, *, day: str) -> Any:
        """The day's journal answers. The v2 ``behaviors`` path is only the catalog."""
        return self.get_json(f"/journal-service/v3/journals/drafts/mobile/{day}")

    def journal_behaviors(self, *, day: str) -> Any:
        return self.get_json(f"/journal-service/v2/journals/behaviors/user/{day}")

    def preferences(self) -> Any:
        return self.get_json("/users-service/v0/users/preference")

    def user_state(self) -> Any:
        return self.get_json("/activities-service/v1/user-state")

    # ---- tier 2: BFF endpoints (store raw; the shape is a UI payload) ----

    def trend(self, *, metric: str, end_date: str) -> Any:
        return self.get_json(f"/progression-service/v3/trends/{metric}", {"endDate": end_date})

    def stress(self, *, day: str) -> Any:
        return self.get_json(f"/health-service/v2/stress-bff/{day}")

    def cardio_details(self, *, activity_id: str) -> Any:
        return self.get_json("/core-details-bff/v1/cardio-details", {"activityId": activity_id})

    def sleep_deep_dive(self, *, day: str) -> Any:
        return self.get_json("/home-service/v1/deep-dive/sleep/last-night", {"date": day})

    def strain_deep_dive(self, *, day: str) -> Any:
        """The day's strain screen -- and the only carrier of the Strain Coach target.

        The ``SCORE_GAUGE`` item holds ``score_target`` plus
        ``lower_optimal_percentage`` / ``higher_optimal_percentage``. They are
        gauge FRACTIONS, not strain units: multiply by 21. There is no
        ``strain-coach`` service; twelve plausible names were probed on
        2026-08-23 and every one answered 404, so this endpoint is the only
        source. Days before the account's first cycle answer 200 with a null
        target, not an error.
        """
        return self.get_json("/home-service/v1/deep-dive/strain", {"date": day})

    def behavior_impact(self, *, day: str) -> Any:
        """WHOOP's own attribution of yesterday's journal behaviors to today's recovery.

        The journal answers are already ours; this is the analysis of them, and
        it is not reproducible from anything the warehouse stores.
        """
        return self.get_json(f"/behavior-impact-service/v1/impact/summary-card/{day}")

    def behavior_impact_summary(self) -> Any:
        """Every journal behavior's impact on recovery; some carry yes and no counts.

        The page as of now; WHOOP serves no past copy. The day card above only
        names the few behaviors of yesterday.
        """
        return self.get_json("/behavior-impact-service/v1/impact")

    def heart_rate_zones(self) -> Any:
        """The heart-rate limits of zones 0-5 now in force (they move with max heart rate)."""
        return self.get_json("/hr-zones-service/v1/bff/zones")

    def coach_context(self) -> Any:
        """What WHOOP's coach remembers about the member.

        The list only: opening one item (``context-detail/{id}``) marks it as
        seen, which is a write.
        """
        return self.get_json("/context-hub-bff/v1/context-hub/items")

    def health_tab(self) -> Any:
        """WHOOP Age, Pace of Aging and the Health Monitor's in-range statuses.

        Account state rather than a day, so it is stored under a fixed doc_key.
        """
        return self.get_json("/health-tab-bff/v1/health-tab")

    # ---- Healthspan, Advanced Labs, Health Monitor, WHOOP Coach ----------
    #
    # None of these is called by app.whoop.com (the web bundle has no
    # Healthspan at all); the paths come from the Android app's own string
    # table and were each confirmed against the live API on 2026-10-11. See
    # docs/whoop-private-api.md, "Healthspan, labs and the coach".

    def healthspan(self, *, day: str) -> Any:
        """The Healthspan screen for the week containing ``day``.

        WHOOP Age, Pace of Aging, every contributor's 6-month and 30-day value
        and its years of impact, and the coaching line under each. The payload's
        ``date_picker.previous_date_time`` names the prior week, which is how
        the history is walked back to the week the account finished
        calibrating. The bare path (no ``date``) is a 404.
        """
        return self.get_json("/healthspan-service/v1/healthspan/bff", {"date": day})

    def healthspan_bloodwork_insights(self, *, pillar: str) -> Any:
        """"Dive into the impact": the lab biomarkers WHOOP ties to one pillar.

        ``pillar`` is SLEEP, STRAIN or FITNESS -- the request path the
        Healthspan payload's own button carries.
        """
        return self.get_json(
            "/healthspan-service/v1/healthspan/bff/bloodwork-insights", {"healthspanPillar": pillar}
        )

    def health_monitor(self, *, day: str) -> Any:
        """The Health Monitor for one day: each vital against the member's own baseline band."""
        return self.get_json("/coaching-service/v1/health/bff/monitor", {"date": day})

    def advanced_labs_home(self) -> Any:
        return self.get_json("/advanced-labs-service/v1/advanced-labs")

    def advanced_labs_biomarkers_summary(self) -> Any:
        """Every biomarker's latest value, unit and status (OPTIMAL / SUFFICIENT / OUT_OF_RANGE)."""
        return self.get_json("/advanced-labs-service/v1/advanced-labs/biomarkers/summary")

    def advanced_labs_test_history(self) -> Any:
        """Every lab test on file, grouped by year; each item's ``id`` is a test id."""
        return self.get_json("/advanced-labs-service/v1/advanced-labs/tests/history/paginated")

    def advanced_labs_test(self, *, test_id: str) -> Any:
        """One test's result screen: every biomarker it measured, with value and status."""
        return self.get_json(f"/advanced-labs-service/v1/advanced-labs/tests/{test_id}")

    def biomarker_test(self, *, test_id: str) -> Any:
        """One test's record: ``test_date``, ``display_name``, source and status."""
        return self.get_json(f"/advanced-labs-service/v1/biomarker-tests/{test_id}")

    def advanced_labs_biomarker(self, *, biomarker_id: str) -> Any:
        """One biomarker's detail screen: its range bands, categories and WHOOP's explanation."""
        return self.get_json(f"/advanced-labs-service/v1/advanced-labs/biomarkers/{biomarker_id}")

    def advanced_labs_biomarker_recordings(self, *, biomarker_id: str) -> Any:
        """Every value ever recorded for one biomarker, across all tests."""
        return self.get_json(f"/advanced-labs-service/v1/advanced-labs/all_recordings/{biomarker_id}")

    def achievements_hub(self, *, tab: str) -> Any:
        return self.get_json("/milestones-service/v1/bff/milestones/hub", {"selectedTab": tab})

    def weekly_plan(self) -> Any:
        return self.get_json("/progression-service/v1/weekly-plan")

    def coach_conversations(self, *, next_token: str | None = None) -> Any:
        """One page of WHOOP Coach chat history, newest first.

        Pages carry ``next_token``; it is sent back as the ``next_token`` query
        parameter (``nextToken`` is silently ignored and returns page one again).
        """
        return self.get_json(
            "/ai-conversation-service/v1/conversations", {"next_token": next_token} if next_token else None
        )

    def coach_conversation(self, *, conversation_id: str) -> Any:
        """Every message in one coach conversation, in order. GET only: the
        ``ai-conversation-bff`` turn paths are POSTs that would write a turn."""
        return self.get_json(f"/ai-conversation-service/v2/conversation/{conversation_id}")

    # ---- Strength Trainer ---------------------------------------------------
    #
    # Found 2026-10-14 in the Android app's string table (5.472.0) under
    # ``weightlifting-service``; the 2026-08-23 probe guessed "strength" names
    # and found nothing. See docs/whoop-private-api.md, "Strength Trainer".

    def strength_workout(self, *, activity_id: str) -> Any:
        """The Strength Trainer log for one workout, or ``None`` if it has none.

        Exercises, sets, reps, weight (kg) and muscular-load (MSK) scores. A
        workout with no logged exercises answers 404, which is the normal case
        for a walk or a run, so it is not an error.
        """
        return self.get_json(
            f"/weightlifting-service/v2/weightlifting-workout/{activity_id}", not_found_ok=True
        )

    def strength_prs(self) -> Any:
        """Personal records per exercise (the Strength Trainer "PRs" screen)."""
        return self.get_json("/weightlifting-service/v3/prs")
