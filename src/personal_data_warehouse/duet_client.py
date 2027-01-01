"""The read-only claude.ai client for Duet. Every path it may ask for is listed here.

The login goes only to https://claude.ai, and redirects are never followed.
Artifact pages live on another host: those requests carry a short-lived page
token from the artifact's own manifest and never the login.
"""

from __future__ import annotations

from datetime import UTC, datetime
import json
import re
import time
from urllib.parse import quote

from curl_cffi import requests

from personal_data_warehouse import duet_store as store
from personal_data_warehouse_claude_desktop.api import DEFAULT_IMPERSONATE

CHANNELS = "/v1/code/channels"
SESSIONS = "/v1/code/sessions"
ROUTINES = "/v1/code/triggers"
FRAMES = "/api/frame"
_ID = r"[a-zA-Z0-9_-]+"
OUTPUT_ID = rf"{_ID}(?:\.{_ID})?"
_READ = re.compile(
    rf"/api/(?:account|organizations)|/api/organizations/{_ID}/chat_conversations(?:/{_ID})?"
    rf"|{CHANNELS}(?:/{_ID}(?:/timeline|/threads/{_ID}|/artifacts|/config"
    rf"|/attachments/{_ID}/content|/attached_outputs/{OUTPUT_ID})?)?"
    rf"|/v1/code/aibo/channels/{_ID}/tasks|{SESSIONS}(?:/{_ID}(?:/events)?)?|{ROUTINES}(?:/{_ID})?"
    rf"|{FRAMES}/(?:artifacts|versions/{_ID}|{_ID})"
)
# An escaped backslash, a whole surrogate pair, or half of one.
_ESCAPE = re.compile(r"\\\\|\\ud[89ab][0-9a-f]{2}\\ud[c-f][0-9a-f]{2}|(\\ud[89a-f][0-9a-f]{2})", re.I)
_SLUG = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


class ProtocolError(RuntimeError):
    pass


class LoginRequired(ProtocolError):
    pass


class Unavailable(ProtocolError):
    """The provider answered that it has no such item, usually because someone deleted it."""


class Refused(ProtocolError):
    """HTTP 400. Duet says this of a deleted thread, but also of any request it no longer understands."""


class RateLimited(ProtocolError):
    pass


class InvalidPage(ProtocolError):
    """An unsafe continuation must stop the walk before its checkpoint."""


def identifier(value, pattern=_ID):
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ProtocolError("Missing or invalid Duet identifier")
    return value


def whole_text(text):
    """JSON text without half characters. Duet cuts long output at any point, and
    Postgres refuses half an emoji, which would stop the whole poll.
    """
    return _ESCAPE.sub(lambda m: "\\ufffd" if m[1] else m[0], text)


def objects(value):
    if not isinstance(value, list) or not all(isinstance(x, dict) for x in value):
        raise ProtocolError("Invalid Duet list")
    return value


class Client:
    def __init__(self, key, *, transport=None, pages=None):
        if not key or re.search(r"[;\s\x00-\x1f\x7f]", key):
            raise LoginRequired(store.HINT)
        self._key = key
        self._transport = transport or requests.Session(impersonate=DEFAULT_IMPERSONATE)
        # A separate session, so no cookie can reach the host that serves artifact pages.
        self._pages = pages or requests.Session(impersonate=DEFAULT_IMPERSONATE)
        self._next = 0.0

    def get(self, path, org=None, **params):
        if not _READ.fullmatch(path):
            raise ProtocolError("Unexpected Duet path")
        return self._json(self._transport.get, path, org, params=params)

    def project_files(self, org, channel):
        path = f"/v1/code/aibo/channels/{identifier(channel)}/files/list"
        # Offered as a POST only. It takes no arguments and changes nothing.
        return self._json(self._transport.post, path, org, json={})

    def page_file(self, slug, version, path, token):
        """One file of one artifact version, as bytes."""
        if not (isinstance(path, str) and isinstance(token, str) and token) or not _SLUG.fullmatch(str(slug)):
            raise ProtocolError("Unexpected artifact page")
        if path.startswith("/") or "\\" in path or any(part in ("", ".", "..") for part in path.split("/")):
            raise ProtocolError("Unexpected artifact page")
        response = self._send(
            self._pages.get,
            f"https://{slug}.frame.claudeusercontent.com/_f/{identifier(version)}/{quote(path)}",
            params={"__frame_t": token},
            headers={
                "Origin": "https://claude.ai",
                "Sec-Fetch-Dest": "empty",
                "Sec-Fetch-Mode": "cors",
                "Sec-Fetch-Site": "cross-site",
            },
        )
        self._check(response.status_code)
        if self._key.encode() in response.content:
            raise ProtocolError("Unsafe Duet response")
        return response.content

    def _send(self, method, url, **options):
        time.sleep(max(0.0, self._next - time.monotonic()))
        self._next = time.monotonic() + 1
        try:
            return method(url, timeout=45, allow_redirects=False, **options)
        except requests.exceptions.RequestException:
            raise ProtocolError("Duet transport failure") from None

    def _check(self, status):
        if status == 429:
            raise RateLimited("Duet throttled the poll")
        if status == 400:
            raise Refused("Duet returned HTTP 400")
        if status in (404, 410):
            raise Unavailable(f"Duet returned HTTP {status}")
        if status != 200:
            raise ProtocolError(f"Duet returned HTTP {status}")

    def _json(self, method, path, org, **options):
        headers = {
            "Cookie": "sessionKey=" + self._key,
            "Accept": "application/json",
            "anthropic-client-platform": "web_claude_ai",
        }
        if org and path.startswith(FRAMES):
            # Artifacts are served by another application, which takes the organization as a parameter.
            headers["X-Frame-CP"] = "go"
            options["params"]["org"] = identifier(org)
        elif org:
            headers.update(
                {
                    "anthropic-version": "2023-06-01",
                    # Without the second name the routines address answers 404.
                    "anthropic-beta": "ccr-byoc-2025-07-29"
                    + (",ccr-triggers-2026-01-30" if path.startswith(ROUTINES) else ""),
                    "anthropic-client-feature": "ccr",
                    # Omitting this selects another application and succeeds with an empty list.
                    "anthropic-client-app": "com.anthropic.aibo.web",
                    "x-organization-uuid": identifier(org),
                }
            )
        response = self._send(method, "https://claude.ai" + path, headers=headers, **options)
        status = response.status_code
        if status in (401, 403) and path in ("/api/account", "/api/organizations"):
            raise LoginRequired(store.HINT)
        self._check(status)
        try:
            if self._key in response.text:
                raise ProtocolError("Unsafe Duet response")
            return json.loads(whole_text(response.text))
        except ValueError:
            raise ProtocolError("Invalid Duet JSON") from None

    def pages(self, path, org, *, field="data", limit=100, **params):
        seen = set()
        received = 0
        for _ in range(10000):
            token = params.get("cursor")
            seen.add(token)
            page = self.get(path, org, limit=limit, **params)
            if not isinstance(page, dict):
                raise InvalidPage("Expected a Duet page")
            rows = objects(page.get(field))
            received += len(rows)
            following = page.get("next_cursor")
            for key in ("next_cursor", "resume_cursor"):
                token = page.get(key)
                if token is not None and (not isinstance(token, str) or not token.strip()):
                    raise InvalidPage("Invalid Duet cursor")
            if following and (not isinstance(following, str) or following in seen or not rows):
                raise InvalidPage("Invalid Duet continuation")
            if not following and (page.get("truncated") or page.get("has_more")):
                raise InvalidPage("Truncated Duet listing")
            if not following and path.endswith("/artifacts") and page.get("total", received) != received:
                raise InvalidPage("Incomplete Duet artifact listing")
            yield page
            if not following:
                return
            params["cursor"] = following
        raise InvalidPage("Duet page budget exceeded")


def timestamp(value):
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is not None:
            return stamp.astimezone(UTC)
    except (TypeError, ValueError):
        pass
    raise ProtocolError("Invalid Duet timestamp")
