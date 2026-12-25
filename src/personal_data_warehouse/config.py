from __future__ import annotations

from dataclasses import dataclass, field
import base64
import os
import re
import socket
import ipaddress
from urllib.parse import urlsplit

from dotenv import load_dotenv
from personal_data_warehouse.objectstore.spec import S3Connection

from personal_data_warehouse.agent_runner import (
    DEFAULT_AGENT_REASONING_EFFORT,
    default_agent_docker_image,
    default_agent_model,
    default_agent_tool_proxy_public_host,
)

GMAIL_READONLY_SCOPE = "https://www.googleapis.com/auth/gmail.readonly"
GMAIL_MODIFY_SCOPE = "https://www.googleapis.com/auth/gmail.modify"
GMAIL_COMPOSE_SCOPE = "https://www.googleapis.com/auth/gmail.compose"
# Filters (users.settings.filters.create/delete) need this; labels do not.
GMAIL_SETTINGS_BASIC_SCOPE = "https://www.googleapis.com/auth/gmail.settings.basic"
CALENDAR_READONLY_SCOPE = "https://www.googleapis.com/auth/calendar.readonly"
CALENDAR_MUTATION_SCOPE = "https://www.googleapis.com/auth/calendar"
CONTACTS_READONLY_SCOPE = "https://www.googleapis.com/auth/contacts.readonly"
CONTACTS_SCOPE = "https://www.googleapis.com/auth/contacts"
GOOGLE_DRIVE_SCOPE = "https://www.googleapis.com/auth/drive"
DEFAULT_GMAIL_PAGE_SIZE = 500
DEFAULT_GMAIL_ATTACHMENT_MAX_BYTES = 25 * 1024 * 1024
DEFAULT_GMAIL_ATTACHMENT_TEXT_MAX_CHARS = 1_000_000
DEFAULT_GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE = 100
DEFAULT_GMAIL_ATTACHMENT_BACKFILL_CONCURRENCY = 8
DEFAULT_GMAIL_ATTACHMENT_STORAGE_BACKEND = "google_drive"
GMAIL_ATTACHMENT_STORAGE_BACKENDS = ("none", "google_drive")
DEFAULT_CALENDAR_PAGE_SIZE = 2500
DEFAULT_CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS = 365
DEFAULT_CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS = 365
DEFAULT_CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES = 60
DEFAULT_CONTACT_PAGE_SIZE = 1000
DEFAULT_SLACK_PAGE_SIZE = 200
DEFAULT_SLACK_LOOKBACK_DAYS = 14
DEFAULT_SLACK_THREAD_AUDIT_DAYS = 30
DEFAULT_VOICE_MEMOS_EXTENSIONS = (".m4a", ".qta")
DEFAULT_VOICE_MEMOS_STORAGE_BACKEND = "google_drive"
DEFAULT_VOICE_MEMOS_TRANSCRIPTION_PROVIDER = "assemblyai"
DEFAULT_APPLE_NOTES_STORE_PATH = "~/Library/Group Containers/group.com.apple.notes/NoteStore.sqlite"
DEFAULT_APPLE_NOTES_STORAGE_BACKEND = "google_drive"
DEFAULT_APPLE_MESSAGES_STORE_PATH = "~/Library/Messages/chat.db"
DEFAULT_APPLE_MESSAGES_STORAGE_BACKEND = "google_drive"
DEFAULT_APPLE_CONTACTS_STORE_PATH = "~/Library/Application Support/AddressBook"
DEFAULT_APPLE_CONTACTS_STORAGE_BACKEND = "google_drive"
DEFAULT_APPLE_PHOTOS_LIBRARY_PATH = "~/Pictures/Photos Library.photoslibrary"
DEFAULT_PHOTOS_STORAGE_BACKEND = "google_drive"
DEFAULT_APPLE_MESSAGES_ATTACHMENT_BYTES_PER_RUN = 512 * 1024 * 1024
DEFAULT_APPLE_MESSAGES_ATTACHMENT_COUNT_PER_RUN = 200
DEFAULT_APPLE_MESSAGES_UPLOAD_WORKERS = 4
DEFAULT_WHATSAPP_SESSION_PATH = "~/.cache/personal-data-warehouse/whatsapp-session.sqlite3"
DEFAULT_WHATSAPP_SESSION_KEY = "default"
DEFAULT_WHATSAPP_STORAGE_BACKEND = "google_drive"
DEFAULT_WHATSAPP_MEDIA_BYTES_PER_FLUSH = 512 * 1024 * 1024
DEFAULT_WHATSAPP_MEDIA_COUNT_PER_FLUSH = 200
DEFAULT_WHATSAPP_FLUSH_INTERVAL_SECONDS = 20
# Bounded client run window; must stay below Dagster run_monitoring
# max_runtime_seconds (14400 in docker/dagster.yaml) so runs end cleanly and
# the keepalive sensor relaunches them.
DEFAULT_WHATSAPP_CLIENT_RUN_SECONDS = 10800
DEFAULT_WHATSAPP_CLIENT_ENABLED = True
DEFAULT_AGENT_SESSIONS_STORAGE_BACKEND = "google_drive"
DEFAULT_AGENT_SESSIONS_CLAUDE_PROJECTS_DIR = "~/.claude/projects"
DEFAULT_AGENT_SESSIONS_CODEX_SESSIONS_DIR = "~/.codex/sessions"
DEFAULT_AGENT_SESSIONS_OPENCLAW_SESSIONS_DIR = "~/.openclaw/agents/main/sessions"
DEFAULT_AGENT_SESSIONS_PI_SESSIONS_DIR = "~/.pi/agent/sessions"
DEFAULT_CHATGPT_POLL_INTERVAL_SECONDS = 300
DEFAULT_CHATGPT_PAGE_SIZE = 28
DEFAULT_CHATGPT_BASE_URL = "https://chatgpt.com"
DEFAULT_CHATGPT_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_CHATGPT_CLIENT_ENABLED = True
DEFAULT_RESIDEO_POLL_INTERVAL_SECONDS = 300
DEFAULT_RESIDEO_REQUEST_TIMEOUT_SECONDS = 30
#: The one Resideo account; a label, like the printer's account.
RESIDEO_ACCOUNT = "home"
#: comma keeps a free account's drives for about three days; poll well inside that.
DEFAULT_COMMA_POLL_INTERVAL_SECONDS = 900
DEFAULT_COMMA_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_HACKER_NEWS_API_BASE_URL = "https://hacker-news.firebaseio.com/v0"
DEFAULT_HACKER_NEWS_SITE_BASE_URL = "https://news.ycombinator.com"
DEFAULT_HACKER_NEWS_POLL_INTERVAL_SECONDS = 1800
DEFAULT_HACKER_NEWS_MAX_ITEM_FETCHES_PER_RUN = 3000
DEFAULT_HACKER_NEWS_MAX_LIST_PAGES_PER_RUN = 40
DEFAULT_HACKER_NEWS_FULL_WALK_INTERVAL_SECONDS = 7 * 24 * 3600
DEFAULT_HACKER_NEWS_LIVE_WINDOW_DAYS = 3
DEFAULT_HACKER_NEWS_REFRESH_MIN_AGE_HOURS = 6
DEFAULT_HACKER_NEWS_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_GITHUB_API_BASE_URL = "https://api.github.com"
DEFAULT_GITHUB_POLL_INTERVAL_SECONDS = 900
DEFAULT_GITHUB_MAX_REQUESTS_PER_RUN = 1500
DEFAULT_GITHUB_MAX_RUN_SECONDS = 600
DEFAULT_GITHUB_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_INTELLIGENCE_POLL_INTERVAL_SECONDS = 300
DEFAULT_INTELLIGENCE_PAGE_SIZE = 1000
DEFAULT_INTELLIGENCE_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_WHOOP_BASE_URL = "https://api.prod.whoop.com/developer"
DEFAULT_WHOOP_AUTH_URL = "https://api.prod.whoop.com/oauth/oauth2/auth"
DEFAULT_WHOOP_TOKEN_URL = "https://api.prod.whoop.com/oauth/oauth2/token"
DEFAULT_WHOOP_REDIRECT_URI = "http://localhost:8080/callback"
DEFAULT_WHOOP_SCOPES = (
    "offline",
    "read:profile",
    "read:body_measurement",
    "read:cycles",
    "read:recovery",
    "read:sleep",
    "read:workout",
)
DEFAULT_WHOOP_PAGE_SIZE = 25
DEFAULT_WHOOP_INCREMENTAL_LOOKBACK_DAYS = 14
DEFAULT_WHOOP_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_WHOOP_MAX_RATE_LIMIT_SLEEP_SECONDS = 120
DEFAULT_WHOOP_ENABLED = True
# The private (app) API. Its base URL is deliberately NOT the public API's
# /developer prefix: these are app.whoop.com's own endpoints.
DEFAULT_WHOOP_PRIVATE_BASE_URL = "https://api.prod.whoop.com"
DEFAULT_WHOOP_PRIVATE_ENABLED = True
DEFAULT_WHOOP_PRIVATE_SESSION_KEY = "default"
DEFAULT_WHOOP_PRIVATE_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_WHOOP_PRIVATE_INCREMENTAL_LOOKBACK_DAYS = 2
DEFAULT_WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS = 14
# The floor a backfill walks back to. WHOOP's own history starts well after
# this, so an early floor costs one empty window, not a wrong answer.
DEFAULT_WHOOP_PRIVATE_FULL_SYNC_START = "2015-01-01T00:00:00Z"
DEFAULT_WHOOP_PRIVATE_CYCLES_PAGE_LIMIT = 25
# Heart rate is the expensive collection: six-second grain is 14,400 points a
# day, and one six-hour chunk is 3,600 of them (~150 KB of JSON). One run covers
# `chunk_hours * chunks_per_run` of backfill plus the recent window.
#
# 48 chunks is twelve days a run. That is sized against the WALK, not the tick:
# the private API allows 2,000 requests per five minutes and a run spends ~49 of
# them, so the limit is nowhere near the binding constraint -- what matters is
# that a year of history is ~30 runs rather than ~180, so a grain change or a
# fresh account is hours of catching up instead of days.
DEFAULT_WHOOP_PRIVATE_HEART_RATE_CHUNK_HOURS = 6
DEFAULT_WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN = 48
DEFAULT_WHOOP_PRIVATE_HEART_RATE_RECENT_HOURS = 6
#: Requests a run may spend on the one-second heart rate, after everything else
#: is synced. 0 pauses it. At one request a second this is ten minutes of a
#: fifteen-minute tick; whoop_private_sync stops it earlier when the next is near.
DEFAULT_WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN = 600
DEFAULT_WHOOP_PRIVATE_JOURNAL_DAYS_PER_RUN = 7
DEFAULT_WHOOP_PRIVATE_DOCUMENTS_LOOKBACK_DAYS = 3
#: Historic days walked per run, on top of the lookback window. All four
#: day-keyed document kinds are backfilled, so this is ~4x that many requests
#: against a 2,000-per-five-minute limit -- comfortable -- but it is BYTES that
#: set this number, not requests: a recent `stress` day is ~1.7 MB, so 20 days
#: is ~50 MB of payload per run. At 20 a year of history lands in about 18 runs
#: of the */15 schedule, which is the dial to turn down if the pull ever needs
#: to be lighter.
DEFAULT_WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN = 20
DEFAULT_WHOOP_PRIVATE_MAX_SLEEP_EVENT_REQUESTS = 25
DEFAULT_WHOOP_PRIVATE_MAX_WORKOUT_REQUESTS = 25
DEFAULT_WHOOP_PRIVATE_SPORTS_COUNTRY_CODE = "US"
#: progression-service trend names that answer 200. RESTING_HEART_RATE is not
#: one of them (HTTP 400), so do not add it back without re-probing.
#: Deliberately NOT the full 36-key list the 400 error advertises: DAY_STRAIN,
#: RECOVERY, RHR, RESPIRATORY_RATE, SLEEP_PERFORMANCE, SLEEP_EFFICIENCY,
#: TIME_IN_BED, AVERAGE_HR, SLEEP_DEBT_POST and SLEEP_CONSISTENCY are already
#: typed columns on base_whoop/base_whoop_private at better grain, and each
#: trend costs ~120 KB of chart scaffolding to restate them.
DEFAULT_WHOOP_PRIVATE_TREND_METRICS = (
    "VO2_MAX",
    "WEIGHT",
    "BODY_COMPOSITION",
    "STEPS",
    "CALORIES",
    "HRV",
    "STRESS_DURING_SLEEP",
    # WHOOP Age and Pace of Aging have no other home in the warehouse, and one
    # call carries the whole series rather than a single day.
    "WHOOP_AGE",
    "PACE_OF_AGING",
)
DEFAULT_CLAUDE_DESKTOP_BASE_URL = "https://claude.ai"
DEFAULT_CLAUDE_DESKTOP_ENABLED = True
DEFAULT_ALICE_BASE_URL = "https://aliceapp.ai"
DEFAULT_ALICE_STORAGE_BACKEND = "google_drive"
DEFAULT_ALICE_REQUEST_TIMEOUT_SECONDS = 120
DEFAULT_GOOGLE_DRIVE_SOURCE_ENABLED = True
DEFAULT_GOOGLE_DRIVE_SOURCE_TEXT_MAX_CHARS = 5_000_000
DEFAULT_GOOGLE_DRIVE_SOURCE_EXTRACT_MAX_BYTES = 25 * 1024 * 1024
DEFAULT_GOOGLE_DRIVE_SOURCE_FILES_PER_RUN = 5000
DEFAULT_GOOGLE_DRIVE_SOURCE_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_PLAID_ENVIRONMENT = "development"
DEFAULT_PLAID_PRODUCTS = ("transactions", "investments", "liabilities")
DEFAULT_PLAID_COUNTRY_CODES = ("US",)
DEFAULT_PLAID_CLIENT_NAME = "Personal Data Warehouse"
DEFAULT_PLAID_REQUEST_TIMEOUT_SECONDS = 30
DEFAULT_PLAID_TRANSACTIONS_LOOKBACK_DAYS = 730
MAX_PLAID_TRANSACTIONS_LOOKBACK_DAYS = 730
PLAID_ENVIRONMENTS = ("sandbox", "development", "production")
DEFAULT_SIMPLEFIN_LOOKBACK_DAYS = 365
DEFAULT_SIMPLEFIN_WINDOW_DAYS = 60
DEFAULT_SIMPLEFIN_OVERLAP_DAYS = 7
DEFAULT_SIMPLEFIN_REQUEST_TIMEOUT_SECONDS = 60
PLAID_SUPPORTED_PRODUCTS = ("transactions", "investments", "liabilities")
DEFAULT_ASSEMBLYAI_BASE_URL = "https://api.assemblyai.com"
DEFAULT_ASSEMBLYAI_POLL_INTERVAL_SECONDS = 5
DEFAULT_ASSEMBLYAI_TIMEOUT_SECONDS = 1800
DEFAULT_ASSEMBLYAI_MIN_SPEAKERS_EXPECTED = 1
DEFAULT_ASSEMBLYAI_MAX_SPEAKERS_EXPECTED = 8
DEFAULT_AGENT_PROVIDER = "codex"
DEFAULT_AGENT_AUTH_VOLUME = "pdw-agent-auth"
DEFAULT_AGENT_RUNS_VOLUME = "pdw-agent-runs"
DEFAULT_AGENT_RUNS_DIR = ".agent-runs"
DEFAULT_AGENT_TIMEOUT_SECONDS = 1800
DEFAULT_AGENT_DOCKER_NETWORK = "bridge"
DEFAULT_AGENT_DOCKER_MEMORY = "4g"
DEFAULT_AGENT_DOCKER_CPUS = "2"
DEFAULT_AGENT_DOCKER_PIDS_LIMIT = 512
DEFAULT_AGENT_TOOL_PROXY_BIND_HOST = "0.0.0.0"
DEFAULT_AGENT_TOOL_PROXY_PUBLIC_HOST = "host.docker.internal"


def _parse_csv_env(value: str | None) -> tuple[str, ...]:
    if not value:
        return ()
    return tuple(item.strip() for item in value.split(",") if item.strip())


def _parse_bool_env(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _local_device_name() -> str:
    # The short hostname identifies which machine an agent session was recorded
    # on, so logs from every device coexist in one warehouse.
    name = socket.gethostname().strip()
    return name.split(".")[0] if name else "unknown-device"


def _parse_optional_int_env(name: str, default: int | None) -> int | None:
    value = os.getenv(name)
    if value is None:
        return default
    if not value.strip():
        return None
    return int(value)


def _json_env_value(name: str) -> str | None:
    value = os.getenv(name)
    if value:
        return value
    encoded_value = os.getenv(f"{name}_B64")
    if encoded_value:
        return base64.b64decode(encoded_value).decode("utf-8")
    return None


def env_slug(value: str) -> str:
    return re.sub(r"[^a-zA-Z0-9]+", "_", value).strip("_").upper() or "ACCOUNT"


def email_domain(email_address: str) -> str:
    _, separator, domain = email_address.strip().lower().partition("@")
    if not separator or not domain:
        raise ValueError(f"{email_address} is not a valid email address")
    return domain


@dataclass(frozen=True)
class GmailAccount:
    email_address: str


@dataclass(frozen=True)
class CalendarAccount:
    email_address: str
    calendar_ids: tuple[str, ...]
    #: No explicit list was configured: also sync every calendar this account owns.
    discover_own: bool = False


@dataclass(frozen=True)
class ContactGoogleAccount:
    email_address: str


@dataclass(frozen=True)
class SlackAccount:
    account: str
    token: str
    team_id: str | None


@dataclass(frozen=True)
class VoiceMemosConfig:
    account: str
    recordings_path: str
    extensions: tuple[str, ...]
    storage_backend: str
    google_drive_folder_id: str
    transcription_provider: str = DEFAULT_VOICE_MEMOS_TRANSCRIPTION_PROVIDER


@dataclass(frozen=True)
class AppleNotesConfig:
    account: str
    store_path: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class AppleMessagesConfig:
    account: str
    store_path: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str
    attachment_bytes_per_run: int = DEFAULT_APPLE_MESSAGES_ATTACHMENT_BYTES_PER_RUN
    attachment_count_per_run: int = DEFAULT_APPLE_MESSAGES_ATTACHMENT_COUNT_PER_RUN
    upload_workers: int = DEFAULT_APPLE_MESSAGES_UPLOAD_WORKERS


@dataclass(frozen=True)
class AppleContactsConfig:
    account: str
    store_path: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class XConfig:
    """Where the Mac X uploader's batches land (via the app)."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class AndroidNotificationsConfig:
    """Where the phone's notification uploader's batches land (via the app)."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class AndroidMessagesConfig:
    """Where the phone's message uploader's batches land (via the app)."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class AndroidScreenTimeConfig:
    """Where the Android devices' screen time uploaders' batches land (via the app)."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class OpenWhoopConfig:
    """Where the phone's OpenWhoop uploader's batches land (via the app)."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class AndroidLocationConfig:
    """Where the Android devices' location uploaders' batches land (via the app)."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class ScansConfig:
    """Where the scanner uploader's PDFs and scan records land (via the app)."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class BrowserHistoryConfig:
    """Where the Mac browser-history uploader's batches land (via the app)."""

    account: str
    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class PhotosConfig:
    account: str
    library_path: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class ManualFinanceConfig:
    account: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class WhatsAppConfig:
    account: str
    session_path: str
    session_key: str
    client_id: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str
    client_enabled: bool = False
    pair_phone: str = ""
    flush_interval_seconds: int = DEFAULT_WHATSAPP_FLUSH_INTERVAL_SECONDS
    client_run_seconds: int = DEFAULT_WHATSAPP_CLIENT_RUN_SECONDS
    media_bytes_per_flush: int = DEFAULT_WHATSAPP_MEDIA_BYTES_PER_FLUSH
    media_count_per_flush: int = DEFAULT_WHATSAPP_MEDIA_COUNT_PER_FLUSH
    download_history_media: bool = True


@dataclass(frozen=True)
class AgentSessionsConfig:
    account: str
    device: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str
    claude_projects_dir: str
    codex_sessions_dir: str
    openclaw_sessions_dir: str
    pi_sessions_dir: str


@dataclass(frozen=True)
class ChatGPTConfig:
    """Server-side polling of the consumer ChatGPT backend API.

    The session credential itself is not held here; it lives in the
    ``chatgpt_sessions`` Postgres table, published by ``pdw chatgpt
    publish-session``. This is just the poller's behavior knobs.
    """

    account: str
    session_key: str = "default"
    client_enabled: bool = True
    poll_interval_seconds: int = DEFAULT_CHATGPT_POLL_INTERVAL_SECONDS
    page_size: int = DEFAULT_CHATGPT_PAGE_SIZE
    max_conversations_per_run: int = 0
    base_url: str = DEFAULT_CHATGPT_BASE_URL
    request_timeout_seconds: int = DEFAULT_CHATGPT_REQUEST_TIMEOUT_SECONDS


@dataclass(frozen=True)
class ClaudeDesktopConfig:
    """Serverside config for the Claude Desktop (claude.ai) conversation poller.

    Auth happens clientside in the Go ``pdw`` CLI (it extracts the sessionKey
    from the desktop app's cookie jar and pushes it to the app), so the cookie
    path / Keychain knobs live there, not here. This config drives the serverside
    Dagster poller: ``account`` keys the stored credential + cursor, ``org_id``
    optionally overrides the org from the credential, and ``base_url``/``enabled``
    control polling.
    """

    account: str
    device: str
    base_url: str
    enabled: bool
    org_id: str


@dataclass(frozen=True)
class AliceVoiceRecordingsConfig:
    account: str
    key_id: str
    secret_key: str
    base_url: str
    storage_backend: str
    google_drive_account: str
    google_drive_folder_id: str
    request_timeout_seconds: int = DEFAULT_ALICE_REQUEST_TIMEOUT_SECONDS


@dataclass(frozen=True)
class WhoopConfig:
    account: str
    token_json: str
    client_id: str = ""
    client_secret: str = ""
    redirect_uri: str = DEFAULT_WHOOP_REDIRECT_URI
    scopes: tuple[str, ...] = DEFAULT_WHOOP_SCOPES
    base_url: str = DEFAULT_WHOOP_BASE_URL
    auth_url: str = DEFAULT_WHOOP_AUTH_URL
    token_url: str = DEFAULT_WHOOP_TOKEN_URL
    page_size: int = DEFAULT_WHOOP_PAGE_SIZE
    incremental_lookback_days: int = DEFAULT_WHOOP_INCREMENTAL_LOOKBACK_DAYS
    full_sync_start: str = ""
    force_full_sync: bool = False
    request_timeout_seconds: int = DEFAULT_WHOOP_REQUEST_TIMEOUT_SECONDS
    max_rate_limit_sleep_seconds: int = DEFAULT_WHOOP_MAX_RATE_LIMIT_SLEEP_SECONDS
    enabled: bool = True


@dataclass(frozen=True)
class GitHubConfig:
    """The GitHub source: the account's commits, issues, PRs, reviews and comments.

    ``account`` is the GitHub LOGIN. Credentials, in order of preference:
    ``tokens`` (``GITHUB_SOURCE_TOKENS``, comma-separated: a fine-grained token sees one
    owner's private repositories, so two owners take two tokens), else a
    read-only proxy (``GITHUB_PROXY_BASE_URL`` + ``GITHUB_PROXY_API_KEY``,
    public data only), else anonymous api.github.com (60 requests an hour).
    """

    account: str
    tokens: tuple[str, ...] = field(default=(), repr=False)
    proxy_base_url: str = ""
    proxy_api_key: str = field(default="", repr=False)
    api_base_url: str = DEFAULT_GITHUB_API_BASE_URL
    poll_interval_seconds: int = DEFAULT_GITHUB_POLL_INTERVAL_SECONDS
    max_requests_per_run: int = DEFAULT_GITHUB_MAX_REQUESTS_PER_RUN
    max_run_seconds: int = DEFAULT_GITHUB_MAX_RUN_SECONDS
    request_timeout_seconds: int = DEFAULT_GITHUB_REQUEST_TIMEOUT_SECONDS
    enabled: bool = True


@dataclass(frozen=True)
class IntelligenceConfig:
    """The Intelligence bot metadata and transcript poller.

    Reads ``bots``, ``bot_turns``, ``bot_messages``, and ``transcript_entries``
    from the Intelligence ``/api/sql`` endpoint using a host key or read-only
    Bearer token (``INTELLIGENCE_API_KEY``).
    """

    account: str
    base_url: str
    api_key: str = field(repr=False)
    poll_interval_seconds: int = DEFAULT_INTELLIGENCE_POLL_INTERVAL_SECONDS
    page_size: int = DEFAULT_INTELLIGENCE_PAGE_SIZE
    request_timeout_seconds: int = DEFAULT_INTELLIGENCE_REQUEST_TIMEOUT_SECONDS
    verify_tls: bool = True
    enabled: bool = True


@dataclass(frozen=True)
class ResideoConfig:
    """The thermostat poller and worker. The credential is in private.resideo_oauth_tokens."""

    subscription_key: str
    account: str = RESIDEO_ACCOUNT
    enabled: bool = True
    poll_interval_seconds: int = DEFAULT_RESIDEO_POLL_INTERVAL_SECONDS
    request_timeout_seconds: int = DEFAULT_RESIDEO_REQUEST_TIMEOUT_SECONDS


@dataclass(frozen=True)
class CommaConfig:
    """The comma.ai drive poller. ``token`` is comma connect's 90-day JWT (COMMA_API_TOKEN)."""

    token: str
    enabled: bool = True
    poll_interval_seconds: int = DEFAULT_COMMA_POLL_INTERVAL_SECONDS
    request_timeout_seconds: int = DEFAULT_COMMA_REQUEST_TIMEOUT_SECONDS


@dataclass(frozen=True)
class HackerNewsConfig:
    """The Hacker News source: public API items plus the account's lists.

    ``account`` is the HN USERNAME (it keys every row and the self/direct
    tiers), not an email. The login-only lists read the cookie published by
    ``pdw hn publish-session`` into ``private.hacker_news_sessions``.
    """

    account: str
    session_key: str = "default"
    api_base_url: str = DEFAULT_HACKER_NEWS_API_BASE_URL
    site_base_url: str = DEFAULT_HACKER_NEWS_SITE_BASE_URL
    poll_interval_seconds: int = DEFAULT_HACKER_NEWS_POLL_INTERVAL_SECONDS
    max_item_fetches_per_run: int = DEFAULT_HACKER_NEWS_MAX_ITEM_FETCHES_PER_RUN
    max_list_pages_per_run: int = DEFAULT_HACKER_NEWS_MAX_LIST_PAGES_PER_RUN
    full_walk_interval_seconds: int = DEFAULT_HACKER_NEWS_FULL_WALK_INTERVAL_SECONDS
    live_window_days: int = DEFAULT_HACKER_NEWS_LIVE_WINDOW_DAYS
    refresh_min_age_hours: int = DEFAULT_HACKER_NEWS_REFRESH_MIN_AGE_HOURS
    request_timeout_seconds: int = DEFAULT_HACKER_NEWS_REQUEST_TIMEOUT_SECONDS
    enabled: bool = True


@dataclass(frozen=True)
class WhoopPrivateConfig:
    """The WHOOP private (app) API sync.

    It holds no client id or secret: the credential is a browser session
    published by `pdw whoop publish-session` and stored in
    ``private.whoop_private_sessions``, which the sync rotates for itself.
    """

    account: str
    session_key: str = DEFAULT_WHOOP_PRIVATE_SESSION_KEY
    base_url: str = DEFAULT_WHOOP_PRIVATE_BASE_URL
    request_timeout_seconds: int = DEFAULT_WHOOP_PRIVATE_REQUEST_TIMEOUT_SECONDS
    incremental_lookback_days: int = DEFAULT_WHOOP_PRIVATE_INCREMENTAL_LOOKBACK_DAYS
    backfill_window_days: int = DEFAULT_WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS
    full_sync_start: str = DEFAULT_WHOOP_PRIVATE_FULL_SYNC_START
    force_full_sync: bool = False
    cycles_page_limit: int = DEFAULT_WHOOP_PRIVATE_CYCLES_PAGE_LIMIT
    heart_rate_chunk_hours: int = DEFAULT_WHOOP_PRIVATE_HEART_RATE_CHUNK_HOURS
    heart_rate_chunks_per_run: int = DEFAULT_WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN
    heart_rate_recent_hours: int = DEFAULT_WHOOP_PRIVATE_HEART_RATE_RECENT_HOURS
    heart_rate_seconds_requests_per_run: int = DEFAULT_WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN
    journal_days_per_run: int = DEFAULT_WHOOP_PRIVATE_JOURNAL_DAYS_PER_RUN
    documents_lookback_days: int = DEFAULT_WHOOP_PRIVATE_DOCUMENTS_LOOKBACK_DAYS
    documents_backfill_days_per_run: int = DEFAULT_WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN
    max_sleep_event_requests: int = DEFAULT_WHOOP_PRIVATE_MAX_SLEEP_EVENT_REQUESTS
    max_workout_requests: int = DEFAULT_WHOOP_PRIVATE_MAX_WORKOUT_REQUESTS
    sports_country_code: str = DEFAULT_WHOOP_PRIVATE_SPORTS_COUNTRY_CODE
    trend_metrics: tuple[str, ...] = DEFAULT_WHOOP_PRIVATE_TREND_METRICS
    enabled: bool = DEFAULT_WHOOP_PRIVATE_ENABLED


@dataclass(frozen=True)
class GoogleDriveSourceConfig:
    accounts: tuple[str, ...]
    exclude_folder_ids: tuple[str, ...] = ()
    exclude_path_globs: tuple[str, ...] = ()
    include_shared_with_me: bool = False
    include_shared_drives: bool = False
    text_max_chars: int = DEFAULT_GOOGLE_DRIVE_SOURCE_TEXT_MAX_CHARS
    extract_max_bytes: int = DEFAULT_GOOGLE_DRIVE_SOURCE_EXTRACT_MAX_BYTES
    files_per_run: int = DEFAULT_GOOGLE_DRIVE_SOURCE_FILES_PER_RUN
    request_timeout_seconds: int = DEFAULT_GOOGLE_DRIVE_SOURCE_REQUEST_TIMEOUT_SECONDS


@dataclass(frozen=True)
class PlaidConfig:
    account: str
    client_id: str
    secret: str
    environment: str = DEFAULT_PLAID_ENVIRONMENT
    products: tuple[str, ...] = DEFAULT_PLAID_PRODUCTS
    country_codes: tuple[str, ...] = DEFAULT_PLAID_COUNTRY_CODES
    client_name: str = DEFAULT_PLAID_CLIENT_NAME
    language: str = "en"
    redirect_uri: str = ""
    webhook: str = ""
    base_url: str = ""
    request_timeout_seconds: int = DEFAULT_PLAID_REQUEST_TIMEOUT_SECONDS
    transactions_lookback_days: int = DEFAULT_PLAID_TRANSACTIONS_LOOKBACK_DAYS


@dataclass(frozen=True)
class SimpleFINConfig:
    """The SimpleFIN Bridge access URL and how far back to walk it.

    ``access_url`` is the claimed ``https://user:pass@host/simplefin`` URL — the
    one-time setup token is exchanged for it with
    ``uv run python -m personal_data_warehouse.simplefin_sync claim``; a setup
    token can only be claimed once, so the access URL is what gets configured.
    ``account`` is the OWNER label the rows are keyed by; it must equal the
    Plaid owner label so the finance ledger can resolve both providers'
    accounts onto one logical account.
    """

    account: str
    access_url: str
    lookback_days: int = DEFAULT_SIMPLEFIN_LOOKBACK_DAYS
    window_days: int = DEFAULT_SIMPLEFIN_WINDOW_DAYS
    overlap_days: int = DEFAULT_SIMPLEFIN_OVERLAP_DAYS
    request_timeout_seconds: int = DEFAULT_SIMPLEFIN_REQUEST_TIMEOUT_SECONDS


@dataclass(frozen=True)
class AssemblyAIConfig:
    api_key: str
    base_url: str = DEFAULT_ASSEMBLYAI_BASE_URL
    poll_interval_seconds: int = DEFAULT_ASSEMBLYAI_POLL_INTERVAL_SECONDS
    timeout_seconds: int = DEFAULT_ASSEMBLYAI_TIMEOUT_SECONDS
    min_speakers_expected: int | None = DEFAULT_ASSEMBLYAI_MIN_SPEAKERS_EXPECTED
    max_speakers_expected: int | None = DEFAULT_ASSEMBLYAI_MAX_SPEAKERS_EXPECTED


@dataclass(frozen=True)
class AgentConfig:
    provider: str
    model: str
    docker_image: str
    reasoning_effort: str = DEFAULT_AGENT_REASONING_EFFORT
    auth_volume: str = DEFAULT_AGENT_AUTH_VOLUME
    runs_volume: str = DEFAULT_AGENT_RUNS_VOLUME
    runs_dir: str = DEFAULT_AGENT_RUNS_DIR
    timeout_seconds: int = DEFAULT_AGENT_TIMEOUT_SECONDS
    docker_network: str = DEFAULT_AGENT_DOCKER_NETWORK
    docker_memory: str = DEFAULT_AGENT_DOCKER_MEMORY
    docker_cpus: str = DEFAULT_AGENT_DOCKER_CPUS
    docker_pids_limit: int = DEFAULT_AGENT_DOCKER_PIDS_LIMIT
    tool_proxy_bind_host: str = DEFAULT_AGENT_TOOL_PROXY_BIND_HOST
    tool_proxy_public_host: str = DEFAULT_AGENT_TOOL_PROXY_PUBLIC_HOST


@dataclass(frozen=True)
class Settings:
    gmail_accounts: tuple[GmailAccount, ...]
    gmail_oauth_client_secrets_json: str | None
    gmail_scopes: tuple[str, ...]
    gmail_page_size: int
    gmail_include_spam_trash: bool
    gmail_force_full_sync: bool
    gmail_full_sync_query: str | None
    gmail_attachment_max_bytes: int
    gmail_attachment_text_max_chars: int
    gmail_attachment_backfill_batch_size: int
    slack_accounts: tuple[SlackAccount, ...]
    slack_page_size: int
    slack_lookback_days: int
    slack_thread_audit_days: int
    slack_force_full_sync: bool
    gmail_mutation_scopes: tuple[str, ...] = (GMAIL_MODIFY_SCOPE,)
    gmail_compose_scopes: tuple[str, ...] = (GMAIL_COMPOSE_SCOPE,)
    # Requested only by gmail.*_filter mutations, never added to
    # gmail_mutation_scopes: asking for a scope the refresh token lacks fails
    # the refresh, so a shared scope would block every archive and send until
    # the account is re-consented.
    gmail_settings_scopes: tuple[str, ...] = (GMAIL_SETTINGS_BASIC_SCOPE,)
    google_scopes: tuple[str, ...] = (GMAIL_READONLY_SCOPE, CALENDAR_READONLY_SCOPE)
    calendar_accounts: tuple[CalendarAccount, ...] = ()
    calendar_scopes: tuple[str, ...] = (CALENDAR_READONLY_SCOPE,)
    calendar_mutation_scopes: tuple[str, ...] = (CALENDAR_MUTATION_SCOPE,)
    calendar_page_size: int = DEFAULT_CALENDAR_PAGE_SIZE
    calendar_force_full_sync: bool = False
    calendar_expanded_sync_lookback_days: int = DEFAULT_CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS
    calendar_expanded_sync_lookahead_days: int = DEFAULT_CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS
    calendar_expanded_sync_interval_minutes: int = DEFAULT_CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES
    contact_google_accounts: tuple[ContactGoogleAccount, ...] = ()
    contact_scopes: tuple[str, ...] = (CONTACTS_READONLY_SCOPE,)
    contact_mutation_scopes: tuple[str, ...] = (CONTACTS_SCOPE,)
    contact_page_size: int = DEFAULT_CONTACT_PAGE_SIZE
    contact_force_full_sync: bool = False
    gmail_attachment_storage_backend: str = DEFAULT_GMAIL_ATTACHMENT_STORAGE_BACKEND
    gmail_attachment_google_drive_folder_id: str = ""
    gmail_attachment_google_drive_account: str = ""
    gmail_attachment_backfill_concurrency: int = DEFAULT_GMAIL_ATTACHMENT_BACKFILL_CONCURRENCY
    google_oauth_client_secrets_json_by_account: tuple[tuple[str, str], ...] = ()
    google_oauth_client_secrets_json_by_domain: tuple[tuple[str, str], ...] = ()
    voice_memos: VoiceMemosConfig | None = None
    apple_notes: AppleNotesConfig | None = None
    apple_messages: AppleMessagesConfig | None = None
    apple_contacts: AppleContactsConfig | None = None
    browser_history: BrowserHistoryConfig | None = None
    x: XConfig | None = None
    android_notifications: AndroidNotificationsConfig | None = None
    android_messages: AndroidMessagesConfig | None = None
    android_location: AndroidLocationConfig | None = None
    android_screen_time: AndroidScreenTimeConfig | None = None
    openwhoop: OpenWhoopConfig | None = None
    scans: ScansConfig | None = None
    photos: PhotosConfig | None = None
    manual_finance: ManualFinanceConfig | None = None
    whatsapp: WhatsAppConfig | None = None
    agent_sessions: AgentSessionsConfig | None = None
    chatgpt: ChatGPTConfig | None = None
    claude_desktop: ClaudeDesktopConfig | None = None
    alice_voice_recordings: AliceVoiceRecordingsConfig | None = None
    whoop: WhoopConfig | None = None
    whoop_private: WhoopPrivateConfig | None = None
    hacker_news: HackerNewsConfig | None = None
    resideo: "ResideoConfig | None" = None
    mutation_staging: S3Connection | None = None
    comma: "CommaConfig | None" = None
    github: GitHubConfig | None = None
    intelligence: IntelligenceConfig | None = None
    google_drive_source: GoogleDriveSourceConfig | None = None
    plaid: PlaidConfig | None = None
    simplefin: SimpleFINConfig | None = None
    assemblyai: AssemblyAIConfig | None = None
    agent: AgentConfig | None = None
    postgres_database_url: str | None = None

    @property
    def gmail_attachment_storage_enabled(self) -> bool:
        return (
            self.gmail_attachment_storage_backend == "google_drive"
            and bool(self.gmail_attachment_google_drive_folder_id)
        )

    def account_for_email(self, email_address: str) -> GmailAccount:
        normalized = email_address.strip().lower()
        for account in self.gmail_accounts:
            if account.email_address.lower() == normalized:
                return account
        configured = ", ".join(account.email_address for account in self.gmail_accounts)
        raise ValueError(f"{email_address} is not configured in GMAIL_ACCOUNTS ({configured})")

    def calendar_account_for_email(self, email_address: str) -> CalendarAccount:
        normalized = email_address.strip().lower()
        for account in self.calendar_accounts:
            if account.email_address.lower() == normalized:
                return account
        configured = ", ".join(account.email_address for account in self.calendar_accounts)
        raise ValueError(f"{email_address} is not configured in CALENDAR_ACCOUNTS ({configured})")

    def contact_account_for_email(self, email_address: str) -> ContactGoogleAccount:
        normalized = email_address.strip().lower()
        for account in self.contact_google_accounts:
            if account.email_address.lower() == normalized:
                return account
        configured = ", ".join(account.email_address for account in self.contact_google_accounts)
        raise ValueError(f"{email_address} is not configured in CONTACT_GOOGLE_ACCOUNTS ({configured})")

    def google_oauth_client_secrets_json_for_email(self, email_address: str) -> str | None:
        normalized = email_address.strip().lower()
        account_secrets = dict(self.google_oauth_client_secrets_json_by_account)
        if normalized in account_secrets:
            return account_secrets[normalized]

        domain = email_domain(normalized)
        domain_secrets = dict(self.google_oauth_client_secrets_json_by_domain)
        if domain in domain_secrets:
            return domain_secrets[domain]

        configured_domains = {
            email_domain(account.email_address)
            for account in [*self.gmail_accounts, *self.calendar_accounts, *self.contact_google_accounts]
        }
        if self.alice_voice_recordings is not None:
            configured_domains.add(email_domain(self.alice_voice_recordings.google_drive_account))
        if self.apple_notes is not None:
            configured_domains.add(email_domain(self.apple_notes.google_drive_account))
        if self.apple_messages is not None:
            configured_domains.add(email_domain(self.apple_messages.google_drive_account))
        if self.apple_contacts is not None:
            configured_domains.add(email_domain(self.apple_contacts.google_drive_account))
        if self.browser_history is not None:
            configured_domains.add(email_domain(self.browser_history.google_drive_account))
        if self.x is not None:
            configured_domains.add(email_domain(self.x.google_drive_account))
        if self.android_notifications is not None:
            configured_domains.add(email_domain(self.android_notifications.google_drive_account))
        if self.android_messages is not None:
            configured_domains.add(email_domain(self.android_messages.google_drive_account))
        if self.android_location is not None:
            configured_domains.add(email_domain(self.android_location.google_drive_account))
        if self.android_screen_time is not None:
            configured_domains.add(email_domain(self.android_screen_time.google_drive_account))
        if self.openwhoop is not None:
            configured_domains.add(email_domain(self.openwhoop.google_drive_account))
        if self.scans is not None:
            configured_domains.add(email_domain(self.scans.google_drive_account))
        if self.whatsapp is not None:
            configured_domains.add(email_domain(self.whatsapp.google_drive_account))
        if self.agent_sessions is not None:
            configured_domains.add(email_domain(self.agent_sessions.google_drive_account))
        if len(configured_domains) <= 1:
            return self.gmail_oauth_client_secrets_json
        return None


def _default_upload_backend(legacy_default: str = "google_drive", *, google_drive_folder_id: str = "") -> str:
    """Pick the compatibility backend label for local upload settings.

    The upload CLIs always write through the app's ingest endpoints. When a
    device has an ingest base URL but no Drive reader folder, mark that config
    as ``http_app`` so the local uploader does not require Drive folder/account
    settings. When a Drive folder is configured, preserve the historical label so
    Dagster reader configs still request Drive scope. The CLIs still fail fast
    in ``ingest_client_from_env`` rather than writing to Drive directly. An
    explicit ``*_STORAGE_BACKEND`` env var always overrides this label.
    """

    app_base_url = os.getenv("PDW_API_URL") or os.getenv("MCP_BASE_URL")
    if app_base_url and app_base_url.strip() and not google_drive_folder_id:
        return "http_app"
    return legacy_default


def _load_mutation_staging() -> S3Connection | None:
    names = ("ENDPOINT_URL", "BUCKET", "ACCESS_KEY", "SECRET_KEY", "REGION")
    values = {name: (os.getenv("PDW_MUTATION_S3_" + name) or "").strip() for name in names}
    if not any(values.values()):
        return None
    if not all(values.values()):
        raise ValueError("PDW_MUTATION_S3 requires ENDPOINT_URL, BUCKET, ACCESS_KEY, SECRET_KEY and REGION together")
    endpoint = urlsplit(values["ENDPOINT_URL"])
    host = endpoint.hostname or ""
    try:
        tailnet = ipaddress.ip_address(host) in ipaddress.ip_network("100.64.0.0/10")
    except ValueError:
        tailnet = host.endswith(".ts.net") and len(host.split(".")) >= 4
    if (
        not host
        or endpoint.username is not None
        or endpoint.password is not None
        or endpoint.path not in ("", "/")
        or endpoint.query
        or endpoint.fragment
        or not (endpoint.scheme == "https" or endpoint.scheme == "http" and tailnet)
    ):
        raise ValueError("PDW_MUTATION_S3_ENDPOINT_URL must use HTTPS or tailnet HTTP without credentials, paths or queries")
    return S3Connection(
        bucket=values["BUCKET"],
        region=values["REGION"],
        endpoint_url=values["ENDPOINT_URL"],
        access_key=values["ACCESS_KEY"],
        secret_key=values["SECRET_KEY"],
        addressing_style="path",
    )


def load_settings(
    *,
    require_postgres: bool = True,
    require_gmail: bool = True,
    require_gmail_client_secrets: bool = False,
    require_gmail_mutations: bool = False,
    require_calendar: bool = False,
    require_contacts: bool = False,
    require_contact_mutations: bool = False,
    require_slack: bool = False,
    require_voice_memos: bool = False,
    require_apple_notes: bool = False,
    require_apple_messages: bool = False,
    require_apple_contacts: bool = False,
    require_browser_history: bool = False,
    require_x: bool = False,
    require_android_notifications: bool = False,
    require_android_messages: bool = False,
    require_android_location: bool = False,
    require_android_screen_time: bool = False,
    require_openwhoop: bool = False,
    require_scans: bool = False,
    require_photos: bool = False,
    require_manual_finance: bool = False,
    require_whatsapp: bool = False,
    require_agent_sessions: bool = False,
    require_chatgpt: bool = False,
    require_claude_desktop: bool = False,
    require_alice_voice_recordings: bool = False,
    require_whoop: bool = False,
    require_whoop_client_secrets: bool = False,
    require_whoop_private: bool = False,
    require_hacker_news: bool = False,
    require_github: bool = False,
    require_intelligence: bool = False,
    require_google_drive_source: bool = False,
    require_plaid: bool = False,
    require_simplefin: bool = False,
    require_assemblyai: bool = False,
    require_agent: bool = False,
) -> Settings:
    load_dotenv()

    mutation_staging = _load_mutation_staging()

    postgres_database_url = normalize_postgres_url(os.getenv("POSTGRES_DATABASE_URL"))
    if require_postgres and not postgres_database_url:
        raise ValueError("POSTGRES_DATABASE_URL must be set")

    account_emails = _parse_csv_env(os.getenv("GMAIL_ACCOUNTS"))
    if (require_gmail or require_gmail_mutations) and not account_emails:
        raise ValueError("GMAIL_ACCOUNTS must be set to a comma-separated list of mailbox addresses")

    client_secrets_json = _json_env_value("GMAIL_OAUTH_CLIENT_SECRETS_JSON")

    gmail_accounts = tuple(
        GmailAccount(
            email_address=email_address,
        )
        for email_address in account_emails
    )

    calendar_account_emails = _parse_csv_env(os.getenv("CALENDAR_ACCOUNTS")) or account_emails
    if require_calendar and not calendar_account_emails:
        raise ValueError(
            "CALENDAR_ACCOUNTS or GMAIL_ACCOUNTS must be set to a comma-separated list of Google account addresses"
        )
    calendar_accounts = tuple(
        CalendarAccount(
            email_address=email_address,
            calendar_ids=calendar_ids or ("primary",),
            discover_own=not calendar_ids,
        )
        for email_address in calendar_account_emails
        for calendar_ids in (_parse_csv_env(os.getenv(f"CALENDAR_{env_slug(email_address)}_CALENDAR_IDS")),)
    )

    contact_google_account_emails = _parse_csv_env(os.getenv("CONTACT_GOOGLE_ACCOUNTS"))
    if (require_contacts or require_contact_mutations) and not contact_google_account_emails:
        raise ValueError("CONTACT_GOOGLE_ACCOUNTS must be set to a comma-separated list of Google account addresses")
    contact_google_accounts = tuple(
        ContactGoogleAccount(email_address=email_address)
        for email_address in contact_google_account_emails
    )

    google_oauth_client_secrets_json_by_account = tuple(
        (email_address.lower(), account_client_secrets_json)
        for email_address in dict.fromkeys([*account_emails, *calendar_account_emails, *contact_google_account_emails])
        if (
            account_client_secrets_json := (
                _json_env_value(f"GOOGLE_{env_slug(email_address)}_OAUTH_CLIENT_SECRETS_JSON")
                or _json_env_value(f"GMAIL_{env_slug(email_address)}_OAUTH_CLIENT_SECRETS_JSON")
            )
        )
    )
    google_oauth_client_secrets_json_by_domain = tuple(
        (domain, domain_client_secrets_json)
        for domain in dict.fromkeys(
            email_domain(email_address)
            for email_address in [*account_emails, *calendar_account_emails, *contact_google_account_emails]
        )
        if (
            domain_client_secrets_json := (
                _json_env_value(f"GOOGLE_DOMAIN_{env_slug(domain)}_OAUTH_CLIENT_SECRETS_JSON")
                or _json_env_value(f"GMAIL_DOMAIN_{env_slug(domain)}_OAUTH_CLIENT_SECRETS_JSON")
            )
        )
    )
    if (
        require_gmail_client_secrets
        and not client_secrets_json
        and not google_oauth_client_secrets_json_by_account
        and not google_oauth_client_secrets_json_by_domain
    ):
        raise ValueError(
            "GMAIL_OAUTH_CLIENT_SECRETS_JSON, GMAIL_OAUTH_CLIENT_SECRETS_JSON_B64, "
            "or domain-specific GOOGLE_DOMAIN_<DOMAIN_SLUG>_OAUTH_CLIENT_SECRETS_JSON_B64 must be set"
        )

    page_size = int(os.getenv("GMAIL_PAGE_SIZE", str(DEFAULT_GMAIL_PAGE_SIZE)))
    if page_size < 1 or page_size > 500:
        raise ValueError("GMAIL_PAGE_SIZE must be between 1 and 500")

    gmail_attachment_max_bytes = int(
        os.getenv("GMAIL_ATTACHMENT_MAX_BYTES", str(DEFAULT_GMAIL_ATTACHMENT_MAX_BYTES))
    )
    if gmail_attachment_max_bytes < 0:
        raise ValueError("GMAIL_ATTACHMENT_MAX_BYTES must be greater than or equal to 0")

    gmail_attachment_text_max_chars = int(
        os.getenv("GMAIL_ATTACHMENT_TEXT_MAX_CHARS", str(DEFAULT_GMAIL_ATTACHMENT_TEXT_MAX_CHARS))
    )
    if gmail_attachment_text_max_chars < 0:
        raise ValueError("GMAIL_ATTACHMENT_TEXT_MAX_CHARS must be greater than or equal to 0")

    gmail_attachment_backfill_batch_size = int(
        os.getenv(
            "GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE",
            str(DEFAULT_GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE),
        )
    )
    if gmail_attachment_backfill_batch_size < 0:
        raise ValueError("GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE must be greater than or equal to 0")

    gmail_attachment_backfill_concurrency = int(
        os.getenv(
            "GMAIL_ATTACHMENT_BACKFILL_CONCURRENCY",
            str(DEFAULT_GMAIL_ATTACHMENT_BACKFILL_CONCURRENCY),
        )
    )
    if gmail_attachment_backfill_concurrency < 1:
        raise ValueError("GMAIL_ATTACHMENT_BACKFILL_CONCURRENCY must be greater than or equal to 1")

    gmail_attachment_storage_backend = os.getenv(
        "GMAIL_ATTACHMENT_STORAGE_BACKEND",
        DEFAULT_GMAIL_ATTACHMENT_STORAGE_BACKEND,
    ).strip().lower()
    if gmail_attachment_storage_backend not in GMAIL_ATTACHMENT_STORAGE_BACKENDS:
        supported = ", ".join(GMAIL_ATTACHMENT_STORAGE_BACKENDS)
        raise ValueError(f"GMAIL_ATTACHMENT_STORAGE_BACKEND must be one of: {supported}")

    calendar_page_size = int(os.getenv("CALENDAR_PAGE_SIZE", str(DEFAULT_CALENDAR_PAGE_SIZE)))
    if calendar_page_size < 1 or calendar_page_size > 2500:
        raise ValueError("CALENDAR_PAGE_SIZE must be between 1 and 2500")
    calendar_expanded_sync_lookback_days = int(
        os.getenv("CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS", str(DEFAULT_CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS))
    )
    if calendar_expanded_sync_lookback_days < 0:
        raise ValueError("CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS must be at least 0")
    calendar_expanded_sync_lookahead_days = int(
        os.getenv("CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS", str(DEFAULT_CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS))
    )
    if calendar_expanded_sync_lookahead_days < 0:
        raise ValueError("CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS must be at least 0")
    calendar_expanded_sync_interval_minutes = int(
        os.getenv(
            "CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES",
            str(DEFAULT_CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES),
        )
    )
    if calendar_expanded_sync_interval_minutes < 1:
        raise ValueError("CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES must be at least 1")

    contact_page_size = int(os.getenv("CONTACT_PAGE_SIZE", str(DEFAULT_CONTACT_PAGE_SIZE)))
    if contact_page_size < 1 or contact_page_size > 1000:
        raise ValueError("CONTACT_PAGE_SIZE must be between 1 and 1000")

    slack_account_names = _parse_csv_env(os.getenv("SLACK_ACCOUNTS"))
    if require_slack and not slack_account_names:
        raise ValueError("SLACK_ACCOUNTS must be set to a comma-separated list of Slack account names")
    slack_accounts: list[SlackAccount] = []
    for account in slack_account_names:
        slug = env_slug(account)
        token_key = f"SLACK_{slug}_TOKEN"
        token = os.getenv(token_key)
        if require_slack and not token:
            raise ValueError(f"{token_key} must be set")
        if token:
            slack_accounts.append(
                SlackAccount(
                    account=account,
                    token=token,
                    team_id=os.getenv(f"SLACK_{slug}_TEAM_ID") or None,
                )
            )

    slack_page_size = int(os.getenv("SLACK_PAGE_SIZE", str(DEFAULT_SLACK_PAGE_SIZE)))
    if slack_page_size < 1 or slack_page_size > 200:
        raise ValueError("SLACK_PAGE_SIZE must be between 1 and 200")

    default_voice_memos_account = account_emails[0] if account_emails else ""
    voice_memos_account = os.getenv("VOICE_MEMOS_ACCOUNT", default_voice_memos_account).strip()
    voice_memos_recordings_path = os.path.expanduser(
        os.getenv(
            "VOICE_MEMOS_RECORDINGS_PATH",
            "~/Library/Group Containers/group.com.apple.VoiceMemos.shared/Recordings",
        )
    )
    voice_memos_extensions = tuple(
        extension if extension.startswith(".") else f".{extension}"
        for extension in (
            _parse_csv_env(os.getenv("VOICE_MEMOS_EXTENSIONS"))
            or DEFAULT_VOICE_MEMOS_EXTENSIONS
        )
    )
    voice_memos_google_drive_folder_id = (
        os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    voice_memos_storage_backend = os.getenv(
        "VOICE_MEMOS_STORAGE_BACKEND",
        _default_upload_backend(
            DEFAULT_VOICE_MEMOS_STORAGE_BACKEND,
            google_drive_folder_id=voice_memos_google_drive_folder_id,
        ),
    ).strip()

    # Gmail attachments share the same object store as the other Drive pipelines by
    # default, falling back to the shared voice-memos folder/account.
    gmail_attachment_google_drive_folder_id = (
        os.getenv("GMAIL_ATTACHMENT_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("GMAIL_ATTACHMENT_DRIVE_FOLDER_ID")
        or voice_memos_google_drive_folder_id
    ).strip()
    gmail_attachment_google_drive_account = (
        os.getenv("GMAIL_ATTACHMENT_GOOGLE_DRIVE_ACCOUNT")
        or voice_memos_account
        or default_voice_memos_account
    ).strip().lower()
    voice_memos_transcription_provider = os.getenv(
        "VOICE_MEMOS_TRANSCRIPTION_PROVIDER",
        DEFAULT_VOICE_MEMOS_TRANSCRIPTION_PROVIDER,
    ).strip()
    voice_memos: VoiceMemosConfig | None = None
    if require_voice_memos or os.getenv("VOICE_MEMOS_ACCOUNT") or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID"):
        if not voice_memos_account:
            raise ValueError("VOICE_MEMOS_ACCOUNT or GMAIL_ACCOUNTS must be set for Voice Memos sync")
        if voice_memos_storage_backend not in {"google_drive", "http_app"}:
            raise ValueError("VOICE_MEMOS_STORAGE_BACKEND currently supports: google_drive, http_app")
        if voice_memos_transcription_provider not in {"assemblyai"}:
            raise ValueError("VOICE_MEMOS_TRANSCRIPTION_PROVIDER currently supports: assemblyai")
        if voice_memos_storage_backend == "google_drive" and not voice_memos_google_drive_folder_id:
            raise ValueError("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set for Google Drive Voice Memos storage")
        if not voice_memos_extensions:
            raise ValueError("VOICE_MEMOS_EXTENSIONS must include at least one extension")
        voice_memos = VoiceMemosConfig(
            account=voice_memos_account,
            recordings_path=voice_memos_recordings_path,
            extensions=tuple(extension.lower() for extension in voice_memos_extensions),
            storage_backend=voice_memos_storage_backend,
            google_drive_folder_id=voice_memos_google_drive_folder_id,
            transcription_provider=voice_memos_transcription_provider,
        )

    apple_notes_account = (
        os.getenv("APPLE_NOTES_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    apple_notes_store_path = os.path.expanduser(
        os.getenv("APPLE_NOTES_STORE_PATH", DEFAULT_APPLE_NOTES_STORE_PATH)
    )
    apple_notes_google_drive_account = (
        os.getenv("APPLE_NOTES_GOOGLE_DRIVE_ACCOUNT")
        or apple_notes_account
        or voice_memos_account
    ).strip()
    apple_notes_google_drive_folder_id = (
        os.getenv("APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    apple_notes_storage_backend = os.getenv(
        "APPLE_NOTES_STORAGE_BACKEND",
        _default_upload_backend(
            DEFAULT_APPLE_NOTES_STORAGE_BACKEND,
            google_drive_folder_id=apple_notes_google_drive_folder_id,
        ),
    ).strip()
    apple_notes: AppleNotesConfig | None = None
    if (
        require_apple_notes
        or os.getenv("APPLE_NOTES_ACCOUNT")
        or os.getenv("APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_NOTES_STORE_PATH")
    ):
        if not apple_notes_account:
            raise ValueError("APPLE_NOTES_ACCOUNT or GMAIL_ACCOUNTS must be set for Apple Notes sync")
        if apple_notes_storage_backend not in {"google_drive", "http_app"}:
            raise ValueError("APPLE_NOTES_STORAGE_BACKEND currently supports: google_drive, http_app")
        if apple_notes_storage_backend == "google_drive":
            if not apple_notes_google_drive_account:
                raise ValueError("APPLE_NOTES_GOOGLE_DRIVE_ACCOUNT or APPLE_NOTES_ACCOUNT must be set")
            if not apple_notes_google_drive_folder_id:
                raise ValueError(
                    "APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
                )
        apple_notes = AppleNotesConfig(
            account=apple_notes_account,
            store_path=apple_notes_store_path,
            storage_backend=apple_notes_storage_backend,
            google_drive_account=apple_notes_google_drive_account,
            google_drive_folder_id=apple_notes_google_drive_folder_id,
        )

    apple_messages_account = (
        os.getenv("APPLE_MESSAGES_ACCOUNT")
        or os.getenv("APPLE_NOTES_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    apple_messages_store_path = os.path.expanduser(
        os.getenv("APPLE_MESSAGES_STORE_PATH", DEFAULT_APPLE_MESSAGES_STORE_PATH)
    )
    apple_messages_google_drive_account = (
        os.getenv("APPLE_MESSAGES_GOOGLE_DRIVE_ACCOUNT")
        or apple_messages_account
        or apple_notes_google_drive_account
        or voice_memos_account
    ).strip()
    apple_messages_google_drive_folder_id = (
        os.getenv("APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    apple_messages_storage_backend = os.getenv(
        "APPLE_MESSAGES_STORAGE_BACKEND",
        _default_upload_backend(
            DEFAULT_APPLE_MESSAGES_STORAGE_BACKEND,
            google_drive_folder_id=apple_messages_google_drive_folder_id,
        ),
    ).strip()
    apple_messages_attachment_bytes_per_run = int(
        os.getenv(
            "APPLE_MESSAGES_ATTACHMENT_BYTES_PER_RUN",
            str(DEFAULT_APPLE_MESSAGES_ATTACHMENT_BYTES_PER_RUN),
        )
    )
    apple_messages_attachment_count_per_run = int(
        os.getenv(
            "APPLE_MESSAGES_ATTACHMENT_COUNT_PER_RUN",
            str(DEFAULT_APPLE_MESSAGES_ATTACHMENT_COUNT_PER_RUN),
        )
    )
    apple_messages_upload_workers = int(
        os.getenv("APPLE_MESSAGES_UPLOAD_WORKERS", str(DEFAULT_APPLE_MESSAGES_UPLOAD_WORKERS))
    )
    apple_messages: AppleMessagesConfig | None = None
    if (
        require_apple_messages
        or os.getenv("APPLE_MESSAGES_ACCOUNT")
        or os.getenv("APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_MESSAGES_STORE_PATH")
    ):
        if not apple_messages_account:
            raise ValueError("APPLE_MESSAGES_ACCOUNT or GMAIL_ACCOUNTS must be set for Apple Messages sync")
        if apple_messages_storage_backend not in {"google_drive", "http_app"}:
            raise ValueError("APPLE_MESSAGES_STORAGE_BACKEND currently supports: google_drive, http_app")
        if apple_messages_storage_backend == "google_drive":
            if not apple_messages_google_drive_account:
                raise ValueError("APPLE_MESSAGES_GOOGLE_DRIVE_ACCOUNT or APPLE_MESSAGES_ACCOUNT must be set")
            if not apple_messages_google_drive_folder_id:
                raise ValueError(
                    "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
                )
        if apple_messages_attachment_bytes_per_run < 0:
            raise ValueError("APPLE_MESSAGES_ATTACHMENT_BYTES_PER_RUN must be greater than or equal to 0")
        if apple_messages_attachment_count_per_run < 0:
            raise ValueError("APPLE_MESSAGES_ATTACHMENT_COUNT_PER_RUN must be greater than or equal to 0")
        if apple_messages_upload_workers < 1:
            raise ValueError("APPLE_MESSAGES_UPLOAD_WORKERS must be at least 1")
        apple_messages = AppleMessagesConfig(
            account=apple_messages_account,
            store_path=apple_messages_store_path,
            storage_backend=apple_messages_storage_backend,
            google_drive_account=apple_messages_google_drive_account,
            google_drive_folder_id=apple_messages_google_drive_folder_id,
            attachment_bytes_per_run=apple_messages_attachment_bytes_per_run,
            attachment_count_per_run=apple_messages_attachment_count_per_run,
            upload_workers=apple_messages_upload_workers,
        )

    apple_contacts_account = (
        os.getenv("APPLE_CONTACTS_ACCOUNT")
        or apple_messages_account
        or apple_notes_account
        or voice_memos_account
        or default_voice_memos_account
    ).strip()
    apple_contacts_store_path = os.path.expanduser(
        os.getenv("APPLE_CONTACTS_STORE_PATH", DEFAULT_APPLE_CONTACTS_STORE_PATH)
    )
    apple_contacts_google_drive_account = (
        os.getenv("APPLE_CONTACTS_GOOGLE_DRIVE_ACCOUNT")
        or apple_contacts_account
        or apple_messages_google_drive_account
        or voice_memos_account
    ).strip()
    apple_contacts_google_drive_folder_id = (
        os.getenv("APPLE_CONTACTS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    apple_contacts_storage_backend = os.getenv(
        "APPLE_CONTACTS_STORAGE_BACKEND",
        _default_upload_backend(
            DEFAULT_APPLE_CONTACTS_STORAGE_BACKEND,
            google_drive_folder_id=apple_contacts_google_drive_folder_id,
        ),
    ).strip()
    apple_contacts: AppleContactsConfig | None = None
    if (
        require_apple_contacts
        or os.getenv("APPLE_CONTACTS_ACCOUNT")
        or os.getenv("APPLE_CONTACTS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_CONTACTS_STORE_PATH")
    ):
        if not apple_contacts_account:
            raise ValueError("APPLE_CONTACTS_ACCOUNT or GMAIL_ACCOUNTS must be set for Apple Contacts sync")
        if apple_contacts_storage_backend not in {"google_drive", "http_app"}:
            raise ValueError("APPLE_CONTACTS_STORAGE_BACKEND currently supports: google_drive, http_app")
        if apple_contacts_storage_backend == "google_drive":
            if not apple_contacts_google_drive_account:
                raise ValueError("APPLE_CONTACTS_GOOGLE_DRIVE_ACCOUNT or APPLE_CONTACTS_ACCOUNT must be set")
            if not apple_contacts_google_drive_folder_id:
                raise ValueError(
                    "APPLE_CONTACTS_GOOGLE_DRIVE_FOLDER_ID, APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, "
                    "APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
                )
        apple_contacts = AppleContactsConfig(
            account=apple_contacts_account,
            store_path=apple_contacts_store_path,
            storage_backend=apple_contacts_storage_backend,
            google_drive_account=apple_contacts_google_drive_account,
            google_drive_folder_id=apple_contacts_google_drive_folder_id,
        )

    # Browser history: the app writes the uploader's batches into the shared
    # ingest folder; the Dagster reader lists the same folder.
    browser_history_account = (
        os.getenv("BROWSER_HISTORY_ACCOUNT") or apple_contacts_account
    ).strip()
    browser_history_google_drive_account = (
        os.getenv("BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT") or apple_contacts_google_drive_account
    ).strip()
    browser_history_google_drive_folder_id = (
        os.getenv("BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID") or apple_contacts_google_drive_folder_id
    ).strip()
    browser_history: BrowserHistoryConfig | None = None
    if require_browser_history or os.getenv("BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID"):
        if not browser_history_account:
            raise ValueError("BROWSER_HISTORY_ACCOUNT or GMAIL_ACCOUNTS must be set for browser history sync")
        if not browser_history_google_drive_account:
            raise ValueError("BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT or BROWSER_HISTORY_ACCOUNT must be set")
        if not browser_history_google_drive_folder_id:
            raise ValueError(
                "BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        browser_history = BrowserHistoryConfig(
            account=browser_history_account,
            google_drive_account=browser_history_google_drive_account,
            google_drive_folder_id=browser_history_google_drive_folder_id,
        )

    # X: the same shared ingest folder and account as browser history; the
    # app files the Mac uploader's batches there. The account rows are keyed
    # by is the X handle each batch carries, not a configured one.
    x_google_drive_account = (
        os.getenv("X_GOOGLE_DRIVE_ACCOUNT") or browser_history_google_drive_account
    ).strip()
    x_google_drive_folder_id = (
        os.getenv("X_GOOGLE_DRIVE_FOLDER_ID") or browser_history_google_drive_folder_id
    ).strip()
    x: XConfig | None = None
    if require_x or os.getenv("X_GOOGLE_DRIVE_FOLDER_ID"):
        if not x_google_drive_account:
            raise ValueError(
                "X_GOOGLE_DRIVE_ACCOUNT, BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT "
                "or GMAIL_ACCOUNTS must be set for X sync"
            )
        if not x_google_drive_folder_id:
            raise ValueError(
                "X_GOOGLE_DRIVE_FOLDER_ID, BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, "
                "or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        x = XConfig(
            google_drive_account=x_google_drive_account,
            google_drive_folder_id=x_google_drive_folder_id,
        )

    # Android notifications: the same shared ingest folder and account as
    # browser history; the app files the phone's batches there.
    android_notifications_google_drive_account = (
        os.getenv("ANDROID_NOTIFICATIONS_GOOGLE_DRIVE_ACCOUNT") or browser_history_google_drive_account
    ).strip()
    android_notifications_google_drive_folder_id = (
        os.getenv("ANDROID_NOTIFICATIONS_GOOGLE_DRIVE_FOLDER_ID") or browser_history_google_drive_folder_id
    ).strip()
    android_notifications: AndroidNotificationsConfig | None = None
    if require_android_notifications or os.getenv("ANDROID_NOTIFICATIONS_GOOGLE_DRIVE_FOLDER_ID"):
        if not android_notifications_google_drive_account:
            raise ValueError(
                "ANDROID_NOTIFICATIONS_GOOGLE_DRIVE_ACCOUNT, BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT "
                "or GMAIL_ACCOUNTS must be set for Android notification sync"
            )
        if not android_notifications_google_drive_folder_id:
            raise ValueError(
                "ANDROID_NOTIFICATIONS_GOOGLE_DRIVE_FOLDER_ID, BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, "
                "or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        android_notifications = AndroidNotificationsConfig(
            google_drive_account=android_notifications_google_drive_account,
            google_drive_folder_id=android_notifications_google_drive_folder_id,
        )

    # Android messages: the same shared ingest folder and account as browser
    # history; the app files the phone's batches there.
    android_messages_google_drive_account = (
        os.getenv("ANDROID_MESSAGES_GOOGLE_DRIVE_ACCOUNT") or browser_history_google_drive_account
    ).strip()
    android_messages_google_drive_folder_id = (
        os.getenv("ANDROID_MESSAGES_GOOGLE_DRIVE_FOLDER_ID") or browser_history_google_drive_folder_id
    ).strip()
    android_messages: AndroidMessagesConfig | None = None
    if require_android_messages or os.getenv("ANDROID_MESSAGES_GOOGLE_DRIVE_FOLDER_ID"):
        if not android_messages_google_drive_account:
            raise ValueError(
                "ANDROID_MESSAGES_GOOGLE_DRIVE_ACCOUNT, BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT "
                "or GMAIL_ACCOUNTS must be set for Android message sync"
            )
        if not android_messages_google_drive_folder_id:
            raise ValueError(
                "ANDROID_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, "
                "or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        android_messages = AndroidMessagesConfig(
            google_drive_account=android_messages_google_drive_account,
            google_drive_folder_id=android_messages_google_drive_folder_id,
        )

    # Android screen time: the same shared ingest folder and account as
    # browser history; the app files every device's batches there.
    android_screen_time_google_drive_account = (
        os.getenv("ANDROID_SCREEN_TIME_GOOGLE_DRIVE_ACCOUNT") or browser_history_google_drive_account
    ).strip()
    android_screen_time_google_drive_folder_id = (
        os.getenv("ANDROID_SCREEN_TIME_GOOGLE_DRIVE_FOLDER_ID") or browser_history_google_drive_folder_id
    ).strip()
    android_screen_time: AndroidScreenTimeConfig | None = None
    if require_android_screen_time or os.getenv("ANDROID_SCREEN_TIME_GOOGLE_DRIVE_FOLDER_ID"):
        if not android_screen_time_google_drive_account:
            raise ValueError(
                "ANDROID_SCREEN_TIME_GOOGLE_DRIVE_ACCOUNT, BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT "
                "or GMAIL_ACCOUNTS must be set for Android screen time sync"
            )
        if not android_screen_time_google_drive_folder_id:
            raise ValueError(
                "ANDROID_SCREEN_TIME_GOOGLE_DRIVE_FOLDER_ID, BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, "
                "or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        android_screen_time = AndroidScreenTimeConfig(
            google_drive_account=android_screen_time_google_drive_account,
            google_drive_folder_id=android_screen_time_google_drive_folder_id,
        )

    # OpenWhoop: the same shared ingest folder and account as browser
    # history; the app files the phone's batches there.
    openwhoop_google_drive_account = (
        os.getenv("OPENWHOOP_GOOGLE_DRIVE_ACCOUNT") or browser_history_google_drive_account
    ).strip()
    openwhoop_google_drive_folder_id = (
        os.getenv("OPENWHOOP_GOOGLE_DRIVE_FOLDER_ID") or browser_history_google_drive_folder_id
    ).strip()
    openwhoop: OpenWhoopConfig | None = None
    if require_openwhoop or os.getenv("OPENWHOOP_GOOGLE_DRIVE_FOLDER_ID"):
        if not openwhoop_google_drive_account:
            raise ValueError(
                "OPENWHOOP_GOOGLE_DRIVE_ACCOUNT, BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT "
                "or GMAIL_ACCOUNTS must be set for OpenWhoop sync"
            )
        if not openwhoop_google_drive_folder_id:
            raise ValueError(
                "OPENWHOOP_GOOGLE_DRIVE_FOLDER_ID, BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, "
                "or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        openwhoop = OpenWhoopConfig(
            google_drive_account=openwhoop_google_drive_account,
            google_drive_folder_id=openwhoop_google_drive_folder_id,
        )

    # Android location: the same shared ingest folder and account as
    # browser history; the app files every device's batches there.
    android_location_google_drive_account = (
        os.getenv("ANDROID_LOCATION_GOOGLE_DRIVE_ACCOUNT") or browser_history_google_drive_account
    ).strip()
    android_location_google_drive_folder_id = (
        os.getenv("ANDROID_LOCATION_GOOGLE_DRIVE_FOLDER_ID") or browser_history_google_drive_folder_id
    ).strip()
    android_location: AndroidLocationConfig | None = None
    if require_android_location or os.getenv("ANDROID_LOCATION_GOOGLE_DRIVE_FOLDER_ID"):
        if not android_location_google_drive_account:
            raise ValueError(
                "ANDROID_LOCATION_GOOGLE_DRIVE_ACCOUNT, BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT "
                "or GMAIL_ACCOUNTS must be set for Android location sync"
            )
        if not android_location_google_drive_folder_id:
            raise ValueError(
                "ANDROID_LOCATION_GOOGLE_DRIVE_FOLDER_ID, BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, "
                "or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        android_location = AndroidLocationConfig(
            google_drive_account=android_location_google_drive_account,
            google_drive_folder_id=android_location_google_drive_folder_id,
        )

    # Scans: the same shared ingest folder and account as browser history;
    # the app files every scan's PDF and record there.
    scans_google_drive_account = (
        os.getenv("SCANS_GOOGLE_DRIVE_ACCOUNT") or browser_history_google_drive_account
    ).strip()
    scans_google_drive_folder_id = (
        os.getenv("SCANS_GOOGLE_DRIVE_FOLDER_ID") or browser_history_google_drive_folder_id
    ).strip()
    scans: ScansConfig | None = None
    if require_scans or os.getenv("SCANS_GOOGLE_DRIVE_FOLDER_ID"):
        if not scans_google_drive_account:
            raise ValueError(
                "SCANS_GOOGLE_DRIVE_ACCOUNT, BROWSER_HISTORY_GOOGLE_DRIVE_ACCOUNT "
                "or GMAIL_ACCOUNTS must be set for scans"
            )
        if not scans_google_drive_folder_id:
            raise ValueError(
                "SCANS_GOOGLE_DRIVE_FOLDER_ID, BROWSER_HISTORY_GOOGLE_DRIVE_FOLDER_ID, "
                "APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID, "
                "or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        scans = ScansConfig(
            google_drive_account=scans_google_drive_account,
            google_drive_folder_id=scans_google_drive_folder_id,
        )

    photos_account = (
        os.getenv("PHOTOS_ACCOUNT")
        or os.getenv("APPLE_MESSAGES_ACCOUNT")
        or os.getenv("APPLE_NOTES_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    photos_library_path = os.path.expanduser(
        os.getenv("APPLE_PHOTOS_LIBRARY_PATH", DEFAULT_APPLE_PHOTOS_LIBRARY_PATH)
    )
    photos_google_drive_account = (
        os.getenv("PHOTOS_GOOGLE_DRIVE_ACCOUNT")
        or photos_account
        or voice_memos_account
    ).strip()
    photos_google_drive_folder_id = (
        os.getenv("PHOTOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    photos_storage_backend = os.getenv(
        "PHOTOS_STORAGE_BACKEND",
        _default_upload_backend(
            DEFAULT_PHOTOS_STORAGE_BACKEND,
            google_drive_folder_id=photos_google_drive_folder_id,
        ),
    ).strip()
    photos: PhotosConfig | None = None
    if (
        require_photos
        or os.getenv("PHOTOS_ACCOUNT")
        or os.getenv("PHOTOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_PHOTOS_LIBRARY_PATH")
    ):
        if not photos_account:
            raise ValueError("PHOTOS_ACCOUNT or GMAIL_ACCOUNTS must be set for photo sync")
        if photos_storage_backend not in {"google_drive", "http_app"}:
            raise ValueError("PHOTOS_STORAGE_BACKEND currently supports: google_drive, http_app")
        if photos_storage_backend == "google_drive":
            if not photos_google_drive_account:
                raise ValueError("PHOTOS_GOOGLE_DRIVE_ACCOUNT or PHOTOS_ACCOUNT must be set")
            if not photos_google_drive_folder_id:
                raise ValueError(
                    "PHOTOS_GOOGLE_DRIVE_FOLDER_ID or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
                )
        photos = PhotosConfig(
            account=photos_account,
            library_path=photos_library_path,
            storage_backend=photos_storage_backend,
            google_drive_account=photos_google_drive_account,
            google_drive_folder_id=photos_google_drive_folder_id,
        )

    manual_finance_account = (
        os.getenv("MANUAL_FINANCE_ACCOUNT")
        or photos_account
    ).strip()
    manual_finance_google_drive_account = (
        os.getenv("MANUAL_FINANCE_GOOGLE_DRIVE_ACCOUNT")
        or manual_finance_account
    ).strip()
    manual_finance_google_drive_folder_id = (
        os.getenv("MANUAL_FINANCE_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    manual_finance_storage_backend = os.getenv(
        "MANUAL_FINANCE_STORAGE_BACKEND",
        _default_upload_backend(
            "google_drive",
            google_drive_folder_id=manual_finance_google_drive_folder_id,
        ),
    ).strip()
    manual_finance: ManualFinanceConfig | None = None
    if (
        require_manual_finance
        or os.getenv("MANUAL_FINANCE_ACCOUNT")
        or os.getenv("MANUAL_FINANCE_GOOGLE_DRIVE_FOLDER_ID")
    ):
        if not manual_finance_account:
            raise ValueError("MANUAL_FINANCE_ACCOUNT or GMAIL_ACCOUNTS must be set for manual finance uploads")
        if manual_finance_storage_backend not in {"google_drive", "http_app"}:
            raise ValueError("MANUAL_FINANCE_STORAGE_BACKEND currently supports: google_drive, http_app")
        if manual_finance_storage_backend == "google_drive":
            if not manual_finance_google_drive_account:
                raise ValueError("MANUAL_FINANCE_GOOGLE_DRIVE_ACCOUNT or MANUAL_FINANCE_ACCOUNT must be set")
            if not manual_finance_google_drive_folder_id:
                raise ValueError(
                    "MANUAL_FINANCE_GOOGLE_DRIVE_FOLDER_ID or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
                )
        manual_finance = ManualFinanceConfig(
            account=manual_finance_account,
            storage_backend=manual_finance_storage_backend,
            google_drive_account=manual_finance_google_drive_account,
            google_drive_folder_id=manual_finance_google_drive_folder_id,
        )

    whatsapp_account = (
        os.getenv("WHATSAPP_ACCOUNT")
        or os.getenv("APPLE_MESSAGES_ACCOUNT")
        or os.getenv("APPLE_NOTES_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    whatsapp_session_path = os.path.expanduser(
        os.getenv("WHATSAPP_SESSION_PATH", DEFAULT_WHATSAPP_SESSION_PATH)
    )
    whatsapp_session_key = os.getenv("WHATSAPP_SESSION_KEY", DEFAULT_WHATSAPP_SESSION_KEY).strip()
    whatsapp_client_id = os.getenv("WHATSAPP_CLIENT_ID", "").strip()
    whatsapp_google_drive_account = (
        os.getenv("WHATSAPP_GOOGLE_DRIVE_ACCOUNT")
        or whatsapp_account
        or apple_messages_google_drive_account
        or voice_memos_account
    ).strip()
    whatsapp_google_drive_folder_id = (
        os.getenv("WHATSAPP_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    # The in-Dagster WhatsApp client writes objects straight to Drive (it holds
    # the Drive credential), so this source is always google_drive — there is no
    # http_app write path for it like the remote-device uploaders have.
    whatsapp_storage_backend = os.getenv(
        "WHATSAPP_STORAGE_BACKEND", DEFAULT_WHATSAPP_STORAGE_BACKEND
    ).strip()
    whatsapp_media_bytes_per_flush = int(
        os.getenv(
            "WHATSAPP_MEDIA_BYTES_PER_FLUSH",
            str(DEFAULT_WHATSAPP_MEDIA_BYTES_PER_FLUSH),
        )
    )
    whatsapp_media_count_per_flush = int(
        os.getenv(
            "WHATSAPP_MEDIA_COUNT_PER_FLUSH",
            str(DEFAULT_WHATSAPP_MEDIA_COUNT_PER_FLUSH),
        )
    )
    whatsapp_flush_interval_seconds = int(
        os.getenv("WHATSAPP_FLUSH_INTERVAL_SECONDS", str(DEFAULT_WHATSAPP_FLUSH_INTERVAL_SECONDS))
    )
    whatsapp_client_run_seconds = int(
        os.getenv("WHATSAPP_CLIENT_RUN_SECONDS", str(DEFAULT_WHATSAPP_CLIENT_RUN_SECONDS))
    )
    whatsapp: WhatsAppConfig | None = None
    if (
        require_whatsapp
        or os.getenv("WHATSAPP_ACCOUNT")
        or os.getenv("WHATSAPP_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("WHATSAPP_SESSION_PATH")
        or os.getenv("WHATSAPP_SESSION_KEY")
        or os.getenv("WHATSAPP_CLIENT_ID")
        or os.getenv("WHATSAPP_CLIENT_ENABLED")
        or os.getenv("WHATSAPP_PAIR_PHONE")
    ):
        if not whatsapp_account:
            raise ValueError("WHATSAPP_ACCOUNT or GMAIL_ACCOUNTS must be set for WhatsApp sync")
        if whatsapp_storage_backend != "google_drive":
            raise ValueError("WHATSAPP_STORAGE_BACKEND currently supports: google_drive")
        if not whatsapp_google_drive_account:
            raise ValueError("WHATSAPP_GOOGLE_DRIVE_ACCOUNT or WHATSAPP_ACCOUNT must be set")
        if not whatsapp_google_drive_folder_id:
            raise ValueError(
                "WHATSAPP_GOOGLE_DRIVE_FOLDER_ID, APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        if whatsapp_media_bytes_per_flush < 0:
            raise ValueError("WHATSAPP_MEDIA_BYTES_PER_FLUSH must be greater than or equal to 0")
        if whatsapp_media_count_per_flush < 0:
            raise ValueError("WHATSAPP_MEDIA_COUNT_PER_FLUSH must be greater than or equal to 0")
        if whatsapp_flush_interval_seconds < 1:
            raise ValueError("WHATSAPP_FLUSH_INTERVAL_SECONDS must be at least 1")
        if whatsapp_client_run_seconds < 60:
            raise ValueError("WHATSAPP_CLIENT_RUN_SECONDS must be at least 60")
        if not whatsapp_session_key:
            raise ValueError("WHATSAPP_SESSION_KEY must not be empty")
        whatsapp = WhatsAppConfig(
            account=whatsapp_account,
            session_path=whatsapp_session_path,
            session_key=whatsapp_session_key,
            client_id=whatsapp_client_id,
            storage_backend=whatsapp_storage_backend,
            google_drive_account=whatsapp_google_drive_account,
            google_drive_folder_id=whatsapp_google_drive_folder_id,
            client_enabled=_parse_bool_env(
                os.getenv("WHATSAPP_CLIENT_ENABLED"),
                DEFAULT_WHATSAPP_CLIENT_ENABLED,
            ),
            pair_phone=os.getenv("WHATSAPP_PAIR_PHONE", "").strip(),
            flush_interval_seconds=whatsapp_flush_interval_seconds,
            client_run_seconds=whatsapp_client_run_seconds,
            media_bytes_per_flush=whatsapp_media_bytes_per_flush,
            media_count_per_flush=whatsapp_media_count_per_flush,
            download_history_media=_parse_bool_env(os.getenv("WHATSAPP_DOWNLOAD_HISTORY_MEDIA"), True),
        )

    agent_sessions_account = (
        os.getenv("AGENT_SESSIONS_ACCOUNT")
        or os.getenv("APPLE_MESSAGES_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    agent_sessions_device = os.getenv("AGENT_SESSIONS_DEVICE", "").strip() or _local_device_name()
    agent_sessions_google_drive_account = (
        os.getenv("AGENT_SESSIONS_GOOGLE_DRIVE_ACCOUNT")
        or agent_sessions_account
        or apple_messages_google_drive_account
        or voice_memos_account
    ).strip()
    agent_sessions_google_drive_folder_id = (
        os.getenv("AGENT_SESSIONS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    agent_sessions_storage_backend = os.getenv(
        "AGENT_SESSIONS_STORAGE_BACKEND",
        _default_upload_backend(
            DEFAULT_AGENT_SESSIONS_STORAGE_BACKEND,
            google_drive_folder_id=agent_sessions_google_drive_folder_id,
        ),
    ).strip()
    agent_sessions_claude_projects_dir = os.path.expanduser(
        os.getenv("AGENT_SESSIONS_CLAUDE_PROJECTS_DIR", DEFAULT_AGENT_SESSIONS_CLAUDE_PROJECTS_DIR)
    )
    agent_sessions_codex_sessions_dir = os.path.expanduser(
        os.getenv("AGENT_SESSIONS_CODEX_SESSIONS_DIR", DEFAULT_AGENT_SESSIONS_CODEX_SESSIONS_DIR)
    )
    agent_sessions_openclaw_sessions_dir = os.path.expanduser(
        os.getenv("AGENT_SESSIONS_OPENCLAW_SESSIONS_DIR", DEFAULT_AGENT_SESSIONS_OPENCLAW_SESSIONS_DIR)
    )
    agent_sessions_pi_sessions_dir = os.path.expanduser(
        os.getenv("AGENT_SESSIONS_PI_SESSIONS_DIR", DEFAULT_AGENT_SESSIONS_PI_SESSIONS_DIR)
    )
    agent_sessions: AgentSessionsConfig | None = None
    if (
        require_agent_sessions
        or os.getenv("AGENT_SESSIONS_ACCOUNT")
        or os.getenv("AGENT_SESSIONS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("AGENT_SESSIONS_ENABLED")
    ):
        if not agent_sessions_account:
            raise ValueError("AGENT_SESSIONS_ACCOUNT or GMAIL_ACCOUNTS must be set for agent session sync")
        if agent_sessions_storage_backend not in {"google_drive", "http_app"}:
            raise ValueError("AGENT_SESSIONS_STORAGE_BACKEND currently supports: google_drive, http_app")
        # The http_app backend uploads through the app, which owns the Drive
        # credential and folder; the device needs neither.
        if agent_sessions_storage_backend == "google_drive":
            if not agent_sessions_google_drive_account:
                raise ValueError("AGENT_SESSIONS_GOOGLE_DRIVE_ACCOUNT or AGENT_SESSIONS_ACCOUNT must be set")
            if not agent_sessions_google_drive_folder_id:
                raise ValueError(
                    "AGENT_SESSIONS_GOOGLE_DRIVE_FOLDER_ID, APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID, or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
                )
        agent_sessions = AgentSessionsConfig(
            account=agent_sessions_account,
            device=agent_sessions_device,
            storage_backend=agent_sessions_storage_backend,
            google_drive_account=agent_sessions_google_drive_account,
            google_drive_folder_id=agent_sessions_google_drive_folder_id,
            claude_projects_dir=agent_sessions_claude_projects_dir,
            codex_sessions_dir=agent_sessions_codex_sessions_dir,
            openclaw_sessions_dir=agent_sessions_openclaw_sessions_dir,
            pi_sessions_dir=agent_sessions_pi_sessions_dir,
        )

    chatgpt_account = (
        os.getenv("CHATGPT_ACCOUNT")
        or agent_sessions_account
        or default_voice_memos_account
    ).strip()
    chatgpt: ChatGPTConfig | None = None
    if (
        require_chatgpt
        or chatgpt_account
        or os.getenv("CHATGPT_ACCOUNT")
        or os.getenv("CHATGPT_CLIENT_ENABLED")
        or os.getenv("CHATGPT_SESSION_KEY")
    ):
        if not chatgpt_account:
            raise ValueError("CHATGPT_ACCOUNT or GMAIL_ACCOUNTS must be set for ChatGPT sync")
        chatgpt_session_key = os.getenv("CHATGPT_SESSION_KEY", "default").strip() or "default"
        chatgpt_poll_interval = int(
            os.getenv("CHATGPT_POLL_INTERVAL_SECONDS", str(DEFAULT_CHATGPT_POLL_INTERVAL_SECONDS))
        )
        if chatgpt_poll_interval < 30:
            raise ValueError("CHATGPT_POLL_INTERVAL_SECONDS must be at least 30")
        chatgpt_page_size = int(os.getenv("CHATGPT_PAGE_SIZE", str(DEFAULT_CHATGPT_PAGE_SIZE)))
        if chatgpt_page_size < 1:
            raise ValueError("CHATGPT_PAGE_SIZE must be at least 1")
        chatgpt_max_conversations = int(os.getenv("CHATGPT_MAX_CONVERSATIONS_PER_RUN", "0"))
        if chatgpt_max_conversations < 0:
            raise ValueError("CHATGPT_MAX_CONVERSATIONS_PER_RUN must be greater than or equal to 0")
        chatgpt = ChatGPTConfig(
            account=chatgpt_account,
            session_key=chatgpt_session_key,
            client_enabled=_parse_bool_env(
                os.getenv("CHATGPT_CLIENT_ENABLED"), DEFAULT_CHATGPT_CLIENT_ENABLED
            ),
            poll_interval_seconds=chatgpt_poll_interval,
            page_size=chatgpt_page_size,
            max_conversations_per_run=chatgpt_max_conversations,
            base_url=os.getenv("CHATGPT_BASE_URL", DEFAULT_CHATGPT_BASE_URL).strip()
            or DEFAULT_CHATGPT_BASE_URL,
            request_timeout_seconds=int(
                os.getenv("CHATGPT_REQUEST_TIMEOUT_SECONDS", str(DEFAULT_CHATGPT_REQUEST_TIMEOUT_SECONDS))
            ),
        )

    claude_desktop_account = (
        os.getenv("CLAUDE_DESKTOP_ACCOUNT")
        or os.getenv("AGENT_SESSIONS_ACCOUNT")
        or os.getenv("APPLE_MESSAGES_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    claude_desktop: ClaudeDesktopConfig | None = None
    if (
        require_claude_desktop
        or os.getenv("CLAUDE_DESKTOP_ACCOUNT")
        or os.getenv("CLAUDE_DESKTOP_ENABLED")
    ):
        if not claude_desktop_account:
            raise ValueError("CLAUDE_DESKTOP_ACCOUNT or GMAIL_ACCOUNTS must be set for Claude Desktop sync")
        claude_desktop = ClaudeDesktopConfig(
            account=claude_desktop_account,
            device=os.getenv("CLAUDE_DESKTOP_DEVICE", "").strip() or _local_device_name(),
            base_url=os.getenv("CLAUDE_DESKTOP_BASE_URL", DEFAULT_CLAUDE_DESKTOP_BASE_URL).strip(),
            enabled=_parse_bool_env(os.getenv("CLAUDE_DESKTOP_ENABLED"), DEFAULT_CLAUDE_DESKTOP_ENABLED),
            org_id=os.getenv("CLAUDE_DESKTOP_ORG_ID", "").strip(),
        )

    alice_account = os.getenv("ALICE_VOICE_RECORDINGS_ACCOUNT", "").strip()
    alice_key_id = os.getenv("ALICE_API_KEY_ID", "").strip()
    alice_secret_key = os.getenv("ALICE_API_SECRET_KEY", "").strip()
    alice_base_url = os.getenv("ALICE_API_BASE_URL", DEFAULT_ALICE_BASE_URL).strip()
    alice_storage_backend = os.getenv("ALICE_VOICE_RECORDINGS_STORAGE_BACKEND", DEFAULT_ALICE_STORAGE_BACKEND).strip()
    alice_google_drive_account = (
        os.getenv("ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    alice_google_drive_folder_id = (
        os.getenv("ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID")
        or os.getenv("VOICE_MEMOS_DRIVE_FOLDER_ID")
        or ""
    ).strip()
    alice_request_timeout_seconds = int(
        os.getenv("ALICE_VOICE_RECORDINGS_REQUEST_TIMEOUT_SECONDS", str(DEFAULT_ALICE_REQUEST_TIMEOUT_SECONDS))
    )
    alice_voice_recordings: AliceVoiceRecordingsConfig | None = None
    if (
        require_alice_voice_recordings
        or alice_account
        or alice_key_id
        or alice_secret_key
        or os.getenv("ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_FOLDER_ID")
    ):
        if not alice_account:
            raise ValueError("ALICE_VOICE_RECORDINGS_ACCOUNT must be set for Alice voice recordings import")
        if not alice_key_id:
            raise ValueError("ALICE_API_KEY_ID must be set for Alice voice recordings import")
        if not alice_secret_key:
            raise ValueError("ALICE_API_SECRET_KEY must be set for Alice voice recordings import")
        if alice_storage_backend not in {"google_drive"}:
            raise ValueError("ALICE_VOICE_RECORDINGS_STORAGE_BACKEND currently supports: google_drive")
        if not alice_google_drive_account:
            raise ValueError("ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_ACCOUNT or VOICE_MEMOS_ACCOUNT must be set")
        if not alice_google_drive_folder_id:
            raise ValueError(
                "ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_FOLDER_ID or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID must be set"
            )
        if alice_request_timeout_seconds < 1:
            raise ValueError("ALICE_VOICE_RECORDINGS_REQUEST_TIMEOUT_SECONDS must be at least 1")
        alice_voice_recordings = AliceVoiceRecordingsConfig(
            account=alice_account,
            key_id=alice_key_id,
            secret_key=alice_secret_key,
            base_url=alice_base_url,
            storage_backend=alice_storage_backend,
            google_drive_account=alice_google_drive_account,
            google_drive_folder_id=alice_google_drive_folder_id,
            request_timeout_seconds=alice_request_timeout_seconds,
        )

    whoop_account = (os.getenv("WHOOP_ACCOUNT") or default_voice_memos_account).strip()
    whoop_token_json = _json_env_value("WHOOP_TOKEN_JSON") or ""
    whoop_client_id = os.getenv("WHOOP_CLIENT_ID", "").strip()
    whoop_client_secret = os.getenv("WHOOP_CLIENT_SECRET", "").strip()
    whoop_redirect_uri = os.getenv("WHOOP_REDIRECT_URI", DEFAULT_WHOOP_REDIRECT_URI).strip() or DEFAULT_WHOOP_REDIRECT_URI
    whoop_scopes = _parse_csv_env(os.getenv("WHOOP_SCOPES")) or DEFAULT_WHOOP_SCOPES
    whoop_page_size = int(os.getenv("WHOOP_PAGE_SIZE", str(DEFAULT_WHOOP_PAGE_SIZE)))
    whoop_incremental_lookback_days = int(
        os.getenv("WHOOP_INCREMENTAL_LOOKBACK_DAYS", str(DEFAULT_WHOOP_INCREMENTAL_LOOKBACK_DAYS))
    )
    whoop_request_timeout_seconds = int(
        os.getenv("WHOOP_REQUEST_TIMEOUT_SECONDS", str(DEFAULT_WHOOP_REQUEST_TIMEOUT_SECONDS))
    )
    whoop_max_rate_limit_sleep_seconds = int(
        os.getenv("WHOOP_MAX_RATE_LIMIT_SLEEP_SECONDS", str(DEFAULT_WHOOP_MAX_RATE_LIMIT_SLEEP_SECONDS))
    )
    whoop: WhoopConfig | None = None
    if (
        require_whoop
        or require_whoop_client_secrets
        or os.getenv("WHOOP_ACCOUNT")
        or whoop_token_json
        or whoop_client_id
        or whoop_client_secret
        or os.getenv("WHOOP_ENABLED")
    ):
        if not whoop_account:
            raise ValueError("WHOOP_ACCOUNT or GMAIL_ACCOUNTS must be set for WHOOP sync")
        if (require_whoop or require_whoop_client_secrets) and (not whoop_client_id or not whoop_client_secret):
            raise ValueError("WHOOP_CLIENT_ID and WHOOP_CLIENT_SECRET must be set for WHOOP OAuth and token refresh")
        if whoop_page_size < 1 or whoop_page_size > 25:
            raise ValueError("WHOOP_PAGE_SIZE must be between 1 and 25")
        if whoop_incremental_lookback_days < 0:
            raise ValueError("WHOOP_INCREMENTAL_LOOKBACK_DAYS must be greater than or equal to 0")
        if whoop_request_timeout_seconds < 1:
            raise ValueError("WHOOP_REQUEST_TIMEOUT_SECONDS must be at least 1")
        if whoop_max_rate_limit_sleep_seconds < 0:
            raise ValueError("WHOOP_MAX_RATE_LIMIT_SLEEP_SECONDS must be greater than or equal to 0")
        if not whoop_scopes:
            raise ValueError("WHOOP_SCOPES must include at least one scope")
        whoop = WhoopConfig(
            account=whoop_account,
            token_json=whoop_token_json,
            client_id=whoop_client_id,
            client_secret=whoop_client_secret,
            redirect_uri=whoop_redirect_uri,
            scopes=tuple(dict.fromkeys(whoop_scopes)),
            base_url=os.getenv("WHOOP_BASE_URL", DEFAULT_WHOOP_BASE_URL).strip().rstrip("/") or DEFAULT_WHOOP_BASE_URL,
            auth_url=os.getenv("WHOOP_AUTH_URL", DEFAULT_WHOOP_AUTH_URL).strip() or DEFAULT_WHOOP_AUTH_URL,
            token_url=os.getenv("WHOOP_TOKEN_URL", DEFAULT_WHOOP_TOKEN_URL).strip() or DEFAULT_WHOOP_TOKEN_URL,
            page_size=whoop_page_size,
            incremental_lookback_days=whoop_incremental_lookback_days,
            full_sync_start=os.getenv("WHOOP_FULL_SYNC_START", "").strip(),
            force_full_sync=_parse_bool_env(os.getenv("WHOOP_FORCE_FULL_SYNC"), False),
            request_timeout_seconds=whoop_request_timeout_seconds,
            max_rate_limit_sleep_seconds=whoop_max_rate_limit_sleep_seconds,
            enabled=_parse_bool_env(os.getenv("WHOOP_ENABLED"), DEFAULT_WHOOP_ENABLED),
        )

    # The private (app) API rides on the same account label as the public one
    # and needs no client credentials at all: its credential is the published
    # browser session. It is therefore configured whenever WHOOP is.
    resideo_subscription_key = (os.getenv("RESIDEO_API_SUBSCRIPTION_KEY") or "").strip()
    resideo: ResideoConfig | None = None
    if resideo_subscription_key:
        resideo = ResideoConfig(
            subscription_key=resideo_subscription_key,
            enabled=os.getenv("RESIDEO_ENABLED", "1").strip().lower() not in {"0", "false", "no", "off"},
            poll_interval_seconds=max(
                60, int(os.getenv("RESIDEO_POLL_INTERVAL_SECONDS", DEFAULT_RESIDEO_POLL_INTERVAL_SECONDS))
            ),
            request_timeout_seconds=max(
                1, int(os.getenv("RESIDEO_REQUEST_TIMEOUT_SECONDS", DEFAULT_RESIDEO_REQUEST_TIMEOUT_SECONDS))
            ),
        )

    comma_token = (os.getenv("COMMA_API_TOKEN") or "").strip()
    comma: CommaConfig | None = None
    if comma_token:
        comma = CommaConfig(
            token=comma_token,
            enabled=os.getenv("COMMA_ENABLED", "1").strip().lower() not in {"0", "false", "no", "off"},
            poll_interval_seconds=max(
                60, int(os.getenv("COMMA_POLL_INTERVAL_SECONDS", DEFAULT_COMMA_POLL_INTERVAL_SECONDS))
            ),
            request_timeout_seconds=max(
                1, int(os.getenv("COMMA_REQUEST_TIMEOUT_SECONDS", DEFAULT_COMMA_REQUEST_TIMEOUT_SECONDS))
            ),
        )

    hacker_news_account = (os.getenv("HACKER_NEWS_ACCOUNT") or "").strip()
    hacker_news: HackerNewsConfig | None = None
    if require_hacker_news or hacker_news_account or os.getenv("HACKER_NEWS_ENABLED"):
        if not hacker_news_account:
            raise ValueError("HACKER_NEWS_ACCOUNT (the HN username) must be set for Hacker News sync")
        hn_ints = {
            "poll_interval_seconds": (
                "HACKER_NEWS_POLL_INTERVAL_SECONDS", DEFAULT_HACKER_NEWS_POLL_INTERVAL_SECONDS, 60
            ),
            "max_item_fetches_per_run": (
                "HACKER_NEWS_MAX_ITEM_FETCHES_PER_RUN", DEFAULT_HACKER_NEWS_MAX_ITEM_FETCHES_PER_RUN, 1
            ),
            "max_list_pages_per_run": (
                "HACKER_NEWS_MAX_LIST_PAGES_PER_RUN", DEFAULT_HACKER_NEWS_MAX_LIST_PAGES_PER_RUN, 1
            ),
            "full_walk_interval_seconds": (
                "HACKER_NEWS_FULL_WALK_INTERVAL_SECONDS", DEFAULT_HACKER_NEWS_FULL_WALK_INTERVAL_SECONDS, 3600
            ),
            "live_window_days": ("HACKER_NEWS_LIVE_WINDOW_DAYS", DEFAULT_HACKER_NEWS_LIVE_WINDOW_DAYS, 0),
            "refresh_min_age_hours": (
                "HACKER_NEWS_REFRESH_MIN_AGE_HOURS", DEFAULT_HACKER_NEWS_REFRESH_MIN_AGE_HOURS, 1
            ),
            "request_timeout_seconds": (
                "HACKER_NEWS_REQUEST_TIMEOUT_SECONDS", DEFAULT_HACKER_NEWS_REQUEST_TIMEOUT_SECONDS, 1
            ),
        }
        hn_values: dict[str, int] = {}
        for field_name, (env_name, default, minimum) in hn_ints.items():
            value = int(os.getenv(env_name, str(default)))
            if value < minimum:
                raise ValueError(f"{env_name} must be at least {minimum}")
            hn_values[field_name] = value
        hacker_news = HackerNewsConfig(
            account=hacker_news_account,
            session_key=os.getenv("HACKER_NEWS_SESSION_KEY", "default").strip() or "default",
            api_base_url=os.getenv("HACKER_NEWS_API_BASE_URL", DEFAULT_HACKER_NEWS_API_BASE_URL).strip()
            or DEFAULT_HACKER_NEWS_API_BASE_URL,
            site_base_url=os.getenv("HACKER_NEWS_SITE_BASE_URL", DEFAULT_HACKER_NEWS_SITE_BASE_URL).strip()
            or DEFAULT_HACKER_NEWS_SITE_BASE_URL,
            enabled=os.getenv("HACKER_NEWS_ENABLED", "1").strip().lower() not in {"0", "false", "no", "off"},
            **hn_values,
        )

    github_account = (os.getenv("GITHUB_ACCOUNT") or "").strip()
    github: GitHubConfig | None = None
    if require_github or github_account or os.getenv("GITHUB_ENABLED"):
        if not github_account:
            raise ValueError("GITHUB_ACCOUNT (the GitHub login) must be set for GitHub sync")
        gh_ints = {
            "poll_interval_seconds": ("GITHUB_POLL_INTERVAL_SECONDS", DEFAULT_GITHUB_POLL_INTERVAL_SECONDS, 60),
            "max_requests_per_run": ("GITHUB_MAX_REQUESTS_PER_RUN", DEFAULT_GITHUB_MAX_REQUESTS_PER_RUN, 10),
            "max_run_seconds": ("GITHUB_MAX_RUN_SECONDS", DEFAULT_GITHUB_MAX_RUN_SECONDS, 30),
            "request_timeout_seconds": (
                "GITHUB_REQUEST_TIMEOUT_SECONDS", DEFAULT_GITHUB_REQUEST_TIMEOUT_SECONDS, 1
            ),
        }
        gh_values: dict[str, int] = {}
        for field_name, (env_name, default, minimum) in gh_ints.items():
            value = int(os.getenv(env_name, str(default)))
            if value < minimum:
                raise ValueError(f"{env_name} must be at least {minimum}")
            gh_values[field_name] = value
        proxy_base_url = (os.getenv("GITHUB_PROXY_BASE_URL") or "").strip()
        proxy_api_key = (os.getenv("GITHUB_PROXY_API_KEY") or "").strip()
        if bool(proxy_base_url) != bool(proxy_api_key):
            raise ValueError("GITHUB_PROXY_BASE_URL and GITHUB_PROXY_API_KEY must be set together")
        github = GitHubConfig(
            account=github_account,
            tokens=tuple(t.strip() for t in (os.getenv("GITHUB_SOURCE_TOKENS") or "").split(",") if t.strip()),
            proxy_base_url=proxy_base_url,
            proxy_api_key=proxy_api_key,
            api_base_url=(os.getenv("GITHUB_API_BASE_URL") or "").strip() or DEFAULT_GITHUB_API_BASE_URL,
            enabled=os.getenv("GITHUB_ENABLED", "1").strip().lower() not in {"0", "false", "no", "off"},
            **gh_values,
        )

    intelligence_base_url = (os.getenv("INTELLIGENCE_BASE_URL") or "").strip().rstrip("/")
    intelligence_api_key = (os.getenv("INTELLIGENCE_API_KEY") or "").strip()
    intelligence_account = (
        os.getenv("INTELLIGENCE_ACCOUNT") or default_voice_memos_account or ""
    ).strip()
    intelligence: IntelligenceConfig | None = None
    if require_intelligence or intelligence_base_url or intelligence_api_key or os.getenv("INTELLIGENCE_ENABLED"):
        if not intelligence_base_url:
            raise ValueError("INTELLIGENCE_BASE_URL must be set for Intelligence sync")
        if not intelligence_api_key:
            raise ValueError("INTELLIGENCE_API_KEY must be set for Intelligence sync")
        if not intelligence_account:
            raise ValueError("INTELLIGENCE_ACCOUNT must be set for Intelligence sync")
        intel_ints = {
            "poll_interval_seconds": (
                "INTELLIGENCE_POLL_INTERVAL_SECONDS",
                DEFAULT_INTELLIGENCE_POLL_INTERVAL_SECONDS,
                60,
            ),
            "page_size": ("INTELLIGENCE_PAGE_SIZE", DEFAULT_INTELLIGENCE_PAGE_SIZE, 10),
            "request_timeout_seconds": (
                "INTELLIGENCE_REQUEST_TIMEOUT_SECONDS",
                DEFAULT_INTELLIGENCE_REQUEST_TIMEOUT_SECONDS,
                1,
            ),
        }
        intel_values: dict[str, int] = {}
        for field_name, (env_name, default, minimum) in intel_ints.items():
            value = int(os.getenv(env_name, str(default)))
            if value < minimum:
                raise ValueError(f"{env_name} must be at least {minimum}")
            intel_values[field_name] = value
        intelligence = IntelligenceConfig(
            account=intelligence_account,
            base_url=intelligence_base_url,
            api_key=intelligence_api_key,
            verify_tls=_parse_bool_env(os.getenv("INTELLIGENCE_VERIFY_TLS"), True),
            enabled=os.getenv("INTELLIGENCE_ENABLED", "1").strip().lower() not in {"0", "false", "no", "off"},
            **intel_values,
        )

    whoop_private_account = (
        os.getenv("WHOOP_PRIVATE_ACCOUNT") or whoop_account or default_voice_memos_account
    ).strip()
    whoop_private: WhoopPrivateConfig | None = None
    if (
        require_whoop_private
        or whoop is not None
        or any(name.startswith("WHOOP_PRIVATE_") for name in os.environ)
    ):
        if not whoop_private_account:
            raise ValueError(
                "WHOOP_PRIVATE_ACCOUNT, WHOOP_ACCOUNT or GMAIL_ACCOUNTS must be set for the WHOOP private API sync"
            )
        whoop_private_ints = {
            "request_timeout_seconds": (
                "WHOOP_PRIVATE_REQUEST_TIMEOUT_SECONDS",
                DEFAULT_WHOOP_PRIVATE_REQUEST_TIMEOUT_SECONDS,
                1,
            ),
            "incremental_lookback_days": (
                "WHOOP_PRIVATE_INCREMENTAL_LOOKBACK_DAYS",
                DEFAULT_WHOOP_PRIVATE_INCREMENTAL_LOOKBACK_DAYS,
                0,
            ),
            "backfill_window_days": (
                "WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS",
                DEFAULT_WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS,
                1,
            ),
            "cycles_page_limit": (
                "WHOOP_PRIVATE_CYCLES_PAGE_LIMIT",
                DEFAULT_WHOOP_PRIVATE_CYCLES_PAGE_LIMIT,
                1,
            ),
            "heart_rate_chunk_hours": (
                "WHOOP_PRIVATE_HEART_RATE_CHUNK_HOURS",
                DEFAULT_WHOOP_PRIVATE_HEART_RATE_CHUNK_HOURS,
                1,
            ),
            "heart_rate_chunks_per_run": (
                "WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN",
                DEFAULT_WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN,
                1,
            ),
            "heart_rate_recent_hours": (
                "WHOOP_PRIVATE_HEART_RATE_RECENT_HOURS",
                DEFAULT_WHOOP_PRIVATE_HEART_RATE_RECENT_HOURS,
                1,
            ),
            "heart_rate_seconds_requests_per_run": (
                "WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN",
                DEFAULT_WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN,
                0,
            ),
            "journal_days_per_run": (
                "WHOOP_PRIVATE_JOURNAL_DAYS_PER_RUN",
                DEFAULT_WHOOP_PRIVATE_JOURNAL_DAYS_PER_RUN,
                1,
            ),
            "documents_lookback_days": (
                "WHOOP_PRIVATE_DOCUMENTS_LOOKBACK_DAYS",
                DEFAULT_WHOOP_PRIVATE_DOCUMENTS_LOOKBACK_DAYS,
                1,
            ),
            "documents_backfill_days_per_run": (
                "WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN",
                DEFAULT_WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN,
                0,
            ),
            "max_sleep_event_requests": (
                "WHOOP_PRIVATE_MAX_SLEEP_EVENT_REQUESTS",
                DEFAULT_WHOOP_PRIVATE_MAX_SLEEP_EVENT_REQUESTS,
                0,
            ),
            "max_workout_requests": (
                "WHOOP_PRIVATE_MAX_WORKOUT_REQUESTS",
                DEFAULT_WHOOP_PRIVATE_MAX_WORKOUT_REQUESTS,
                0,
            ),
        }
        whoop_private_values: dict[str, int] = {}
        for field_name, (env_name, default, minimum) in whoop_private_ints.items():
            try:
                value = int(os.getenv(env_name, str(default)))
            except ValueError as exc:
                raise ValueError(f"{env_name} must be an integer") from exc
            if value < minimum:
                raise ValueError(f"{env_name} must be greater than or equal to {minimum}")
            whoop_private_values[field_name] = value
        whoop_private_trends = tuple(
            dict.fromkeys(_parse_csv_env(os.getenv("WHOOP_PRIVATE_TREND_METRICS")))
        ) or DEFAULT_WHOOP_PRIVATE_TREND_METRICS
        whoop_private = WhoopPrivateConfig(
            account=whoop_private_account,
            session_key=os.getenv("WHOOP_PRIVATE_SESSION_KEY", DEFAULT_WHOOP_PRIVATE_SESSION_KEY).strip()
            or DEFAULT_WHOOP_PRIVATE_SESSION_KEY,
            base_url=os.getenv("WHOOP_PRIVATE_BASE_URL", DEFAULT_WHOOP_PRIVATE_BASE_URL).strip().rstrip("/")
            or DEFAULT_WHOOP_PRIVATE_BASE_URL,
            full_sync_start=os.getenv(
                "WHOOP_PRIVATE_FULL_SYNC_START", DEFAULT_WHOOP_PRIVATE_FULL_SYNC_START
            ).strip()
            or DEFAULT_WHOOP_PRIVATE_FULL_SYNC_START,
            force_full_sync=_parse_bool_env(os.getenv("WHOOP_PRIVATE_FORCE_FULL_SYNC"), False),
            sports_country_code=os.getenv(
                "WHOOP_PRIVATE_SPORTS_COUNTRY_CODE", DEFAULT_WHOOP_PRIVATE_SPORTS_COUNTRY_CODE
            ).strip()
            or DEFAULT_WHOOP_PRIVATE_SPORTS_COUNTRY_CODE,
            trend_metrics=whoop_private_trends,
            enabled=_parse_bool_env(
                os.getenv("WHOOP_PRIVATE_ENABLED"), DEFAULT_WHOOP_PRIVATE_ENABLED
            ),
            **whoop_private_values,
        )

    # Google Drive as an ingested data source (distinct from Drive-as-transport,
    # which the storage backends above use). Files in the warehouse's own
    # transport folders are excluded by default so we never re-ingest our own
    # staging blobs.
    google_drive_source_accounts = _parse_csv_env(os.getenv("GOOGLE_DRIVE_SOURCE_ACCOUNTS")) or account_emails
    transport_folder_ids = tuple(
        folder_id
        for folder_id in (
            voice_memos_google_drive_folder_id,
            gmail_attachment_google_drive_folder_id,
            apple_notes_google_drive_folder_id,
            apple_messages_google_drive_folder_id,
            whatsapp_google_drive_folder_id,
            agent_sessions_google_drive_folder_id,
            alice_google_drive_folder_id,
        )
        if folder_id
    )
    google_drive_exclude_folder_ids = tuple(
        dict.fromkeys((*_parse_csv_env(os.getenv("GOOGLE_DRIVE_EXCLUDE_FOLDER_IDS")), *transport_folder_ids))
    )
    # Enabled by default whenever there are accounts to sync (no opt-in env var);
    # set GOOGLE_DRIVE_SOURCE_ENABLED=0 to turn it off.
    google_drive_source_enabled = _parse_bool_env(
        os.getenv("GOOGLE_DRIVE_SOURCE_ENABLED"), DEFAULT_GOOGLE_DRIVE_SOURCE_ENABLED
    )
    google_drive_source: GoogleDriveSourceConfig | None = None
    if (require_google_drive_source or google_drive_source_enabled) and google_drive_source_accounts:
        google_drive_source_text_max_chars = int(
            os.getenv("GOOGLE_DRIVE_SOURCE_TEXT_MAX_CHARS", str(DEFAULT_GOOGLE_DRIVE_SOURCE_TEXT_MAX_CHARS))
        )
        if google_drive_source_text_max_chars < 1:
            raise ValueError("GOOGLE_DRIVE_SOURCE_TEXT_MAX_CHARS must be at least 1")
        google_drive_source_extract_max_bytes = int(
            os.getenv("GOOGLE_DRIVE_SOURCE_EXTRACT_MAX_BYTES", str(DEFAULT_GOOGLE_DRIVE_SOURCE_EXTRACT_MAX_BYTES))
        )
        if google_drive_source_extract_max_bytes < 1:
            raise ValueError("GOOGLE_DRIVE_SOURCE_EXTRACT_MAX_BYTES must be at least 1")
        google_drive_source_files_per_run = int(
            os.getenv("GOOGLE_DRIVE_SOURCE_FILES_PER_RUN", str(DEFAULT_GOOGLE_DRIVE_SOURCE_FILES_PER_RUN))
        )
        if google_drive_source_files_per_run < 1:
            raise ValueError("GOOGLE_DRIVE_SOURCE_FILES_PER_RUN must be at least 1")
        google_drive_source_request_timeout_seconds = int(
            os.getenv(
                "GOOGLE_DRIVE_SOURCE_REQUEST_TIMEOUT_SECONDS",
                str(DEFAULT_GOOGLE_DRIVE_SOURCE_REQUEST_TIMEOUT_SECONDS),
            )
        )
        if google_drive_source_request_timeout_seconds < 1:
            raise ValueError("GOOGLE_DRIVE_SOURCE_REQUEST_TIMEOUT_SECONDS must be at least 1")
        google_drive_source = GoogleDriveSourceConfig(
            accounts=tuple(google_drive_source_accounts),
            exclude_folder_ids=google_drive_exclude_folder_ids,
            exclude_path_globs=_parse_csv_env(os.getenv("GOOGLE_DRIVE_EXCLUDE_PATH_GLOBS")),
            include_shared_with_me=_parse_bool_env(os.getenv("GOOGLE_DRIVE_SOURCE_INCLUDE_SHARED_WITH_ME"), False),
            include_shared_drives=_parse_bool_env(os.getenv("GOOGLE_DRIVE_SOURCE_INCLUDE_SHARED_DRIVES"), False),
            text_max_chars=google_drive_source_text_max_chars,
            extract_max_bytes=google_drive_source_extract_max_bytes,
            files_per_run=google_drive_source_files_per_run,
            request_timeout_seconds=google_drive_source_request_timeout_seconds,
        )

    plaid_account = (
        os.getenv("PLAID_ACCOUNT")
        or os.getenv("AGENT_SESSIONS_ACCOUNT")
        or os.getenv("APPLE_MESSAGES_ACCOUNT")
        or os.getenv("VOICE_MEMOS_ACCOUNT")
        or default_voice_memos_account
    ).strip()
    plaid_client_id = os.getenv("PLAID_CLIENT_ID", "").strip()
    plaid_secret = os.getenv("PLAID_SECRET", "").strip()
    plaid_env_present = any(
        os.getenv(name)
        for name in (
            "PLAID_ACCOUNT",
            "PLAID_CLIENT_ID",
            "PLAID_SECRET",
            "PLAID_ENV",
            "PLAID_PRODUCTS",
            "PLAID_COUNTRY_CODES",
        )
    )
    plaid: PlaidConfig | None = None
    if require_plaid or plaid_env_present:
        missing = []
        if not plaid_account:
            missing.append("PLAID_ACCOUNT")
        if not plaid_client_id:
            missing.append("PLAID_CLIENT_ID")
        if not plaid_secret:
            missing.append("PLAID_SECRET")
        if missing:
            raise ValueError(", ".join(missing) + " must be set for Plaid finance sync")
        plaid_environment = os.getenv("PLAID_ENV", DEFAULT_PLAID_ENVIRONMENT).strip().lower()
        if plaid_environment not in PLAID_ENVIRONMENTS:
            raise ValueError(f"PLAID_ENV must be one of: {', '.join(PLAID_ENVIRONMENTS)}")
        plaid_products = tuple(product.lower() for product in (_parse_csv_env(os.getenv("PLAID_PRODUCTS")) or DEFAULT_PLAID_PRODUCTS))
        unsupported_products = sorted(set(plaid_products) - set(PLAID_SUPPORTED_PRODUCTS))
        if unsupported_products:
            raise ValueError(
                "PLAID_PRODUCTS currently supports read-only products: "
                + ", ".join(PLAID_SUPPORTED_PRODUCTS)
                + f" (unsupported: {', '.join(unsupported_products)})"
            )
        plaid_country_codes = tuple(code.upper() for code in (_parse_csv_env(os.getenv("PLAID_COUNTRY_CODES")) or DEFAULT_PLAID_COUNTRY_CODES))
        if not plaid_country_codes:
            raise ValueError("PLAID_COUNTRY_CODES must include at least one country code")
        plaid_request_timeout_seconds = int(
            os.getenv("PLAID_REQUEST_TIMEOUT_SECONDS", str(DEFAULT_PLAID_REQUEST_TIMEOUT_SECONDS))
        )
        if plaid_request_timeout_seconds < 1:
            raise ValueError("PLAID_REQUEST_TIMEOUT_SECONDS must be at least 1")
        plaid_transactions_lookback_days = int(
            os.getenv("PLAID_TRANSACTIONS_LOOKBACK_DAYS", str(DEFAULT_PLAID_TRANSACTIONS_LOOKBACK_DAYS))
        )
        if plaid_transactions_lookback_days < 1:
            raise ValueError("PLAID_TRANSACTIONS_LOOKBACK_DAYS must be at least 1")
        if plaid_transactions_lookback_days > MAX_PLAID_TRANSACTIONS_LOOKBACK_DAYS:
            raise ValueError(
                f"PLAID_TRANSACTIONS_LOOKBACK_DAYS must be at most {MAX_PLAID_TRANSACTIONS_LOOKBACK_DAYS}"
            )
        plaid = PlaidConfig(
            account=plaid_account,
            client_id=plaid_client_id,
            secret=plaid_secret,
            environment=plaid_environment,
            products=plaid_products,
            country_codes=plaid_country_codes,
            client_name=os.getenv("PLAID_CLIENT_NAME", DEFAULT_PLAID_CLIENT_NAME).strip()
            or DEFAULT_PLAID_CLIENT_NAME,
            language=os.getenv("PLAID_LANGUAGE", "en").strip() or "en",
            redirect_uri=os.getenv("PLAID_REDIRECT_URI", "").strip(),
            webhook=os.getenv("PLAID_WEBHOOK", "").strip(),
            base_url=os.getenv("PLAID_BASE_URL", "").strip().rstrip("/"),
            request_timeout_seconds=plaid_request_timeout_seconds,
            transactions_lookback_days=plaid_transactions_lookback_days,
        )

    simplefin_access_url = os.getenv("SIMPLEFIN_ACCESS_URL", "").strip().rstrip("/")
    simplefin: SimpleFINConfig | None = None
    if require_simplefin or simplefin_access_url:
        if not simplefin_access_url:
            raise ValueError("SIMPLEFIN_ACCESS_URL must be set for SimpleFIN finance sync")
        if not simplefin_access_url.startswith("https://"):
            raise ValueError("SIMPLEFIN_ACCESS_URL must be the claimed https access URL")
        # Same owner label as Plaid by default: the ledger resolves provider
        # accounts by owner + institution + mask, so a different label here
        # would fork every account SimpleFIN and Plaid both report.
        simplefin_account = (os.getenv("SIMPLEFIN_ACCOUNT") or plaid_account).strip()
        if not simplefin_account:
            raise ValueError("SIMPLEFIN_ACCOUNT (or PLAID_ACCOUNT) must be set for SimpleFIN finance sync")
        simplefin_lookback_days = int(
            os.getenv("SIMPLEFIN_LOOKBACK_DAYS", str(DEFAULT_SIMPLEFIN_LOOKBACK_DAYS))
        )
        simplefin_window_days = int(os.getenv("SIMPLEFIN_WINDOW_DAYS", str(DEFAULT_SIMPLEFIN_WINDOW_DAYS)))
        simplefin_overlap_days = int(
            os.getenv("SIMPLEFIN_OVERLAP_DAYS", str(DEFAULT_SIMPLEFIN_OVERLAP_DAYS))
        )
        simplefin_request_timeout_seconds = int(
            os.getenv("SIMPLEFIN_REQUEST_TIMEOUT_SECONDS", str(DEFAULT_SIMPLEFIN_REQUEST_TIMEOUT_SECONDS))
        )
        if simplefin_lookback_days < 1:
            raise ValueError("SIMPLEFIN_LOOKBACK_DAYS must be at least 1")
        if not 1 <= simplefin_window_days <= 90:
            raise ValueError("SIMPLEFIN_WINDOW_DAYS must be between 1 and 90 (the bridge caps a request at 90 days)")
        if simplefin_overlap_days < 0:
            raise ValueError("SIMPLEFIN_OVERLAP_DAYS must not be negative")
        if simplefin_request_timeout_seconds < 1:
            raise ValueError("SIMPLEFIN_REQUEST_TIMEOUT_SECONDS must be at least 1")
        simplefin = SimpleFINConfig(
            account=simplefin_account,
            access_url=simplefin_access_url,
            lookback_days=simplefin_lookback_days,
            window_days=simplefin_window_days,
            overlap_days=simplefin_overlap_days,
            request_timeout_seconds=simplefin_request_timeout_seconds,
        )

    assemblyai_api_key = os.getenv("ASSEMBLYAI_API_KEY", "").strip()
    assemblyai: AssemblyAIConfig | None = None
    if require_assemblyai or assemblyai_api_key:
        if not assemblyai_api_key:
            raise ValueError("ASSEMBLYAI_API_KEY must be set for Voice Memos transcription")
        assemblyai_poll_interval_seconds = int(
            os.getenv(
                "ASSEMBLYAI_POLL_INTERVAL_SECONDS",
                str(DEFAULT_ASSEMBLYAI_POLL_INTERVAL_SECONDS),
            )
        )
        if assemblyai_poll_interval_seconds < 1:
            raise ValueError("ASSEMBLYAI_POLL_INTERVAL_SECONDS must be at least 1")
        assemblyai_timeout_seconds = int(
            os.getenv("ASSEMBLYAI_TIMEOUT_SECONDS", str(DEFAULT_ASSEMBLYAI_TIMEOUT_SECONDS))
        )
        if assemblyai_timeout_seconds < 1:
            raise ValueError("ASSEMBLYAI_TIMEOUT_SECONDS must be at least 1")
        assemblyai_min_speakers_expected = _parse_optional_int_env(
            "ASSEMBLYAI_MIN_SPEAKERS_EXPECTED",
            DEFAULT_ASSEMBLYAI_MIN_SPEAKERS_EXPECTED,
        )
        assemblyai_max_speakers_expected = _parse_optional_int_env(
            "ASSEMBLYAI_MAX_SPEAKERS_EXPECTED",
            DEFAULT_ASSEMBLYAI_MAX_SPEAKERS_EXPECTED,
        )
        if assemblyai_min_speakers_expected is not None and assemblyai_min_speakers_expected < 1:
            raise ValueError("ASSEMBLYAI_MIN_SPEAKERS_EXPECTED must be at least 1")
        if assemblyai_max_speakers_expected is not None and assemblyai_max_speakers_expected < 1:
            raise ValueError("ASSEMBLYAI_MAX_SPEAKERS_EXPECTED must be at least 1")
        if (
            assemblyai_min_speakers_expected is not None
            and assemblyai_max_speakers_expected is not None
            and assemblyai_min_speakers_expected > assemblyai_max_speakers_expected
        ):
            raise ValueError("ASSEMBLYAI_MIN_SPEAKERS_EXPECTED must be less than or equal to ASSEMBLYAI_MAX_SPEAKERS_EXPECTED")
        assemblyai = AssemblyAIConfig(
            api_key=assemblyai_api_key,
            base_url=(os.getenv("ASSEMBLYAI_BASE_URL") or DEFAULT_ASSEMBLYAI_BASE_URL).rstrip("/"),
            poll_interval_seconds=assemblyai_poll_interval_seconds,
            timeout_seconds=assemblyai_timeout_seconds,
            min_speakers_expected=assemblyai_min_speakers_expected,
            max_speakers_expected=assemblyai_max_speakers_expected,
        )

    agent: AgentConfig | None = None
    if require_agent:
        agent_provider = (os.getenv("AGENT_PROVIDER") or DEFAULT_AGENT_PROVIDER).strip().lower()
        if agent_provider not in {"codex", "claude"}:
            raise ValueError("AGENT_PROVIDER must be codex or claude")
        agent_timeout_seconds = int(os.getenv("AGENT_TIMEOUT_SECONDS", str(DEFAULT_AGENT_TIMEOUT_SECONDS)))
        if agent_timeout_seconds < 1:
            raise ValueError("AGENT_TIMEOUT_SECONDS must be at least 1")
        agent_pids_limit = int(os.getenv("AGENT_DOCKER_PIDS_LIMIT", str(DEFAULT_AGENT_DOCKER_PIDS_LIMIT)))
        if agent_pids_limit < 1:
            raise ValueError("AGENT_DOCKER_PIDS_LIMIT must be at least 1")
        agent = AgentConfig(
            provider=agent_provider,
            model=(os.getenv("AGENT_MODEL") or default_agent_model(agent_provider)).strip(),
            docker_image=default_agent_docker_image(),
            reasoning_effort=(
                os.getenv("AGENT_REASONING_EFFORT") or DEFAULT_AGENT_REASONING_EFFORT
            ).strip(),
            auth_volume=os.getenv("AGENT_AUTH_VOLUME", DEFAULT_AGENT_AUTH_VOLUME),
            runs_volume=os.getenv("AGENT_RUNS_VOLUME", DEFAULT_AGENT_RUNS_VOLUME),
            runs_dir=os.getenv("AGENT_RUNS_DIR", DEFAULT_AGENT_RUNS_DIR),
            timeout_seconds=agent_timeout_seconds,
            docker_network=os.getenv("AGENT_DOCKER_NETWORK", DEFAULT_AGENT_DOCKER_NETWORK),
            docker_memory=os.getenv("AGENT_DOCKER_MEMORY", DEFAULT_AGENT_DOCKER_MEMORY),
            docker_cpus=os.getenv("AGENT_DOCKER_CPUS", DEFAULT_AGENT_DOCKER_CPUS),
            docker_pids_limit=agent_pids_limit,
            tool_proxy_bind_host=os.getenv("AGENT_TOOL_PROXY_BIND_HOST", DEFAULT_AGENT_TOOL_PROXY_BIND_HOST),
            tool_proxy_public_host=os.getenv(
                "AGENT_TOOL_PROXY_PUBLIC_HOST",
                default_agent_tool_proxy_public_host(os.getenv("AGENT_DOCKER_NETWORK", DEFAULT_AGENT_DOCKER_NETWORK)),
            ),
        )

    google_scopes = [GMAIL_READONLY_SCOPE, CALENDAR_READONLY_SCOPE]
    if contact_google_accounts:
        google_scopes.append(CONTACTS_READONLY_SCOPE)
    if voice_memos and voice_memos.storage_backend == "google_drive":
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if apple_notes and apple_notes.storage_backend == "google_drive":
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if apple_messages and apple_messages.storage_backend == "google_drive":
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if apple_contacts and apple_contacts.storage_backend == "google_drive":
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if browser_history:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if x:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if android_notifications:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if android_messages:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if android_location:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if android_screen_time:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if openwhoop:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if scans:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if whatsapp and whatsapp.storage_backend == "google_drive":
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if alice_voice_recordings and alice_voice_recordings.storage_backend == "google_drive":
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if gmail_attachment_storage_backend == "google_drive" and gmail_attachment_google_drive_folder_id:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)
    if google_drive_source and google_drive_source.accounts:
        google_scopes.append(GOOGLE_DRIVE_SCOPE)

    return Settings(
        mutation_staging=mutation_staging,
        gmail_accounts=gmail_accounts,
        gmail_oauth_client_secrets_json=client_secrets_json,
        google_scopes=tuple(dict.fromkeys(google_scopes)),
        gmail_scopes=(GMAIL_READONLY_SCOPE,),
        gmail_mutation_scopes=(GMAIL_MODIFY_SCOPE,),
        gmail_compose_scopes=(GMAIL_COMPOSE_SCOPE,),
        gmail_settings_scopes=(GMAIL_SETTINGS_BASIC_SCOPE,),
        gmail_page_size=page_size,
        gmail_include_spam_trash=_parse_bool_env(os.getenv("GMAIL_INCLUDE_SPAM_TRASH"), True),
        gmail_force_full_sync=_parse_bool_env(os.getenv("GMAIL_FORCE_FULL_SYNC"), False),
        gmail_full_sync_query=os.getenv("GMAIL_FULL_SYNC_QUERY") or None,
        gmail_attachment_max_bytes=gmail_attachment_max_bytes,
        gmail_attachment_text_max_chars=gmail_attachment_text_max_chars,
        gmail_attachment_backfill_batch_size=gmail_attachment_backfill_batch_size,
        gmail_attachment_backfill_concurrency=gmail_attachment_backfill_concurrency,
        gmail_attachment_storage_backend=gmail_attachment_storage_backend,
        gmail_attachment_google_drive_folder_id=gmail_attachment_google_drive_folder_id,
        gmail_attachment_google_drive_account=gmail_attachment_google_drive_account,
        google_oauth_client_secrets_json_by_account=google_oauth_client_secrets_json_by_account,
        google_oauth_client_secrets_json_by_domain=google_oauth_client_secrets_json_by_domain,
        calendar_accounts=calendar_accounts,
        calendar_scopes=(CALENDAR_READONLY_SCOPE,),
        calendar_mutation_scopes=(CALENDAR_MUTATION_SCOPE,),
        calendar_page_size=calendar_page_size,
        calendar_force_full_sync=_parse_bool_env(os.getenv("CALENDAR_FORCE_FULL_SYNC"), False),
        calendar_expanded_sync_lookback_days=calendar_expanded_sync_lookback_days,
        calendar_expanded_sync_lookahead_days=calendar_expanded_sync_lookahead_days,
        calendar_expanded_sync_interval_minutes=calendar_expanded_sync_interval_minutes,
        contact_google_accounts=contact_google_accounts,
        contact_scopes=(CONTACTS_READONLY_SCOPE,),
        contact_mutation_scopes=(CONTACTS_SCOPE,),
        contact_page_size=contact_page_size,
        contact_force_full_sync=_parse_bool_env(os.getenv("CONTACT_FORCE_FULL_SYNC"), False),
        slack_accounts=tuple(slack_accounts),
        slack_page_size=slack_page_size,
        slack_lookback_days=int(os.getenv("SLACK_LOOKBACK_DAYS", str(DEFAULT_SLACK_LOOKBACK_DAYS))),
        slack_thread_audit_days=int(
            os.getenv("SLACK_THREAD_AUDIT_DAYS", str(DEFAULT_SLACK_THREAD_AUDIT_DAYS))
        ),
        slack_force_full_sync=_parse_bool_env(os.getenv("SLACK_FORCE_FULL_SYNC"), False),
        voice_memos=voice_memos,
        apple_notes=apple_notes,
        apple_messages=apple_messages,
        apple_contacts=apple_contacts,
        browser_history=browser_history,
        x=x,
        android_notifications=android_notifications,
        android_messages=android_messages,
        android_location=android_location,
        android_screen_time=android_screen_time,
        openwhoop=openwhoop,
        scans=scans,
        photos=photos,
        manual_finance=manual_finance,
        whatsapp=whatsapp,
        agent_sessions=agent_sessions,
        chatgpt=chatgpt,
        claude_desktop=claude_desktop,
        alice_voice_recordings=alice_voice_recordings,
        whoop=whoop,
        whoop_private=whoop_private,
        hacker_news=hacker_news,
        resideo=resideo,
        comma=comma,
        github=github,
        intelligence=intelligence,
        google_drive_source=google_drive_source,
        plaid=plaid,
        simplefin=simplefin,
        assemblyai=assemblyai,
        agent=agent,
        postgres_database_url=postgres_database_url,
    )


def normalize_postgres_url(value: str | None) -> str | None:
    normalized = (value or "").strip()
    if not normalized:
        return None
    if normalized.startswith("postgres://"):
        return "postgresql://" + normalized.removeprefix("postgres://")
    if normalized.startswith("postgresql+psycopg2://"):
        return "postgresql://" + normalized.removeprefix("postgresql+psycopg2://")
    return normalized
