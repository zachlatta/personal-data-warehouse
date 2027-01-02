from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, fields, replace
import base64
import os
import re
import socket
import ipaddress
from typing import Any, TypeVar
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
GMAIL_ATTACHMENT_STORAGE_BACKENDS = ("none", "google_drive")
DEFAULT_WHOOP_SCOPES = (
    "offline",
    "read:profile",
    "read:body_measurement",
    "read:cycles",
    "read:recovery",
    "read:sleep",
    "read:workout",
)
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
#: The one Resideo account; a label, like the printer's account.
RESIDEO_ACCOUNT = "home"
PLAID_ENVIRONMENTS = ("sandbox", "development", "production")
PLAID_PRODUCTS = ("transactions", "investments", "liabilities")
#: The inboxes that share browser history's account and folder unless given their own.
SHARED_INBOXES = (
    "x", "android_notifications", "android_messages", "android_location", "android_screen_time", "openwhoop", "scans",
)


Config = TypeVar("Config")


def _text(*names: str, default: str = "") -> str:
    """The first of these variables that is set, stripped. A blank one counts as unset."""
    return next((value for name in names if (value := (os.getenv(name) or "").strip())), default)


def _csv(name: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in _text(name).split(",") if item.strip())


def _flag(name: str, default: bool) -> bool:
    value = _text(name).lower()
    return value in {"1", "true", "yes", "y", "on"} if value else default


def _integer(name: str, default: int, least: int | None = None, most: int | None = None) -> int:
    value = _text(name)
    try:
        number = int(value) if value else default
    except ValueError as error:
        raise ValueError(f"{name} must be an integer") from error
    if most is not None and least is not None and not least <= number <= most:
        raise ValueError(f"{name} must be between {least} and {most}")
    if least is not None and number < least:
        raise ValueError(f"{name} must be at least {least}")
    return number


def _from_env(
    config: type[Config], prefix: str, bounds: Mapping[str, tuple[int, ...]] | None = None, **given: Any
) -> Config:
    """``config`` with every text, number and switch not ``given`` read from PREFIX_<FIELD>.

    ``bounds`` is a number's least and, when it has one, most allowed value.
    """
    values = dict(given)
    for setting in fields(config):
        name, default = f"{prefix}{setting.name.upper()}", setting.default
        if setting.name in given:
            continue
        if isinstance(default, bool):
            values[setting.name] = _flag(name, default)
        elif isinstance(default, int):
            values[setting.name] = _integer(name, default, *(bounds or {}).get(setting.name, ()))
        elif isinstance(default, str):
            value = _text(name, default=default)
            values[setting.name] = value.rstrip("/") if setting.name.endswith("base_url") else value
    return config(**values)


def _needs(what: str, **values: object) -> None:
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise ValueError(f"{', '.join(missing)} must be set for {what}")


def _local_device_name() -> str:
    # The short hostname identifies which machine an agent session was recorded
    # on, so logs from every device coexist in one warehouse.
    name = socket.gethostname().strip()
    return name.split(".")[0] if name else "unknown-device"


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
class DriveFolderConfig:
    """Where the app files what a source's devices upload, and Dagster reads it from."""

    google_drive_account: str
    google_drive_folder_id: str


@dataclass(frozen=True)
class WhatsAppConfig:
    account: str
    google_drive_account: str
    google_drive_folder_id: str
    session_path: str = "~/.cache/personal-data-warehouse/whatsapp-session.sqlite3"
    session_key: str = "default"
    client_id: str = ""
    client_enabled: bool = True
    pair_phone: str = ""
    flush_interval_seconds: int = 20
    # Must stay below Dagster run_monitoring max_runtime_seconds (14400 in
    # docker/dagster.yaml), so runs end cleanly and the keepalive sensor relaunches them.
    client_run_seconds: int = 10800
    media_bytes_per_flush: int = 512 * 1024 * 1024
    media_count_per_flush: int = 200
    download_history_media: bool = True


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
    poll_interval_seconds: int = 300
    page_size: int = 28
    max_conversations_per_run: int = 0
    base_url: str = "https://chatgpt.com"
    request_timeout_seconds: int = 30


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
    base_url: str = "https://claude.ai"
    enabled: bool = True
    org_id: str = ""


@dataclass(frozen=True)
class AliceVoiceRecordingsConfig:
    account: str
    key_id: str
    secret_key: str
    google_drive_account: str
    google_drive_folder_id: str
    base_url: str = "https://aliceapp.ai"
    request_timeout_seconds: int = 120


@dataclass(frozen=True)
class WhoopConfig:
    account: str
    token_json: str
    client_id: str = ""
    client_secret: str = ""
    redirect_uri: str = "http://localhost:8080/callback"
    scopes: tuple[str, ...] = DEFAULT_WHOOP_SCOPES
    base_url: str = "https://api.prod.whoop.com/developer"
    auth_url: str = "https://api.prod.whoop.com/oauth/oauth2/auth"
    token_url: str = "https://api.prod.whoop.com/oauth/oauth2/token"
    page_size: int = 25
    incremental_lookback_days: int = 14
    full_sync_start: str = ""
    force_full_sync: bool = False
    request_timeout_seconds: int = 30
    max_rate_limit_sleep_seconds: int = 120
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
    api_base_url: str = "https://api.github.com"
    poll_interval_seconds: int = 900
    max_requests_per_run: int = 1500
    max_run_seconds: int = 600
    request_timeout_seconds: int = 30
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
    poll_interval_seconds: int = 300
    page_size: int = 1000
    request_timeout_seconds: int = 30
    verify_tls: bool = True
    enabled: bool = True


@dataclass(frozen=True)
class ResideoConfig:
    """The thermostat poller and worker. The credential is in private.resideo_oauth_tokens."""

    subscription_key: str
    account: str = RESIDEO_ACCOUNT
    enabled: bool = True
    poll_interval_seconds: int = 300
    request_timeout_seconds: int = 30


@dataclass(frozen=True)
class CommaConfig:
    """The comma.ai drive poller. ``token`` is comma connect's 90-day JWT (COMMA_API_TOKEN)."""

    token: str
    enabled: bool = True
    # comma keeps a free account's drives for about three days; poll well inside that.
    poll_interval_seconds: int = 900
    request_timeout_seconds: int = 30


@dataclass(frozen=True)
class HackerNewsConfig:
    """The Hacker News source: public API items plus the account's lists.

    ``account`` is the HN USERNAME (it keys every row and the self/direct
    tiers), not an email. The login-only lists read the cookie published by
    ``pdw hn publish-session`` into ``private.hacker_news_sessions``.
    """

    account: str
    session_key: str = "default"
    api_base_url: str = "https://hacker-news.firebaseio.com/v0"
    site_base_url: str = "https://news.ycombinator.com"
    poll_interval_seconds: int = 1800
    max_item_fetches_per_run: int = 3000
    max_list_pages_per_run: int = 40
    full_walk_interval_seconds: int = 7 * 24 * 3600
    live_window_days: int = 3
    refresh_min_age_hours: int = 6
    request_timeout_seconds: int = 30
    enabled: bool = True


@dataclass(frozen=True)
class WhoopPrivateConfig:
    """The WHOOP private (app) API sync.

    It holds no client id or secret: the credential is a browser session
    published by `pdw whoop publish-session` and stored in
    ``private.whoop_private_sessions``, which the sync rotates for itself.
    """

    account: str
    session_key: str = "default"
    base_url: str = "https://api.prod.whoop.com"
    request_timeout_seconds: int = 30
    incremental_lookback_days: int = 2
    backfill_window_days: int = 14
    # The floor a backfill walks back to. WHOOP's own history starts well after
    # this, so an early floor costs one empty window, not a wrong answer.
    full_sync_start: str = "2015-01-01T00:00:00Z"
    force_full_sync: bool = False
    cycles_page_limit: int = 25
    # Heart rate is the expensive collection: six-second grain is 14,400 points a
    # day, and one six-hour chunk is 3,600 of them (~150 KB of JSON). 48 chunks is
    # twelve days a run, so a year of history is ~30 runs, for ~49 requests of the
    # 2,000 the private API allows per five minutes.
    heart_rate_chunk_hours: int = 6
    heart_rate_chunks_per_run: int = 48
    heart_rate_recent_hours: int = 6
    # Requests a run may spend on the one-second heart rate, after everything else
    # is synced; 0 pauses it. At one request a second this is ten minutes of a
    # fifteen-minute tick; whoop_private_sync stops it earlier when the next is near.
    heart_rate_seconds_requests_per_run: int = 600
    journal_days_per_run: int = 7
    documents_lookback_days: int = 3
    # Historic days walked per run, on top of the lookback window. Bytes set this
    # number, not requests: a recent `stress` day is ~1.7 MB, so 20 days is ~50 MB
    # per run, and a year of history lands in about 18 runs of the */15 schedule.
    documents_backfill_days_per_run: int = 20
    max_sleep_event_requests: int = 25
    max_workout_requests: int = 25
    sports_country_code: str = "US"
    trend_metrics: tuple[str, ...] = DEFAULT_WHOOP_PRIVATE_TREND_METRICS
    enabled: bool = True


@dataclass(frozen=True)
class GoogleDriveSourceConfig:
    accounts: tuple[str, ...]
    exclude_folder_ids: tuple[str, ...] = ()
    exclude_path_globs: tuple[str, ...] = ()
    include_shared_with_me: bool = False
    include_shared_drives: bool = False
    text_max_chars: int = 5_000_000
    extract_max_bytes: int = 25 * 1024 * 1024
    files_per_run: int = 5000
    request_timeout_seconds: int = 30


@dataclass(frozen=True)
class PlaidConfig:
    account: str
    client_id: str
    secret: str
    environment: str = "development"
    products: tuple[str, ...] = ("transactions", "investments", "liabilities")
    country_codes: tuple[str, ...] = ("US",)
    client_name: str = "Personal Data Warehouse"
    language: str = "en"
    redirect_uri: str = ""
    webhook: str = ""
    base_url: str = ""
    request_timeout_seconds: int = 30
    transactions_lookback_days: int = 730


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
    lookback_days: int = 365
    window_days: int = 60
    overlap_days: int = 7
    request_timeout_seconds: int = 60


@dataclass(frozen=True)
class AssemblyAIConfig:
    api_key: str
    base_url: str = "https://api.assemblyai.com"
    poll_interval_seconds: int = 5
    timeout_seconds: int = 1800
    min_speakers_expected: int | None = 1
    max_speakers_expected: int | None = 8


@dataclass(frozen=True)
class AgentConfig:
    provider: str
    model: str
    docker_image: str
    reasoning_effort: str = DEFAULT_AGENT_REASONING_EFFORT
    auth_volume: str = "pdw-agent-auth"
    runs_volume: str = "pdw-agent-runs"
    runs_dir: str = ".agent-runs"
    timeout_seconds: int = 1800
    docker_network: str = "bridge"
    docker_memory: str = "4g"
    docker_cpus: str = "2"
    docker_pids_limit: int = 512
    tool_proxy_bind_host: str = "0.0.0.0"
    tool_proxy_public_host: str = "host.docker.internal"


@dataclass(frozen=True)
class Settings:
    gmail_accounts: tuple[GmailAccount, ...] = ()
    gmail_oauth_client_secrets_json: str | None = None
    gmail_scopes: tuple[str, ...] = (GMAIL_READONLY_SCOPE,)
    gmail_page_size: int = 500
    gmail_include_spam_trash: bool = True
    gmail_force_full_sync: bool = False
    gmail_full_sync_query: str | None = None
    gmail_attachment_max_bytes: int = 25 * 1024 * 1024
    gmail_attachment_text_max_chars: int = 1_000_000
    gmail_attachment_backfill_batch_size: int = 100
    slack_accounts: tuple[SlackAccount, ...] = ()
    slack_page_size: int = 200
    slack_lookback_days: int = 14
    slack_thread_audit_days: int = 30
    slack_force_full_sync: bool = False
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
    calendar_page_size: int = 2500
    calendar_force_full_sync: bool = False
    calendar_expanded_sync_lookback_days: int = 365
    calendar_expanded_sync_lookahead_days: int = 365
    calendar_expanded_sync_interval_minutes: int = 60
    contact_google_accounts: tuple[ContactGoogleAccount, ...] = ()
    contact_scopes: tuple[str, ...] = (CONTACTS_READONLY_SCOPE,)
    contact_mutation_scopes: tuple[str, ...] = (CONTACTS_SCOPE,)
    contact_page_size: int = 1000
    contact_force_full_sync: bool = False
    gmail_attachment_storage_backend: str = "google_drive"
    gmail_attachment_google_drive_folder_id: str = ""
    gmail_attachment_google_drive_account: str = ""
    gmail_attachment_backfill_concurrency: int = 8
    google_oauth_client_secrets_json_by_account: tuple[tuple[str, str], ...] = ()
    google_oauth_client_secrets_json_by_domain: tuple[tuple[str, str], ...] = ()
    voice_memos: DriveFolderConfig | None = None
    apple_notes: DriveFolderConfig | None = None
    apple_messages: DriveFolderConfig | None = None
    apple_contacts: DriveFolderConfig | None = None
    browser_history: DriveFolderConfig | None = None
    x: DriveFolderConfig | None = None
    android_notifications: DriveFolderConfig | None = None
    android_messages: DriveFolderConfig | None = None
    android_location: DriveFolderConfig | None = None
    android_screen_time: DriveFolderConfig | None = None
    openwhoop: DriveFolderConfig | None = None
    scans: DriveFolderConfig | None = None
    photos: DriveFolderConfig | None = None
    manual_finance: DriveFolderConfig | None = None
    whatsapp: WhatsAppConfig | None = None
    agent_sessions: DriveFolderConfig | None = None
    chatgpt: ChatGPTConfig | None = None
    claude_desktop: ClaudeDesktopConfig | None = None
    alice_voice_recordings: AliceVoiceRecordingsConfig | None = None
    whoop: WhoopConfig | None = None
    whoop_private: WhoopPrivateConfig | None = None
    hacker_news: HackerNewsConfig | None = None
    resideo: ResideoConfig | None = None
    mutation_staging: S3Connection | None = None
    comma: CommaConfig | None = None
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
        sources = (
            self.alice_voice_recordings, self.apple_notes, self.apple_messages, self.apple_contacts,
            self.browser_history, self.whatsapp, self.agent_sessions, *(getattr(self, name) for name in SHARED_INBOXES),
        )
        configured_domains |= {email_domain(source.google_drive_account) for source in sources if source is not None}
        if len(configured_domains) <= 1:
            return self.gmail_oauth_client_secrets_json
        return None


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


def _drive_folders() -> dict[str, DriveFolderConfig]:
    """Each source's account and folder in Drive, its own or the one it follows."""
    first = next(iter(_csv("GMAIL_ACCOUNTS")), "")
    voice_account = _text("VOICE_MEMOS_ACCOUNT", default=first)
    notes_account = _text("APPLE_NOTES_ACCOUNT", default=voice_account)
    messages_account = _text("APPLE_MESSAGES_ACCOUNT", default=notes_account)
    contacts_account = _text("APPLE_CONTACTS_ACCOUNT", default=messages_account)
    photos_account = _text("PHOTOS_ACCOUNT", default=messages_account)

    def folder(source: str, account: str, folder_id: str) -> DriveFolderConfig:
        return DriveFolderConfig(
            _text(f"{source}_GOOGLE_DRIVE_ACCOUNT", default=account),
            _text(f"{source}_GOOGLE_DRIVE_FOLDER_ID", default=folder_id),
        )

    shared = _text("VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID", "VOICE_MEMOS_DRIVE_FOLDER_ID")
    notes = folder("APPLE_NOTES", notes_account, shared)
    messages = folder("APPLE_MESSAGES", messages_account or notes.google_drive_account, notes.google_drive_folder_id)

    def like_messages(source: str, account: str) -> DriveFolderConfig:
        return folder(source, account or messages.google_drive_account, messages.google_drive_folder_id)

    contacts = like_messages("APPLE_CONTACTS", contacts_account)
    browser = folder("BROWSER_HISTORY", contacts.google_drive_account, contacts.google_drive_folder_id)
    return {
        "voice_memos": DriveFolderConfig(voice_account, shared),
        "gmail_attachment": folder("GMAIL_ATTACHMENT", voice_account or first, _text("GMAIL_ATTACHMENT_DRIVE_FOLDER_ID", default=shared)),
        "apple_notes": notes,
        "apple_messages": messages,
        "apple_contacts": contacts,
        "browser_history": browser,
        **{
            name: folder(name.upper(), browser.google_drive_account, browser.google_drive_folder_id)
            for name in SHARED_INBOXES
        },
        "photos": folder("PHOTOS", photos_account, shared),
        "manual_finance": folder("MANUAL_FINANCE", _text("MANUAL_FINANCE_ACCOUNT", default=photos_account), shared),
        "whatsapp": like_messages("WHATSAPP", _text("WHATSAPP_ACCOUNT", default=messages_account)),
        "agent_sessions": like_messages("AGENT_SESSIONS", _agent_sessions_account()),
        "alice_voice_recordings": folder("ALICE_VOICE_RECORDINGS", voice_account or first, shared),
    }


def _agent_sessions_account() -> str:
    first = next(iter(_csv("GMAIL_ACCOUNTS")), "")
    return _text("AGENT_SESSIONS_ACCOUNT", "APPLE_MESSAGES_ACCOUNT", "VOICE_MEMOS_ACCOUNT", default=first)


#: What load_settings(require_<name>=True) can demand beside a source.
REQUIREMENTS = frozenset({
    "postgres", "gmail", "gmail_client_secrets", "gmail_mutations", "calendar", "contacts", "contact_mutations",
    "slack", "whoop_client_secrets",
})


def load_settings(*, require_postgres: bool = True, require_gmail: bool = True, **require: bool) -> Settings:
    """Settings from the environment.

    A source is there when its own variables are set or ``require_<source>`` asks
    for it, and then a missing credential is an error. A Drive inbox without a
    folder is an error only to a caller that requires it.
    """
    sources = {setting.name for setting in fields(Settings) if setting.default is None}
    required = {name.removeprefix("require_") for name, wanted in require.items() if wanted}
    unknown = {name for name in require if name.removeprefix("require_") not in REQUIREMENTS | sources}
    if unknown or not all(name.startswith("require_") for name in require):
        raise TypeError(f"load_settings() got unexpected arguments: {', '.join(sorted(unknown or require))}")
    load_dotenv()

    database_url = normalize_postgres_url(os.getenv("POSTGRES_DATABASE_URL"))
    if require_postgres:
        _needs("the warehouse", POSTGRES_DATABASE_URL=database_url)

    gmail = _csv("GMAIL_ACCOUNTS")
    first = gmail[0] if gmail else ""
    if require_gmail or "gmail_mutations" in required:
        _needs("Gmail (a comma-separated list of mailbox addresses)", GMAIL_ACCOUNTS=gmail)
    calendar = _csv("CALENDAR_ACCOUNTS") or gmail
    if "calendar" in required:
        _needs("Calendar (a comma-separated list of Google accounts)", **{"CALENDAR_ACCOUNTS or GMAIL_ACCOUNTS": calendar})
    contacts = _csv("CONTACT_GOOGLE_ACCOUNTS")
    if required & {"contacts", "contact_mutations"}:
        _needs("Contacts (a comma-separated list of Google accounts)", CONTACT_GOOGLE_ACCOUNTS=contacts)

    def client_secrets(scope: str, names) -> tuple[tuple[str, str], ...]:
        found = (
            (name, _json_env_value(f"GOOGLE_{scope}{env_slug(name)}_OAUTH_CLIENT_SECRETS_JSON")
             or _json_env_value(f"GMAIL_{scope}{env_slug(name)}_OAUTH_CLIENT_SECRETS_JSON"))
            for name in dict.fromkeys(names)
        )
        return tuple((name, secrets) for name, secrets in found if secrets)

    google_accounts = [*gmail, *calendar, *contacts]
    shared_secrets = _json_env_value("GMAIL_OAUTH_CLIENT_SECRETS_JSON")
    secrets_by_account = tuple(
        (email.lower(), secrets) for email, secrets in client_secrets("", google_accounts)
    )
    secrets_by_domain = client_secrets("DOMAIN_", map(email_domain, google_accounts))
    if "gmail_client_secrets" in required:
        _needs(
            "Google sign-in",
            **{
                "GMAIL_OAUTH_CLIENT_SECRETS_JSON, GMAIL_OAUTH_CLIENT_SECRETS_JSON_B64, or domain-specific "
                "GOOGLE_DOMAIN_<DOMAIN_SLUG>_OAUTH_CLIENT_SECRETS_JSON_B64":
                shared_secrets or secrets_by_account or secrets_by_domain
            },
        )

    slack_names = _csv("SLACK_ACCOUNTS")
    slack_tokens = {name: _text(f"SLACK_{env_slug(name)}_TOKEN") for name in slack_names}
    if "slack" in required:
        _needs("Slack (a comma-separated list of account names)", SLACK_ACCOUNTS=slack_names)
        _needs("Slack", **{f"SLACK_{env_slug(name)}_TOKEN": token for name, token in slack_tokens.items()})

    folders = _drive_folders()
    found: dict[str, Any] = {
        name: folders[name] for name in _configured_folders(required, folders)
        if name not in {"gmail_attachment", "whatsapp", "alice_voice_recordings"}
    }

    if "whatsapp" in required or any(
        _text(f"WHATSAPP_{name}")
        for name in ("ACCOUNT", "GOOGLE_DRIVE_FOLDER_ID", "SESSION_PATH", "SESSION_KEY", "CLIENT_ID", "CLIENT_ENABLED", "PAIR_PHONE")
    ):
        folder = folders["whatsapp"]
        account = _text("WHATSAPP_ACCOUNT", "APPLE_MESSAGES_ACCOUNT", "APPLE_NOTES_ACCOUNT", "VOICE_MEMOS_ACCOUNT", default=first)
        _needs(
            "WhatsApp sync", **{"WHATSAPP_ACCOUNT or GMAIL_ACCOUNTS": account},
            WHATSAPP_GOOGLE_DRIVE_FOLDER_ID=folder.google_drive_folder_id,
        )
        whatsapp = _from_env(
            WhatsAppConfig, "WHATSAPP_",
            {"media_bytes_per_flush": (0,), "media_count_per_flush": (0,), "flush_interval_seconds": (1,), "client_run_seconds": (60,)},
            account=account, google_drive_account=folder.google_drive_account,
            google_drive_folder_id=folder.google_drive_folder_id,
        )
        found["whatsapp"] = replace(whatsapp, session_path=os.path.expanduser(whatsapp.session_path))

    chatgpt_account = _text("CHATGPT_ACCOUNT", default=_agent_sessions_account())
    if "chatgpt" in required or chatgpt_account or _text("CHATGPT_CLIENT_ENABLED", "CHATGPT_SESSION_KEY"):
        _needs("ChatGPT sync", **{"CHATGPT_ACCOUNT or GMAIL_ACCOUNTS": chatgpt_account})
        found["chatgpt"] = _from_env(
            ChatGPTConfig, "CHATGPT_",
            {"poll_interval_seconds": (30,), "page_size": (1,), "max_conversations_per_run": (0,)},
            account=chatgpt_account,
        )

    if "claude_desktop" in required or _text("CLAUDE_DESKTOP_ACCOUNT", "CLAUDE_DESKTOP_ENABLED"):
        account = _text("CLAUDE_DESKTOP_ACCOUNT", default=_agent_sessions_account())
        _needs("Claude Desktop sync", **{"CLAUDE_DESKTOP_ACCOUNT or GMAIL_ACCOUNTS": account})
        found["claude_desktop"] = _from_env(
            ClaudeDesktopConfig, "CLAUDE_DESKTOP_", account=account,
            device=_text("CLAUDE_DESKTOP_DEVICE", default=_local_device_name()),
        )

    alice = {
        "account": _text("ALICE_VOICE_RECORDINGS_ACCOUNT"),
        "key_id": _text("ALICE_API_KEY_ID"),
        "secret_key": _text("ALICE_API_SECRET_KEY"),
    }
    if "alice_voice_recordings" in required or any(alice.values()) or _text("ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_FOLDER_ID"):
        folder = folders["alice_voice_recordings"]
        _needs(
            "Alice voice recordings import", ALICE_VOICE_RECORDINGS_ACCOUNT=alice["account"],
            ALICE_API_KEY_ID=alice["key_id"], ALICE_API_SECRET_KEY=alice["secret_key"],
            ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_ACCOUNT=folder.google_drive_account,
            ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_FOLDER_ID=folder.google_drive_folder_id,
        )
        found["alice_voice_recordings"] = _from_env(
            AliceVoiceRecordingsConfig, "ALICE_VOICE_RECORDINGS_", {"request_timeout_seconds": (1,)}, **alice,
            google_drive_account=folder.google_drive_account, google_drive_folder_id=folder.google_drive_folder_id,
            base_url=_text("ALICE_API_BASE_URL", default=AliceVoiceRecordingsConfig.base_url),
        )

    whoop_account = _text("WHOOP_ACCOUNT", default=first)
    whoop_secrets = {
        "token_json": _json_env_value("WHOOP_TOKEN_JSON") or "",
        "client_id": _text("WHOOP_CLIENT_ID"),
        "client_secret": _text("WHOOP_CLIENT_SECRET"),
    }
    oauth = required & {"whoop", "whoop_client_secrets"}
    if oauth or any(whoop_secrets.values()) or _text("WHOOP_ACCOUNT", "WHOOP_ENABLED"):
        _needs("WHOOP sync", **{"WHOOP_ACCOUNT or GMAIL_ACCOUNTS": whoop_account})
        if oauth:
            _needs(
                "WHOOP OAuth and token refresh", WHOOP_CLIENT_ID=whoop_secrets["client_id"],
                WHOOP_CLIENT_SECRET=whoop_secrets["client_secret"],
            )
        found["whoop"] = _from_env(
            WhoopConfig, "WHOOP_",
            {
                "page_size": (1, 25), "incremental_lookback_days": (0,), "request_timeout_seconds": (1,),
                "max_rate_limit_sleep_seconds": (0,),
            },
            account=whoop_account, **whoop_secrets,
            scopes=tuple(dict.fromkeys(_csv("WHOOP_SCOPES"))) or DEFAULT_WHOOP_SCOPES,
        )

    # The private (app) API needs no client credentials: its credential is the
    # published browser session. So it is configured whenever WHOOP is.
    if "whoop_private" in required or "whoop" in found or any(name.startswith("WHOOP_PRIVATE_") for name in os.environ):
        account = _text("WHOOP_PRIVATE_ACCOUNT", default=whoop_account)
        _needs("the WHOOP private API sync", **{"WHOOP_PRIVATE_ACCOUNT, WHOOP_ACCOUNT or GMAIL_ACCOUNTS": account})
        at_least_zero = (
            "incremental_lookback_days", "heart_rate_seconds_requests_per_run", "documents_backfill_days_per_run",
            "max_sleep_event_requests", "max_workout_requests",
        )
        found["whoop_private"] = _from_env(
            WhoopPrivateConfig, "WHOOP_PRIVATE_",
            {setting.name: (0 if setting.name in at_least_zero else 1,) for setting in fields(WhoopPrivateConfig)},
            account=account,
            trend_metrics=tuple(dict.fromkeys(_csv("WHOOP_PRIVATE_TREND_METRICS"))) or DEFAULT_WHOOP_PRIVATE_TREND_METRICS,
        )

    if subscription_key := _text("RESIDEO_API_SUBSCRIPTION_KEY"):
        found["resideo"] = _at_slowest(_from_env(
            ResideoConfig, "RESIDEO_", subscription_key=subscription_key, account=RESIDEO_ACCOUNT
        ))
    if token := _text("COMMA_API_TOKEN"):
        found["comma"] = _at_slowest(_from_env(CommaConfig, "COMMA_", token=token))

    hacker_news_account = _text("HACKER_NEWS_ACCOUNT")
    if "hacker_news" in required or hacker_news_account or _text("HACKER_NEWS_ENABLED"):
        _needs("Hacker News sync (the HN username)", HACKER_NEWS_ACCOUNT=hacker_news_account)
        found["hacker_news"] = _from_env(
            HackerNewsConfig, "HACKER_NEWS_",
            {
                "poll_interval_seconds": (60,), "max_item_fetches_per_run": (1,), "max_list_pages_per_run": (1,),
                "full_walk_interval_seconds": (3600,), "live_window_days": (0,), "refresh_min_age_hours": (1,),
                "request_timeout_seconds": (1,),
            },
            account=hacker_news_account,
        )

    github_account = _text("GITHUB_ACCOUNT")
    if "github" in required or github_account or _text("GITHUB_ENABLED"):
        _needs("GitHub sync (the GitHub login)", GITHUB_ACCOUNT=github_account)
        github = _from_env(
            GitHubConfig, "GITHUB_",
            {
                "poll_interval_seconds": (60,), "max_requests_per_run": (10,), "max_run_seconds": (30,),
                "request_timeout_seconds": (1,),
            },
            account=github_account, tokens=_csv("GITHUB_SOURCE_TOKENS"),
        )
        if bool(github.proxy_base_url) != bool(github.proxy_api_key):
            raise ValueError("GITHUB_PROXY_BASE_URL and GITHUB_PROXY_API_KEY must be set together")
        found["github"] = github

    intelligence = {"base_url": _text("INTELLIGENCE_BASE_URL").rstrip("/"), "api_key": _text("INTELLIGENCE_API_KEY")}
    if "intelligence" in required or any(intelligence.values()) or _text("INTELLIGENCE_ENABLED"):
        account = _text("INTELLIGENCE_ACCOUNT", default=first)
        _needs(
            "Intelligence sync", INTELLIGENCE_BASE_URL=intelligence["base_url"],
            INTELLIGENCE_API_KEY=intelligence["api_key"], INTELLIGENCE_ACCOUNT=account,
        )
        found["intelligence"] = _from_env(
            IntelligenceConfig, "INTELLIGENCE_",
            {"poll_interval_seconds": (60,), "page_size": (10,), "request_timeout_seconds": (1,)},
            account=account, **intelligence,
        )

    # Google Drive as an ingested source, on whenever there is an account to
    # sync. Our own transport folders are left out, or we would ingest our own
    # staging blobs.
    drive_accounts = _csv("GOOGLE_DRIVE_SOURCE_ACCOUNTS") or gmail
    if drive_accounts and ("google_drive_source" in required or _flag("GOOGLE_DRIVE_SOURCE_ENABLED", True)):
        transport = [folder.google_drive_folder_id for folder in folders.values() if folder.google_drive_folder_id]
        found["google_drive_source"] = _from_env(
            GoogleDriveSourceConfig, "GOOGLE_DRIVE_SOURCE_",
            dict.fromkeys(("text_max_chars", "extract_max_bytes", "files_per_run", "request_timeout_seconds"), (1,)),
            accounts=drive_accounts,
            exclude_folder_ids=tuple(dict.fromkeys([*_csv("GOOGLE_DRIVE_EXCLUDE_FOLDER_IDS"), *transport])),
            exclude_path_globs=_csv("GOOGLE_DRIVE_EXCLUDE_PATH_GLOBS"),
        )

    plaid_account = _text("PLAID_ACCOUNT", default=_agent_sessions_account())
    if "plaid" in required or _text(
        "PLAID_ACCOUNT", "PLAID_CLIENT_ID", "PLAID_SECRET", "PLAID_ENV", "PLAID_PRODUCTS", "PLAID_COUNTRY_CODES"
    ):
        plaid = {"client_id": _text("PLAID_CLIENT_ID"), "secret": _text("PLAID_SECRET")}
        _needs(
            "Plaid finance sync", PLAID_ACCOUNT=plaid_account, PLAID_CLIENT_ID=plaid["client_id"],
            PLAID_SECRET=plaid["secret"],
        )
        environment = _text("PLAID_ENV", default=PlaidConfig.environment).lower()
        if environment not in PLAID_ENVIRONMENTS:
            raise ValueError(f"PLAID_ENV must be one of: {', '.join(PLAID_ENVIRONMENTS)}")
        products = tuple(product.lower() for product in _csv("PLAID_PRODUCTS")) or PLAID_PRODUCTS
        if unsupported := sorted(set(products) - set(PLAID_PRODUCTS)):
            raise ValueError(
                f"PLAID_PRODUCTS currently supports read-only products: {', '.join(PLAID_PRODUCTS)}"
                f" (unsupported: {', '.join(unsupported)})"
            )
        found["plaid"] = _from_env(
            PlaidConfig, "PLAID_", {"request_timeout_seconds": (1,), "transactions_lookback_days": (1, 730)},
            account=plaid_account, **plaid, environment=environment, products=products,
            country_codes=tuple(code.upper() for code in _csv("PLAID_COUNTRY_CODES")) or PlaidConfig.country_codes,
        )

    access_url = _text("SIMPLEFIN_ACCESS_URL").rstrip("/")
    if "simplefin" in required or access_url:
        # Same owner label as Plaid by default: the ledger resolves provider
        # accounts by owner + institution + mask, so a different label here
        # would fork every account SimpleFIN and Plaid both report.
        account = _text("SIMPLEFIN_ACCOUNT", default=plaid_account)
        _needs("SimpleFIN finance sync", SIMPLEFIN_ACCESS_URL=access_url, **{"SIMPLEFIN_ACCOUNT (or PLAID_ACCOUNT)": account})
        if not access_url.startswith("https://"):
            raise ValueError("SIMPLEFIN_ACCESS_URL must be the claimed https access URL")
        found["simplefin"] = _from_env(
            SimpleFINConfig, "SIMPLEFIN_",
            # The bridge caps a request at 90 days.
            {"lookback_days": (1,), "window_days": (1, 90), "overlap_days": (0,), "request_timeout_seconds": (1,)},
            account=account, access_url=access_url,
        )

    api_key = _text("ASSEMBLYAI_API_KEY")
    if "assemblyai" in required or api_key:
        _needs("Voice Memos transcription", ASSEMBLYAI_API_KEY=api_key)
        # Set but blank is a choice here: let AssemblyAI decide.
        speakers = {
            name: None if os.getenv(variable) is not None and not _text(variable)
            else _integer(variable, getattr(AssemblyAIConfig, name), 1)
            for name in ("min_speakers_expected", "max_speakers_expected")
            for variable in [f"ASSEMBLYAI_{name.upper()}"]
        }
        least, most = speakers.values()
        if least is not None and most is not None and least > most:
            raise ValueError("ASSEMBLYAI_MIN_SPEAKERS_EXPECTED must be less than or equal to ASSEMBLYAI_MAX_SPEAKERS_EXPECTED")
        found["assemblyai"] = _from_env(
            AssemblyAIConfig, "ASSEMBLYAI_", {"poll_interval_seconds": (1,), "timeout_seconds": (1,)},
            api_key=api_key, **speakers,
        )

    if "agent" in required:
        provider = _text("AGENT_PROVIDER", default="codex").lower()
        if provider not in {"codex", "claude"}:
            raise ValueError("AGENT_PROVIDER must be codex or claude")
        network = _text("AGENT_DOCKER_NETWORK", default=AgentConfig.docker_network)
        found["agent"] = _from_env(
            AgentConfig, "AGENT_", {"timeout_seconds": (1,), "docker_pids_limit": (1,)},
            provider=provider,
            model=_text("AGENT_MODEL", default=default_agent_model(provider)),
            docker_image=default_agent_docker_image(),
            tool_proxy_public_host=_text("AGENT_TOOL_PROXY_PUBLIC_HOST", default=default_agent_tool_proxy_public_host(network)),
        )

    storage_backend = _text("GMAIL_ATTACHMENT_STORAGE_BACKEND", default="google_drive").lower()
    if storage_backend not in GMAIL_ATTACHMENT_STORAGE_BACKENDS:
        raise ValueError(f"GMAIL_ATTACHMENT_STORAGE_BACKEND must be one of: {', '.join(GMAIL_ATTACHMENT_STORAGE_BACKENDS)}")
    attachments = folders["gmail_attachment"]
    in_drive = {*folders, "google_drive_source"} & found.keys()
    if storage_backend == "google_drive" and attachments.google_drive_folder_id:
        in_drive.add("gmail_attachment")
    calendar_ids = {email: _csv(f"CALENDAR_{env_slug(email)}_CALENDAR_IDS") for email in calendar}
    return _from_env(
        Settings, "",
        {
            "gmail_page_size": (1, 500), "gmail_attachment_max_bytes": (0,), "gmail_attachment_text_max_chars": (0,),
            "gmail_attachment_backfill_batch_size": (0,), "gmail_attachment_backfill_concurrency": (1,),
            "calendar_page_size": (1, 2500), "calendar_expanded_sync_lookback_days": (0,),
            "calendar_expanded_sync_lookahead_days": (0,), "calendar_expanded_sync_interval_minutes": (1,),
            "contact_page_size": (1, 1000), "slack_page_size": (1, 200),
        },
        postgres_database_url=database_url,
        mutation_staging=_load_mutation_staging(),
        gmail_accounts=tuple(map(GmailAccount, gmail)),
        gmail_full_sync_query=_text("GMAIL_FULL_SYNC_QUERY") or None,
        gmail_oauth_client_secrets_json=shared_secrets,
        google_oauth_client_secrets_json_by_account=secrets_by_account,
        google_oauth_client_secrets_json_by_domain=secrets_by_domain,
        google_scopes=(
            GMAIL_READONLY_SCOPE, CALENDAR_READONLY_SCOPE, *([CONTACTS_READONLY_SCOPE] if contacts else []),
            *([GOOGLE_DRIVE_SCOPE] if in_drive else []),
        ),
        gmail_attachment_storage_backend=storage_backend,
        gmail_attachment_google_drive_folder_id=attachments.google_drive_folder_id,
        gmail_attachment_google_drive_account=attachments.google_drive_account.lower(),
        calendar_accounts=tuple(
            CalendarAccount(email, ids or ("primary",), discover_own=not ids) for email, ids in calendar_ids.items()
        ),
        contact_google_accounts=tuple(map(ContactGoogleAccount, contacts)),
        slack_accounts=tuple(
            SlackAccount(name, token, _text(f"SLACK_{env_slug(name)}_TEAM_ID") or None)
            for name, token in slack_tokens.items() if token
        ),
        **found,
    )


def _configured_folders(required: set[str], folders: Mapping[str, DriveFolderConfig]) -> list[str]:
    """The Drive inboxes this process reads: those asked for, and those with an account or folder of their own."""
    configured = []
    for name, folder in folders.items():
        own = [f"{name.upper()}_GOOGLE_DRIVE_FOLDER_ID"]
        if name != "browser_history" and name not in SHARED_INBOXES:
            own.append(f"{name.upper()}_ACCOUNT")
        if name == "agent_sessions":
            own.append("AGENT_SESSIONS_ENABLED")
        if name in required:
            _needs(
                f"the {name.replace('_', ' ')} inbox",
                **{
                    f"{name.upper()}_GOOGLE_DRIVE_ACCOUNT, VOICE_MEMOS_ACCOUNT or GMAIL_ACCOUNTS": folder.google_drive_account,
                    f"{name.upper()}_GOOGLE_DRIVE_FOLDER_ID or VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID": folder.google_drive_folder_id,
                },
            )
        if name in required or (folder.google_drive_account and folder.google_drive_folder_id and _text(*own)):
            configured.append(name)
    return configured


def _at_slowest(config):
    """A poller's settings, never under a minute between polls or a second to answer."""
    return replace(
        config, poll_interval_seconds=max(60, config.poll_interval_seconds),
        request_timeout_seconds=max(1, config.request_timeout_seconds),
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
