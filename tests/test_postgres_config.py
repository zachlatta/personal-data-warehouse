from __future__ import annotations

import pytest

from personal_data_warehouse import config
from personal_data_warehouse.config import load_settings, normalize_postgres_url


def test_normalize_postgres_url_accepts_coolify_postgres_scheme() -> None:
    assert normalize_postgres_url("postgres://user:pass@example.test/db") == "postgresql://user:pass@example.test/db"
    assert (
        normalize_postgres_url("postgresql+psycopg2://user:pass@example.test/db")
        == "postgresql://user:pass@example.test/db"
    )


def test_load_settings_reads_postgres_database_url(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.setenv("POSTGRES_DATABASE_URL", "postgres://user:pass@example.test/db")
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.test")

    settings = load_settings()

    assert settings.postgres_database_url == "postgresql://user:pass@example.test/db"


def test_load_settings_requires_postgres_url_for_runtime(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.delenv("POSTGRES_DATABASE_URL", raising=False)
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.test")

    with pytest.raises(ValueError, match="POSTGRES_DATABASE_URL"):
        load_settings()


def test_load_settings_skips_warehouse_url_when_explicitly_disabled(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.delenv("POSTGRES_DATABASE_URL", raising=False)
    monkeypatch.setenv("GMAIL_ACCOUNTS", "zach@example.test")

    settings = load_settings(require_postgres=False)

    assert settings.postgres_database_url is None


def test_whatsapp_downloads_history_media_by_default(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.delenv("WHATSAPP_DOWNLOAD_HISTORY_MEDIA", raising=False)
    monkeypatch.setenv("WHATSAPP_ACCOUNT", "zach@example.test")
    monkeypatch.setenv("WHATSAPP_GOOGLE_DRIVE_FOLDER_ID", "drive-folder")

    settings = load_settings(require_postgres=False, require_gmail=False, require_whatsapp=True)

    assert settings.whatsapp is not None
    # All attachments (live + history sync) are downloaded to object storage by
    # default; the env var is only an escape hatch to turn it back off.
    assert settings.whatsapp.download_history_media is True


def test_whatsapp_history_media_download_can_be_disabled(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.setenv("WHATSAPP_DOWNLOAD_HISTORY_MEDIA", "0")
    monkeypatch.setenv("WHATSAPP_ACCOUNT", "zach@example.test")
    monkeypatch.setenv("WHATSAPP_GOOGLE_DRIVE_FOLDER_ID", "drive-folder")

    settings = load_settings(require_postgres=False, require_gmail=False, require_whatsapp=True)

    assert settings.whatsapp is not None
    assert settings.whatsapp.download_history_media is False


def test_chatgpt_sync_is_enabled_by_default_from_account_fallback(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.delenv("CHATGPT_ACCOUNT", raising=False)
    monkeypatch.delenv("CHATGPT_CLIENT_ENABLED", raising=False)
    monkeypatch.setenv("GMAIL_ACCOUNTS", "user@example.test")
    monkeypatch.setenv("GOOGLE_DRIVE_SOURCE_ENABLED", "0")

    settings = load_settings(require_postgres=False, require_gmail=False)

    assert settings.chatgpt is not None
    assert settings.chatgpt.account == "user@example.test"
    assert settings.chatgpt.client_enabled is True


def test_chatgpt_sync_can_be_disabled(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.setenv("GMAIL_ACCOUNTS", "user@example.test")
    monkeypatch.setenv("CHATGPT_CLIENT_ENABLED", "0")
    monkeypatch.setenv("GOOGLE_DRIVE_SOURCE_ENABLED", "0")

    settings = load_settings(require_postgres=False, require_gmail=False)

    assert settings.chatgpt is not None
    assert settings.chatgpt.client_enabled is False


def test_claude_desktop_sync_is_enabled_by_default(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.delenv("CLAUDE_DESKTOP_ACCOUNT", raising=False)
    monkeypatch.delenv("CLAUDE_DESKTOP_ENABLED", raising=False)
    monkeypatch.setenv("GMAIL_ACCOUNTS", "account@example.test,other@example.test")

    settings = load_settings(require_postgres=False, require_gmail=False, require_claude_desktop=True)

    assert settings.claude_desktop is not None
    assert settings.claude_desktop.account == "account@example.test"
    assert settings.claude_desktop.enabled is True
    assert settings.claude_desktop.base_url == config.ClaudeDesktopConfig.base_url


def test_claude_desktop_sync_can_be_disabled(monkeypatch) -> None:
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.setenv("CLAUDE_DESKTOP_ACCOUNT", "account@example.test")
    monkeypatch.setenv("CLAUDE_DESKTOP_ENABLED", "0")

    settings = load_settings(require_postgres=False, require_gmail=False, require_claude_desktop=True)

    assert settings.claude_desktop is not None
    assert settings.claude_desktop.enabled is False


@pytest.fixture
def environment(monkeypatch):
    """Only the variables a test names."""
    monkeypatch.setattr(config, "load_dotenv", lambda: None)
    monkeypatch.setattr(config.os, "environ", {})

    def load(require=(), **variables):
        config.os.environ.update(variables)
        return load_settings(require_postgres=False, require_gmail=False, **{f"require_{name}": True for name in require})

    return load


INBOXES = (
    "voice_memos", "apple_notes", "apple_messages", "apple_contacts", "browser_history", "photos", "manual_finance",
    "whatsapp", "agent_sessions", *config.SHARED_INBOXES,
)


def _folders(settings) -> dict[str, tuple[str, str]]:
    return {
        name: (source.google_drive_account, source.google_drive_folder_id)
        for name in INBOXES if (source := getattr(settings, name)) is not None
    }


def test_one_account_and_folder_serve_every_inbox(environment) -> None:
    settings = environment(INBOXES, GMAIL_ACCOUNTS="me@example.com,other@example.com", VOICE_MEMOS_DRIVE_FOLDER_ID="shared")
    assert _folders(settings) == dict.fromkeys(INBOXES, ("me@example.com", "shared"))
    assert config.GOOGLE_DRIVE_SCOPE in settings.google_scopes


@pytest.mark.parametrize(
    ("source", "followers"),
    [
        ("APPLE_NOTES", {"apple_notes", "apple_messages", "apple_contacts", "browser_history", "whatsapp", "agent_sessions", *config.SHARED_INBOXES}),
        ("APPLE_MESSAGES", {"apple_messages", "apple_contacts", "browser_history", "whatsapp", "agent_sessions", *config.SHARED_INBOXES}),
        ("APPLE_CONTACTS", {"apple_contacts", "browser_history", *config.SHARED_INBOXES}),
        ("BROWSER_HISTORY", {"browser_history", *config.SHARED_INBOXES}),
        ("SCANS", {"scans"}),
        ("PHOTOS", {"photos"}),
    ],
)
def test_an_inbox_without_a_folder_of_its_own_follows_another(environment, source: str, followers: set[str]) -> None:
    """The app files uploads by the same rule, so a wrong one leaves a device's batches unread."""
    settings = environment(
        INBOXES, GMAIL_ACCOUNTS="me@example.com", VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID="shared",
        **{f"{source}_GOOGLE_DRIVE_FOLDER_ID": "its-own"},
    )
    assert {name for name, (_, folder) in _folders(settings).items() if folder == "its-own"} == followers


def test_an_inbox_is_read_only_when_asked_for_or_set_up_and_a_missing_folder_stops_only_its_reader(environment) -> None:
    assert _folders(environment(GMAIL_ACCOUNTS="me@example.com")) == {}
    # A host that only uploads names an account and has no folder.
    assert _folders(environment(APPLE_NOTES_ACCOUNT="me@example.com")) == {}
    with pytest.raises(ValueError, match="APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID"):
        environment(["apple_notes"])
    assert _folders(environment(VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID="shared")).keys() == {"voice_memos", "apple_notes"}


def test_our_own_folders_are_never_ingested_as_documents(environment) -> None:
    settings = environment(
        GMAIL_ACCOUNTS="me@example.com", VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID="shared", SCANS_GOOGLE_DRIVE_FOLDER_ID="scans",
        GMAIL_ATTACHMENT_GOOGLE_DRIVE_FOLDER_ID="mail", GOOGLE_DRIVE_EXCLUDE_FOLDER_IDS="private",
    )
    assert settings.google_drive_source.exclude_folder_ids == ("private", "shared", "mail", "scans")


@pytest.mark.parametrize(
    ("variables", "message"),
    [
        ({"GMAIL_PAGE_SIZE": "501"}, "GMAIL_PAGE_SIZE must be between 1 and 500"),
        ({"CALENDAR_PAGE_SIZE": "0"}, "CALENDAR_PAGE_SIZE must be between 1 and 2500"),
        ({"GMAIL_ATTACHMENT_MAX_BYTES": "-1"}, "GMAIL_ATTACHMENT_MAX_BYTES must be at least 0"),
        ({"SLACK_PAGE_SIZE": "many"}, "SLACK_PAGE_SIZE must be an integer"),
        ({"HACKER_NEWS_ACCOUNT": "me", "HACKER_NEWS_POLL_INTERVAL_SECONDS": "59"}, "HACKER_NEWS_POLL_INTERVAL_SECONDS must be at least 60"),
        ({"GITHUB_ACCOUNT": "me", "GITHUB_PROXY_BASE_URL": "https://example.com"}, "GITHUB_PROXY_API_KEY must be set together"),
        ({"INTELLIGENCE_API_KEY": "key"}, "INTELLIGENCE_BASE_URL"),
        ({"SIMPLEFIN_ACCESS_URL": "http://example.com", "SIMPLEFIN_ACCOUNT": "me"}, "must be the claimed https access URL"),
        ({"SIMPLEFIN_ACCESS_URL": "https://example.com", "SIMPLEFIN_ACCOUNT": "me", "SIMPLEFIN_WINDOW_DAYS": "91"}, "between 1 and 90"),
        ({"WHOOP_CLIENT_ID": "id"}, "WHOOP_ACCOUNT or GMAIL_ACCOUNTS"),
        ({"ASSEMBLYAI_API_KEY": "key", "ASSEMBLYAI_MIN_SPEAKERS_EXPECTED": "9"}, "less than or equal to"),
    ],
)
def test_a_setting_that_cannot_work_is_refused_by_name(environment, variables: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        environment(**variables)


def test_settings_are_read_by_type_and_a_blank_one_keeps_its_default(environment) -> None:
    settings = environment(
        ["agent"], GMAIL_ACCOUNTS="me@example.com", GMAIL_PAGE_SIZE=" ", GMAIL_INCLUDE_SPAM_TRASH="no", CONTACT_FORCE_FULL_SYNC="Yes",
        WHOOP_CLIENT_ID="id", WHOOP_BASE_URL="https://example.com/", WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN="0",
        AGENT_DOCKER_MEMORY="8g", ASSEMBLYAI_API_KEY="key", ASSEMBLYAI_MAX_SPEAKERS_EXPECTED="",
        COMMA_API_TOKEN="token", COMMA_POLL_INTERVAL_SECONDS="5",
    )
    assert (settings.gmail_page_size, settings.gmail_include_spam_trash, settings.contact_force_full_sync) == (500, False, True)
    assert (settings.whoop.base_url, settings.whoop.client_id) == ("https://example.com", "id")
    assert settings.whoop_private.heart_rate_seconds_requests_per_run == 0, "WHOOP configures its private API too"
    assert settings.agent.docker_memory == "8g"
    assert (settings.assemblyai.min_speakers_expected, settings.assemblyai.max_speakers_expected) == (1, None)
    assert settings.comma.poll_interval_seconds == 60, "never faster than once a minute"


def test_a_misspelled_requirement_is_refused() -> None:
    for name in ("require_whatsap", "whatsapp"):
        with pytest.raises(TypeError, match=name):
            load_settings(**{name: True})


def test_credentials_never_reach_a_printed_config(environment) -> None:
    settings = environment(
        GITHUB_ACCOUNT="me", GITHUB_SOURCE_TOKENS="tok-one", INTELLIGENCE_BASE_URL="https://example.com",
        INTELLIGENCE_API_KEY="tok-two", INTELLIGENCE_ACCOUNT="me",
    )
    assert settings.github.tokens == ("tok-one",)
    assert "tok-" not in repr(settings)


def test_the_whoop_private_api_is_set_up_wherever_whoop_is(environment) -> None:
    """Its credential is the published session, so it has no variable of its own to switch it on."""
    settings = environment(WHOOP_ACCOUNT="me@example.com")
    assert settings.whoop_private.account == "me@example.com"
    assert settings.whoop_private.trend_metrics == config.DEFAULT_WHOOP_PRIVATE_TREND_METRICS
