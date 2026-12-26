from hashlib import sha256
from io import BytesIO
from unittest.mock import MagicMock
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from googleapiclient.errors import HttpError
from httplib2 import Response

from personal_data_warehouse.google_drive_mutations import GoogleDriveMutationExecutor
from personal_data_warehouse import google_drive_mutations
from personal_data_warehouse import config as warehouse_config
from tests.google_lost_reply import (
    ACCOUNT,
    LOSSES,
    MUTATION_ID,
    Writes,
    answer,
    google_loopback,
    http_error,
    run_until_settled,
)


@pytest.mark.parametrize(
    "endpoint,allowed",
    [
        ("http://100.64.0.1:3900", True),
        ("http://nas.example-tailnet.ts.net:3900", True),
        ("https://storage.example.test", True),
        ("http://storage.example.test", False),
        ("http://100.128.0.1:3900", False),
        ("http://nas.example-tailnet.ts.net/path", False),
    ],
)
def test_staging_endpoint_and_region_are_explicit(monkeypatch, endpoint, allowed):
    monkeypatch.setattr(warehouse_config, "load_dotenv", lambda: None)
    for name in ("BUCKET", "ACCESS_KEY", "SECRET_KEY"):
        monkeypatch.setenv("PDW_MUTATION_S3_" + name, "test-placeholder")
    monkeypatch.setenv("PDW_MUTATION_S3_ENDPOINT_URL", endpoint)
    monkeypatch.setenv("PDW_MUTATION_S3_REGION", "test-region")
    client = MagicMock()
    monkeypatch.setattr(google_drive_mutations.boto3, "client", client)
    if not allowed:
        with pytest.raises(ValueError):
            warehouse_config.load_settings(require_postgres=False, require_gmail=False)
        client.assert_not_called()
    else:
        settings = warehouse_config.load_settings(require_postgres=False, require_gmail=False)
        # The client uses the loaded snapshot, not a later environment value.
        monkeypatch.setenv("PDW_MUTATION_S3_REGION", "changed-after-load")
        google_drive_mutations.staging_client(settings)
        assert client.call_args.kwargs["region_name"] == "test-region"
        assert settings.mutation_staging.bucket == "test-placeholder"
        assert settings.mutation_staging.endpoint_url == endpoint
        assert settings.mutation_staging.addressing_style == "path"
    monkeypatch.delenv("PDW_MUTATION_S3_REGION")
    with pytest.raises(ValueError, match="PDW_MUTATION_S3"):
        warehouse_config.load_settings(require_postgres=False, require_gmail=False)


def test_mutation_staging_settings_disabled_without_env(monkeypatch):
    monkeypatch.setattr(warehouse_config, "load_dotenv", lambda: None)
    for name in ("ENDPOINT_URL", "BUCKET", "ACCESS_KEY", "SECRET_KEY", "REGION"):
        monkeypatch.delenv("PDW_MUTATION_S3_" + name, raising=False)
    settings = warehouse_config.load_settings(require_postgres=False, require_gmail=False)
    assert settings.mutation_staging is None


def test_upload_executor_uses_loaded_staging_bucket_and_credentials(monkeypatch):
    monkeypatch.setattr(warehouse_config, "load_dotenv", lambda: None)
    values = {
        "ENDPOINT_URL": "http://nas.example-tailnet.ts.net:3900",
        "BUCKET": "test-pending",
        "ACCESS_KEY": "test-access",
        "SECRET_KEY": "test-secret",
        "REGION": "test-region",
    }
    for name, value in values.items():
        monkeypatch.setenv("PDW_MUTATION_S3_" + name, value)
    settings = warehouse_config.load_settings(require_postgres=False, require_gmail=False)
    for name in values:
        monkeypatch.delenv("PDW_MUTATION_S3_" + name)
    client = MagicMock()
    client.return_value.get_object.return_value = {"Body": BytesIO(b"hello")}
    monkeypatch.setattr(google_drive_mutations.boto3, "client", client)
    service = MagicMock()
    service.files.return_value.get.return_value.execute.return_value = {
        "mimeType": "application/vnd.google-apps.folder"
    }
    service.files.return_value.create.return_value.execute.return_value = {"id": "uploaded"}
    digest = sha256(b"hello").hexdigest()
    key = "pending/sha256/" + digest + "/test-upload"
    result = GoogleDriveMutationExecutor(settings=settings, service_factory=lambda account: service).execute(
        {
            "id": "m",
            "account": "you@example.com",
            "operation": "google_drive.upload_file",
            "payload_json": {
                "name": "report.txt",
                "parent_id": "parent",
                "mime_type": "text/plain",
                "staging_key": key,
                "sha256": digest,
                "size_bytes": 5,
            },
        }
    )
    assert result.status == "succeeded"
    client.return_value.get_object.assert_called_once_with(Bucket="test-pending", Key=key)
    assert client.call_args.kwargs["aws_access_key_id"] == "test-access"
    assert client.call_args.kwargs["aws_secret_access_key"] == "test-secret"
    assert client.call_args.kwargs["endpoint_url"] == values["ENDPOINT_URL"]


def test_folder_observation_requires_initial_permissions():
    service = MagicMock()
    service.files.return_value.get.return_value.execute.return_value = {
        "id": "folder",
        "name": "Project",
        "parents": ["parent"],
        "mimeType": "application/vnd.google-apps.folder",
    }
    mutation = {
        "account": "you@example.com",
        "operation": "google_drive.create_folder",
        "payload_json": {
            "name": "Project",
            "parent_id": "parent",
            "initial_permissions": [{"permission_type": "anyone", "role": "reader", "send_notification_email": False}],
        },
        "result_json": {"id": "folder", "initial_permissions": [{"id": "permission"}]},
    }
    service.permissions.return_value.get.return_value.execute.return_value = {
        "id": "permission",
        "type": "anyone",
        "role": "writer",
    }
    assert not executor(service).observed(mutation)
    service.permissions.return_value.get.return_value.execute.return_value["role"] = "reader"
    assert executor(service).observed(mutation)


@pytest.mark.parametrize(
    "error,status,message",
    [
        (EndpointConnectionError(endpoint_url="http://storage.invalid"), "failed_retryable", "staging"),
        (
            ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject"),
            "failed_terminal",
            "staged bytes expired; propose again",
        ),
    ],
)
def test_staging_errors_before_drive_writes(error, status, message):
    service = MagicMock()

    def read(_payload):
        raise error

    result = GoogleDriveMutationExecutor(
        settings=None, service_factory=lambda account: service, read_upload=read
    ).execute({"id": "m", "account": "you@example.com", "operation": "google_drive.upload_file", "payload_json": {}})
    assert result.status == status
    assert message in result.error
    service.files.assert_not_called()


def test_create_and_share_folder_in_one_execution():
    service = MagicMock()
    service.files.return_value.get.return_value.execute.return_value = {
        "mimeType": "application/vnd.google-apps.folder"
    }
    service.files.return_value.create.return_value.execute.return_value = {"id": "created-folder", "name": "Project"}
    service.permissions.return_value.create.return_value.execute.return_value = {"id": "permission-1"}
    mutation = {
        "id": "m",
        "account": "you@example.com",
        "operation": "google_drive.create_folder",
        "payload_json": {
            "name": "Project",
            "parent_id": "parent",
            "initial_permissions": [
                {
                    "permission_type": "user",
                    "email_address": "person@example.com",
                    "role": "reader",
                    "send_notification_email": False,
                }
            ],
        },
    }
    result = executor(service).execute(mutation)
    assert result.status == "succeeded"
    args = service.permissions.return_value.create.call_args.kwargs
    assert args["fileId"] == "created-folder"
    assert args["sendNotificationEmail"] is False
    assert result.result_json["initial_permissions"][0]["id"] == "permission-1"


def test_partial_folder_sharing_failure_preserves_created_folder():
    service = MagicMock()
    service.files.return_value.get.return_value.execute.return_value = {
        "mimeType": "application/vnd.google-apps.folder"
    }
    service.files.return_value.create.return_value.execute.return_value = {"id": "created-folder"}
    service.permissions.return_value.create.return_value.execute.side_effect = TimeoutError()
    result = executor(service).execute(
        {
            "id": "m",
            "account": "you@example.com",
            "operation": "google_drive.create_folder",
            "payload_json": {
                "name": "Project",
                "parent_id": "parent",
                "initial_permissions": [
                    {"permission_type": "anyone", "role": "reader", "send_notification_email": False}
                ],
            },
        }
    )
    assert result.status == "failed_terminal"
    assert result.result_json["id"] == "created-folder"
    assert "may have" in result.error


def test_folder_sharing_retry_keeps_progress_even_when_parent_read_fails():
    service = MagicMock()
    service.files.return_value.get.return_value.execute.return_value = {
        "mimeType": "application/vnd.google-apps.folder"
    }
    service.files.return_value.create.return_value.execute.return_value = {"id": "created-folder"}
    service.permissions.return_value.create.return_value.execute.side_effect = [
        {"id": "permission-1"},
        HttpError(Response({"status": "403"}), b"{}"),
    ]
    mutation = {
        "id": "m",
        "account": "you@example.com",
        "operation": "google_drive.create_folder",
        "payload_json": {
            "name": "Project",
            "parent_id": "parent",
            "initial_permissions": [
                {
                    "permission_type": "user",
                    "email_address": "one@example.com",
                    "role": "reader",
                    "send_notification_email": False,
                },
                {
                    "permission_type": "user",
                    "email_address": "two@example.com",
                    "role": "reader",
                    "send_notification_email": False,
                },
            ],
        },
    }
    runner = executor(service)
    first = runner.execute(mutation)
    assert first.status == "blocked_missing_credentials"
    mutation["result_json"] = first.result_json
    service.files.return_value.get.return_value.execute.side_effect = ConnectionError("unreachable")
    second = runner.execute(mutation)
    assert second.status == "failed_retryable"
    assert second.result_json["id"] == "created-folder"
    mutation["result_json"] = second.result_json
    service.files.return_value.get.return_value.execute.side_effect = None
    service.permissions.return_value.create.return_value.execute.side_effect = None
    service.permissions.return_value.create.return_value.execute.return_value = {"id": "permission-2"}
    third = runner.execute(mutation)
    assert third.status == "succeeded"
    assert len(third.result_json["initial_permissions"]) == 2
    service.files.return_value.create.assert_called_once()
    assert service.permissions.return_value.create.call_count == 3


def executor(service, data=b"hello"):
    return GoogleDriveMutationExecutor(
        settings=None, service_factory=lambda account: service, read_upload=lambda payload: data
    )


def test_upload_verifies_bytes_before_touching_drive():
    service = MagicMock()
    result = executor(service, b"wrong").execute(
        {
            "id": "mut-1",
            "account": "you@example.com",
            "operation": "google_drive.upload_file",
            "payload_json": {
                "sha256": sha256(b"hello").hexdigest(),
                "size_bytes": 5,
                "name": "report.txt",
                "parent_id": "folder",
                "mime_type": "text/plain",
            },
        }
    )
    assert result.status == "failed_terminal"
    service.files.return_value.create.assert_not_called()


def test_permission_create_does_not_retry_an_uncertain_write():
    service = MagicMock()
    service.permissions.return_value.create.return_value.execute.side_effect = TimeoutError()
    result = executor(service).execute(
        {
            "id": "mut-1",
            "account": "you@example.com",
            "operation": "google_drive.add_permission",
            "payload_json": {
                "file_id": "f",
                "permission_type": "user",
                "email_address": "person@example.com",
                "role": "reader",
                "send_notification_email": False,
            },
        }
    )
    assert result.status == "failed_terminal"
    assert "may have" in result.error


def test_remove_permission_calls_drive_after_approval():
    service = MagicMock()
    service.permissions.return_value.get.return_value.execute.return_value = {
        "type": "user",
        "role": "reader",
        "emailAddress": "person@example.com",
    }
    result = executor(service).execute(
        {
            "id": "mut-1",
            "account": "you@example.com",
            "operation": "google_drive.remove_permission",
            "payload_json": {
                "file_id": "f",
                "permission_id": "p",
                "permission_type": "user",
                "expected_role": "reader",
                "email_address": "person@example.com",
            },
        }
    )
    assert result.status == "succeeded"
    service.permissions.return_value.delete.assert_called_once_with(
        fileId="f", permissionId="p", supportsAllDrives=True
    )


@pytest.mark.parametrize(
    "kind,recipient",
    [
        ("user", {"email_address": "person@example.com"}),
        ("group", {"email_address": "team@example.com"}),
        ("domain", {"domain": "example.com"}),
        ("anyone", {}),
    ],
)
def test_add_permission_preserves_explicit_notification_choice(kind, recipient):
    service = MagicMock()
    service.permissions.return_value.create.return_value.execute.return_value = {"id": "permission"}
    payload = {"file_id": "f", "permission_type": kind, "role": "reader", "send_notification_email": False, **recipient}
    result = executor(service).execute(
        {"id": "m", "account": "you@example.com", "operation": "google_drive.add_permission", "payload_json": payload}
    )
    assert result.status == "succeeded"
    args = service.permissions.return_value.create.call_args.kwargs
    assert args["body"]["type"] == kind
    assert args["sendNotificationEmail"] is False


@pytest.mark.parametrize(
    "current",
    [
        {"type": "user", "role": "writer", "emailAddress": "person@example.com"},
        {"type": "user", "role": "reader", "emailAddress": "different@example.com"},
        {
            "type": "user",
            "role": "reader",
            "emailAddress": "person@example.com",
            "permissionDetails": [{"inherited": True}],
        },
    ],
)
def test_permission_changes_and_inheritance_are_refused(current):
    service = MagicMock()
    service.permissions.return_value.get.return_value.execute.return_value = current
    result = executor(service).execute(
        {
            "id": "m",
            "account": "you@example.com",
            "operation": "google_drive.update_permission",
            "payload_json": {
                "file_id": "f",
                "permission_id": "p",
                "permission_type": "user",
                "email_address": "person@example.com",
                "expected_role": "reader",
                "role": "writer",
            },
        }
    )
    assert result.status == "failed_terminal"
    service.permissions.return_value.update.assert_not_called()


def test_upload_sends_the_hash_checked_bytes():
    service = MagicMock()
    service.files.return_value.get.return_value.execute.return_value = {
        "mimeType": "application/vnd.google-apps.folder"
    }
    service.files.return_value.create.return_value.execute.return_value = {"id": "new-file"}
    result = executor(service).execute(
        {
            "id": "m",
            "account": "you@example.com",
            "operation": "google_drive.upload_file",
            "payload_json": {
                "parent_id": "folder",
                "name": "report.txt",
                "mime_type": "text/plain",
                "size_bytes": 5,
                "sha256": sha256(b"hello").hexdigest(),
            },
        }
    )
    assert result.status == "succeeded"
    args = service.files.return_value.create.call_args.kwargs
    assert args["body"]["name"] == "report.txt"
    assert args["media_body"].getbytes(0, 5) == b"hello"


# --- one approval, one Drive item, also when Google's answer is lost ---

FOLDER = "application/vnd.google-apps.folder"
DRIVE_CREATES = [
    pytest.param("google_drive.create_folder", {"name": "Project", "parent_id": "parent"}, id="folder"),
    pytest.param(
        "google_drive.upload_file",
        {
            "name": "report.txt",
            "parent_id": "parent",
            "mime_type": "text/plain",
            "size_bytes": 5,
            "sha256": sha256(b"hello").hexdigest(),
        },
        id="upload",
    ),
]
SHARE = {
    "permission_type": "user",
    "email_address": "guest@example.com",
    "role": "reader",
    "send_notification_email": True,
}


def _drive_mutation(operation: str, payload: dict) -> dict:
    return {"id": MUTATION_ID, "account": ACCOUNT, "operation": operation, "payload_json": payload}


def _lossy_drive(*answers, listing, parent=None):
    service = MagicMock()
    files = service.files.return_value
    files.get.side_effect = answer({"id": "parent", "mimeType": FOLDER, **(parent or {})})
    files.create.side_effect = writes = Writes(*answers)
    files.list.side_effect = answer(listing)
    return service, writes


@pytest.mark.parametrize("operation,payload", DRIVE_CREATES)
@pytest.mark.parametrize("loss", LOSSES)
def test_drive_item_found_after_a_lost_reply_succeeded_and_is_never_repeated(monkeypatch, loss, operation, payload):
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_drive(loss(), listing={"files": [{"id": "landed"}]}, parent={"driveId": "shared-1"})
    result = run_until_settled(executor(service), _drive_mutation(operation, payload))
    assert len(writes.calls) == 1
    assert result.status == "succeeded", result.error
    assert result.result_json["id"] == "landed"
    assert writes.calls[0]["body"]["appProperties"] == {"pdw_mutation_id": MUTATION_ID}
    asked = service.files.return_value.list.call_args.kwargs
    assert f"appProperties has {{ key='pdw_mutation_id' and value='{MUTATION_ID}' }}" in asked["q"]
    assert "trashed = false" in asked["q"]
    assert asked["supportsAllDrives"] and asked["includeItemsFromAllDrives"]
    assert (asked["corpora"], asked["driveId"]) == ("drive", "shared-1")


@pytest.mark.parametrize("operation,payload", DRIVE_CREATES)
@pytest.mark.parametrize("listing", [{}, ConnectionResetError()], ids=["no-match", "list-fails"])
@pytest.mark.parametrize("loss", LOSSES)
def test_drive_item_not_found_after_a_lost_reply_ends_for_a_person(monkeypatch, loss, listing, operation, payload):
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_drive(loss(), listing=listing)
    result = run_until_settled(executor(service), _drive_mutation(operation, payload))
    assert len(writes.calls) == 1
    assert result.status == "failed_terminal"
    assert "may have applied" in result.error
    assert result.outcome_unknown


def test_folder_found_after_a_lost_reply_is_still_shared(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_drive(TimeoutError(), listing={"files": [{"id": "landed"}]})
    service.permissions.return_value.create.side_effect = shares = Writes({"id": "permission-1"})
    payload = {"name": "Project", "parent_id": "parent", "initial_permissions": [SHARE]}
    result = executor(service).execute(_drive_mutation("google_drive.create_folder", payload))
    assert result.status == "succeeded", result.error
    assert (len(writes.calls), [call["fileId"] for call in shares.calls]) == (1, ["landed"])


@pytest.mark.parametrize("operation,payload", DRIVE_CREATES)
def test_drive_item_refused_by_a_rate_limit_is_tried_again(monkeypatch, operation, payload):
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes = _lossy_drive(http_error(429), {"id": "x"}, listing={})
    assert run_until_settled(executor(service), _drive_mutation(operation, payload)).status == "succeeded"
    assert len(writes.calls) == 2

    service, writes = _lossy_drive(http_error(429), listing={})
    assert executor(service).execute(_drive_mutation(operation, payload)).status == "failed_retryable"


@pytest.mark.parametrize("landed", [True, False], ids=["found", "not-found"])
@pytest.mark.parametrize("operation,payload", DRIVE_CREATES)
def test_drive_item_reaches_a_real_server_once_when_it_hangs_up(monkeypatch, operation, payload, landed):
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    with google_loopback("drive", "v3") as (service, server):
        server.read = lambda path: (
            (200, {"files": [{"id": "landed"}] if landed else []})
            if path.startswith("/drive/v3/files?")
            else (200, {"id": "parent", "mimeType": FOLDER})
        )
        result = run_until_settled(executor(service), _drive_mutation(operation, payload))
    assert len(server.writes) == 1
    assert MUTATION_ID.encode() in server.writes[0][2]
    assert result.status == ("succeeded" if landed else "failed_terminal"), result.error
    assert landed or "may have applied" in result.error


def test_drive_sharing_reaches_a_real_server_once_when_it_hangs_up(monkeypatch):
    # Sharing emails the person, so a second request could email them twice.
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    with google_loopback("drive", "v3") as (service, server):
        result = run_until_settled(
            executor(service), _drive_mutation("google_drive.add_permission", {"file_id": "file-1", **SHARE})
        )
    assert len(server.writes) == 1
    assert result.status == "failed_terminal"
    assert "may have applied" in result.error
    assert result.outcome_unknown
