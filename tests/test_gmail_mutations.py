from __future__ import annotations

import base64
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from personal_data_warehouse import gmail_mutations
from personal_data_warehouse.gmail_mutations import (
    GMAIL_ARCHIVE_OPERATION,
    GMAIL_MODIFY_THREAD_LABELS_OPERATION,
    GMAIL_SEND_EMAIL_OPERATION,
    GMAIL_UNARCHIVE_OPERATION,
    GmailMutationExecutor,
    gmail_mutation_failure_status,
)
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


class FakeGmailRequest:
    def __init__(self, response=None, error: Exception | None = None) -> None:
        self._response = response or {}
        self._error = error

    def execute(self):
        if self._error is not None:
            raise self._error
        return self._response


class FakeThreadsResource:
    def __init__(self, service) -> None:
        self._service = service

    def modify(self, **kwargs):
        self._service.modify_calls.append(kwargs)
        if self._service.errors:
            return FakeGmailRequest(response={"id": kwargs["id"], "ok": True}, error=self._service.errors.pop(0))
        return FakeGmailRequest(response={"id": kwargs["id"], "ok": True})


class FakeMessagesResource:
    def __init__(self, service) -> None:
        self._service = service

    def batchModify(self, **kwargs):
        self._service.batch_modify_calls.append(kwargs)
        if self._service.batch_modify_errors:
            return FakeGmailRequest(response={}, error=self._service.batch_modify_errors.pop(0))
        return FakeGmailRequest(response={})

    def get(self, **kwargs):
        self._service.get_calls.append(kwargs)
        original = self._service.originals.get(kwargs["id"])
        if original is None:
            return FakeGmailRequest(error=_http_error(404))
        return FakeGmailRequest(response=original)

    def send(self, **kwargs):
        self._service.send_calls.append(kwargs)
        return FakeGmailRequest(
            response={"id": "sent-message-1", "threadId": kwargs["body"].get("threadId", "thread-new")}
        )


class FakeLabelsResource:
    def __init__(self, service) -> None:
        self._service = service

    def list(self, **kwargs):
        self._service.label_list_calls.append(kwargs)
        return FakeGmailRequest(response={"labels": self._service.labels})

    def create(self, **kwargs):
        self._service.label_create_calls.append(kwargs)
        if self._service.label_create_errors:
            error = self._service.label_create_errors.pop(0)
            if self._service.label_create_error_labels:
                self._service.labels.append(self._service.label_create_error_labels.pop(0))
            return FakeGmailRequest(error=error)
        response = self._service.label_create_responses.pop(0)
        self._service.labels.append(response)
        return FakeGmailRequest(response=response)


class FakeDraftsResource:
    def __init__(self, service) -> None:
        self._service = service

    def create(self, **kwargs):
        self._service.draft_create_calls.append(kwargs)
        message = kwargs["body"]["message"]
        return FakeGmailRequest(
            response={
                "id": "draft-1",
                "message": {"id": "draft-message-1", "threadId": message.get("threadId", "thread-new")},
            }
        )


class FakeUsersResource:
    def __init__(self, service) -> None:
        self._service = service

    def threads(self):
        return FakeThreadsResource(self._service)

    def messages(self):
        return FakeMessagesResource(self._service)

    def drafts(self):
        return FakeDraftsResource(self._service)

    def labels(self):
        return FakeLabelsResource(self._service)


class FakeGmailService:
    def __init__(
        self,
        *,
        errors=None,
        batch_modify_errors=None,
        labels=None,
        label_create_responses=None,
        label_create_errors=None,
        label_create_error_labels=None,
        originals=None,
    ) -> None:
        self.originals = dict(originals or {})
        self.get_calls = []
        self.errors = list(errors or [])
        self.batch_modify_errors = list(batch_modify_errors or [])
        self.modify_calls = []
        self.batch_modify_calls = []
        self.send_calls = []
        self.draft_create_calls = []
        self.labels = list(labels or [])
        self.label_list_calls = []
        self.label_create_calls = []
        self.label_create_responses = list(label_create_responses or [])
        self.label_create_errors = list(label_create_errors or [])
        self.label_create_error_labels = list(label_create_error_labels or [])

    def users(self):
        return FakeUsersResource(self)


def test_gmail_archive_executor_removes_inbox_from_threads() -> None:
    service = FakeGmailService()
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_ARCHIVE_OPERATION,
            "account": "zach@example.test",
            "payload_json": {"thread_ids": ["thread-1", "thread-2"]},
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["archived_thread_ids"] == ["thread-1", "thread-2"]
    assert service.modify_calls == [
        {"userId": "me", "id": "thread-1", "body": {"removeLabelIds": ["INBOX"]}},
        {"userId": "me", "id": "thread-2", "body": {"removeLabelIds": ["INBOX"]}},
    ]


def test_gmail_unarchive_executor_adds_inbox_to_threads() -> None:
    service = FakeGmailService()
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_UNARCHIVE_OPERATION,
            "account": "zach@example.test",
            "payload_json": {"thread_ids": ["thread-1"]},
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["unarchived_thread_ids"] == ["thread-1"]
    assert service.modify_calls == [
        {"userId": "me", "id": "thread-1", "body": {"addLabelIds": ["INBOX"]}},
    ]


def test_gmail_modify_thread_labels_executor_resolves_names_and_ids() -> None:
    service = FakeGmailService(
        labels=[
            {"id": "Label_42", "name": "Receipts", "type": "user"},
            {"id": "STARRED", "name": "STARRED", "type": "system"},
            {"id": "UNREAD", "name": "UNREAD", "type": "system"},
        ]
    )
    executor = GmailMutationExecutor(settings=object(), service_factory=lambda account: service)

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_MODIFY_THREAD_LABELS_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "thread_ids": ["thread-1"],
                "add_labels": ["Receipts", "starred"],
                "remove_labels": ["UNREAD"],
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["modified_thread_ids"] == ["thread-1"]
    assert result.result_json["add_label_ids"] == ["Label_42", "STARRED"]
    assert result.result_json["remove_label_ids"] == ["UNREAD"]
    assert service.label_list_calls == [{"userId": "me"}]
    assert service.modify_calls == [
        {
            "userId": "me",
            "id": "thread-1",
            "body": {
                "addLabelIds": ["Label_42", "STARRED"],
                "removeLabelIds": ["UNREAD"],
            },
        }
    ]


def test_gmail_modify_thread_labels_executor_rejects_unknown_label_before_writing() -> None:
    service = FakeGmailService(labels=[{"id": "Label_42", "name": "Receipts", "type": "user"}])
    executor = GmailMutationExecutor(settings=object(), service_factory=lambda account: service)

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_MODIFY_THREAD_LABELS_OPERATION,
            "account": "zach@example.test",
            "payload_json": {"thread_ids": ["thread-1"], "add_labels": ["Missing label"]},
        }
    )

    assert result.status == "failed_terminal"
    assert "unknown Gmail label" in result.error
    assert service.modify_calls == []


def test_gmail_modify_thread_labels_executor_explicitly_creates_and_adds_missing_label() -> None:
    service = FakeGmailService(
        labels=[
            {"id": "Label_42", "name": "Receipts", "type": "user"},
            {"id": "UNREAD", "name": "UNREAD", "type": "system"},
        ],
        label_create_responses=[
            {"id": "Label_99", "name": "Projects/Launch", "type": "user"},
        ],
    )
    executor = GmailMutationExecutor(settings=object(), service_factory=lambda account: service)

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_MODIFY_THREAD_LABELS_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "thread_ids": ["thread-1"],
                "add_labels": ["Receipts"],
                "create_and_add_labels": ["Projects/Launch"],
                "remove_labels": ["UNREAD"],
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["add_label_ids"] == ["Label_42", "Label_99"]
    assert result.result_json["created_labels"] == [{"id": "Label_99", "name": "Projects/Launch"}]
    assert service.label_create_calls == [{"userId": "me", "body": {"name": "Projects/Launch"}}]
    assert service.modify_calls == [
        {
            "userId": "me",
            "id": "thread-1",
            "body": {
                "addLabelIds": ["Label_42", "Label_99"],
                "removeLabelIds": ["UNREAD"],
            },
        }
    ]


def test_gmail_modify_thread_labels_executor_reuses_create_if_missing_label_on_retry() -> None:
    service = FakeGmailService(labels=[{"id": "Label_99", "name": "Projects/Launch", "type": "user"}])
    executor = GmailMutationExecutor(settings=object(), service_factory=lambda account: service)

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_MODIFY_THREAD_LABELS_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "thread_ids": ["thread-1"],
                "create_and_add_labels": ["projects/launch"],
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["add_label_ids"] == ["Label_99"]
    assert result.result_json["created_labels"] == []
    assert service.label_create_calls == []
    assert service.modify_calls[0]["body"] == {"addLabelIds": ["Label_99"]}


def test_gmail_modify_thread_labels_executor_recovers_create_conflict_by_relisting() -> None:
    class ConflictResponse:
        status = 409
        reason = "Conflict"

    service = FakeGmailService(
        label_create_errors=[gmail_mutations.HttpError(ConflictResponse(), b'{"error":"already exists"}')],
        label_create_error_labels=[{"id": "Label_99", "name": "Projects/Launch", "type": "user"}],
    )
    executor = GmailMutationExecutor(settings=object(), service_factory=lambda account: service)

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_MODIFY_THREAD_LABELS_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "thread_ids": ["thread-1"],
                "create_and_add_labels": ["Projects/Launch"],
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["add_label_ids"] == ["Label_99"]
    assert result.result_json["created_labels"] == []
    assert service.label_list_calls == [{"userId": "me"}, {"userId": "me"}]
    assert service.modify_calls[0]["body"] == {"addLabelIds": ["Label_99"]}


def test_gmail_modify_thread_labels_executor_validates_strict_labels_before_creating() -> None:
    service = FakeGmailService(label_create_responses=[{"id": "Label_99", "name": "Projects/Launch", "type": "user"}])
    executor = GmailMutationExecutor(settings=object(), service_factory=lambda account: service)

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_MODIFY_THREAD_LABELS_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "thread_ids": ["thread-1"],
                "add_labels": ["Misspelled existing label"],
                "create_and_add_labels": ["Projects/Launch"],
            },
        }
    )

    assert result.status == "failed_terminal"
    assert "unknown Gmail label" in result.error
    assert service.label_create_calls == []
    assert service.modify_calls == []


def test_gmail_archive_executor_batch_modifies_messages() -> None:
    service = FakeGmailService()
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute_message_batch_modify(
        account="zach@example.test",
        operation=GMAIL_ARCHIVE_OPERATION,
        message_ids=["message-1", "message-2", "message-1"],
    )

    assert result.status == "succeeded"
    assert result.result_json["archived_message_ids"] == ["message-1", "message-2"]
    assert result.result_json["batch_modified_message_ids"] == ["message-1", "message-2"]
    assert service.batch_modify_calls == [
        {
            "userId": "me",
            "body": {"removeLabelIds": ["INBOX"], "ids": ["message-1", "message-2"]},
        }
    ]
    assert service.modify_calls == []


def test_gmail_unarchive_executor_batch_modifies_messages() -> None:
    service = FakeGmailService()
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute_message_batch_modify(
        account="zach@example.test",
        operation=GMAIL_UNARCHIVE_OPERATION,
        message_ids=["message-1"],
    )

    assert result.status == "succeeded"
    assert result.result_json["unarchived_message_ids"] == ["message-1"]
    assert service.batch_modify_calls == [{"userId": "me", "body": {"addLabelIds": ["INBOX"], "ids": ["message-1"]}}]


def test_gmail_modify_thread_labels_executor_batch_modifies_messages() -> None:
    service = FakeGmailService(
        labels=[
            {"id": "Label_42", "name": "Receipts", "type": "user"},
            {"id": "UNREAD", "name": "UNREAD", "type": "system"},
        ],
        label_create_responses=[
            {"id": "Label_99", "name": "Projects/Launch", "type": "user"},
        ],
    )
    executor = GmailMutationExecutor(settings=object(), service_factory=lambda account: service)

    result = executor.execute_message_batch_modify(
        account="zach@example.test",
        operation=GMAIL_MODIFY_THREAD_LABELS_OPERATION,
        message_ids=["message-1", "message-2"],
        add_labels=["Receipts"],
        create_and_add_labels=["Projects/Launch"],
        remove_labels=["UNREAD"],
    )

    assert result.status == "succeeded"
    assert result.result_json["add_label_ids"] == ["Label_42", "Label_99"]
    assert result.result_json["created_labels"] == [{"id": "Label_99", "name": "Projects/Launch"}]
    assert result.result_json["remove_label_ids"] == ["UNREAD"]
    assert result.result_json["batch_modified_message_ids"] == ["message-1", "message-2"]
    assert service.batch_modify_calls == [
        {
            "userId": "me",
            "body": {
                "addLabelIds": ["Label_42", "Label_99"],
                "removeLabelIds": ["UNREAD"],
                "ids": ["message-1", "message-2"],
            },
        }
    ]


def test_gmail_archive_executor_batch_records_partial_progress_for_retryable_failure(monkeypatch) -> None:
    monkeypatch.setattr(gmail_mutations, "GMAIL_BATCH_MODIFY_MESSAGE_LIMIT", 2)
    monkeypatch.setattr(gmail_mutations, "execute_gmail_request", lambda request_fn: request_fn())
    service = FakeGmailService(batch_modify_errors=[None, ConnectionError("network down")])
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute_message_batch_modify(
        account="zach@example.test",
        operation=GMAIL_ARCHIVE_OPERATION,
        message_ids=["message-1", "message-2", "message-3"],
    )

    assert result.status == "failed_retryable"
    assert result.result_json["archived_message_ids"] == ["message-1", "message-2"]
    assert result.result_json["batch_modified_message_ids"] == ["message-1", "message-2"]
    assert service.batch_modify_calls == [
        {
            "userId": "me",
            "body": {"removeLabelIds": ["INBOX"], "ids": ["message-1", "message-2"]},
        },
        {
            "userId": "me",
            "body": {"removeLabelIds": ["INBOX"], "ids": ["message-3"]},
        },
    ]


def test_gmail_archive_executor_records_partial_progress_for_retryable_failure(monkeypatch) -> None:
    monkeypatch.setattr(gmail_mutations, "execute_gmail_request", lambda request_fn: request_fn())
    service = FakeGmailService(errors=[None, ConnectionError("network down")])
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_ARCHIVE_OPERATION,
            "account": "zach@example.test",
            "payload_json": {"thread_ids": ["thread-1", "thread-2"]},
        }
    )

    assert result.status == "failed_retryable"
    assert result.result_json["archived_thread_ids"] == ["thread-1"]
    assert service.modify_calls == [
        {"userId": "me", "id": "thread-1", "body": {"removeLabelIds": ["INBOX"]}},
        {"userId": "me", "id": "thread-2", "body": {"removeLabelIds": ["INBOX"]}},
    ]


def test_gmail_send_email_executor_sends_new_message_with_recipients() -> None:
    service = FakeGmailService()
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_SEND_EMAIL_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "delivery_mode": "send",
                "message": {
                    "to": ["one@example.test"],
                    "cc": ["two@example.test", "three@example.test"],
                    "bcc": ["secret@example.test"],
                    "subject": "Hello",
                    "body_text": "Plain body",
                },
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["delivery_mode"] == "send"
    assert result.result_json["sent_message_id"] == "sent-message-1"
    assert len(service.send_calls) == 1
    body = service.send_calls[0]["body"]
    assert set(body) == {"raw"}
    message = _decode_raw_message(body["raw"])
    assert message["From"] == "zach@example.test"
    assert message["To"] == "one@example.test"
    assert message["Cc"] == "two@example.test, three@example.test"
    assert message["Bcc"] == "secret@example.test"
    assert message["Subject"] == "Hello"
    assert message.get_body(preferencelist=("plain",)).get_content() == "Plain body\n"


def test_gmail_send_email_executor_creates_reply_draft_with_thread_headers() -> None:
    service = FakeGmailService()
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_SEND_EMAIL_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "delivery_mode": "draft",
                "message": {
                    "to": ["sender@example.test"],
                    "subject": "Re: Existing thread",
                    "body_text": "Reply body",
                    "reply_to_thread_id": "thread-1",
                    "in_reply_to": "<message-1@example.test>",
                    "references": ["<message-0@example.test>", "<message-1@example.test>"],
                },
            },
        }
    )

    assert result.status == "succeeded"
    assert result.result_json["delivery_mode"] == "draft"
    assert result.result_json["draft_id"] == "draft-1"
    assert len(service.draft_create_calls) == 1
    body = service.draft_create_calls[0]["body"]
    assert body["message"]["threadId"] == "thread-1"
    message = _decode_raw_message(body["message"]["raw"])
    assert message["In-Reply-To"] == "<message-1@example.test>"
    assert message["References"] == "<message-0@example.test> <message-1@example.test>"


def test_gmail_send_email_executor_blocks_reply_without_message_headers() -> None:
    service = FakeGmailService()
    executor = GmailMutationExecutor(
        settings=object(),
        service_factory=lambda account: service,
    )

    result = executor.execute(
        {
            "provider": "gmail",
            "operation": GMAIL_SEND_EMAIL_OPERATION,
            "account": "zach@example.test",
            "payload_json": {
                "delivery_mode": "draft",
                "message": {
                    "to": ["sender@example.test"],
                    "subject": "Re: Existing thread",
                    "body_text": "Reply body",
                    "reply_to_thread_id": "thread-1",
                },
            },
        }
    )

    assert result.status == "failed_terminal"
    assert "In-Reply-To" in result.error
    assert service.draft_create_calls == []
    assert service.send_calls == []


def test_build_email_raw_preserves_gmail_style_html_body() -> None:
    body_html = (
        "<div>Hello from PDW.</div><div><br></div>"
        '<div class="gmail_signature"><div dir="ltr"><span style="color:rgb(0,0,0);font-family:arial,sans-serif">--</span><br/>'
        '<font face="arial, sans-serif" color="#000000" style="background-color:rgb(255,255,255)">Zach Latta</font>'
        "</div></div>"
    )

    raw = gmail_mutations.build_email_raw(
        account="zach@example.test",
        message={
            "to": ["one@example.test"],
            "subject": "HTML body",
            "body_text": "Hello from PDW.\n\n--\nZach Latta\n",
            "body_html": body_html,
        },
    )

    message = _decode_raw_message(raw)
    html_part = message.get_body(preferencelist=("html",))
    assert html_part is not None
    assert html_part.get_content().strip() == body_html


def test_build_email_raw_formats_display_names_with_rfc5322_and_rfc2047() -> None:
    raw = gmail_mutations.build_email_raw(
        account="sender@example.test",
        message={
            "from": "Ada Example <sender@example.test>",
            "to": [
                '"Doe, Jane" <jane@example.test>',
                '"Smith, \\"Bob\\"" <bob@example.test>',
                "Renée Müller <renee@example.test>",
                "bare@example.test",
            ],
            "cc": ["Grace Hopper <grace@example.test>"],
            "bcc": ['"Secret, Person" <secret@example.test>'],
            "subject": "Display names",
            "body_text": "Hello everyone.",
        },
    )

    raw_bytes = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
    # Wire bytes of headers must be pure ASCII (RFC 2047 encoded for non-ASCII).
    header_block = raw_bytes.split(b"\r\n\r\n", 1)[0]
    header_block.decode("ascii")
    assert b"=?utf-8?" in header_block.lower()

    parsed = _decode_raw_message(raw)
    assert [(a.display_name, a.addr_spec) for a in parsed["From"].addresses] == [
        ("Ada Example", "sender@example.test"),
    ]
    assert [(a.display_name, a.addr_spec) for a in parsed["To"].addresses] == [
        ("Doe, Jane", "jane@example.test"),
        ('Smith, "Bob"', "bob@example.test"),
        ("Renée Müller", "renee@example.test"),
        ("", "bare@example.test"),
    ]
    assert [(a.display_name, a.addr_spec) for a in parsed["Cc"].addresses] == [
        ("Grace Hopper", "grace@example.test"),
    ]
    assert [(a.display_name, a.addr_spec) for a in parsed["Bcc"].addresses] == [
        ("Secret, Person", "secret@example.test"),
    ]


def test_build_email_raw_from_falls_back_to_account_and_never_spoofs_address() -> None:
    raw_default = gmail_mutations.build_email_raw(
        account="sender@example.test",
        message={
            "to": ["one@example.test"],
            "subject": "Default from",
            "body_text": "Hi",
        },
    )
    parsed_default = _decode_raw_message(raw_default)
    assert [(a.display_name, a.addr_spec) for a in parsed_default["From"].addresses] == [
        ("", "sender@example.test"),
    ]

    raw_mismatch = gmail_mutations.build_email_raw(
        account="sender@example.test",
        message={
            "from": "Spoofed Name <other@example.test>",
            "to": ["one@example.test"],
            "subject": "Mismatch from",
            "body_text": "Hi",
        },
    )
    parsed_mismatch = _decode_raw_message(raw_mismatch)
    assert [(a.display_name, a.addr_spec) for a in parsed_mismatch["From"].addresses] == [
        ("", "sender@example.test"),
    ]


def test_gmail_mutation_failure_status_marks_missing_scope_as_blocked() -> None:
    error = RuntimeError("OAuth token for zach@example.test cannot be refreshed")

    assert gmail_mutation_failure_status(error) == "blocked_missing_credentials"


def test_gmail_mutation_failure_status_treats_refresh_error_as_blocked() -> None:
    from google.auth.exceptions import RefreshError

    error = RefreshError("invalid_scope: Bad Request", {"error": "invalid_scope"})

    assert gmail_mutation_failure_status(error) == "blocked_missing_credentials"


def _http_error(status: int):
    class Response:
        reason = "error"

    response = Response()
    response.status = status
    return gmail_mutations.HttpError(response, b'{"error":"error"}')


def _original_message_raw() -> str:
    original = EmailMessage()
    original["From"] = "Vendor <billing@vendor.test>"
    original["To"] = "zach@example.test"
    original["Subject"] = "Invoice 4831"
    original["Message-ID"] = "<invoice-4831@vendor.test>"
    original.set_content("Your invoice is attached.")
    original.add_alternative('<p>Your invoice is attached.</p><img src="cid:logo@vendor.test">', subtype="html")
    original.get_payload()[1].add_related(
        b"\x89PNG-logo", maintype="image", subtype="png", cid="<logo@vendor.test>"
    )
    original.add_attachment(b"%PDF-invoice", maintype="application", subtype="pdf", filename="invoice-4831.pdf")
    return base64.urlsafe_b64encode(original.as_bytes()).decode("ascii")


def _forward_payload(mode: str) -> dict:
    return {
        "delivery_mode": mode,
        "message": {
            "to": ["accountant@example.test"],
            "subject": "Fwd: Invoice 4831",
            "body_text": "Can you file this?\n\n---------- Forwarded message ---------\nFrom: Vendor <billing@vendor.test>\n",
            "body_html": "<div>Can you file this?</div>",
            "forward_message_id": "orig-1",
            "in_reply_to": "<invoice-4831@vendor.test>",
            "references": ["<invoice-4831@vendor.test>"],
            "attachments": [
                {"filename": "note.txt", "content_type": "text/plain", "data_base64": base64.b64encode(b"note").decode()},
            ],
        },
    }


def test_gmail_forward_carries_the_originals_attachments_into_its_thread() -> None:
    for mode in ("send", "draft"):
        service = FakeGmailService(
            originals={"orig-1": {"id": "orig-1", "threadId": "thread-orig", "raw": _original_message_raw()}}
        )
        result = GmailMutationExecutor(settings=object(), service_factory=lambda account: service).execute(
            {
                "provider": "gmail",
                "operation": GMAIL_SEND_EMAIL_OPERATION,
                "account": "zach@example.test",
                "payload_json": _forward_payload(mode),
            }
        )

        assert result.status == "succeeded", result.error
        assert service.get_calls == [{"userId": "me", "id": "orig-1", "format": "raw"}]
        assert result.result_json["forwarded_message_id"] == "orig-1"
        assert result.result_json["thread_id"] == "thread-orig"
        body = service.send_calls[0]["body"] if mode == "send" else service.draft_create_calls[0]["body"]["message"]
        # Gmail files its own forward in the original's conversation.
        assert body["threadId"] == "thread-orig"
        email = _decode_raw_message(body["raw"])
        assert email["Subject"] == "Fwd: Invoice 4831"
        assert email["In-Reply-To"] == "<invoice-4831@vendor.test>"
        assert email["References"] == "<invoice-4831@vendor.test>"
        # The reviewed words are the body; the original's text is not re-sent as a part.
        assert email.get_body(preferencelist=("plain",)).get_content().startswith("Can you file this?")
        attachments = {part.get_filename() or part["Content-ID"]: part for part in email.iter_attachments()}
        assert set(attachments) == {"note.txt", "invoice-4831.pdf", "<logo@vendor.test>"}
        assert attachments["invoice-4831.pdf"].get_payload(decode=True) == b"%PDF-invoice"
        assert attachments["invoice-4831.pdf"].get_content_type() == "application/pdf"
        assert attachments["<logo@vendor.test>"].get_payload(decode=True) == b"\x89PNG-logo"
        assert attachments["note.txt"].get_payload(decode=True) == b"note"


def test_gmail_forward_of_a_message_gone_from_gmail_sends_nothing() -> None:
    service = FakeGmailService()
    result = GmailMutationExecutor(settings=object(), service_factory=lambda account: service).execute(
        {
            "provider": "gmail",
            "operation": GMAIL_SEND_EMAIL_OPERATION,
            "account": "zach@example.test",
            "payload_json": _forward_payload("send"),
        }
    )

    assert result.status == "failed_terminal"
    assert service.send_calls == []
    assert service.draft_create_calls == []


def test_gmail_send_email_executor_never_sends_a_reply_without_its_thread() -> None:
    # 2026-11-24: three approved replies carried In-Reply-To/References but no
    # thread id, and Gmail filed each as a new conversation.
    for message_fields in (
        {"in_reply_to": "<ask-1@partner.test>", "references": ["<ask-1@partner.test>"]},
        {"reply_to_message_id": "ask-1"},
    ):
        for mode in ("send", "draft"):
            service = FakeGmailService()
            result = GmailMutationExecutor(settings=object(), service_factory=lambda account: service).execute(
                {
                    "provider": "gmail",
                    "operation": GMAIL_SEND_EMAIL_OPERATION,
                    "account": "zach@example.test",
                    "payload_json": {
                        "delivery_mode": mode,
                        "message": {
                            "to": ["partner@partner.test"],
                            "subject": "Re: Demo",
                            "body_text": "Yes.",
                            **message_fields,
                        },
                    },
                }
            )

            assert result.status == "failed_terminal"
            assert "thread" in result.error
            assert service.send_calls == []
            assert service.draft_create_calls == []


def test_gmail_forward_cannot_also_be_a_reply() -> None:
    service = FakeGmailService(
        originals={"orig-1": {"id": "orig-1", "threadId": "thread-orig", "raw": _original_message_raw()}}
    )
    payload = _forward_payload("send")
    payload["message"]["reply_to_thread_id"] = "thread-other"
    result = GmailMutationExecutor(settings=object(), service_factory=lambda account: service).execute(
        {"provider": "gmail", "operation": GMAIL_SEND_EMAIL_OPERATION, "account": "zach@example.test", "payload_json": payload}
    )

    assert result.status == "failed_terminal"
    assert "forward" in result.error
    assert service.get_calls == []
    assert service.send_calls == []


def _decode_raw_message(raw: str):
    padded = raw + ("=" * (-len(raw) % 4))
    return BytesParser(policy=policy.default).parsebytes(base64.urlsafe_b64decode(padded.encode("ascii")))


def test_email_attachments_survive_send_and_reply_draft() -> None:
    for mode in ("send", "draft"):
        service = FakeGmailService()
        data = bytes(range(256))
        result = GmailMutationExecutor(
            settings=object(), service_factory=lambda account: service
        ).execute({
            "provider": "gmail", "operation": GMAIL_SEND_EMAIL_OPERATION,
            "account": "sender@example.test",
            "payload_json": {"delivery_mode": mode, "message": {
                "to": ["recipient@example.test"], "subject": "Attachments",
                "body_text": "Plain", "body_html": "<p>HTML</p>",
                "reply_to_thread_id": "thread-1", "in_reply_to": "<id@example.test>",
                "attachments": [
                    {"filename": "résumé.bin", "content_type": "application/octet-stream",
                     "data_base64": base64.b64encode(data).decode()},
                    {"filename": "empty.txt", "content_type": "text/plain", "data_base64": ""},
                ],
            }},
        })
        assert result.status == "succeeded"
        body = (service.send_calls[0]["body"] if mode == "send"
                else service.draft_create_calls[0]["body"]["message"])
        assert body["threadId"] == "thread-1"
        email = _decode_raw_message(body["raw"])
        assert email.get_content_type() == "multipart/mixed"
        assert email.get_body(preferencelist=("plain",)).get_content().strip() == "Plain"
        assert email.get_body(preferencelist=("html",)).get_content().strip() == "<p>HTML</p>"
        parts = list(email.iter_attachments())
        assert [p.get_filename() for p in parts] == ["résumé.bin", "empty.txt"]
        assert [p.get_payload(decode=True) for p in parts] == [data, b""]
        assert all(p.get_content_disposition() == "attachment" for p in parts)


def test_invalid_attachments_fail_before_contacting_gmail() -> None:
    for attachments in (
        "bad", [{}], [{"filename": "../secret", "content_type": "text/plain", "data_base64": ""}],
        [{"filename": "ok", "content_type": "text/plain\r\nX: injected", "data_base64": ""}],
        [{"filename": "ok", "content_type": "text/plain", "data_base64": "!!"}],
        [{"filename": "ok", "content_type": "text/plain"}],
    ):
        service = FakeGmailService()
        result = GmailMutationExecutor(settings=object(), service_factory=lambda _: service).execute({
            "provider": "gmail", "operation": GMAIL_SEND_EMAIL_OPERATION,
            "account": "sender@example.test",
            "payload_json": {"message": {"to": ["a@example.test"], "subject": "Test",
                                         "body_text": "Test", "attachments": attachments}},
        })
        assert result.status == "failed_terminal"
        assert not service.send_calls and not service.draft_create_calls


def test_attachment_limits_and_canonical_base64() -> None:
    import pytest

    attachment = {"filename": "file.bin", "content_type": "application/octet-stream", "data_base64": ""}
    assert len(gmail_mutations._email_attachments([attachment] * 100)) == 100
    with pytest.raises(ValueError):
        gmail_mutations._email_attachments([attachment] * 101)
    with pytest.raises(ValueError):
        gmail_mutations._email_attachments([{**attachment, "content_type": "multipart/mixed"}])
    for encoded in ("YQ", "YR==", "YQ==\n", "_w=="):
        with pytest.raises(ValueError):
            gmail_mutations._email_attachments([{**attachment, "data_base64": encoded}])
    large = {**attachment, "data_base64": base64.b64encode(bytes(20 * 1024 * 1024)).decode()}
    assert len(gmail_mutations._email_attachments([large])[0][1]) == 20 * 1024 * 1024
    with pytest.raises(ValueError):
        gmail_mutations._email_attachments([large, {**attachment, "data_base64": "AA=="}])


# --- one approval, one email or draft, also when Google's answer is lost ---


def _email_mutation(mode: str) -> dict:
    return {
        "id": MUTATION_ID,
        "provider": "gmail",
        "operation": GMAIL_SEND_EMAIL_OPERATION,
        "account": ACCOUNT,
        "payload_json": {
            "delivery_mode": mode,
            "message": {"to": ["guest@example.com"], "subject": "Example", "body_text": "Hello."},
        },
    }


def _gmail_executor(service) -> GmailMutationExecutor:
    return GmailMutationExecutor(settings=object(), service_factory=lambda account: service)


def _lossy_gmail(mode: str, *answers, found):
    """A Gmail that takes the write and then fails; `found` is what a search returns."""
    service = MagicMock()
    messages = service.users.return_value.messages.return_value
    drafts = service.users.return_value.drafts.return_value
    writes = Writes(*answers)
    (drafts.create if mode == "draft" else messages.send).side_effect = writes
    searches: list[str] = []

    def search(**kwargs):
        searches.append(kwargs["q"])
        return found

    (drafts.list if mode == "draft" else messages.list).side_effect = answer(search)
    return service, writes, searches


def _gmail_found(mode: str) -> dict:
    copy = {"id": "message-1", "threadId": "thread-1"}
    return {"drafts": [{"id": "draft-1", "message": copy}]} if mode == "draft" else {"messages": [copy]}


def _sent_message_id(mode: str, body: dict) -> str:
    raw = (body["message"] if mode == "draft" else body)["raw"]
    return str(_decode_raw_message(raw)["Message-ID"] or "")


@pytest.mark.parametrize("mode", ["send", "draft"])
@pytest.mark.parametrize("loss", LOSSES)
def test_email_found_after_a_lost_reply_succeeded_and_is_never_repeated(monkeypatch, mode, loss) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes, searches = _lossy_gmail(mode, loss(), found=_gmail_found(mode))

    result = run_until_settled(_gmail_executor(service), _email_mutation(mode))

    assert len(writes.calls) == 1
    assert result.status == "succeeded", result.error
    assert result.result_json["thread_id"] == "thread-1"
    if mode == "draft":
        assert result.result_json["draft_id"] == "draft-1"
        assert result.result_json["draft_message_id"] == "message-1"
    else:
        assert result.result_json["sent_message_id"] == "message-1"
    message_id = _sent_message_id(mode, writes.calls[0]["body"])
    assert message_id.startswith("<") and message_id.endswith("@example.com>")
    assert searches[0] == f"rfc822msgid:{message_id[1:-1]}"


@pytest.mark.parametrize("found", [{}, ConnectionResetError("search failed")], ids=["no-match", "search-fails"])
@pytest.mark.parametrize("mode,words", [("send", "may have been sent"), ("draft", "may have applied")])
@pytest.mark.parametrize("loss", LOSSES)
def test_email_not_found_after_a_lost_reply_ends_for_a_person(monkeypatch, mode, words, loss, found) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes, _ = _lossy_gmail(mode, loss(), found=found)

    result = run_until_settled(_gmail_executor(service), _email_mutation(mode))

    assert len(writes.calls) == 1
    assert result.status == "failed_terminal"
    assert words in result.error
    assert result.outcome_unknown


@pytest.mark.parametrize("mode", ["send", "draft"])
def test_email_message_id_is_the_mutations_own(mode) -> None:
    def written(mutation_id: str) -> str:
        service, writes, _ = _lossy_gmail(mode, {"id": "x"}, found={})
        _gmail_executor(service).execute({**_email_mutation(mode), "id": mutation_id})
        return _sent_message_id(mode, writes.calls[0]["body"])

    assert written("mutation-a") == written("mutation-a") != written("mutation-b")


@pytest.mark.parametrize("mode", ["send", "draft"])
def test_email_refused_by_a_rate_limit_is_tried_again(monkeypatch, mode) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes, _ = _lossy_gmail(mode, http_error(429), {"id": "x"}, found={})
    assert run_until_settled(_gmail_executor(service), _email_mutation(mode)).status == "succeeded"
    assert len(writes.calls) == 2

    service, writes, _ = _lossy_gmail(mode, http_error(429), found={})
    assert _gmail_executor(service).execute(_email_mutation(mode)).status == "failed_retryable"


@pytest.mark.parametrize("mode", ["send", "draft"])
def test_email_lost_after_a_rate_limit_is_not_tried_again(monkeypatch, mode) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, writes, _ = _lossy_gmail(mode, http_error(429), ConnectionResetError(), {"id": "x"}, found={})
    assert run_until_settled(_gmail_executor(service), _email_mutation(mode)).status == "failed_terminal"
    assert len(writes.calls) == 2


@pytest.mark.parametrize("landed", [True, False], ids=["found", "not-found"])
@pytest.mark.parametrize("mode,words", [("send", "may have been sent"), ("draft", "may have applied")])
def test_email_reaches_a_real_server_once_when_it_hangs_up(monkeypatch, mode, words, landed) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    with google_loopback("gmail", "v1") as (service, server):
        server.read = lambda path: (200, _gmail_found(mode) if landed else {})
        result = run_until_settled(_gmail_executor(service), _email_mutation(mode))
    assert len(server.writes) == 1
    assert result.status == ("succeeded" if landed else "failed_terminal"), result.error
    assert landed or words in result.error


def test_email_lookup_asks_for_a_scope_that_can_search_mail(monkeypatch) -> None:
    # gmail.compose sends but cannot search, so the lookup needs its own service.
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    service, _, _ = _lossy_gmail("send", TimeoutError(), found=_gmail_found("send"))
    asked: list[tuple[str, ...]] = []

    def build_service(*, account, settings, scopes):
        asked.append(tuple(scopes))
        return service

    monkeypatch.setattr(gmail_mutations, "build_gmail_mutation_service", build_service)
    settings = SimpleNamespace(gmail_compose_scopes=("compose",), gmail_mutation_scopes=("modify",))
    assert GmailMutationExecutor(settings=settings).execute(_email_mutation("send")).status == "succeeded"
    assert asked == [("compose",), ("compose", "modify")]


@pytest.mark.parametrize("operation", [GMAIL_ARCHIVE_OPERATION, GMAIL_UNARCHIVE_OPERATION])
def test_archive_and_labels_still_retry_a_lost_reply(monkeypatch, operation) -> None:
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    mutation = {
        "id": MUTATION_ID, "provider": "gmail", "operation": operation, "account": ACCOUNT,
        "payload_json": {"thread_ids": ["thread-1"]},
    }
    with google_loopback("gmail", "v1") as (service, server):
        server.replies = [None, None, (503, {}), (200, {"id": "thread-1"})]
        assert _gmail_executor(service).execute(mutation).status == "succeeded"
        assert len(server.writes) == 4
