from __future__ import annotations

import base64
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from email import policy as email_policy
from email.headerregistry import Address
from email.message import EmailMessage
from email.parser import BytesParser
from email.utils import getaddresses, parseaddr
from hashlib import sha256
import re
import ssl
from typing import Any

from google.auth.exceptions import RefreshError
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

from personal_data_warehouse.config import Settings
from personal_data_warehouse.gmail_settings_mutations import (
    GMAIL_FILTER_OPERATIONS,
    GMAIL_SETTINGS_OPERATIONS,
    execute_gmail_settings_mutation,
)
from personal_data_warehouse.gmail_sync import execute_gmail_request
from personal_data_warehouse.google_auth import load_google_credentials
from personal_data_warehouse.google_write_once import WriteOutcomeUnknown, send_once_or_find, unknown_outcome_error


GMAIL_ARCHIVE_OPERATION = "gmail.archive_threads"
GMAIL_UNARCHIVE_OPERATION = "gmail.unarchive_threads"
GMAIL_MODIFY_THREAD_LABELS_OPERATION = "gmail.modify_thread_labels"
GMAIL_SEND_EMAIL_OPERATION = "gmail.send_email"
GMAIL_BATCH_MODIFY_MESSAGE_LIMIT = 1000


@dataclass(frozen=True)
class GmailMutationResult:
    status: str
    result_json: dict[str, Any]
    error: str = ""
    #: The write may have happened: a person must look (UPSTREAM_MUTATION_OUTCOME_UNKNOWN).
    outcome_unknown: bool = False


class GmailMutationExecutor:
    def __init__(
        self,
        *,
        settings: Settings,
        service_factory: Callable[[str], Any] | None = None,
    ) -> None:
        self._settings = settings
        self._service_factory = service_factory

    def execute(self, mutation: Mapping[str, Any]) -> GmailMutationResult:
        operation = str(mutation.get("operation") or "")
        if mutation.get("provider") == "gmail" and operation in GMAIL_SETTINGS_OPERATIONS:
            account = str(mutation.get("account") or "")
            outcome = execute_gmail_settings_mutation(
                operation=operation,
                account=account,
                payload=_mapping(mutation.get("payload_json")),
                service_provider=lambda: self._service(account=account, operation=operation),
            )
            return GmailMutationResult(status=outcome.status, result_json=outcome.result_json, error=outcome.error)
        if mutation.get("provider") != "gmail" or operation not in {
            GMAIL_ARCHIVE_OPERATION,
            GMAIL_UNARCHIVE_OPERATION,
            GMAIL_MODIFY_THREAD_LABELS_OPERATION,
            GMAIL_SEND_EMAIL_OPERATION,
        }:
            return GmailMutationResult(
                status="failed_terminal",
                result_json={},
                error=f"unsupported mutation operation: {mutation.get('provider')}.{mutation.get('operation')}",
            )
        if operation == GMAIL_SEND_EMAIL_OPERATION:
            return self._execute_send_email(mutation)

        account = str(mutation.get("account") or "")
        payload = _mapping(mutation.get("payload_json"))
        thread_ids = _thread_ids(payload.get("thread_ids"))
        if not thread_ids:
            return GmailMutationResult(status="failed_terminal", result_json={}, error="missing thread_ids")

        changed_thread_ids: list[str] = []
        progress_key = _thread_progress_key(operation)
        add_labels: list[str] = []
        create_and_add_labels: list[str] = []
        remove_labels: list[str] = []
        add_label_ids: list[str] = []
        remove_label_ids: list[str] = []
        created_labels: list[dict[str, str]] = []
        try:
            add_labels, create_and_add_labels, remove_labels = _gmail_label_changes(
                operation=operation,
                payload=payload,
            )
            service = self._service(account=account, operation=operation)
            add_label_ids, remove_label_ids, created_labels = _resolved_gmail_label_changes(
                service=service,
                operation=operation,
                add_labels=add_labels,
                create_and_add_labels=create_and_add_labels,
                remove_labels=remove_labels,
            )
            modify_body = _gmail_modify_body(
                add_label_ids=add_label_ids,
                remove_label_ids=remove_label_ids,
            )
            thread_results: list[dict[str, Any]] = []
            for thread_id in thread_ids:
                response = execute_gmail_request(
                    lambda thread_id=thread_id: service.users()
                    .threads()
                    .modify(
                        userId="me",
                        id=thread_id,
                        body=modify_body,
                    )
                    .execute()
                )
                changed_thread_ids.append(thread_id)
                thread_results.append({"thread_id": thread_id, "response": response})
            result_json: dict[str, Any] = {
                progress_key: changed_thread_ids,
                "thread_results": thread_results,
            }
            if operation == GMAIL_MODIFY_THREAD_LABELS_OPERATION:
                result_json.update(
                    {
                        "add_label_ids": add_label_ids,
                        "remove_label_ids": remove_label_ids,
                        "created_labels": created_labels,
                    }
                )
            return GmailMutationResult(status="succeeded", result_json=result_json)
        except Exception as exc:
            result_json = {progress_key: changed_thread_ids}
            if operation == GMAIL_MODIFY_THREAD_LABELS_OPERATION:
                result_json.update(
                    {
                        "add_label_ids": add_label_ids,
                        "remove_label_ids": remove_label_ids,
                        "created_labels": created_labels,
                    }
                )
            return GmailMutationResult(
                status=gmail_mutation_failure_status(exc),
                result_json=result_json,
                error=str(exc),
            )

    def execute_message_batch_modify(
        self,
        *,
        account: str,
        operation: str,
        message_ids: list[str],
        add_labels: list[str] | None = None,
        create_and_add_labels: list[str] | None = None,
        remove_labels: list[str] | None = None,
    ) -> GmailMutationResult:
        if operation not in {
            GMAIL_ARCHIVE_OPERATION,
            GMAIL_UNARCHIVE_OPERATION,
            GMAIL_MODIFY_THREAD_LABELS_OPERATION,
        }:
            return GmailMutationResult(
                status="failed_terminal",
                result_json={},
                error=f"unsupported Gmail batch modify operation: {operation}",
            )
        normalized_message_ids = _message_ids(message_ids)
        progress_key = _message_progress_key(operation)
        if not normalized_message_ids:
            return GmailMutationResult(status="succeeded", result_json={progress_key: []})

        requested_add_labels: list[str] = []
        requested_create_and_add_labels: list[str] = []
        requested_remove_labels: list[str] = []
        add_label_ids: list[str] = []
        remove_label_ids: list[str] = []
        created_labels: list[dict[str, str]] = []
        changed_message_ids: list[str] = []
        batch_responses: list[dict[str, Any]] = []
        try:
            (
                requested_add_labels,
                requested_create_and_add_labels,
                requested_remove_labels,
            ) = _gmail_label_changes(
                operation=operation,
                payload={
                    "add_labels": add_labels or [],
                    "create_and_add_labels": create_and_add_labels or [],
                    "remove_labels": remove_labels or [],
                },
            )
            service = self._service(account=account, operation=operation)
            add_label_ids, remove_label_ids, created_labels = _resolved_gmail_label_changes(
                service=service,
                operation=operation,
                add_labels=requested_add_labels,
                create_and_add_labels=requested_create_and_add_labels,
                remove_labels=requested_remove_labels,
            )
            modify_body = _gmail_modify_body(
                add_label_ids=add_label_ids,
                remove_label_ids=remove_label_ids,
            )
            for chunk in _chunks(normalized_message_ids, GMAIL_BATCH_MODIFY_MESSAGE_LIMIT):
                response = execute_gmail_request(
                    lambda chunk=chunk: service.users()
                    .messages()
                    .batchModify(
                        userId="me",
                        body={**modify_body, "ids": chunk},
                    )
                    .execute()
                )
                changed_message_ids.extend(chunk)
                batch_responses.append(response or {})
            result_json: dict[str, Any] = {
                progress_key: changed_message_ids,
                "batch_modified_message_ids": changed_message_ids,
                "batch_modify_responses": batch_responses,
            }
            if operation == GMAIL_MODIFY_THREAD_LABELS_OPERATION:
                result_json.update(
                    {
                        "add_label_ids": add_label_ids,
                        "remove_label_ids": remove_label_ids,
                        "created_labels": created_labels,
                    }
                )
            return GmailMutationResult(status="succeeded", result_json=result_json)
        except Exception as exc:
            result_json = {
                progress_key: changed_message_ids,
                "batch_modified_message_ids": changed_message_ids,
                "batch_modify_responses": batch_responses,
            }
            if operation == GMAIL_MODIFY_THREAD_LABELS_OPERATION:
                result_json.update(
                    {
                        "add_label_ids": add_label_ids,
                        "remove_label_ids": remove_label_ids,
                        "created_labels": created_labels,
                    }
                )
            return GmailMutationResult(
                status=gmail_mutation_failure_status(exc),
                result_json=result_json,
                error=str(exc),
            )

    def _execute_send_email(self, mutation: Mapping[str, Any]) -> GmailMutationResult:
        account = str(mutation.get("account") or "")
        payload = _mapping(mutation.get("payload_json"))
        message = _mapping(payload.get("message"))
        delivery_mode = _delivery_mode(payload.get("delivery_mode"))
        try:
            reply_to_thread_id = str(message.get("reply_to_thread_id") or "").strip()
            forward_message_id = str(message.get("forward_message_id") or "").strip()
            if reply_to_thread_id and forward_message_id:
                return GmailMutationResult(
                    status="failed_terminal",
                    result_json={"delivery_mode": delivery_mode},
                    error="an email is a reply (reply_to_thread_id) or a forward (forward_message_id), not both",
                )
            is_reply = bool(
                str(message.get("in_reply_to") or "").strip() or str(message.get("reply_to_message_id") or "").strip()
            )
            if is_reply and not reply_to_thread_id and not forward_message_id:
                # Gmail files a message sent without threadId as a new
                # conversation, In-Reply-To or not (2026-11-24: three approved
                # replies went out that way). The proposal derives the thread
                # from the message replied to, so a reply without one is a
                # malformed request, never something to send detached.
                return GmailMutationResult(
                    status="failed_terminal",
                    result_json={"delivery_mode": delivery_mode},
                    error="reply has no Gmail thread id (reply_to_thread_id), so Gmail would start a new thread; "
                    "propose it again with reply_to_message_id",
                )
            if reply_to_thread_id and not str(message.get("in_reply_to") or "").strip():
                return GmailMutationResult(
                    status="failed_terminal",
                    result_json={"delivery_mode": delivery_mode, "thread_id": reply_to_thread_id},
                    error="reply email is missing In-Reply-To metadata; recreate the mutation after Gmail thread enrichment is available",
                )
            message = _message_with_reply_references(message)
            service = self._service(
                account=account,
                operation=GMAIL_SEND_EMAIL_OPERATION,
                reads_mail=bool(forward_message_id),
            )
            thread_id = reply_to_thread_id
            forwarded_parts: list[EmailMessage] = []
            if forward_message_id:
                # The reviewed body already carries the original's header block and
                # text (the proposal snapshotted it); what only Gmail holds is the
                # original's files. A sent message is immutable, so reading it at
                # execution time sends exactly what the reviewer saw listed.
                original = execute_gmail_request(
                    lambda: service.users()
                    .messages()
                    .get(userId="me", id=forward_message_id, format="raw")
                    .execute()
                )
                thread_id = str(original.get("threadId") or "")
                forwarded_parts = forwarded_attachment_parts(_decode_gmail_raw(original.get("raw")))
            message_id = _mutation_message_id(mutation_id=str(mutation.get("id") or ""), account=account)
            raw = build_email_raw(
                account=account, message=message, forwarded_parts=forwarded_parts, message_id=message_id
            )
            gmail_message: dict[str, Any] = {"raw": raw}
            if thread_id:
                gmail_message["threadId"] = thread_id
            forward_result = {"forwarded_message_id": forward_message_id} if forward_message_id else {}

            def find(collection: str) -> dict[str, Any] | None:
                # gmail.compose sends but cannot search, so this asks for more.
                reader = self._service(account=account, operation=GMAIL_SEND_EMAIL_OPERATION, reads_mail=True)
                resource = getattr(reader.users(), collection)()
                query = f"rfc822msgid:{message_id.strip('<>')}"
                matches = resource.list(userId="me", q=query, includeSpamTrash=True).execute().get(collection)
                return matches[0] if message_id and matches else None

            if delivery_mode == "draft":
                response = send_once_or_find(
                    lambda: service.users().drafts().create(userId="me", body={"message": gmail_message}),
                    lambda: find("drafts"),
                )
                draft_message = _mapping(response.get("message"))
                return GmailMutationResult(
                    status="succeeded",
                    result_json={
                        "delivery_mode": "draft",
                        "draft_id": str(response.get("id") or ""),
                        "draft_message_id": str(draft_message.get("id") or ""),
                        "thread_id": str(draft_message.get("threadId") or thread_id),
                        **forward_result,
                        "response": response,
                    },
                )
            response = send_once_or_find(
                lambda: service.users().messages().send(userId="me", body=gmail_message),
                lambda: find("messages"),
            )
            return GmailMutationResult(
                status="succeeded",
                result_json={
                    "delivery_mode": "send",
                    "sent_message_id": str(response.get("id") or ""),
                    "thread_id": str(response.get("threadId") or thread_id),
                    **forward_result,
                    "response": response,
                },
            )
        except WriteOutcomeUnknown as exc:
            sent = delivery_mode == "send"
            return GmailMutationResult(
                status="failed_terminal",
                result_json={"delivery_mode": delivery_mode},
                error=unknown_outcome_error("email" if sent else "draft", exc, sent=sent),
                outcome_unknown=True,
            )
        except Exception as exc:
            return GmailMutationResult(
                status=gmail_mutation_failure_status(exc),
                result_json={"delivery_mode": delivery_mode},
                error=str(exc),
            )

    def _service(self, *, account: str, operation: str, reads_mail: bool = False):
        if self._service_factory is not None:
            return self._service_factory(account)
        scopes = (
            self._settings.gmail_compose_scopes
            if operation == GMAIL_SEND_EMAIL_OPERATION
            else self._settings.gmail_mutation_scopes
        )
        if reads_mail:
            # gmail.compose can send but not read; a forward reads its original.
            scopes = (*scopes, *self._settings.gmail_mutation_scopes)
        if operation in GMAIL_FILTER_OPERATIONS:
            # Only filter changes ask for gmail.settings.basic (modify covers the
            # label lookups and creates they make). A token without it fails the
            # refresh, so asking for it anywhere else would block every archive.
            scopes = (*self._settings.gmail_settings_scopes, *self._settings.gmail_mutation_scopes)
        return build_gmail_mutation_service(account=account, settings=self._settings, scopes=scopes)


GmailArchiveMutationExecutor = GmailMutationExecutor


def build_gmail_mutation_service(*, account: str, settings: Settings, scopes: tuple[str, ...] | None = None):
    credentials = load_google_credentials(
        email_address=settings.account_for_email(account).email_address,
        settings=settings,
        scopes=scopes or settings.gmail_mutation_scopes,
        service_name="Gmail mutation",
    )
    return build("gmail", "v1", credentials=credentials, cache_discovery=False)


def gmail_mutation_failure_status(exc: Exception) -> str:
    if isinstance(exc, HttpError):
        status = getattr(exc.resp, "status", None)
        if status in {401, 403}:
            return "blocked_missing_credentials"
        if status in {429, 500, 502, 503, 504}:
            return "failed_retryable"
        return "failed_terminal"
    if isinstance(exc, RefreshError):
        return "blocked_missing_credentials"
    if isinstance(exc, (ConnectionError, TimeoutError, OSError, ssl.SSLError)):
        return "failed_retryable"
    if isinstance(exc, RuntimeError) and ("OAuth token" in str(exc) or "cannot be refreshed" in str(exc)):
        return "blocked_missing_credentials"
    return "failed_terminal"


def _mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _thread_ids(value: Any) -> list[str]:
    if isinstance(value, str) or not isinstance(value, list):
        return []
    return _unique_strings(value)


def _gmail_label_changes(*, operation: str, payload: Mapping[str, Any]) -> tuple[list[str], list[str], list[str]]:
    if operation == GMAIL_ARCHIVE_OPERATION:
        return [], [], ["INBOX"]
    if operation == GMAIL_UNARCHIVE_OPERATION:
        return ["INBOX"], [], []
    if operation != GMAIL_MODIFY_THREAD_LABELS_OPERATION:
        raise ValueError(f"unsupported Gmail label operation: {operation}")
    add_labels = _label_tokens(payload.get("add_labels"))
    create_and_add_labels = _casefold_unique_strings(_label_tokens(payload.get("create_and_add_labels")))
    remove_labels = _label_tokens(payload.get("remove_labels"))
    if not add_labels and not create_and_add_labels and not remove_labels:
        raise ValueError("missing add_labels, create_and_add_labels, or remove_labels")
    if len(add_labels) + len(create_and_add_labels) > 100:
        raise ValueError("add_labels and create_and_add_labels must include at most 100 labels combined")
    if len(remove_labels) > 100:
        raise ValueError("remove_labels must include at most 100 labels")
    adding = {label.casefold() for label in add_labels}
    overlap = next((label for label in create_and_add_labels if label.casefold() in adding), "")
    if overlap:
        raise ValueError(f"Gmail label {overlap!r} cannot be in both add_labels and create_and_add_labels")
    adding.update(label.casefold() for label in create_and_add_labels)
    overlap = next((label for label in remove_labels if label.casefold() in adding), "")
    if overlap:
        raise ValueError(f"Gmail label {overlap!r} cannot be both added and removed")
    return add_labels, create_and_add_labels, remove_labels


def _resolved_gmail_label_changes(
    *,
    service,
    operation: str,
    add_labels: list[str],
    create_and_add_labels: list[str],
    remove_labels: list[str],
) -> tuple[list[str], list[str], list[dict[str, str]]]:
    if operation in {GMAIL_ARCHIVE_OPERATION, GMAIL_UNARCHIVE_OPERATION}:
        return add_labels, remove_labels, []
    labels = _list_gmail_labels(service)
    # Resolve every strict reference before creating anything. A typo in add_labels or
    # remove_labels must fail without leaving a new user label behind.
    add_label_ids = _resolve_gmail_label_ids(add_labels, labels)
    remove_label_ids = _resolve_gmail_label_ids(remove_labels, labels)
    create_and_add_label_ids, created_labels = _resolve_or_create_gmail_label_ids(
        service=service,
        names=create_and_add_labels,
        labels=labels,
    )
    add_label_ids = _unique_strings([*add_label_ids, *create_and_add_label_ids])
    adding = set(add_label_ids)
    overlap = next((label_id for label_id in remove_label_ids if label_id in adding), "")
    if overlap:
        raise ValueError(f"Gmail label ID {overlap!r} cannot be both added and removed")
    return add_label_ids, remove_label_ids, created_labels


def _list_gmail_labels(service) -> list[dict[str, Any]]:
    response = execute_gmail_request(lambda: service.users().labels().list(userId="me").execute())
    return [_mapping(label) for label in response.get("labels", [])]


def _resolve_or_create_gmail_label_ids(
    *, service, names: list[str], labels: list[dict[str, Any]]
) -> tuple[list[str], list[dict[str, str]]]:
    resolved: list[str] = []
    created: list[dict[str, str]] = []
    available = list(labels)
    for name in names:
        label_id = _resolve_gmail_label_name_id(name, available, required=False)
        if not label_id:
            created_now = True
            try:
                response = execute_gmail_request(
                    lambda name=name: service.users().labels().create(userId="me", body={"name": name}).execute()
                )
            except HttpError as exc:
                # A successful create whose response was lost can be retried as a 409.
                # Re-listing makes that path, and concurrent same-name creates, idempotent.
                if getattr(exc.resp, "status", None) != 409:
                    raise
                created_now = False
                available = _list_gmail_labels(service)
                existing_id = _resolve_gmail_label_name_id(name, available, required=True)
                response = {"id": existing_id, "name": name}
            label = _mapping(response)
            label_id = str(label.get("id") or "").strip()
            if label_id:
                available.append({"id": label_id, "name": str(label.get("name") or name)})
            else:
                available = _list_gmail_labels(service)
                label_id = _resolve_gmail_label_name_id(name, available, required=True)
            if created_now:
                created.append({"id": label_id, "name": name})
        if label_id not in resolved:
            resolved.append(label_id)
    return resolved, created


def _resolve_gmail_label_name_id(
    name: str,
    labels: list[dict[str, Any]],
    *,
    required: bool,
) -> str:
    exact = [str(label.get("id") or "") for label in labels if name == str(label.get("name") or "")]
    candidates = exact or [
        str(label.get("id") or "") for label in labels if name.casefold() == str(label.get("name") or "").casefold()
    ]
    candidates = _unique_strings(candidates)
    if not candidates:
        if required:
            raise ValueError(f"created Gmail label {name!r} could not be resolved")
        return ""
    if len(candidates) > 1:
        raise ValueError(f"ambiguous Gmail label name {name!r}")
    return candidates[0]


def _resolve_gmail_label_ids(tokens: list[str], labels: list[dict[str, Any]]) -> list[str]:
    resolved: list[str] = []
    for token in tokens:
        exact = [
            str(label.get("id") or "")
            for label in labels
            if token in {str(label.get("id") or ""), str(label.get("name") or "")}
        ]
        candidates = exact or [
            str(label.get("id") or "")
            for label in labels
            if token.casefold()
            in {
                str(label.get("id") or "").casefold(),
                str(label.get("name") or "").casefold(),
            }
        ]
        candidates = _unique_strings(candidates)
        if not candidates:
            raise ValueError(f"unknown Gmail label {token!r}")
        if len(candidates) > 1:
            raise ValueError(f"ambiguous Gmail label {token!r}; use its immutable label ID")
        if candidates[0] not in resolved:
            resolved.append(candidates[0])
    return resolved


def _gmail_modify_body(*, add_label_ids: list[str], remove_label_ids: list[str]) -> dict[str, list[str]]:
    body: dict[str, list[str]] = {}
    if add_label_ids:
        body["addLabelIds"] = add_label_ids
    if remove_label_ids:
        body["removeLabelIds"] = remove_label_ids
    if not body:
        raise ValueError("Gmail label mutation resolved to no label changes")
    return body


def _thread_progress_key(operation: str) -> str:
    if operation == GMAIL_ARCHIVE_OPERATION:
        return "archived_thread_ids"
    if operation == GMAIL_UNARCHIVE_OPERATION:
        return "unarchived_thread_ids"
    return "modified_thread_ids"


def _message_progress_key(operation: str) -> str:
    if operation == GMAIL_ARCHIVE_OPERATION:
        return "archived_message_ids"
    if operation == GMAIL_UNARCHIVE_OPERATION:
        return "unarchived_message_ids"
    return "modified_message_ids"


def _label_tokens(value: Any) -> list[str]:
    if isinstance(value, str) or not isinstance(value, list):
        return []
    return _unique_strings(value)


def _unique_strings(values) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for item in values:
        value = str(item).strip()
        if value and value not in seen:
            normalized.append(value)
            seen.add(value)
    return normalized


def _casefold_unique_strings(values: list[str]) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for value in values:
        key = value.casefold()
        if key not in seen:
            normalized.append(value)
            seen.add(key)
    return normalized


def _message_ids(value: Any) -> list[str]:
    if isinstance(value, str) or not isinstance(value, list):
        return []
    normalized: list[str] = []
    seen: set[str] = set()
    for item in value:
        message_id = str(item).strip()
        if message_id and message_id not in seen:
            normalized.append(message_id)
            seen.add(message_id)
    return normalized


def _chunks(values: list[str], size: int):
    for index in range(0, len(values), size):
        yield values[index : index + size]


def _mutation_message_id(*, mutation_id: str, account: str) -> str:
    """The Message-ID one mutation's email always carries, so a lost send can be found."""
    if not mutation_id:
        return ""
    digest = sha256(f"{GMAIL_SEND_EMAIL_OPERATION}:{mutation_id}".encode()).hexdigest()
    return f"<pdw-{digest[:32]}@{account.rpartition('@')[2]}>"


def build_email_raw(
    *,
    account: str,
    message: Mapping[str, Any],
    forwarded_parts: list[EmailMessage] | None = None,
    message_id: str = "",
) -> str:
    recipients = {
        "To": _recipient_addresses(message.get("to")),
        "Cc": _recipient_addresses(message.get("cc")),
        "Bcc": _recipient_addresses(message.get("bcc")),
    }
    if not any(recipients.values()):
        raise ValueError("email must include at least one recipient")
    subject = str(message.get("subject") or "").strip()
    if not subject:
        raise ValueError("email subject must not be blank")
    body_text = str(message.get("body_text") or "")
    body_html = str(message.get("body_html") or "")
    if not body_text.strip() and not body_html.strip():
        raise ValueError("email body must not be blank")

    email = EmailMessage()
    email["From"] = _format_from_header(account, message.get("from"))
    for header, values in recipients.items():
        if values:
            email[header] = _format_address_header(values)
    email["Subject"] = subject
    if message_id:
        email["Message-ID"] = message_id
    in_reply_to = str(message.get("in_reply_to") or "").strip()
    if in_reply_to:
        email["In-Reply-To"] = in_reply_to
    references = _string_list(message.get("references"))
    if references:
        email["References"] = " ".join(references)

    if body_text and body_html:
        email.set_content(body_text)
        email.add_alternative(body_html, subtype="html")
    elif body_html:
        email.set_content(body_html, subtype="html")
    else:
        email.set_content(body_text)
    for attachment, data in _email_attachments(message.get("attachments")):
        maintype, subtype = attachment["content_type"].split("/")
        email.add_attachment(data, maintype=maintype, subtype=subtype, filename=attachment["filename"])
    for part in forwarded_parts or []:
        if email.get_content_type() != "multipart/mixed":
            email.make_mixed()
        # Attached as-is: the original's own encoding, filename and Content-ID,
        # so an inline image the forwarded HTML names by cid: still resolves.
        email.attach(part)
    raw = email.as_bytes()
    if len(raw) > 35_000_000:
        raise ValueError("email MIME message exceeds 35 MB")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def forwarded_attachment_parts(original: EmailMessage) -> list[EmailMessage]:
    """The parts of a message that are files rather than its text, in order.

    A forward re-sends the original's attachments the way Gmail's own Forward
    does, including inline images (a ``Content-ID`` part) and attached messages,
    but never the original's text/plain or text/html body: that is already in
    the reviewed body, below the forwarded-message header block.
    """
    parts: list[EmailMessage] = []

    def visit(part: EmailMessage) -> None:
        if part.get_content_maintype() == "multipart":
            for child in part.iter_parts():
                visit(child)
            return
        is_file = (
            bool(part.get_filename())
            or part.get_content_disposition() == "attachment"
            or (bool(part.get("Content-ID")) and part.get_content_maintype() != "text")
        )
        if is_file:
            parts.append(part)

    visit(original)
    return parts


def _decode_gmail_raw(value: Any) -> EmailMessage:
    raw = str(value or "")
    if not raw:
        raise ValueError("Gmail returned the original message without its raw MIME")
    data = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
    return BytesParser(policy=email_policy.default).parsebytes(data)


def _delivery_mode(value: Any) -> str:
    mode = str(value or "send").strip().lower()
    if mode not in {"send", "draft"}:
        raise ValueError("delivery_mode must be send or draft")
    return mode


def _message_with_reply_references(message: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(message)
    in_reply_to = str(out.get("in_reply_to") or "").strip()
    if not str(out.get("reply_to_thread_id") or "").strip() or not in_reply_to:
        return out
    references = _string_list(out.get("references"))
    if in_reply_to not in references:
        references.append(in_reply_to)
    out["references"] = references
    return out


def _string_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw_values = value.split(",")
    elif isinstance(value, list):
        raw_values = value
    else:
        return []
    return [str(item).strip() for item in raw_values if str(item).strip()]


def _clean_display_name(value: str) -> str:
    cleaned = "".join(" " if ord(ch) < 32 or ord(ch) == 127 else ch for ch in value)
    return " ".join(cleaned.split())


def _parse_address_pair(raw: str) -> tuple[str, str]:
    text = raw.strip()
    if not text:
        return "", ""
    name, addr = parseaddr(text)
    name = _clean_display_name(name)
    addr = addr.strip()
    if text.endswith(">") and "<" in text:
        bracket_index = text.rfind("<")
        candidate_addr = text[bracket_index + 1 : -1].strip()
        if "@" in candidate_addr and (not addr or addr.casefold() != candidate_addr.casefold()):
            candidate_name = _clean_display_name(text[:bracket_index].strip().strip('"'))
            name, addr = candidate_name, candidate_addr
    if name and addr and name.casefold() == addr.casefold():
        name = ""
    return name, addr


def _make_address(name: str, addr: str, fallback: str) -> Address | str:
    if "@" in addr:
        try:
            return Address(display_name=name, addr_spec=addr)
        except ValueError:
            pass
    return fallback


def _format_from_header(account: str, raw_from: Any) -> Address | str:
    account_addr = str(account or "").strip()
    display_name = ""
    if raw_from is not None:
        parsed_name, parsed_addr = _parse_address_pair(str(raw_from))
        if parsed_name and (not parsed_addr or parsed_addr.casefold() == account_addr.casefold()):
            display_name = parsed_name
    return _make_address(display_name, account_addr, account_addr)


def _recipient_addresses(value: Any) -> list[Address | str]:
    if value is None:
        return []
    out: list[Address | str] = []
    if isinstance(value, str):
        if not value.strip():
            return []
        for raw_name, raw_addr in getaddresses([value]):
            name = _clean_display_name(raw_name)
            addr = raw_addr.strip()
            if name and addr and name.casefold() == addr.casefold():
                name = ""
            if addr:
                out.append(_make_address(name, addr, addr))
        return out
    if not isinstance(value, list):
        return []
    for item in value:
        text = str(item).strip()
        if not text:
            continue
        name, addr = _parse_address_pair(text)
        if addr:
            out.append(_make_address(name, addr, text))
        else:
            out.append(text)
    return out


def _format_address_header(values: list[Address | str]) -> tuple[Address, ...] | str:
    if all(isinstance(v, Address) for v in values):
        return tuple(v for v in values if isinstance(v, Address))
    return ", ".join(str(v) for v in values)


def _email_attachments(value: Any) -> list[tuple[dict[str, Any], bytes]]:
    if value is None:
        return []
    if not isinstance(value, list) or len(value) > 100:
        raise ValueError("attachments must be an array of at most 100 files")
    out = []
    total = 0
    for attachment in value:
        if not isinstance(attachment, dict) or set(attachment) != {"filename", "content_type", "data_base64"}:
            raise ValueError("attachments require filename, content_type and data_base64 only")
        name = attachment["filename"]
        if (not isinstance(name, str) or not name.strip() or len(name.encode("utf-8")) > 255
                or name in {".", ".."} or any(c in name for c in "/\\")
                or any(ord(c) < 32 or ord(c) == 127 for c in name)):
            raise ValueError("invalid attachment filename")
        content_type = attachment["content_type"]
        if (not isinstance(content_type, str)
                or not re.fullmatch(r"[A-Za-z0-9!#$&^_.+-]+/[A-Za-z0-9!#$&^_.+-]+", content_type)
                or content_type.lower().startswith("multipart/")):
            raise ValueError("invalid attachment content_type")
        encoded = attachment["data_base64"]
        remaining = 20 * 1024 * 1024 - total
        if not isinstance(encoded, str) or len(encoded) > 4 * ((remaining + 2) // 3):
            raise ValueError("attachments may total at most 20 MiB")
        data = base64.b64decode(encoded, validate=True)
        if base64.b64encode(data).decode("ascii") != encoded:
            raise ValueError("attachment data must be canonical standard base64")
        total += len(data)
        if total > 20 * 1024 * 1024:
            raise ValueError("attachments may total at most 20 MiB")
        out.append((attachment, data))
    return out
