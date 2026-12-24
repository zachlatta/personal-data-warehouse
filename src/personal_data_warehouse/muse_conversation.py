"""Read the copies of Muse's chats that its background jobs leave in its workspace.

Since 2026-12-22 the Muse VM has had no transcripts at ``~/agents/*/sessions``.
About once a day Muse writes ``hidden_files/<run>/conversation.md`` for a
background job: one chat, a summary of its older part, then its recent messages
with a UTC time and a message id each. That is the only chat text that still
reaches PDW, and Muse deletes each copy within a day or so, which blanks the
``base_muse.files`` row, so the ingest reads it as it arrives.

This module only parses. ``agent_sessions_drive_ingest`` turns the messages into
``base_muse.events`` rows.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import hashlib
import re

#: ``base_muse.events.entrypoint`` of a row that came from a copy, not a transcript.
MUSE_COPY_ENTRYPOINT = "conversation_copy"

#: Item sources that open a chat transcript (museChatSources in the uploader).
MUSE_CHAT_ENTRYPOINTS = ("runtime", "runtime.chats", "runtime.onboarding")

#: A transcript writes a message just after the time its copy gives it: over the
#: 111 messages of the copies seen to 2026-12-24, 8.4 s at most.
TRANSCRIPT_LAG = timedelta(seconds=30)

_COPY_PATH = re.compile(r"(^|/)hidden_files/[^/]+/conversation\.md$")
_CHAT = re.compile(r"^# (?P<title>[^\n]+)\n\nChat ID: (?P<chat_id>\S+)$", re.M)
# The whole three-line header, so a heading inside a message never splits it.
_MESSAGE = re.compile(
    r"^## \[source:\d+\] (?P<label>[^\n]+)\n\n"
    r"(?P<at>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z) \(UTC\) · message_id: `(?P<id>[^`\n]+)`$",
    re.M,
)
_HEADING = re.compile(r"^## \[source:", re.M)
_TRUNCATED = re.compile(r"\[(?:\.\.\.|…)?\s*truncated\b[^\]\n]*\]?|(?:\.\.\.|…)\s*\(truncated\)", re.I)


@dataclass(frozen=True)
class CopiedMessage:
    chat_id: str
    chat_title: str
    message_id: str
    #: ``user``, ``assistant``, or what Muse calls a result handed back to it.
    label: str
    at: datetime
    text: str
    truncated: bool

    @property
    def seq(self) -> int:
        """Orders by time and never changes between copies.

        ``[source:N]`` renumbers from copy to copy, and the timeline keys a turn
        on its seq, so messages of the same second are ordered by a hash.
        """
        tail = int(hashlib.sha256(self.message_id.encode()).hexdigest()[:12], 16) % 1_000_000
        return int(self.at.timestamp()) * 1_000_000 + tail


def is_conversation_copy(path: str) -> bool:
    return _COPY_PATH.search(path) is not None


def parse_conversation_copy(content: str) -> list[CopiedMessage]:
    """Every message in one copy. The summary above them is not a message.

    One with an impossible time is skipped, never raised: the ingest of every
    other tool runs in the same batch. ``conversation_copy_problem`` counts it.
    """
    content = content.replace("\r\n", "\n")
    chats = list(_CHAT.finditer(content))
    messages = list(_MESSAGE.finditer(content))
    starts = sorted(match.start() for match in (*chats, *messages))
    parsed = []
    for match in messages:
        chat = next((c for c in reversed(chats) if c.start() < match.start()), None)
        at = _time(match["at"])
        if chat is None or at is None:
            continue
        end = next((start for start in starts if start > match.start()), len(content))
        text = _unquote(content[match.end() : end].strip("\n"))
        parsed.append(
            CopiedMessage(
                chat_id=chat["chat_id"],
                # "Earlier · Main chat" and "Main chat" are the same chat.
                chat_title=chat["title"].rpartition(" · ")[2].strip(),
                message_id=match["id"],
                label=match["label"].removesuffix(" [NEW]").strip(),
                at=at,
                text=text,
                truncated=_TRUNCATED.search(text) is not None,
            )
        )
    return parsed


def _time(value: str) -> datetime | None:
    """None for a time that cannot be (month 13), or too late to look for a transcript after."""
    try:
        at = datetime.fromisoformat(value).astimezone(UTC)
        at + TRANSCRIPT_LAG
    except (ValueError, OverflowError):
        return None
    return at


def conversation_copy_problem(content: str, messages: Sequence[CopiedMessage]) -> str:
    """Why a copy was not fully read, or "" when every message in it was.

    Muse can change the format without notice, and a copy PDW cannot read must
    not pass for one with nothing new.
    """
    headings = len(_HEADING.findall(content))
    if not messages:
        return "no message in it could be read"
    if headings > len(messages):
        return f"{headings - len(messages)} of its {headings} messages could not be read"
    return ""


def _unquote(body: str) -> str:
    """Most copies quote each message as a Markdown block quote; some do not."""
    lines = body.split("\n")
    if not all(line.startswith(">") for line in lines):
        return body
    return "\n".join(line[1:].removeprefix(" ") for line in lines).strip("\n")


def messages_not_held(
    messages: Iterable[CopiedMessage], held: Iterable[Mapping[str, object]]
) -> list[CopiedMessage]:
    """The messages no stored transcript has.

    Texts differ in small ways (a copy adds the buttons shown with a message),
    so a chat transcript that wrote anything just after a message covers it. A
    job can also post into a chat from its own session: the same words there
    are the same message. ``held`` rows are ``occurred_at``, ``is_chat``, ``text``.
    """
    rows = list(held)

    def covered(message: CopiedMessage) -> bool:
        return any(
            message.at <= row["occurred_at"] <= message.at + TRANSCRIPT_LAG  # type: ignore[operator]
            and (row["is_chat"] or str(row["text"]).strip() == message.text.strip())
            for row in rows
        )

    return [message for message in messages if not covered(message)]
