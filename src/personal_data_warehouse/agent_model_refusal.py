"""Recognise a failed agent run whose provider will not run its model at all.

A retired or mistyped model fails every request the same way, so a batch that
goes on after the first refusal only starts containers to be refused again.
Everything else that can fail a run says nothing about the next one: a model at
capacity, a rate or usage limit, an expired login, a timeout, one request the
provider would not serve. Those are never a refusal here.

The whole provider message has to match, not a part of it: a run's error text
can carry what an agent read or wrote, and agents do write about models.
"""

from __future__ import annotations

from collections.abc import Mapping
import json
import re
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from personal_data_warehouse.agent_runner import AgentRunResult

#: How ``agent_exit_error`` words a structured failure the agent CLI reported.
#: Its other form ("; last diagnostic: ...") quotes a stray output line.
_REPORTED_FAILURE_RE = re.compile(r"agent container exited with code \d+: (?P<message>.+)", re.DOTALL)

_MODEL = r"['\"`]?[^\s'\"`()]{1,200}['\"`]?"
_REFUSAL_RE = re.compile(
    "|".join(
        (
            # Codex signed in with a ChatGPT account.
            rf"The {_MODEL} model is not supported when using Codex\b[^.\n]*\.?",
            rf"The {_MODEL} model requires a newer version of Codex\.[^\n]*",
            # The OpenAI API.
            rf"The (?:requested )?model {_MODEL} does not exist(?: or you do not have access to it)?\.?",
            # Claude Code.
            rf"There's an issue with the selected model \({_MODEL}\)\. It may not exist or you may not"
            r" have access to it\.[^\n]*",
        )
    ),
    re.IGNORECASE,
)
_HTTP_ERROR_PREFIX_RE = re.compile(r"(?:unexpected status|API Error:) 4\d\d\b[^{\n]*(?=\{)")
#: A provider's JSON error can hold another one as its message.
_MAX_NESTING = 5


def agent_model_refused(result: AgentRunResult) -> bool:
    """True when ``result`` failed because its model cannot be used."""
    if result.exit_code == 0:
        return False
    reported = _REPORTED_FAILURE_RE.fullmatch(result.error.strip())
    return reported is not None and _refuses_model(reported["message"])


def _refuses_model(detail: Any) -> bool:
    for _ in range(_MAX_NESTING):
        if isinstance(detail, str):
            message = detail.strip()
            if _REFUSAL_RE.fullmatch(message):
                return True
            detail = _json_error(message)
        if not isinstance(detail, Mapping):
            return False
        if detail.get("code") == "model_not_found":
            return True
        message = detail.get("message")
        if detail.get("type") == "not_found_error" and re.fullmatch(rf"model: {_MODEL}", str(message)):
            return True
        detail = detail.get("error") or message or detail.get("detail")
    return False


def _json_error(message: str) -> Any:
    prefix = _HTTP_ERROR_PREFIX_RE.match(message)
    try:
        # raw_decode: after an HTTP prefix the body is followed by the URL.
        return json.JSONDecoder().raw_decode(message[prefix.end():] if prefix else message)[0]
    except (ValueError, RecursionError):
        return None
