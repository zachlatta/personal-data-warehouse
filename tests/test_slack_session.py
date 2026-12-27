"""The server-side half of the pasted Slack web session, used for Slack writes."""

from __future__ import annotations


def test_the_session_helper_puts_the_given_user_agent_on_the_wire(monkeypatch):
    import urllib.request

    from personal_data_warehouse import slack_session

    sent = {}

    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b'{"ok": true}'

    def fake_urlopen(request, timeout):
        sent["ua"] = request.get_header("User-agent")
        sent["cookie"] = request.get_header("Cookie")
        return _Response()

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    assert slack_session._slack_post(
        "auth.test", token="xoxc-t", cookie_header="d=xoxd-c", user_agent="Mozilla/5.0 Chrome/140"
    ) == {"ok": True}
    assert sent == {"ua": "Mozilla/5.0 Chrome/140", "cookie": "d=xoxd-c"}


def test_only_the_reviewed_write_executor_can_reach_the_session() -> None:
    """Whoever reads the stored session or its HTTP helper can spend it, and only
    a send or a mark-read Zach approved may: Slack flagged polling with it."""
    from pathlib import Path

    source = Path(__file__).resolve().parents[1] / "src" / "personal_data_warehouse"

    def files_naming(word: str) -> set[str]:
        return {str(path.relative_to(source)) for path in source.rglob("*.py") if word in path.read_text(encoding="utf-8")}

    # postgres.py defines the read; slack_session.py defines the request.
    assert files_naming("load_slack_session(") == {"postgres.py", "slack_mutations.py"}
    assert files_naming("_slack_post") >= {"slack_session.py", "slack_mutations.py"}
    assert files_naming("import _slack_post") == {"slack_mutations.py"}
    assert files_naming("FALLBACK_USER_AGENT") == {"slack_session.py"}
