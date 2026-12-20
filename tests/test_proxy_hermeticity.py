"""The suite ignores proxy variables set in the environment that launched it.

Sandboxed agents run `uv run pytest` with HTTP(S)_PROXY pointing at an egress
gateway. httplib2 then refuses local requests ("Proxy support missing but
proxy use was requested!") and other clients try to reach the gateway, so the
same code passed or failed depending on who ran it. A test that needs a proxy
sets one itself with monkeypatch.
"""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

from tests.conftest import PROXY_ENVIRONMENT_VARIABLES

ROOT = Path(__file__).resolve().parents[1]
UNROUTABLE_PROXY = "http://127.0.0.1:9"


def _ambient_proxy_environment() -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("PYTEST_", "PDW_FAST_", "PDW_TEST_"))
        and key not in {"POSTGRES_DATABASE_URL"}
    }
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "GRPC_PROXY"):
        env[name] = UNROUTABLE_PROXY
        env[name.lower()] = UNROUTABLE_PROXY
    env["NO_PROXY"] = env["no_proxy"] = "example.invalid"
    return env


def test_drive_storage_tests_pass_with_an_unroutable_ambient_proxy() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--unit-only",
            "-n",
            "0",
            "-p",
            "no:cacheprovider",
            "-q",
            "tests/test_apple_voice_memos_google_drive_storage.py",
        ],
        cwd=ROOT,
        env=_ambient_proxy_environment(),
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )

    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
    assert "3 passed" in result.stdout


def test_no_proxy_variable_reaches_a_test() -> None:
    leaked = sorted(name for name in PROXY_ENVIRONMENT_VARIABLES if name in os.environ)

    assert leaked == []


def test_a_test_can_still_set_a_proxy_itself(monkeypatch) -> None:
    monkeypatch.setenv("HTTPS_PROXY", UNROUTABLE_PROXY)

    assert os.environ["HTTPS_PROXY"] == UNROUTABLE_PROXY
