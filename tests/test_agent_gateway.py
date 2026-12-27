"""Gateway mode of the agent runner: off by default, and no token anywhere it can be read.

Only the live agent tests turn it on (`live_agent_gateway`). Codex then talks
to a model gateway with a token mounted from a 0600 file, and the login copy,
copy-back and login check do not happen. The same path runs in the real image
against a stub gateway in `tests/test_agent_runner_live.py`.
"""

from __future__ import annotations

from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess

import pytest

from personal_data_warehouse import agent_runner
from personal_data_warehouse.agent_runner import (
    AgentContainerConfig,
    AgentGatewayConfig,
    AgentGatewayTokenError,
    AgentRunRequest,
    ContainerAgentRunner,
    agent_config_from_env,
    agent_run_event_rows,
    agent_run_row,
)
from tests.local_test_runtime import (
    GATEWAY_BASE_URL_ENV,
    GATEWAY_RUN_TIMEOUT_SECONDS,
    GATEWAY_TOKEN_FILE_ENV,
    LocalTestStartupError,
    SubscriptionAuthUnavailableError,
    live_agent_gateway,
    prepare_subscription_agent,
    run_subscription_smoke,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
ENTRYPOINT = REPO_ROOT / "docker" / "agent-entrypoint.sh"
FAKE_TOKEN = "fake-gateway-token-0123456789"
GATEWAY_URL = "https://gateway.example.com/openai/v1"


def write_token(path: Path, text: str = FAKE_TOKEN + "\n", *, mode: int = 0o600) -> Path:
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)
    return path


@pytest.fixture
def token_file(tmp_path) -> Path:
    return write_token(tmp_path / "gateway-token")


@pytest.fixture
def config(tmp_path) -> AgentContainerConfig:
    return AgentContainerConfig(image="pdw-agent:test", model="gpt-test", runs_dir=tmp_path / "runs")


@pytest.fixture
def gateway_config(config, token_file) -> AgentContainerConfig:
    return replace(config, gateway=AgentGatewayConfig(base_url=GATEWAY_URL, token_file=token_file))


def agent_request(**overrides) -> AgentRunRequest:
    return AgentRunRequest(**{"prompt": "hi", "schema": {"type": "object"}, "run_id": "run-1", **overrides})


class FakeDocker:
    """Records docker commands; the agent container writes `files` and prints `stdout`."""

    def __init__(self, run_dir: Path, *, stdout: str = "", stderr: str = "", files=None, returncode: int = 0) -> None:
        self.commands: list[list[str]] = []
        self.saved_to_volume: list[dict[str, bytes]] = []
        self._run_dir = run_dir
        self._completed = subprocess.CompletedProcess([], returncode, stdout=stdout, stderr=stderr)
        self._files = {"final.json": '{"ok":true}'} if files is None else files

    def __call__(self, command, **_kwargs):
        self.commands.append(command)
        if self._is_agent(command):
            for name, text in self._files.items():
                (self._run_dir / name).write_text(text, encoding="utf-8")
            return self._completed
        if command[-1].startswith("rm -rf /volume/"):
            self.saved_to_volume.append(
                {str(path.relative_to(self._run_dir)): path.read_bytes() for path in self._run_dir.rglob("*") if path.is_file()}
            )
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    @staticmethod
    def _is_agent(command: list[str]) -> bool:
        # The look at the login's expiry runs the same image, without a name.
        return "pdw-agent:test" in command and "--name" in command

    def agent_command(self) -> list[str]:
        return next(command for command in self.commands if self._is_agent(command))


# --- Off, which is what production runs ------------------------------------


def test_the_login_docker_command_is_unchanged(config) -> None:
    """The exact command production ran before gateway mode existed."""

    command = ContainerAgentRunner(config).docker_command(
        request=agent_request(extra_env={"PDW_CLIENT_NAME": "agent"}),
        provider="codex",
        model="gpt-test",
        credentials_volume="credentials-1",
    )

    env = [
        "AGENT_PROVIDER=codex",
        "AGENT_MODEL=gpt-test",
        "AGENT_REASONING_EFFORT=medium",
        "AGENT_RUN_ID=run-1",
        "AGENT_PROMPT_PATH=/agent-runs/run-1/prompt.txt",
        "AGENT_SCHEMA_PATH=/agent-runs/run-1/schema.json",
        "AGENT_FINAL_JSON_PATH=/agent-runs/run-1/final.json",
        "AGENT_FINAL_MESSAGE_PATH=/agent-runs/run-1/final.md",
        "AGENT_TOOLS_DIR=/agent-runs/run-1/tools",
        "AGENT_TOOL_MANIFEST_PATH=/agent-runs/run-1/TOOLS.md",
        "AGENT_INPUT_DIR=/agent-runs/run-1/inputs",
        "PDW_TOOL_HELP=/agent-runs/run-1/tools/pdw-tool-help",
        "PDW_VALIDATE_JSON=/agent-runs/run-1/tools/pdw-validate-json",
        "AGENT_AUTH_SOURCE=/agent-credentials/codex/auth.json",
        "AGENT_AUTH_OUTPUT=/agent-credentials/codex/auth.json",
        "CODEX_HOME=/tmp/agent-codex-home",
        "CODEX_SQLITE_HOME=/tmp/agent-codex-sqlite",
        "CLAUDE_CONFIG_DIR=/tmp/agent-claude-config",
        "HOME=/tmp/agent-home",
        "PDW_CLIENT_NAME=agent",
    ]
    assert command == [
        *["docker", "run", "--rm", "--name", "pdw-agent-run-1", "--workdir", "/agent-runs/run-1"],
        *["--network", "bridge", "--add-host", "host.docker.internal:host-gateway"],
        *["--memory", "4g", "--memory-swap", "4g", "--cpus", "2", "--pids-limit", "512"],
        *["--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only"],
        *["--tmpfs", "/tmp:rw,nosuid,size=1g", "--tmpfs", "/tmp/agent-home:rw,nosuid,size=512m"],
        *["--mount", "type=volume,src=credentials-1,dst=/agent-credentials"],
        *["--mount", "type=volume,src=pdw-agent-runs,dst=/agent-runs"],
        *[part for item in env for part in ("--env", item)],
        "pdw-agent:test",
    ]


def test_a_login_run_still_stages_and_persists_the_login(config) -> None:
    docker = FakeDocker(config.runs_dir / "run-1")

    result = ContainerAgentRunner(config, runner=docker).run(agent_request())

    assert result.status == "completed", result.error
    scripts = [command[-1] for command in docker.commands]
    stage = next(i for i, script in enumerate(scripts) if 'cp "/persistent-auth/codex/auth.json"' in script)
    agent = docker.commands.index(docker.agent_command())
    persist = next(i for i, script in enumerate(scripts) if 'cp "/run-credentials/codex/auth.json"' in script)
    assert stage < agent < persist


def test_production_settings_never_turn_gateway_mode_on(monkeypatch, token_file) -> None:
    for name in (GATEWAY_BASE_URL_ENV, "AGENT_GATEWAY_BASE_URL"):
        monkeypatch.setenv(name, GATEWAY_URL)
    for name in (GATEWAY_TOKEN_FILE_ENV, "AGENT_GATEWAY_TOKEN_FILE"):
        monkeypatch.setenv(name, str(token_file))

    assert agent_config_from_env().gateway is None
    assert AgentContainerConfig(image="pdw-agent:test").gateway is None


# --- On: the host side -----------------------------------------------------


def test_gateway_run_mounts_the_token_and_touches_no_login(gateway_config, token_file) -> None:
    docker = FakeDocker(gateway_config.runs_dir / "run-1")

    result = ContainerAgentRunner(gateway_config, runner=docker).run(agent_request())

    assert result.status == "completed", result.error
    command = docker.agent_command()
    assert f"type=bind,src={token_file},dst=/run/agent-gateway/token,readonly" in command
    assert "AGENT_GATEWAY_TOKEN_FILE=/run/agent-gateway/token" in command
    assert f"AGENT_GATEWAY_BASE_URL={GATEWAY_URL}" in command
    # Root without capabilities cannot read another user's 0600 file.
    assert command[command.index("--user") + 1] == f"{os.getuid()}:{os.getgid()}"
    everything = json.dumps(docker.commands)
    assert FAKE_TOKEN not in everything
    # The startup sweep of old volumes may run; no login volume is made, read or mounted.
    assert "AGENT_AUTH" not in everything
    assert gateway_config.auth_volume not in everything
    assert "/agent-credentials" not in everything
    assert not [command for command in docker.commands if command[:3] == ["docker", "volume", "create"]]


def test_gateway_run_does_not_wait_for_the_login_lock(gateway_config, monkeypatch) -> None:
    def refuse(*_args, **_kwargs):
        raise AssertionError("gateway mode has no login to lock")

    monkeypatch.setattr(agent_runner, "provider_auth_lock", refuse)
    docker = FakeDocker(gateway_config.runs_dir / "run-1")

    assert ContainerAgentRunner(gateway_config, runner=docker).run(agent_request()).status == "completed"


@pytest.mark.parametrize("where", ["stdout", "stderr", "final.json", "notes.txt"])
def test_a_token_the_agent_prints_or_saves_is_removed_and_fails_the_run(gateway_config, where) -> None:
    run_dir = gateway_config.runs_dir / "run-1"
    leak = json.dumps({"type": "item.completed", "text": f"token is {FAKE_TOKEN}"})
    files = {"final.json": '{"ok":true}'}
    if where not in {"stdout", "stderr"}:
        files[where] = leak
    docker = FakeDocker(run_dir, files=files, **({where: leak} if where in {"stdout", "stderr"} else {}))

    result = ContainerAgentRunner(gateway_config, runner=docker).run(agent_request())

    assert result.status == "error"
    assert "exposed the gateway token" in result.error
    assert where in result.error
    stored = repr(result) + json.dumps([agent_run_row(result), *agent_run_event_rows(result)], default=str)
    assert FAKE_TOKEN not in stored
    assert "[REDACTED]" in (stored if where in {"stdout", "stderr"} else (run_dir / where).read_text(encoding="utf-8"))
    assert all(FAKE_TOKEN.encode() not in path.read_bytes() for path in run_dir.rglob("*") if path.is_file())
    if where not in {"stdout", "stderr"}:
        # The runs volume keeps every run, so the clean copy replaces the leaked one.
        assert b"[REDACTED]" in docker.saved_to_volume[-1][where]


@pytest.mark.parametrize(
    ("text", "mode", "problem"),
    [
        (FAKE_TOKEN, 0o640, "mode 0640"),
        (FAKE_TOKEN, 0o644, "mode 0644"),
        (FAKE_TOKEN, 0o400, "mode 0400"),
        ("", 0o600, "one line"),
        ("short", 0o600, "one line"),
        (f"{FAKE_TOKEN}\n{FAKE_TOKEN}\n", 0o600, "one line"),
        (f"Bearer {FAKE_TOKEN}", 0o600, "one line"),
    ],
)
def test_a_badly_placed_token_file_stops_the_run_before_docker(gateway_config, token_file, text, mode, problem) -> None:
    write_token(token_file, text, mode=mode)
    docker = FakeDocker(gateway_config.runs_dir / "run-1")

    with pytest.raises(AgentGatewayTokenError, match=problem) as raised:
        ContainerAgentRunner(gateway_config, runner=docker).run(agent_request())

    assert docker.commands == []
    assert FAKE_TOKEN not in str(raised.value)


def test_a_token_path_that_is_not_a_regular_file_is_refused(gateway_config, token_file, tmp_path) -> None:
    link = tmp_path / "link"
    link.symlink_to(token_file)
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo, 0o600)
    for path in (link, fifo, tmp_path, tmp_path / "absent"):
        broken = replace(gateway_config, gateway=AgentGatewayConfig(base_url=GATEWAY_URL, token_file=path))
        with pytest.raises(AgentGatewayTokenError):
            ContainerAgentRunner(broken, runner=FakeDocker(tmp_path)).run(agent_request())


def test_gateway_mode_is_codex_only(gateway_config) -> None:
    with pytest.raises(ValueError, match="codex"):
        ContainerAgentRunner(gateway_config).run(agent_request(provider="claude"))


@pytest.mark.parametrize(
    "url",
    [
        "",
        "gateway.example.com/v1",
        "http://gateway.example.com/v1",
        "https://user:pass@gateway.example.com/v1",
        "https://gateway.example.com/v1?key=value",
        'https://gateway.example.com/v1"',
    ],
)
def test_the_gateway_address_must_be_a_plain_https_url(url, token_file) -> None:
    with pytest.raises(ValueError, match="gateway address"):
        AgentGatewayConfig(base_url=url, token_file=token_file)


# --- The entrypoint --------------------------------------------------------


@pytest.fixture
def entrypoint(tmp_path):
    """Runs the entrypoint with a fake codex that records its argv and environment."""

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_codex = bin_dir / "codex"
    fake_codex.write_text(
        """#!/bin/sh
printf '%s\\n' "$@" > "$RECORD_DIR/argv"
env > "$RECORD_DIR/env"
ls -A "$CODEX_HOME" > "$RECORD_DIR/codex-home"
printf '{"ok":true}' > "$AGENT_FINAL_MESSAGE_PATH"
exit "${FAKE_CODEX_EXIT:-0}"
""",
        encoding="utf-8",
    )
    fake_codex.chmod(0o755)
    (tmp_path / "prompt.txt").write_text("hi", encoding="utf-8")
    (tmp_path / "schema.json").write_text("{}", encoding="utf-8")
    (tmp_path / "login.json").write_text("login", encoding="utf-8")

    def run(**env: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["sh", str(ENTRYPOINT)],
            env={
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "RECORD_DIR": str(tmp_path),
                "AGENT_MODEL": "gpt-test",
                "AGENT_PROMPT_PATH": str(tmp_path / "prompt.txt"),
                "AGENT_SCHEMA_PATH": str(tmp_path / "schema.json"),
                "AGENT_FINAL_MESSAGE_PATH": str(tmp_path / "final.md"),
                "AGENT_FINAL_JSON_PATH": str(tmp_path / "final.json"),
                "CODEX_HOME": str(tmp_path / "codex-home-dir"),
                "CODEX_SQLITE_HOME": str(tmp_path / "sqlite"),
                "CLAUDE_CONFIG_DIR": str(tmp_path / "claude"),
                "HOME": str(tmp_path / "home"),
                **env,
            },
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )

    return run


def codex_argv(tmp_path: Path, *extra: str) -> list[str]:
    return [
        *["exec", "--json", "--skip-git-repo-check", "--dangerously-bypass-approvals-and-sandbox"],
        *["-c", "shell_environment_policy.inherit=all", "-c", "model_reasoning_effort=medium"],
        *extra,
        *["--model", "gpt-test", "--output-last-message", str(tmp_path / "final.md")],
        *["--output-schema", str(tmp_path / "schema.json"), "-"],
    ]


def test_the_login_entrypoint_is_unchanged(entrypoint, tmp_path) -> None:
    completed = entrypoint(AGENT_AUTH_SOURCE=str(tmp_path / "login.json"), AGENT_AUTH_OUTPUT=str(tmp_path / "out.json"))

    assert (completed.returncode, completed.stdout, completed.stderr) == (0, "", "")
    assert (tmp_path / "argv").read_text(encoding="utf-8").splitlines() == codex_argv(tmp_path)
    assert (tmp_path / "codex-home").read_text(encoding="utf-8").split() == ["auth.json"]
    assert (tmp_path / "out.json").read_text(encoding="utf-8") == "login"
    assert "GATEWAY" not in (tmp_path / "env").read_text(encoding="utf-8")


def test_the_login_entrypoint_still_refuses_to_start_without_a_login(entrypoint, tmp_path) -> None:
    no_source = entrypoint()
    no_output = entrypoint(AGENT_AUTH_SOURCE=str(tmp_path / "login.json"))

    assert (no_source.returncode, no_source.stderr) == (
        2,
        "AGENT_AUTH_SOURCE does not contain a provider credential\n",
    )
    assert (no_output.returncode, no_output.stderr) == (2, "AGENT_AUTH_OUTPUT is not set\n")
    assert not (tmp_path / "argv").exists()


def test_the_login_entrypoint_returns_the_login_when_codex_fails(entrypoint, tmp_path) -> None:
    completed = entrypoint(
        AGENT_AUTH_SOURCE=str(tmp_path / "login.json"),
        AGENT_AUTH_OUTPUT=str(tmp_path / "out.json"),
        FAKE_CODEX_EXIT="7",
    )

    assert completed.returncode == 7
    assert (tmp_path / "out.json").read_text(encoding="utf-8") == "login"


def test_the_gateway_entrypoint_gives_codex_the_token_only_through_its_environment(
    entrypoint, tmp_path, token_file
) -> None:
    completed = entrypoint(AGENT_GATEWAY_BASE_URL=GATEWAY_URL, AGENT_GATEWAY_TOKEN_FILE=str(token_file))

    assert (completed.returncode, completed.stdout, completed.stderr) == (0, "", "")
    assert (tmp_path / "argv").read_text(encoding="utf-8").splitlines() == codex_argv(
        tmp_path,
        *["-c", 'shell_environment_policy.exclude=["AGENT_GATEWAY_TOKEN"]'],
        *["-c", 'model_provider="gateway"'],
        *["-c", 'model_providers.gateway.name="gateway"'],
        *["-c", f'model_providers.gateway.base_url="{GATEWAY_URL}"'],
        *["-c", 'model_providers.gateway.wire_api="responses"'],
        *["-c", 'model_providers.gateway.env_key="AGENT_GATEWAY_TOKEN"'],
    )
    assert f"AGENT_GATEWAY_TOKEN={FAKE_TOKEN}" in (tmp_path / "env").read_text(encoding="utf-8").splitlines()
    assert (tmp_path / "codex-home").read_text(encoding="utf-8") == ""
    assert json.loads((tmp_path / "final.json").read_text(encoding="utf-8")) == {"ok": True}


def test_the_gateway_entrypoint_reports_codexs_own_failure(entrypoint, token_file) -> None:
    completed = entrypoint(
        AGENT_GATEWAY_BASE_URL=GATEWAY_URL, AGENT_GATEWAY_TOKEN_FILE=str(token_file), FAKE_CODEX_EXIT="7"
    )

    assert (completed.returncode, completed.stderr) == (7, "")


def test_the_gateway_entrypoint_refuses_a_bad_setup_without_starting_codex(entrypoint, tmp_path, token_file) -> None:
    loose = write_token(tmp_path / "loose", mode=0o644)
    empty = write_token(tmp_path / "empty", "")
    link = tmp_path / "link"
    link.symlink_to(token_file)
    good = {"AGENT_GATEWAY_BASE_URL": GATEWAY_URL, "AGENT_GATEWAY_TOKEN_FILE": str(token_file)}
    for change in (
        {"AGENT_GATEWAY_BASE_URL": ""},
        {"AGENT_GATEWAY_TOKEN_FILE": ""},
        {"AGENT_GATEWAY_TOKEN_FILE": str(tmp_path / "absent")},
        {"AGENT_GATEWAY_TOKEN_FILE": str(loose)},
        {"AGENT_GATEWAY_TOKEN_FILE": str(empty)},
        {"AGENT_GATEWAY_TOKEN_FILE": str(link)},
        {"AGENT_PROVIDER": "claude"},
    ):
        completed = entrypoint(**{**good, **change})
        assert completed.returncode == 2, change
        assert "gateway" in completed.stderr.lower(), change
        assert FAKE_TOKEN not in completed.stdout + completed.stderr
    assert not (tmp_path / "argv").exists()


# --- The test settings that turn it on, and skip versus fail ----------------


@pytest.fixture
def settings_file(tmp_path) -> Path:
    return tmp_path / "live-agent-gateway.env"


def test_no_gateway_settings_means_the_login_path(settings_file) -> None:
    assert live_agent_gateway({}, settings_file=settings_file) is None


def test_gateway_settings_come_from_the_file_and_the_environment_wins(settings_file, token_file) -> None:
    settings_file.write_text(
        f"{GATEWAY_BASE_URL_ENV}={GATEWAY_URL}\n{GATEWAY_TOKEN_FILE_ENV}={token_file}\n", encoding="utf-8"
    )

    assert live_agent_gateway({}, settings_file=settings_file) == AgentGatewayConfig(GATEWAY_URL, token_file)
    other = "https://other.example.com/v1"
    assert live_agent_gateway({GATEWAY_BASE_URL_ENV: other}, settings_file=settings_file).base_url == other


def test_no_token_set_skips_and_says_what_is_missing(settings_file, tmp_path) -> None:
    absent = tmp_path / "absent"
    for env, missing in (
        ({GATEWAY_BASE_URL_ENV: GATEWAY_URL}, [GATEWAY_TOKEN_FILE_ENV]),
        ({GATEWAY_BASE_URL_ENV: GATEWAY_URL, GATEWAY_TOKEN_FILE_ENV: str(absent)}, [str(absent)]),
        ({GATEWAY_TOKEN_FILE_ENV: str(absent)}, [str(absent), GATEWAY_BASE_URL_ENV]),
    ):
        with pytest.raises(SubscriptionAuthUnavailableError) as raised:
            live_agent_gateway(env, settings_file=settings_file)
        assert all(part in str(raised.value) for part in missing)


def test_a_token_that_is_set_but_unusable_fails_and_never_skips(settings_file, tmp_path, token_file) -> None:
    loose = write_token(tmp_path / "loose", mode=0o644)
    empty = write_token(tmp_path / "empty", "")
    dangling = tmp_path / "dangling"
    dangling.symlink_to(tmp_path / "absent")
    for env in (
        {GATEWAY_TOKEN_FILE_ENV: str(token_file)},
        {GATEWAY_TOKEN_FILE_ENV: str(token_file), GATEWAY_BASE_URL_ENV: "http://gateway.example.com"},
        *({GATEWAY_TOKEN_FILE_ENV: str(path), GATEWAY_BASE_URL_ENV: GATEWAY_URL} for path in (loose, empty, dangling)),
    ):
        with pytest.raises(LocalTestStartupError) as raised:
            live_agent_gateway(env, settings_file=settings_file)
        assert not isinstance(raised.value, SubscriptionAuthUnavailableError)
        assert FAKE_TOKEN not in str(raised.value)


def test_with_a_token_the_login_is_not_checked(config, token_file, settings_file) -> None:
    def refuse(*_args, **_kwargs):
        raise AssertionError("gateway mode must not check the login")

    env = {GATEWAY_BASE_URL_ENV: GATEWAY_URL, GATEWAY_TOKEN_FILE_ENV: str(token_file)}
    prepared = prepare_subscription_agent(config, env, settings_file=settings_file, runner=refuse)

    assert prepared.gateway == AgentGatewayConfig(GATEWAY_URL, token_file)


def test_an_unreachable_gateway_cannot_hold_the_suite_for_the_production_timeout(
    config, token_file, settings_file
) -> None:
    """Codex waits for the network for as long as it is allowed to run."""

    env = {GATEWAY_BASE_URL_ENV: GATEWAY_URL, GATEWAY_TOKEN_FILE_ENV: str(token_file)}

    def timeout(configured: int) -> int:
        asked = replace(config, timeout_seconds=configured)
        return prepare_subscription_agent(asked, env, settings_file=settings_file).timeout_seconds

    assert timeout(1800) == GATEWAY_RUN_TIMEOUT_SECONDS <= 300
    assert timeout(20) == 20


def test_without_settings_the_skip_names_the_login_and_the_gateway_settings(config, settings_file) -> None:
    def no_login(command, **_kwargs):
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="")

    with pytest.raises(SubscriptionAuthUnavailableError) as raised:
        prepare_subscription_agent(config, {}, settings_file=settings_file, runner=no_login)

    reason = str(raised.value)
    assert "personal-data-warehouse-agent-auth login codex" in reason
    assert GATEWAY_BASE_URL_ENV in reason and GATEWAY_TOKEN_FILE_ENV in reason


def test_claude_keeps_the_login_path_when_a_gateway_is_configured(config, token_file, settings_file) -> None:
    logged_in = replace(config, provider="claude")
    env = {GATEWAY_BASE_URL_ENV: GATEWAY_URL, GATEWAY_TOKEN_FILE_ENV: str(token_file)}

    prepared = prepare_subscription_agent(
        logged_in, env, settings_file=settings_file, runner=lambda c, **_k: subprocess.CompletedProcess(c, 0, "", "")
    )

    assert prepared == logged_in


def test_a_gateway_failure_is_a_result_to_fail_on_even_when_it_reads_like_an_expired_login(gateway_config) -> None:
    """The login path skips on this text; with a token set it must reach the test's assert."""

    docker = FakeDocker(
        gateway_config.runs_dir / "run-1",
        stdout='{"type":"error","message":"401: not logged in, please log out and sign in again"}',
        files={},
        returncode=1,
    )

    result = run_subscription_smoke(
        gateway_config,
        agent_request(),
        runner_factory=lambda config: ContainerAgentRunner(config, runner=docker),
        expired_cache={(gateway_config.auth_volume, "codex"): "an earlier login skip"},
    )

    assert result.status == "error"
    assert "not logged in" in result.error
