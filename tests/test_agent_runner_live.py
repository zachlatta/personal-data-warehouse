from __future__ import annotations

from dataclasses import replace
import json
import os
import shutil
import subprocess
import uuid

import pytest

from personal_data_warehouse.agent_runner import (
    DEFAULT_AGENT_MODEL,
    DEFAULT_AGENT_REASONING_EFFORT,
    AgentContainerConfig,
    AgentRunRequest,
    ContainerAgentRunner,
    agent_container_name,
    agent_run_event_rows,
    agent_run_row,
    ensure_agent_image,
    write_builtin_cli_tools,
)
from personal_data_warehouse.agent_tool_proxy import WarehouseAppConfig, run_agent_tool_proxy
from tests.agent_gateway_stub import StubModelGateway, assistant_message, run_command
from tests.local_test_runtime import (
    GATEWAY_BASE_URL_ENV,
    GATEWAY_TOKEN_FILE_ENV,
    LocalTestStartupError,
    SubscriptionAuthUnavailableError,
    prepare_subscription_agent,
    run_subscription_smoke,
)
from tests.warehouse_app_stub import StubWarehouseApp


pytestmark = pytest.mark.local_integration


def live_agent_config(tmp_path) -> AgentContainerConfig:
    image = ensure_agent_image()
    return AgentContainerConfig(
        image=image,
        provider=os.getenv("AGENT_PROVIDER", "codex"),
        model=os.getenv("AGENT_MODEL", DEFAULT_AGENT_MODEL),
        reasoning_effort=os.getenv("AGENT_REASONING_EFFORT", DEFAULT_AGENT_REASONING_EFFORT),
        auth_volume=os.getenv("AGENT_AUTH_VOLUME", "pdw-agent-auth"),
        runs_volume=os.getenv("AGENT_RUNS_VOLUME", "pdw-agent-runs"),
        runs_dir=tmp_path,
        timeout_seconds=int(os.getenv("AGENT_TIMEOUT_SECONDS", "1800")),
    )


def require_docker() -> None:
    if not shutil.which("docker"):
        pytest.fail(
            "Docker CLI is required for local agent integration tests; "
            "install/start Docker or explicitly use `uv run pytest --unit-only`",
            pytrace=False,
        )
    try:
        completed = subprocess.run(
            ["docker", "info"],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        completed = None
    if completed is None or completed.returncode != 0:
        pytest.fail(
            "Docker daemon is required for local agent integration tests; "
            "start Docker or explicitly use `uv run pytest --unit-only`",
            pytrace=False,
        )


@pytest.fixture(scope="module")
def subscription_agent_config(tmp_path_factory):
    require_docker()
    config = live_agent_config(tmp_path_factory.mktemp("subscription-agent"))
    try:
        return prepare_subscription_agent(config, os.environ)
    except SubscriptionAuthUnavailableError as error:
        pytest.skip(str(error))
    except LocalTestStartupError as error:
        pytest.fail(str(error), pytrace=False)


@pytest.mark.docker_agent
def test_live_agent_image_has_clis_and_no_socket(tmp_path) -> None:
    require_docker()
    config = live_agent_config(tmp_path)

    completed = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--mount",
            f"type=volume,src={config.auth_volume},dst=/agent-auth",
            config.image,
            "sh",
            "-lc",
            "command -v codex && command -v claude && test ! -S /var/run/docker.sock && test -d /agent-auth",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )

    assert completed.returncode == 0, completed.stderr


@pytest.mark.docker_agent
def test_live_agent_builtin_cli_tools_are_available_on_path(tmp_path) -> None:
    require_docker()
    config = live_agent_config(tmp_path)
    write_builtin_cli_tools(tmp_path)
    (tmp_path / "candidate.json").write_text('{"ok":true,"message":"tool smoke"}', encoding="utf-8")
    (tmp_path / "schema.json").write_text(
        json.dumps(
            {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "ok": {"type": "boolean"},
                    "message": {"type": "string"},
                },
                "required": ["ok", "message"],
            }
        ),
        encoding="utf-8",
    )

    completed = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--mount",
            f"type=bind,src={tmp_path.resolve()},dst=/run",
            "--env",
            "AGENT_TOOL_MANIFEST_PATH=/run/TOOLS.md",
            config.image,
            "sh",
            "-lc",
            (
                "export PATH=/run/tools:$PATH"
                " && command -v pdw-validate-json"
                " && pdw-tool-help | grep pdw-validate-json"
                " && pdw-validate-json /run/candidate.json /run/schema.json"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )

    assert completed.returncode == 0, completed.stderr
    assert "pdw-validate-json" in completed.stdout
    assert "ok" in completed.stdout


@pytest.mark.docker_agent
def test_live_agent_pdw_cli_reaches_the_warehouse_through_the_host_proxy(tmp_path) -> None:
    """The image's real `pdw` must work against the per-run proxy end to end.

    Everything here is exercised for real except the app itself, which is a
    local stub: the container's binary, its env-only auth, the proxy hop, and
    the container->host network path that Docker networking gets wrong most
    often.
    """

    require_docker()
    config = live_agent_config(tmp_path)

    app = StubWarehouseApp(
        responses={"sql": {"rows": "answer\n42", "total_rows": 1, "format": "csv"}},
        tools=[{"name": "sql", "title": "Run SQL", "description": "", "input_schema": {}}],
    )
    try:
        with run_agent_tool_proxy(app=WarehouseAppConfig(base_url=app.base_url, token="live-test-token")) as env:
            completed = subprocess.run(
                [
                    "docker",
                    "run",
                    "--rm",
                    "--add-host",
                    "host.docker.internal:host-gateway",
                    "--env",
                    f"PDW_API_URL={env['PDW_API_URL']}",
                    "--env",
                    f"PDW_SECRET_TOKEN={env['PDW_SECRET_TOKEN']}",
                    "--env",
                    f"PDW_CLIENT_NAME={env['PDW_CLIENT_NAME']}",
                    "--env",
                    f"PDW_NO_AUTO_UPDATE={env['PDW_NO_AUTO_UPDATE']}",
                    config.image,
                    "sh",
                    "-lc",
                    "command -v pdw && pdw sql -q 'live smoke' --output csv 'SELECT 42 AS answer'",
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=120,
            )
    finally:
        app.close()

    assert completed.returncode == 0, completed.stderr
    assert "/usr/local/bin/pdw" in completed.stdout
    assert "answer\n42" in completed.stdout


@pytest.mark.docker_agent
def test_live_agent_pdw_cli_cannot_reach_blocked_tools(tmp_path) -> None:
    require_docker()
    config = live_agent_config(tmp_path)

    app = StubWarehouseApp(responses={"propose_mutation": {"proposal_id": "should-never-be-reached"}})
    try:
        with run_agent_tool_proxy(app=WarehouseAppConfig(base_url=app.base_url, token="live-test-token")) as env:
            completed = subprocess.run(
                [
                    "docker",
                    "run",
                    "--rm",
                    "--add-host",
                    "host.docker.internal:host-gateway",
                    "--env",
                    f"PDW_API_URL={env['PDW_API_URL']}",
                    "--env",
                    f"PDW_SECRET_TOKEN={env['PDW_SECRET_TOKEN']}",
                    "--env",
                    f"PDW_CLIENT_NAME={env['PDW_CLIENT_NAME']}",
                    "--env",
                    f"PDW_NO_AUTO_UPDATE={env['PDW_NO_AUTO_UPDATE']}",
                    config.image,
                    "sh",
                    "-lc",
                    "pdw call propose_mutation --data '{}'",
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=120,
            )
    finally:
        app.close()

    assert completed.returncode != 0
    assert "tool_not_found" in completed.stderr
    assert app.tool_call_paths() == []


# Random, so finding it anywhere means this run put it there.
STUB_TOKEN = f"stub-gateway-token-{uuid.uuid4().hex}"
SMOKE_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "properties": {"ok": {"type": "boolean"}, "message": {"type": "string"}},
    "required": ["ok", "message"],
}


@pytest.fixture
def runs_volume():
    name = f"pdw-test-agent-runs-{uuid.uuid4().hex}"
    subprocess.run(["docker", "volume", "create", name], capture_output=True, check=True, timeout=60)
    yield name
    subprocess.run(["docker", "volume", "rm", "-f", name], capture_output=True, check=False, timeout=60)


@pytest.fixture
def gateway_run(tmp_path, runs_volume):
    """Runs a smoke exactly as the subscription tests do, against a stub gateway.

    Returns the result and everything the run left where a token could be read.
    """
    require_docker()
    token_file = tmp_path / "gateway-token"
    token_file.touch(mode=0o600)
    token_file.write_text(STUB_TOKEN + "\n", encoding="utf-8")

    def run(gateway: StubModelGateway, *, on_container=lambda name: None, max_retries: int | None = None):
        settings_file = tmp_path / "live-agent-gateway.env"
        settings_file.write_text(
            f"{GATEWAY_BASE_URL_ENV}={gateway.base_url()}\n{GATEWAY_TOKEN_FILE_ENV}={token_file}\n", encoding="utf-8"
        )
        config = replace(live_agent_config(tmp_path / "runs"), provider="codex", runs_volume=runs_volume)
        config = prepare_subscription_agent(config, {}, settings_file=settings_file)
        request = AgentRunRequest(prompt="stub smoke", schema=SMOKE_SCHEMA, task_type="stub_gateway_smoke_test")
        on_container(agent_container_name(request.run_id))
        codex_home_mount: list[str] = []
        if max_retries is not None:
            codex_home = tmp_path / f"codex-home-{request.run_id}"
            codex_home.mkdir()
            codex_home.chmod(0o777)
            codex_cfg = codex_home / "config.toml"
            codex_cfg.write_text(
                f"[model_providers.gateway]\nrequest_max_retries = {max_retries}\nstream_max_retries = {max_retries}\n",
                encoding="utf-8",
            )
            codex_cfg.chmod(0o644)
            codex_home_mount = ["--mount", f"type=bind,src={codex_home},dst=/tmp/agent-codex-home"]
        commands: list[list[str]] = []

        def recording_run(command, **kwargs):
            cmd = list(command)
            if codex_home_mount and len(cmd) >= 2 and cmd[0] == "docker" and cmd[1] == "run":
                cmd[2:2] = codex_home_mount
            commands.append(cmd)
            return subprocess.run(cmd, **kwargs)

        result = run_subscription_smoke(
            config, request, runner_factory=lambda item: ContainerAgentRunner(item, runner=recording_run)
        )
        volume_files = subprocess.run(
            ["docker", "run", "--rm", "--mount", f"type=volume,src={runs_volume},dst=/runs,readonly"]
            + ["alpine:3.20", "sh", "-c", "find /runs -type f -exec cat {} +"],
            capture_output=True,
            check=True,
            timeout=60,
        ).stdout
        assert b"stub smoke" in volume_files
        run_dir = tmp_path / "runs" / request.run_id
        return result, {
            "docker commands": json.dumps(commands),
            "result": repr(result),
            "stored rows": json.dumps([agent_run_row(result), *agent_run_event_rows(result)], default=str),
            "run files": "".join(path.read_text("utf-8") for path in run_dir.rglob("*") if path.is_file()),
            "runs volume": volume_files.decode(),
        }

    return run


@pytest.mark.docker_agent
def test_live_gateway_run_works_end_to_end_and_never_shows_the_token(gateway_run, caplog) -> None:
    """Host settings, mounted token, entrypoint and the image's own Codex, with no real token.

    The model's first command prints its environment, which is how a token in
    Codex's own environment would reach the run events.
    """
    answer = '{"ok":true,"message":"cli tool smoke test"}'
    container = []
    seen_while_running = {}

    def inspect_then_call_a_tool(_body):
        for name, command in {
            "docker inspect": ["docker", "inspect", container[0]],
            "docker top": ["docker", "top", container[0], "-eo", "pid,args"],
            "host processes": ["ps", "-eo", "args"],
        }.items():
            seen_while_running[name] = subprocess.run(
                command, capture_output=True, text=True, check=True, timeout=30
            ).stdout
        return run_command(
            f"env && printf '%s' '{answer}' > candidate.json"
            ' && "$PDW_VALIDATE_JSON" candidate.json "$AGENT_SCHEMA_PATH" && ls "$CODEX_HOME"'
        )

    with StubModelGateway(
        token=STUB_TOKEN, script=[inspect_then_call_a_tool, assistant_message(answer)]
    ) as gateway:
        result, left_behind = gateway_run(gateway, on_container=container.append)

    assert result.status == "completed", result.error
    assert result.final_output_json == json.loads(answer)
    requests = gateway.model_requests()
    assert len(requests) == 2
    assert all(request.authorized and request.body["model"] == result.model for request in requests)
    # Real evidence was looked at: Codex ran the command with its whole
    # environment, and the inspected container is the gateway one.
    output = "\n".join(event.text for event in result.events)
    assert "AGENT_GATEWAY_BASE_URL=" in output and "PDW_VALIDATE_JSON=" in output
    assert "auth.json" not in output
    assert "/run/agent-gateway/token" in seen_while_running["docker inspect"]
    assert "model_providers.gateway.env_key" in seen_while_running["docker top"]
    for where, text in {**left_behind, **seen_while_running, "logs": caplog.text}.items():
        assert STUB_TOKEN not in text, f"the token is readable in the {where}"
    assert "AGENT_AUTH" not in left_behind["docker commands"]
    assert "pdw-agent-auth" not in left_behind["docker commands"]


@pytest.mark.docker_agent
def test_live_gateway_run_that_reads_the_token_file_is_redacted_and_fails(gateway_run) -> None:
    steal = run_command('tee stolen.txt < "$AGENT_GATEWAY_TOKEN_FILE"')
    with StubModelGateway(
        token=STUB_TOKEN, script=[steal, assistant_message('{"ok":true,"message":"done"}')]
    ) as gateway:
        result, left_behind = gateway_run(gateway)

    assert result.status == "error"
    assert "exposed the gateway token (redacted) in: stdout, stolen.txt" in result.error
    for where, text in left_behind.items():
        assert STUB_TOKEN not in text, f"the token is readable in the {where}"


@pytest.mark.docker_agent
@pytest.mark.parametrize(("accepted_token", "status"), [("a-different-token", 200), (STUB_TOKEN, 500)], ids=["401", "500"])
def test_live_gateway_refusal_is_a_failed_run_and_not_a_skip(gateway_run, accepted_token, status) -> None:
    with StubModelGateway(token=accepted_token, status=status) as gateway:
        try:
            result, left_behind = gateway_run(gateway, max_retries=0)
        except pytest.skip.Exception as skipped:
            pytest.fail(f"a gateway failure was skipped: {skipped}")

    assert result.status == "error"
    assert result.exit_code == 1
    assert gateway.model_requests()
    assert STUB_TOKEN not in json.dumps(left_behind)


@pytest.mark.subscription_agent
def test_live_agent_subscription_smoke_returns_schema_json(subscription_agent_config) -> None:
    config = subscription_agent_config

    result = run_subscription_smoke(
        config,
        AgentRunRequest(
            prompt='Return JSON exactly like {"ok":true,"message":"subscription smoke test"}.',
            schema={
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "ok": {"type": "boolean"},
                    "message": {"type": "string"},
                },
                "required": ["ok", "message"],
            },
            task_type="live_subscription_smoke_test",
        ),
    )

    assert result.status == "completed", result.error
    assert result.final_output_json["ok"] is True
    assert "smoke" in result.final_output_json["message"].lower()


@pytest.mark.subscription_agent
def test_live_agent_can_use_builtin_cli_tool_before_final_json(subscription_agent_config) -> None:
    config = subscription_agent_config

    result = run_subscription_smoke(
        config,
        AgentRunRequest(
            prompt=(
                "Use bash to write a file named candidate.json containing exactly "
                '{"ok":true,"message":"cli tool smoke test"}. '
                "Then run: \"$PDW_VALIDATE_JSON\" candidate.json \"$AGENT_SCHEMA_PATH\". "
                "After the command succeeds, return the same JSON object as your final answer."
            ),
            schema={
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "ok": {"type": "boolean"},
                    "message": {"type": "string"},
                },
                "required": ["ok", "message"],
            },
            task_type="live_cli_tool_smoke_test",
        ),
    )

    assert result.status == "completed", result.error
    assert result.final_output_json["ok"] is True
    assert "cli tool" in result.final_output_json["message"].lower()
    assert any("PDW_VALIDATE_JSON" in event.text for event in result.events)
