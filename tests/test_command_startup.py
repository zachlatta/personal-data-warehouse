"""Exercise the shipped entry points without accounts, a database or a running service."""

import ast
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from importlib.metadata import EntryPoint
import io
from pathlib import Path
import runpy
import subprocess
import sys
import tomllib
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"


def _check_help(name, start):
    sys.argv = [name, "--help"]
    output = io.StringIO()
    with redirect_stdout(output), redirect_stderr(output), pytest.raises(SystemExit) as exit:
        start()
    expected = 2 if name == "personal_data_warehouse.simplefin_sync" else 0
    assert exit.value.code == expected and "usage:" in output.getvalue().lower(), (name, output.getvalue())


def _start_module(module):
    def start():
        runpy.run_module(module, run_name="__main__", alter_sys=True)

    if module in {
        "personal_data_warehouse.agent_sessions_landing_worker",
        "personal_data_warehouse.upstream_mutation_worker",
        "personal_data_warehouse.voice_memo_landing_worker",
    }:
        # Deliver a stop as soon as the worker registers its handler, before the first poll.
        with patch("signal.signal", side_effect=lambda sig, handler: handler(sig, None)) as register:
            start()
            register.assert_called()
    elif module == "personal_data_warehouse.dagster_bootstrap":
        with patch("personal_data_warehouse.agent_runner.sweep_stale_credentials_volumes", return_value=[]) as sweep:
            start()
            sweep.assert_called_once()
    else:
        _check_help(module, start)


def _start_python_commands():
    scripts = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["scripts"]
    entries = [EntryPoint(name, target, "console_scripts") for name, target in scripts.items()]
    modules = {entry.module for entry in entries}
    for path in sorted(SRC.rglob("*.py")):
        source = path.read_text()
        module = ".".join(path.relative_to(SRC).with_suffix("").parts).removesuffix(".__init__")
        if "__main__" not in source and path.stem != "__main__" and module not in modules:
            continue
        tree = ast.parse(source, filename=str(path))
        # --help exits at parse_args. Resolve even imports in functions after that point,
        # using Python's own handling of relative imports and imported names.
        for node in ast.walk(tree):
            if isinstance(node, (ast.Import, ast.ImportFrom)) and node.col_offset:
                code = compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec")
                exec(code, {"__package__": ".".join(path.parent.relative_to(SRC).parts)})
        if path.stem == "__main__" or any(
            isinstance(stmt, ast.If) and "__main__" in ast.unparse(stmt.test) for stmt in tree.body
        ):
            _start_module(module)
    for entry in entries:
        _check_help(entry.name, entry.load())


def _check_python_commands(tmp_path):
    # One interpreter amortizes the imports and keeps settings and signal handlers out of pytest.
    subprocess.run(
        [sys.executable, __file__],
        cwd=tmp_path,
        env={
            "HOME": str(tmp_path),
            "PYTHONPATH": str(SRC),
            "PYTHON_DOTENV_DISABLED": "1",
            "DAGSTER_BOOT_CLEAR_IN_PROGRESS_RUNS": "0",
        },
        check=True,
        timeout=60,
    )


def _check_go_command(command, tmp_path):
    from tests.go_test_runner import compiled_go_binary

    try:
        binary = compiled_go_binary(f"./{command}")
    except subprocess.CalledProcessError as error:
        pytest.fail(error.stderr)
    result = subprocess.run(
        [binary, "--help"], cwd=tmp_path, env={"HOME": str(tmp_path)}, capture_output=True, text=True, timeout=10
    )
    if command.name == "pdw-mcp":
        # The server has no help flag. It must reach configuration validation before connecting.
        assert result.returncode == 1 and "missing required env vars" in result.stderr, result
    else:
        assert result.returncode == 0 and (result.stdout or result.stderr), result


def test_commands_start(tmp_path):
    app = ROOT / "app"
    # Overlap Python imports and independent links even on a fresh checkout.
    with ThreadPoolExecutor(max_workers=3) as pool:
        checks = [pool.submit(_check_python_commands, tmp_path)]
        commands = subprocess.check_output(
            ["go", "list", "-find", "-f", '{{if eq .Name "main"}}{{.Dir}}{{end}}', "./..."],
            cwd=app,
            text=True,
            timeout=300,
        ).splitlines()
        assert commands
        for directory in commands:
            checks.append(pool.submit(_check_go_command, Path(directory).relative_to(app), tmp_path))
        for check in checks:
            check.result()


if __name__ == "__main__":
    with patch("socket.socket.connect", side_effect=AssertionError("unexpected network connection")):
        _start_python_commands()
