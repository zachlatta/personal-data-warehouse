"""The Muse hook script: runs `pdw ingest muse`, posts a heartbeat, never wakes the model."""

from __future__ import annotations

from pathlib import Path
import subprocess

HOOK = Path(__file__).resolve().parents[1] / "ops" / "muse" / "pdw-ingest-hook.sh"

FAKE_RUNTIME = """
silent() { printf 'HATCH_HOOK_RESULT:silent:%s\\n' "${1-}"; exit 0; }
wake() { printf 'HATCH_HOOK_RESULT:wake:%s\\n' "${1-}"; exit 0; }
"""


def _home(tmp_path: Path, *, ingest_rc: int, update_rc: int = 0) -> tuple[Path, Path]:
    home = tmp_path / "hatch"
    (home / ".local" / "bin").mkdir(parents=True)
    (home / ".config" / "pdw").mkdir(parents=True)
    (home / ".config" / "pdw" / "muse.env").write_text("MUSE_ACCOUNT=z@example.test\n")
    calls = tmp_path / "calls.log"
    pdw = home / ".local" / "bin" / "pdw"
    pdw.write_text(
        "#!/usr/bin/env bash\n"
        f'printf "%s|MUSE_ACCOUNT=%s|NO_UPDATE=%s|HOME=%s\\n" "$*" "${{MUSE_ACCOUNT:-}}" "${{PDW_NO_AUTO_UPDATE:-}}" "$HOME" >> {calls}\n'
        'if [ "$1" = ingest ]; then echo "Muse upload complete: transcripts=1"; '
        f'[ {ingest_rc} -ne 0 ] && echo "pdw ingest muse: boom" >&2; exit {ingest_rc}; fi\n'
        f'if [ "$1" = update ]; then exit {update_rc}; fi\n'
        "exit 0\n"
    )
    pdw.chmod(0o755)
    runtime = tmp_path / "runtime.sh"
    runtime.write_text(FAKE_RUNTIME)
    return home, runtime


def _run(home: Path, runtime: Path, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(HOOK)],
        env={"PATH": "/usr/bin:/bin", "MUSE_HOME": str(home), "HATCH_HOOK_RUNTIME": str(runtime), **env},
        capture_output=True,
        text=True,
        check=False,
    )


def test_hook_ingests_posts_a_heartbeat_and_stays_silent(tmp_path: Path) -> None:
    home, runtime = _home(tmp_path, ingest_rc=0)
    result = _run(home, runtime)
    assert result.returncode == 0
    assert result.stdout.startswith("HATCH_HOOK_RESULT:silent:pdw ingest muse exited 0")
    calls = [call for call in (tmp_path / "calls.log").read_text().splitlines() if not call.startswith("update|")]
    assert calls[0].startswith(f"ingest muse --home {home}|MUSE_ACCOUNT=z@example.test|NO_UPDATE=1|HOME={home}")
    assert calls[1].startswith("heartbeat --pipeline muse --device muse --exit-code 0 ")
    assert "Muse upload complete" in (home / ".local" / "state" / "pdw" / "muse-upload.run.log").read_text()


def test_a_failed_ingest_is_reported_in_the_heartbeat_not_by_waking_the_model(tmp_path: Path) -> None:
    home, runtime = _home(tmp_path, ingest_rc=1)
    result = _run(home, runtime)
    assert "HATCH_HOOK_RESULT:silent:pdw ingest muse exited 1" in result.stdout
    heartbeat = [call for call in (tmp_path / "calls.log").read_text().splitlines() if call.startswith("heartbeat")][0]
    assert "--exit-code 1 " in heartbeat
    assert "--error pdw ingest muse: boom" in heartbeat


def test_dry_run_checks_the_binary_without_uploading(tmp_path: Path) -> None:
    home, runtime = _home(tmp_path, ingest_rc=0)
    result = _run(home, runtime, HATCH_HOOK_DRY_RUN="1")
    assert "HATCH_HOOK_RESULT:silent:dry run" in result.stdout
    calls = (tmp_path / "calls.log").read_text()
    assert "ingest muse --help" in calls
    assert "heartbeat" not in calls


def test_the_hook_updates_pdw_once_a_day_before_it_ingests(tmp_path: Path) -> None:
    """A release reaches the VM without anyone asking Muse to update.

    The hook turns the background self-update off (it hangs behind Muse's
    egress proxy), and nothing else ever ran `pdw update` there: the session
    manifest and source observation shipped 2026-11-11 and three weeks later
    the VM had published neither, leaving the `muse` detector `unknown`. So the
    hook runs the explicit update itself, at most once a day, before the
    ingest, so that run already uses the new binary.
    """
    home, runtime = _home(tmp_path, ingest_rc=0)
    _run(home, runtime)
    calls = (tmp_path / "calls.log").read_text().splitlines()
    assert calls[0].startswith("update|")
    assert "|NO_UPDATE=1|" in calls[0]
    assert calls[1].startswith("ingest muse ")
    assert "pdw update rc=0" in (home / ".local" / "state" / "pdw" / "muse-upload.run.log").read_text()

    # The next run inside the day does not update again.
    _run(home, runtime)
    calls = (tmp_path / "calls.log").read_text().splitlines()
    assert [call.split("|")[0] for call in calls].count("update") == 1


def test_a_failed_update_never_costs_the_ingest(tmp_path: Path) -> None:
    home, runtime = _home(tmp_path, ingest_rc=0, update_rc=1)
    result = _run(home, runtime)
    assert "HATCH_HOOK_RESULT:silent:pdw ingest muse exited 0" in result.stdout
    calls = (tmp_path / "calls.log").read_text().splitlines()
    assert calls[0].startswith("update|")
    assert calls[1].startswith("ingest muse ")
    assert "pdw update rc=1" in (home / ".local" / "state" / "pdw" / "muse-upload.run.log").read_text()
    # A failure still waits a day: an update that hangs behind the proxy must
    # not add its timeout to every five-minute run.
    _run(home, runtime)
    calls = (tmp_path / "calls.log").read_text().splitlines()
    assert [call.split("|")[0] for call in calls].count("update") == 1


def test_a_malformed_update_interval_falls_back_to_a_day(tmp_path: Path) -> None:
    """A non-numeric interval must not quietly turn the daily update off.

    `[ N -ge abc ]` is an error, which reads as false, so a typo in
    PDW_HOOK_UPDATE_INTERVAL_SECONDS would have skipped every update with only
    a stderr line the hook runtime discards.
    """
    home, runtime = _home(tmp_path, ingest_rc=0)
    result = _run(home, runtime, PDW_HOOK_UPDATE_INTERVAL_SECONDS="1d")
    assert "integer expression expected" not in result.stderr
    calls = (tmp_path / "calls.log").read_text().splitlines()
    assert calls[0].startswith("update|")
    _run(home, runtime, PDW_HOOK_UPDATE_INTERVAL_SECONDS="1d")
    calls = (tmp_path / "calls.log").read_text().splitlines()
    assert [call.split("|")[0] for call in calls].count("update") == 1
