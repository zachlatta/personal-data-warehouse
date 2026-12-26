"""Tests for bin/_pdw-upload-lib.sh.

The upload wrappers (bin/*-upload-launchd, bin/*-upload-systemd) and their status
helpers share this sourced POSIX-sh library so that heartbeats reflect real run
health instead of merely "the job fired". These tests drive the shell functions
directly via /bin/sh so the health logic is covered regardless of which wrapper
sources it.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

LIB = Path(__file__).resolve().parent.parent / "bin" / "_pdw-upload-lib.sh"


def _run(snippet: str, *, env: dict[str, str] | None = None) -> str:
    """Source the lib and run a shell snippet, returning combined stdout."""
    script = f'. "{LIB}"\n{snippet}\n'
    # HOME and XDG_CONFIG_HOME are redirected to a path that cannot exist, so a
    # helper that ignores the test's config location falls back to NOTHING
    # rather than silently reading -- and printing -- the developer's real
    # ~/.config/pdw/config.json. That happened once; the token went into a
    # transcript.
    full_env = {
        **os.environ,
        "HOME": "/nonexistent-pdw-test-home",
        "XDG_CONFIG_HOME": "/nonexistent-pdw-test-home/.config",
        **(env or {}),
    }
    result = subprocess.run(
        ["/bin/sh", "-c", script],
        capture_output=True,
        text=True,
        env=full_env,
        check=True,
    )
    return result.stdout


def test_success_file_path_derivation():
    out = _run('pdw_success_file "/tmp/foo/bar-upload.heartbeat"')
    assert out.strip() == "/tmp/foo/bar-upload.last-success"
    # Without the .heartbeat suffix, append rather than mangle.
    out = _run('pdw_success_file "/tmp/foo/bar"')
    assert out.strip() == "/tmp/foo/bar.last-success"


def test_record_run_success_writes_heartbeat_and_success(tmp_path: Path):
    hb = tmp_path / "x-upload.heartbeat"
    _run(f'pdw_record_run "{hb}" "2026-06-28T09:00:00-04:00" 0')
    assert hb.read_text().strip() == "2026-06-28T09:00:00-04:00 exit_code=0"
    success = tmp_path / "x-upload.last-success"
    assert success.read_text().strip() == "2026-06-28T09:00:00-04:00"


def test_record_run_failure_does_not_touch_success(tmp_path: Path):
    hb = tmp_path / "x-upload.heartbeat"
    success = tmp_path / "x-upload.last-success"
    # Seed an earlier success, then record a failure: heartbeat advances but the
    # success marker must stay pinned at the last good run.
    _run(f'pdw_record_run "{hb}" "2026-06-25T02:00:00-04:00" 0')
    _run(f'pdw_record_run "{hb}" "2026-06-28T09:05:00-04:00" 1')
    assert hb.read_text().strip() == "2026-06-28T09:05:00-04:00 exit_code=1"
    assert success.read_text().strip() == "2026-06-25T02:00:00-04:00"


def test_health_ok_for_fresh_success(tmp_path: Path):
    hb = tmp_path / "x-upload.heartbeat"
    _run(f'pdw_record_run "{hb}" "2026-06-28T09:00:00-04:00" 0')
    out = _run(f'pdw_print_health "{hb}"')
    assert "Health: OK" in out
    assert "last success:" in out
    assert "never" not in out


def test_health_failing_when_last_run_nonzero(tmp_path: Path):
    hb = tmp_path / "x-upload.heartbeat"
    _run(f'pdw_record_run "{hb}" "2026-06-25T02:00:00-04:00" 0')
    _run(f'pdw_record_run "{hb}" "2026-06-28T09:05:00-04:00" 1')
    out = _run(f'pdw_print_health "{hb}"')
    assert "Health: FAILING - last run exited 1" in out
    # The last *successful* run is still surfaced so you can see how long data
    # has actually been stale.
    assert "2026-06-25T02:00:00-04:00" in out


def test_health_stale_when_old_but_successful(tmp_path: Path):
    hb = tmp_path / "x-upload.heartbeat"
    _run(f'pdw_record_run "{hb}" "2026-06-28T09:00:00-04:00" 0')
    # Force the heartbeat mtime far into the past so the staleness gate trips.
    old = 1_000_000_000
    os.utime(hb, (old, old))
    os.utime(tmp_path / "x-upload.last-success", (old, old))
    out = _run(f'pdw_print_health "{hb}" 1800')
    assert "Health: STALE" in out


def test_health_unknown_when_missing(tmp_path: Path):
    hb = tmp_path / "missing-upload.heartbeat"
    out = _run(f'pdw_print_health "{hb}"')
    assert "Health: UNKNOWN" in out
    assert "no heartbeat" in out


def test_health_unknown_for_legacy_bare_timestamp(tmp_path: Path):
    # A heartbeat written by the pre-exit-code wrappers is just an ISO line.
    hb = tmp_path / "x-upload.heartbeat"
    hb.write_text("2026-06-28T09:00:00-04:00\n")
    out = _run(f'pdw_print_health "{hb}"')
    assert "Health: UNKNOWN" in out
    assert "legacy heartbeat" in out


def test_health_reports_never_when_no_success_yet(tmp_path: Path):
    hb = tmp_path / "x-upload.heartbeat"
    _run(f'pdw_record_run "{hb}" "2026-06-28T09:05:00-04:00" 1')
    out = _run(f'pdw_print_health "{hb}"')
    assert "Health: FAILING" in out
    assert "last success: never" in out


def _fake_pdw(tmp_path: Path, body: str) -> Path:
    fake = tmp_path / "pdw"
    fake.write_text("#!/bin/sh\n" + body)
    fake.chmod(0o755)
    return fake


def test_post_heartbeat_invokes_pdw_heartbeat_with_the_run_verdict(tmp_path: Path):
    """The wrapper ships the exit code it observed; the fake pdw records the argv."""
    fake_pdw = _fake_pdw(tmp_path, 'printf "%s\\n" "$@" > "$FAKE_PDW_LOG"\n')
    log = tmp_path / "pdw.log"
    out = _run(
        'pdw_post_heartbeat "claude_code,codex" "2026-08-27T03:00:00-04:00" 1 42; echo "rc=$?"',
        env={"PDW_BIN": str(fake_pdw), "FAKE_PDW_LOG": str(log)},
    )
    assert out.strip().endswith("rc=0")
    argv = log.read_text().split("\n")
    assert argv[0] == "heartbeat"
    assert argv[argv.index("--pipeline") + 1] == "claude_code,codex"
    assert argv[argv.index("--exit-code") + 1] == "1"
    assert argv[argv.index("--duration-seconds") + 1] == "42"
    assert argv[argv.index("--ran-at") + 1] == "2026-08-27T03:00:00-04:00"


def test_post_heartbeat_never_changes_the_wrappers_exit_code(tmp_path: Path):
    fake_pdw = _fake_pdw(tmp_path, "exit 7\n")
    out = _run(
        'pdw_post_heartbeat "apple_notes" "2026-08-27T03:00:00-04:00" 0 1 2>/dev/null; echo "rc=$?"',
        env={"PDW_BIN": str(fake_pdw)},
    )
    assert out.strip() == "rc=0"


def test_post_heartbeat_never_starts_the_auto_updater(tmp_path: Path):
    """The heartbeat is a wrapper's last act. Under systemd the wrapper's exit kills
    its whole control group, so an updater started here died about 0.2 s in, after
    using up the five-minute check the next `pdw ingest` would have made. One host
    stayed on the same release for 16 days that way."""
    fake_pdw = _fake_pdw(tmp_path, 'printf "%s %s\\n" "$1" "${PDW_NO_AUTO_UPDATE-unset}" > "$FAKE_PDW_LOG"\n')
    log = tmp_path / "pdw.log"
    _run(
        'unset PDW_NO_AUTO_UPDATE; pdw_post_heartbeat "codex" "2026-08-27T03:00:00-04:00" 0 1',
        env={"PDW_BIN": str(fake_pdw), "FAKE_PDW_LOG": str(log)},
    )
    assert log.read_text().strip() == "heartbeat 1"


@pytest.mark.parametrize("before", ["unset PDW_NO_AUTO_UPDATE", "export PDW_NO_AUTO_UPDATE=0"])
@pytest.mark.parametrize("pdw_exit", [0, 7])
def test_post_heartbeat_leaves_the_callers_auto_update_setting_alone(tmp_path: Path, before: str, pdw_exit: int):
    """Whatever the calling shell runs next must still be able to update."""
    fake_pdw = _fake_pdw(tmp_path, f"exit {pdw_exit}\n")
    show = 'echo "shell=${PDW_NO_AUTO_UPDATE-unset}"; sh -c \'echo "child=${PDW_NO_AUTO_UPDATE-unset}"\''
    out = _run(
        f'{before}; pdw_post_heartbeat "codex" "2026-08-27T03:00:00-04:00" 0 1 2>/dev/null; {show}',
        env={"PDW_BIN": str(fake_pdw)},
    )
    expected = "0" if before.endswith("=0") else "unset"
    assert out.split() == [f"shell={expected}", f"child={expected}"]


def test_post_heartbeat_is_a_noop_without_a_pdw_binary(tmp_path: Path):
    """No binary anywhere (PDW_BIN unset, ~/.local/bin empty, nothing on PATH): skip quietly."""
    empty = tmp_path / "empty"
    empty.mkdir()
    out = _run(
        'pdw_post_heartbeat "apple_notes" "2026-08-27T03:00:00-04:00" 0 1; echo "rc=$?"',
        env={"PDW_BIN": "", "PATH": str(empty)},
    )
    assert out.strip() == "rc=0"


def test_resolve_bin_prefers_the_override_then_the_release_install_then_path(tmp_path: Path):
    home = tmp_path / "home"
    (home / ".local" / "bin").mkdir(parents=True)
    release = home / ".local" / "bin" / "pdw"
    release.write_text("#!/bin/sh\n")
    release.chmod(0o755)
    on_path = tmp_path / "path" / "pdw"
    on_path.parent.mkdir()
    on_path.write_text("#!/bin/sh\n")
    on_path.chmod(0o755)
    override = _fake_pdw(tmp_path, "")

    base = {"HOME": str(home), "PATH": str(on_path.parent)}
    assert _run("pdw_resolve_bin", env={**base, "PDW_BIN": str(override)}).strip() == str(override)
    assert _run("pdw_resolve_bin", env={**base, "PDW_BIN": ""}).strip() == str(release)
    release.unlink()
    assert _run("pdw_resolve_bin", env={**base, "PDW_BIN": ""}).strip() == str(on_path)
    empty = tmp_path / "empty"
    empty.mkdir()
    assert _run("pdw_resolve_bin", env={**base, "PDW_BIN": "", "PATH": str(empty)}).strip() == ""


# --- credential resolution ----------------------------------------------------
#
# When the heartbeat post ran `uv run python -m ...` DIRECTLY, outside the pdw
# CLI, it inherited none of the URL/token pdw resolves for `pdw ingest`. The two
# agent-sessions wrappers ran their uploader THROUGH pdw and so never exported
# those variables themselves -- and their heartbeat therefore failed on every
# run from the day it shipped, leaving claude_code, codex, pi and openclaw with
# last_run_at NULL on /pipelines while the uploads themselves worked fine. The
# five Apple wrappers only escaped because each had hand-rolled the same config
# read for its own uploader. The poster is `pdw heartbeat` now and resolves the
# config itself, but the lib still exports the credentials once, so no wrapper
# ever grows its own copy of the read again and an operator sourcing the lib
# gets the same answer pdw does.


def _pdw_config(tmp_path: Path, url: str = "https://warehouse.example", token: str = "s3cret") -> Path:
    config = tmp_path / "config.json"
    config.write_text(f'{{"base_url": "{url}", "token": "{token}", "client_name": "test"}}')
    return config


def _argv_env(tmp_path: Path, name: str = "pdw") -> tuple[Path, Path]:
    """A fake pdw that records the PDW_API_URL/PDW_SECRET_TOKEN it was handed."""
    fake_pdw = tmp_path / name
    fake_pdw.write_text('#!/bin/sh\nprintf "%s|%s\\n" "${PDW_API_URL-unset}" "${PDW_SECRET_TOKEN-unset}" > "$FAKE_PDW_LOG"\n')
    fake_pdw.chmod(0o755)
    return fake_pdw, tmp_path / "pdw.log"


def test_post_heartbeat_reaches_the_app_when_only_pdw_login_is_configured(tmp_path: Path):
    """The regression: `pdw login` alone must be enough, as it is for the uploader."""
    config = _pdw_config(tmp_path)
    fake_pdw, log = _argv_env(tmp_path)
    _run(
        'pdw_post_heartbeat "claude_code,codex,pi" "2026-08-27T03:00:00-04:00" 0 1',
        env={
            "PDW_BIN": str(fake_pdw),
            "FAKE_PDW_LOG": str(log),
            "PDW_CONFIG": str(config),
            "PDW_API_URL": "",
            "PDW_SECRET_TOKEN": "",
        },
    )
    assert log.read_text().strip() == "https://warehouse.example|s3cret"


def test_export_app_credentials_reads_the_legacy_pdw_cli_directory(tmp_path: Path):
    """The openclaw VM logged in before the rename and still has only that file.

    The Go CLI resolves ``<config>/pdw/config.json`` and falls back to the
    pre-rename ``<config>/pdw-cli/config.json``; `cliconfig.go` says so
    explicitly. The shell helper has to resolve the SAME two paths or it is a
    silent no-op on exactly the hosts that never re-ran `pdw login` -- which is
    what left openclaw's heartbeat failing after the first fix, with its
    uploader working fine beside it because the Go CLI did know the legacy path.
    """
    legacy = tmp_path / "pdw-cli"
    legacy.mkdir()
    _pdw_config(legacy, url="https://legacy.example", token="legacy-token")
    out = _run(
        'pdw_export_app_credentials; printf "%s|%s\\n" "${PDW_API_URL-unset}" "${PDW_SECRET_TOKEN-unset}"',
        env={"XDG_CONFIG_HOME": str(tmp_path), "PDW_API_URL": "", "PDW_SECRET_TOKEN": ""},
    )
    assert out.strip() == "https://legacy.example|legacy-token"


def test_export_app_credentials_prefers_the_canonical_path_over_the_legacy_one(tmp_path: Path):
    canonical = tmp_path / "pdw"
    canonical.mkdir()
    _pdw_config(canonical, url="https://canonical.example", token="canonical-token")
    legacy = tmp_path / "pdw-cli"
    legacy.mkdir()
    _pdw_config(legacy, url="https://legacy.example", token="legacy-token")
    out = _run(
        'pdw_export_app_credentials; printf "%s|%s\\n" "${PDW_API_URL-unset}" "${PDW_SECRET_TOKEN-unset}"',
        env={"XDG_CONFIG_HOME": str(tmp_path), "PDW_API_URL": "", "PDW_SECRET_TOKEN": ""},
    )
    assert out.strip() == "https://canonical.example|canonical-token"


def test_export_app_credentials_never_overrides_an_explicit_environment(tmp_path: Path):
    """A wrapper or an operator that set the vars deliberately always wins."""
    config = _pdw_config(tmp_path)
    out = _run(
        'pdw_export_app_credentials; printf "%s|%s\\n" "$PDW_API_URL" "$PDW_SECRET_TOKEN"',
        env={
            "PDW_CONFIG": str(config),
            "PDW_API_URL": "https://direct.example",
            "PDW_SECRET_TOKEN": "explicit",
        },
    )
    assert out.strip() == "https://direct.example|explicit"


def test_export_app_credentials_is_a_noop_without_a_readable_config(tmp_path: Path):
    """No config is the openclaw/CI case: skip quietly, never fail the run."""
    out = _run(
        'pdw_export_app_credentials; echo "rc=$? url=${PDW_API_URL-unset}"',
        env={"PDW_CONFIG": str(tmp_path / "absent.json"), "PDW_API_URL": ""},
    )
    assert out.strip() == "rc=0 url="


def test_no_upload_wrapper_hand_rolls_the_pdw_config_read():
    """One implementation, in the lib -- the duplication is what let this rot.

    Five wrappers each carried their own copy of the config read and the two
    that did not were exactly the two whose heartbeat was broken. A new wrapper
    must inherit the behaviour by sourcing the lib, not by copying the snippet.
    """
    bin_dir = LIB.parent
    offenders = sorted(
        path.name
        for path in bin_dir.iterdir()
        if path.is_file() and path.name != LIB.name and "config.json" in path.read_text(errors="ignore")
    )
    assert offenders == [], f"these wrappers duplicate pdw_export_app_credentials: {offenders}"


def test_every_heartbeat_posting_wrapper_can_resolve_credentials():
    """Sourcing the lib is the contract; calling the poster without it is a bug."""
    bin_dir = LIB.parent
    missing = []
    for path in sorted(bin_dir.iterdir()):
        if not path.is_file() or path.name == LIB.name:
            continue
        text = path.read_text(errors="ignore")
        if "pdw_post_heartbeat" not in text:
            continue
        if "_pdw-upload-lib.sh" not in text:
            missing.append(path.name)
    assert missing == [], f"these wrappers post a heartbeat without sourcing the lib: {missing}"


def _run_log(tmp_path: Path) -> Path:
    log = tmp_path / "x-upload.run.log"
    log.write_text(
        "[2026-09-30T17:00:00-04:00] starting Voice Memos upload\n"
        "error: an older run's failure\n"
        "[2026-09-30T17:00:30-04:00] finished Voice Memos upload exit_code=1 duration_seconds=30\n"
        "[2026-09-30T18:25:37-04:00] starting Voice Memos upload\n"
        "Failed to upload 20250115 100000-AAAA0005.qta: /ingest/voice-memos/audio: HTTP 504\n"
        "error: 20250115 100000-AAAA0005.qta has failed 38 consecutive run(s) since 2025-01-15T15:10:05+00:00: HTTP 504\n"
    )
    return log


def test_run_error_is_this_runs_last_error_line(tmp_path: Path):
    out = _run(f'pdw_run_error "{_run_log(tmp_path)}"')
    assert out.strip() == (
        "20250115 100000-AAAA0005.qta has failed 38 consecutive run(s) since 2025-01-15T15:10:05+00:00: HTTP 504"
    )


def test_run_error_never_reports_an_earlier_runs_failure(tmp_path: Path):
    log = tmp_path / "x-upload.run.log"
    log.write_text(
        "[2026-09-30T17:00:00-04:00] starting Voice Memos upload\n"
        "error: an older run's failure\n"
        "[2026-09-30T18:25:37-04:00] starting Voice Memos upload\n"
        "Voice Memos upload finished with nothing printed as an error\n"
    )
    assert _run(f'pdw_run_error "{log}"').strip() == ""


def test_run_error_reads_a_native_go_uploaders_error_line(tmp_path: Path):
    """The Go uploaders print "pdw ingest <source>: <err>", not "error: ...";
    browser_history read `failing` with an empty last_error for 173 runs
    (2026-10-14 to 10-19) while every run logged why."""
    log = tmp_path / "browser-history-upload.run.log"
    log.write_text(
        "[2026-10-19T03:42:54-04:00] starting browser history upload\n"
        "Browser history upload complete: profiles=0 visits=0 searches=0 batches=0 deferred=false failed=0\n"
        "pdw ingest browser-history: open /Users/x/Library/Application Support/Google/Chrome: operation not permitted\n"
    )
    assert _run(f'pdw_run_error "{log}"').strip() == (
        "pdw ingest browser-history: open /Users/x/Library/Application Support/Google/Chrome: operation not permitted"
    )


def test_post_heartbeat_carries_the_runs_error_so_pipeline_health_can_name_it(tmp_path: Path):
    """Without --error, marts_ops.pipeline_health.last_error read NULL beside a
    failing row for the whole of a 37-run voice memo wedge."""
    fake_pdw = _fake_pdw(tmp_path, 'printf "%s\\n" "$@" > "$FAKE_PDW_LOG"\n')
    argv_log = tmp_path / "pdw.log"
    run_log = _run_log(tmp_path)
    _run(
        f'pdw_post_heartbeat "apple_voice_memos" "2026-09-30T18:28:45-04:00" 1 188 "{run_log}"',
        env={"PDW_BIN": str(fake_pdw), "FAKE_PDW_LOG": str(argv_log)},
    )
    argv = argv_log.read_text().split("\n")
    assert argv[argv.index("--error") + 1].startswith("20250115 100000-AAAA0005.qta has failed 38 consecutive run(s)")
    # A successful run sends no error, whatever the log holds.
    _run(
        f'pdw_post_heartbeat "apple_voice_memos" "2026-09-30T18:33:45-04:00" 0 20 "{run_log}"',
        env={"PDW_BIN": str(fake_pdw), "FAKE_PDW_LOG": str(argv_log)},
    )
    assert "--error" not in argv_log.read_text().split("\n")


def test_every_heartbeat_posting_wrapper_passes_its_run_log():
    """The run log is where the run's error line is; a wrapper that omits it
    posts failures with no reason."""
    missing = []
    for path in sorted(LIB.parent.iterdir()):
        if not path.is_file() or path.name == LIB.name:
            continue
        for line in path.read_text(errors="ignore").splitlines():
            if line.strip().startswith("pdw_post_heartbeat ") and '"$LOG_FILE"' not in line:
                missing.append(path.name)
    assert missing == [], f"these wrappers post a heartbeat without their run log: {missing}"
