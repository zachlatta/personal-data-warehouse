"""The Muse hook: keeps pdw current, runs `pdw ingest muse`, posts a heartbeat, never wakes the model."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import platform
import subprocess
import tarfile
import threading

import pytest

HOOK = Path(__file__).resolve().parents[1] / "ops" / "muse" / "pdw-ingest-hook.sh"

FAKE_RUNTIME = """
silent() { printf 'HATCH_HOOK_RESULT:silent:%s\\n' "${1-}"; exit 0; }
wake() { printf 'HATCH_HOOK_RESULT:wake:%s\\n' "${1-}"; exit 0; }
"""

OLD_VERSION = "v0.0.739-sha.acada25"
NEW_VERSION = "v0.0.1431-sha.2825e8a"
NEW_TAG = f"pdw-cli/{NEW_VERSION}"


def _platform() -> str:
    machine = platform.machine().lower()
    arch = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(machine, "arm")
    return f"{platform.system().lower()}_{arch}"


def _fake_pdw(version: str, calls: Path, *, ingest_rc: int = 0, update_rc: int = 0) -> str:
    return (
        "#!/usr/bin/env bash\n"
        f'printf "%s|MUSE_ACCOUNT=%s|NO_UPDATE=%s|HOME=%s|BIN={version}\\n" '
        f'"$*" "${{MUSE_ACCOUNT:-}}" "${{PDW_NO_AUTO_UPDATE:-}}" "$HOME" >> {calls}\n'
        f'if [ "$1" = version ]; then echo "{version}"; exit 0; fi\n'
        'if [ "$1" = ingest ]; then echo "Muse upload complete: transcripts=1"; '
        f'[ {ingest_rc} -ne 0 ] && echo "pdw ingest muse: boom" >&2; exit {ingest_rc}; fi\n'
        f'if [ "$1" = update ]; then exit {update_rc}; fi\n'
        "exit 0\n"
    )


@dataclass
class FakeApp:
    """The warehouse app's release proxy (internal/clirelease), served from a directory."""

    root: Path
    url: str
    requests: list[str] = field(default_factory=list)

    def publish(self, version: str, binary: str, *, tag: str | None = None, corrupt_sum: bool = False) -> None:
        tag = tag or f"pdw-cli/{version}"
        asset = f"pdw-cli_{version}_{_platform()}.tar.gz"
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
            data = binary.encode()
            info = tarfile.TarInfo("pdw-cli")
            info.size = len(data)
            info.mode = 0o644
            archive.addfile(info, io.BytesIO(data))
        tarball = buffer.getvalue()
        digest = hashlib.sha256(tarball + (b"tampered" if corrupt_sum else b"")).hexdigest()
        download = self.root / "cli" / "release" / "download" / tag
        download.mkdir(parents=True, exist_ok=True)
        (download / asset).write_bytes(tarball)
        (download / "SHA256SUMS").write_text(f"{'0' * 64}  pdw-cli_{version}_other_os.tar.gz\n{digest}  {asset}\n")
        latest = self.root / "cli" / "release" / "latest"
        latest.parent.mkdir(parents=True, exist_ok=True)
        assets = [{"name": asset, "browser_download_url": f"{self.url}/cli/release/download/{tag}/{asset}"}]
        latest.write_text(json.dumps({"tag_name": tag, "assets": assets}))

    def asked(self, suffix: str) -> int:
        return sum(1 for path in self.requests if path.endswith(suffix))


@pytest.fixture
def app(tmp_path: Path) -> Iterator[FakeApp]:
    root = tmp_path / "app"
    root.mkdir()
    requests: list[str] = []

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs) -> None:
            super().__init__(*args, directory=str(root), **kwargs)

        def do_GET(self) -> None:
            requests.append(self.path)
            super().do_GET()

        def log_message(self, *args) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield FakeApp(root=root, url=f"http://127.0.0.1:{server.server_address[1]}", requests=requests)
    finally:
        server.shutdown()
        server.server_close()


def _home(tmp_path: Path, *, ingest_rc: int = 0, update_rc: int = 0, version: str = OLD_VERSION) -> tuple[Path, Path]:
    home = tmp_path / "hatch"
    (home / ".local" / "bin").mkdir(parents=True)
    (home / ".config" / "pdw").mkdir(parents=True)
    (home / ".config" / "pdw" / "muse.env").write_text("MUSE_ACCOUNT=z@example.test\n")
    pdw = home / ".local" / "bin" / "pdw"
    pdw.write_text(_fake_pdw(version, tmp_path / "calls.log", ingest_rc=ingest_rc, update_rc=update_rc))
    pdw.chmod(0o755)
    runtime = tmp_path / "runtime.sh"
    runtime.write_text(FAKE_RUNTIME)
    return home, runtime


def _run(home: Path, runtime: Path, app: FakeApp | None, **env: str) -> subprocess.CompletedProcess[str]:
    base = {"PATH": "/usr/bin:/bin", "MUSE_HOME": str(home), "HATCH_HOOK_RUNTIME": str(runtime)}
    if app is not None:
        base["PDW_API_URL"] = app.url + "/"
    return subprocess.run(["bash", str(HOOK)], env={**base, **env}, capture_output=True, text=True, check=False)


def _calls(tmp_path: Path) -> list[str]:
    return (tmp_path / "calls.log").read_text().splitlines()


def _run_log(home: Path) -> str:
    return (home / ".local" / "state" / "pdw" / "muse-upload.run.log").read_text()


def _bin_entries(home: Path) -> list[str]:
    return sorted(os.listdir(home / ".local" / "bin"))


def test_hook_ingests_posts_a_heartbeat_and_stays_silent(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path, version=NEW_VERSION)
    app.publish(NEW_VERSION, _fake_pdw(NEW_VERSION, tmp_path / "calls.log"))
    result = _run(home, runtime, app)
    assert result.returncode == 0
    assert result.stdout.startswith("HATCH_HOOK_RESULT:silent:pdw ingest muse exited 0")
    calls = [call for call in _calls(tmp_path) if not call.startswith("version|")]
    assert calls[0].startswith(f"ingest muse --home {home}|MUSE_ACCOUNT=z@example.test|NO_UPDATE=1|HOME={home}")
    assert calls[1].startswith("heartbeat --pipeline muse --device muse --exit-code 0 ")
    assert "Muse upload complete" in _run_log(home)


def test_a_failed_ingest_is_reported_in_the_heartbeat_not_by_waking_the_model(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path, ingest_rc=1, version=NEW_VERSION)
    app.publish(NEW_VERSION, _fake_pdw(NEW_VERSION, tmp_path / "calls.log"))
    result = _run(home, runtime, app)
    assert "HATCH_HOOK_RESULT:silent:pdw ingest muse exited 1" in result.stdout
    heartbeat = [call for call in _calls(tmp_path) if call.startswith("heartbeat")][0]
    assert "--exit-code 1 " in heartbeat
    assert "--error pdw ingest muse: boom" in heartbeat


def test_dry_run_checks_the_binary_without_updating_or_uploading(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path)
    app.publish(NEW_VERSION, _fake_pdw(NEW_VERSION, tmp_path / "calls.log"))
    result = _run(home, runtime, app, HATCH_HOOK_DRY_RUN="1")
    assert "HATCH_HOOK_RESULT:silent:dry run" in result.stdout
    calls = (tmp_path / "calls.log").read_text()
    assert "ingest muse --help" in calls
    assert "heartbeat" not in calls
    assert app.requests == []


def test_an_old_pdw_is_replaced_from_the_apps_release_proxy_before_the_ingest(tmp_path: Path, app: FakeApp) -> None:
    """The VM gets off a pdw whose own `pdw update` cannot work.

    Hosted Muse sat on v0.0.739, whose `pdw update` asks api.github.com
    unauthenticated; Muse's shared egress IP gets 403 rate-limited there, so
    the hook's daily `pdw update` could never move it (2026-12-02). The hook now
    installs the release itself from the app's proxy, the path the installer
    and every current `pdw update` use, so the version on the VM does not matter.
    """
    home, runtime = _home(tmp_path)
    app.publish(NEW_VERSION, _fake_pdw(NEW_VERSION, tmp_path / "calls.log"))
    result = _run(home, runtime, app)
    assert "HATCH_HOOK_RESULT:silent:pdw ingest muse exited 0" in result.stdout

    calls = _calls(tmp_path)
    assert not [call for call in calls if call.startswith("update|")]
    ingest = [call for call in calls if call.startswith("ingest muse ")]
    assert ingest and ingest[0].endswith(f"|BIN={NEW_VERSION}")
    pdw = home / ".local" / "bin" / "pdw"
    assert os.access(pdw, os.X_OK)
    assert subprocess.run([str(pdw), "version"], capture_output=True, text=True).stdout.strip() == NEW_VERSION
    assert _bin_entries(home) == ["pdw"]

    assert app.asked("/cli/release/latest") == 1
    assert app.asked(f"/cli/release/download/{NEW_TAG}/pdw-cli_{NEW_VERSION}_{_platform()}.tar.gz") == 1
    assert app.asked(f"/cli/release/download/{NEW_TAG}/SHA256SUMS") == 1
    assert f"pdw update: {OLD_VERSION} -> {NEW_VERSION} installed" in _run_log(home)


def test_an_up_to_date_pdw_is_left_alone(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path, version=NEW_VERSION)
    app.publish(NEW_VERSION, "#!/bin/sh\necho replaced\n")
    before = (home / ".local" / "bin" / "pdw").read_bytes()
    _run(home, runtime, app)
    assert (home / ".local" / "bin" / "pdw").read_bytes() == before
    assert app.asked("/cli/release/latest") == 1
    assert app.asked(".tar.gz") == 0
    assert f"pdw update: {NEW_VERSION} is the latest release" in _run_log(home)


def test_a_checksum_mismatch_installs_nothing_and_still_ingests(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path)
    app.publish(NEW_VERSION, "#!/bin/sh\necho tampered\n", corrupt_sum=True)
    before = (home / ".local" / "bin" / "pdw").read_bytes()
    result = _run(home, runtime, app)
    assert "HATCH_HOOK_RESULT:silent:pdw ingest muse exited 0" in result.stdout
    assert (home / ".local" / "bin" / "pdw").read_bytes() == before
    assert _bin_entries(home) == ["pdw"]
    assert "pdw update failed: checksum mismatch" in _run_log(home)


def test_a_tag_that_is_not_a_pdw_release_is_refused(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path)
    app.publish(NEW_VERSION, "#!/bin/sh\necho wrong\n", tag="../../evil")
    before = (home / ".local" / "bin" / "pdw").read_bytes()
    _run(home, runtime, app)
    assert (home / ".local" / "bin" / "pdw").read_bytes() == before
    assert app.asked(".tar.gz") == 0
    assert "pdw update failed: latest tag" in _run_log(home)


def test_an_unreachable_app_never_costs_the_ingest_and_waits_a_day(tmp_path: Path) -> None:
    home, runtime = _home(tmp_path)
    result = _run(home, runtime, None, PDW_API_URL="http://127.0.0.1:9")
    assert "HATCH_HOOK_RESULT:silent:pdw ingest muse exited 0" in result.stdout
    assert "pdw update failed: could not read" in _run_log(home)
    # A failure still waits a day: an update that hangs behind the proxy must
    # not add its timeout to every five-minute run.
    _run(home, runtime, None, PDW_API_URL="http://127.0.0.1:9")
    assert _run_log(home).count("pdw update failed") == 1


def test_the_update_runs_once_a_day_and_an_interval_of_zero_forces_it(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path, version=NEW_VERSION)
    app.publish(NEW_VERSION, _fake_pdw(NEW_VERSION, tmp_path / "calls.log"))
    _run(home, runtime, app)
    _run(home, runtime, app)
    assert app.asked("/cli/release/latest") == 1
    # The one-line command sent to Muse after a stuck update: run it now.
    _run(home, runtime, app, PDW_HOOK_UPDATE_INTERVAL_SECONDS="0")
    assert app.asked("/cli/release/latest") == 2


def test_a_malformed_update_interval_falls_back_to_a_day(tmp_path: Path, app: FakeApp) -> None:
    """A non-numeric interval must not quietly turn the daily update off.

    `[ N -ge abc ]` is an error, which reads as false, so a typo in
    PDW_HOOK_UPDATE_INTERVAL_SECONDS would have skipped every update with only
    a stderr line the hook runtime discards.
    """
    home, runtime = _home(tmp_path, version=NEW_VERSION)
    app.publish(NEW_VERSION, _fake_pdw(NEW_VERSION, tmp_path / "calls.log"))
    result = _run(home, runtime, app, PDW_HOOK_UPDATE_INTERVAL_SECONDS="1d")
    assert "integer expression expected" not in result.stderr
    assert app.asked("/cli/release/latest") == 1
    _run(home, runtime, app, PDW_HOOK_UPDATE_INTERVAL_SECONDS="1d")
    assert app.asked("/cli/release/latest") == 1


def test_the_app_url_comes_from_pdw_login_when_the_environment_has_none(tmp_path: Path, app: FakeApp) -> None:
    home, runtime = _home(tmp_path)
    app.publish(NEW_VERSION, _fake_pdw(NEW_VERSION, tmp_path / "calls.log"))
    (home / ".config" / "pdw" / "config.json").write_text(
        json.dumps({"base_url": app.url + "/", "token": "t", "client_name": "muse"}, indent=2)
    )
    _run(home, runtime, None)
    assert app.asked("/cli/release/latest") == 1
    assert f"-> {NEW_VERSION} installed" in _run_log(home)


def test_the_hook_never_asks_the_github_api() -> None:
    source = HOOK.read_text()
    assert "https://api.github.com" not in source
    assert "https://github.com" not in source
    assert '"$pdw" update' not in source
