"""ops/kindle/pdw-feed-shelf.sh under stubs: the Kindle's shelf wrapper.

Its first live run on the Kindle (firmware 5.20.2) failed twice over: the
wrapper never read /var/local/kindle-pdw/.env, so `pdw` had no PDW_API_URL,
and it poked `com.lab126.scanner triggerUpdate`, a property that firmware does
not have (its write properties are `reScanFile` and `doFullScan`).
"""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "ops" / "kindle" / "pdw-feed-shelf.sh"


def _executable(path: Path, body: str) -> None:
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def _run(tmp_path: Path, *, shell: str = "sh", rescan_fails: bool = False, full_scan_fails: bool = False) -> tuple[subprocess.CompletedProcess, Path]:
    pdw_dir = tmp_path / "kindle-pdw"
    (pdw_dir / "bin").mkdir(parents=True)
    shelf_dir = tmp_path / "documents"
    shelf_dir.mkdir()
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    record = tmp_path / "record"
    record.mkdir()
    old = shelf_dir / "pdw-feed-shelf-2026-12-09.azw3"
    old.write_text("old")
    os.utime(old, (1_700_000_000, 1_700_000_000))
    (shelf_dir / "Dune.azw3").write_text("a book")
    (pdw_dir / ".env").write_text(
        "# the Kindle's env file\nPDW_API_URL=https://pdw.example.test\nPDW_INGEST_SECRET=not-a-real-secret\n"
    )
    _executable(
        pdw_dir / "bin" / "pdw",
        f'printf "%s\\n" "$PDW_API_URL" "$HOME" "$XDG_CONFIG_HOME" > "{record}/pdw-env"\n'
        f'printf "new" > "{shelf_dir}/pdw-feed-shelf-2026-12-10.azw3"\n'
        'echo "wrote pdw-feed-shelf-2026-12-10.azw3"\n',
    )
    _executable(
        stubs / "lipc-set-prop",
        f'printf "%s\\n" "$*" >> "{record}/lipc"\n'
        f'[ "$2" = reScanFile ] && [ "{int(rescan_fails)}" = 1 ] && exit 1\n'
        f'[ "$2" = doFullScan ] && [ "{int(full_scan_fails)}" = 1 ] && exit 1\n'
        "exit 0\n",
    )
    env = {
        "PATH": f"{stubs}:/usr/bin:/bin",
        "PDW_DIR": str(pdw_dir),
        "SHELF_DIR": str(shelf_dir),
    }
    result = subprocess.run([shell, str(SCRIPT), "--force"], env=env, capture_output=True, text=True, timeout=30)
    return result, tmp_path


def _lipc_calls(tmp_path: Path) -> list[str]:
    path = tmp_path / "record" / "lipc"
    return path.read_text().splitlines() if path.exists() else []


def _log(tmp_path: Path) -> str:
    return (tmp_path / "kindle-pdw" / "logs" / "feed-shelf.log").read_text()


def test_the_wrapper_reads_the_kindle_env_file_and_keeps_its_own_home(tmp_path: Path) -> None:
    result, tmp = _run(tmp_path)
    assert result.returncode == 0, result.stderr + _log(tmp)
    api_url, home, xdg = (tmp / "record" / "pdw-env").read_text().splitlines()
    assert api_url == "https://pdw.example.test"
    assert home == str(tmp / "kindle-pdw")
    assert xdg == str(tmp / "kindle-pdw" / "config")


def test_the_new_document_is_rescanned_by_path(tmp_path: Path) -> None:
    result, tmp = _run(tmp_path)
    assert result.returncode == 0, result.stderr + _log(tmp)
    newest = tmp / "documents" / "pdw-feed-shelf-2026-12-10.azw3"
    assert _lipc_calls(tmp) == [f"com.lab126.scanner reScanFile {newest}"]


def test_a_failed_rescan_falls_back_to_a_full_scan(tmp_path: Path) -> None:
    result, tmp = _run(tmp_path, rescan_fails=True)
    assert result.returncode == 0, result.stderr + _log(tmp)
    calls = _lipc_calls(tmp)
    assert calls[-1] == "com.lab126.scanner doFullScan 1"
    assert len(calls) == 2


def test_a_scanner_that_refuses_both_is_logged_not_swallowed(tmp_path: Path) -> None:
    result, tmp = _run(tmp_path, rescan_fails=True, full_scan_fails=True)
    assert result.returncode == 0, result.stderr + _log(tmp)
    assert "library rescan failed" in _log(tmp)

