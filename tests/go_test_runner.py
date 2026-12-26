"""Compile-once, run-direct helper for Go Postgres integration tests in pytest.

Every `go test ./pkg -run ^X$ -count=1` wrapper otherwise re-invokes the Go
toolchain and re-links the package's test binary on every pytest item and every
run (4x for ./internal/server, 6x+ for ./internal/mutations, etc.). Caching the
compiled test binary under .pytest_cache/pdw-go-bins/ keyed by a content hash
of app/ and the Go toolchain keeps every Go integration test running live against the
Python-provisioned Postgres while cutting compilation/linking out of the loop.
"""

from __future__ import annotations

import fcntl
import hashlib
import os
import shutil
import subprocess
from pathlib import Path
from typing import Mapping

ROOT = Path(__file__).resolve().parents[1]
APP_DIR = ROOT / "app"
CACHE_DIR = ROOT / ".pytest_cache" / "pdw-go-bins"
_IGNORED_DIRS = frozenset({".git", "node_modules"})
# Environment the Go toolchain builds differently under.
_GO_BUILD_ENV = ("GOFLAGS", "CGO_ENABLED", "GOOS", "GOARCH", "GOAMD64", "GOEXPERIMENT", "GOTOOLCHAIN", "CC")

_cached_fingerprint: str | None = None


def app_tree_fingerprint() -> str:
    """Content hash of every file under app/, plus the Go toolchain and build env.

    Every file, not a list of source extensions: packages go:embed shell
    scripts, wasm, js, jar, swift and plist files, and a stale embed would run
    an old binary against new code. (~55 ms for app/'s ~740 files.)
    """
    global _cached_fingerprint
    if _cached_fingerprint is not None:
        return _cached_fingerprint
    hasher = hashlib.sha256()
    go = shutil.which("go") or ""
    hasher.update(f"go={go}\0".encode())
    if go:
        stat = os.stat(os.path.realpath(go))
        hasher.update(f"{stat.st_size}:{stat.st_mtime_ns}\0".encode())
    for name in _GO_BUILD_ENV:
        hasher.update(f"{name}={os.environ.get(name, '')}\0".encode())
    for dirpath, dirnames, filenames in os.walk(APP_DIR):
        dirnames[:] = sorted(d for d in dirnames if d not in _IGNORED_DIRS)
        for name in sorted(filenames):
            full = os.path.join(dirpath, name)
            hasher.update(os.path.relpath(full, APP_DIR).encode("utf-8") + b"\0")
            with open(full, "rb") as handle:
                hasher.update(hashlib.sha256(handle.read()).digest())
    _cached_fingerprint = hasher.hexdigest()[:16]
    return _cached_fingerprint


def _slug(pkg: str) -> str:
    return pkg.strip("./").replace("/", "_") or "root"


def _build_cached_binary(slug: str, suffix: str, prefix_cmd: list[str], package: str, *, timeout: int = 300) -> Path:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    fp = app_tree_fingerprint()
    target = CACHE_DIR / f"{slug}-{fp}{suffix}"
    if target.exists():
        return target
    lock_path = CACHE_DIR / f"{slug}.lock"
    with lock_path.open("w") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        if target.exists():
            return target
        tmp = CACHE_DIR / f"{slug}-{fp}.{os.getpid()}{suffix}"
        try:
            subprocess.run(
                [*prefix_cmd, "-o", str(tmp), package],
                cwd=APP_DIR,
                check=True,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            os.replace(tmp, target)
        finally:
            if tmp.exists():
                tmp.unlink(missing_ok=True)
        for stale in CACHE_DIR.glob(f"{slug}-*{suffix}"):
            if stale != target:
                stale.unlink(missing_ok=True)
    return target


def compiled_go_test_binary(package: str, *, timeout: int = 300) -> Path:
    """Return a cached `go test -c` binary for `package` (e.g. './internal/server')."""
    return _build_cached_binary(
        _slug(package),
        ".test",
        ["go", "test", "-c"],
        package,
        timeout=timeout,
    )


def compiled_go_binary(package: str, *, timeout: int = 300) -> Path:
    """Return a cached `go build` binary for `package` (e.g. './cmd/pdw-mcp').

    Linked without debug data, as in the release build.
    """
    return _build_cached_binary(
        _slug(package),
        ".stripped.bin",
        ["go", "build", "-ldflags", "-s -w"],
        package,
        timeout=timeout,
    )


def run_go_test(
    package: str,
    *,
    run_pattern: str | None = None,
    env: Mapping[str, str] | None = None,
    verbose: bool = True,
    timeout: int = 180,
) -> subprocess.CompletedProcess[str]:
    """Run a cached Go test binary directly with cwd set to the package dir."""
    binary = compiled_go_test_binary(package, timeout=max(timeout, 300))
    cmd = [str(binary)]
    if run_pattern is not None:
        cmd.extend(["-test.run", run_pattern])
    if verbose:
        cmd.append("-test.v")
    pkg_dir = APP_DIR / package.lstrip("./")
    return subprocess.run(
        cmd,
        cwd=pkg_dir,
        env=dict(env) if env is not None else None,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def discover_go_postgres_packages(roots: tuple[str, ...], env_var: str = "PDW_TEST_POSTGRES_URL") -> list[str]:
    """Find every Go package under `roots` whose *_test.go files reference `env_var`."""
    found: set[str] = set()
    for root in roots:
        base = APP_DIR / root.lstrip("./")
        if not base.exists():
            continue
        for path in base.rglob("*_test.go"):
            if env_var in path.read_text(encoding="utf-8", errors="ignore"):
                rel = path.parent.relative_to(APP_DIR).as_posix()
                found.add(f"./{rel}")
    return sorted(found)
