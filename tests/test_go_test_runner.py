"""The compiled Go test binary cache must rebuild on any input Go bakes in."""

from __future__ import annotations

import pytest

import tests.go_test_runner as runner


@pytest.fixture
def app(tmp_path, monkeypatch):
    root = tmp_path / "app"
    (root / "internal" / "guide" / "topics").mkdir(parents=True)
    (root / "go.mod").write_text("module example\n")
    (root / "internal" / "guide" / "guide.go").write_text("package guide\n")
    monkeypatch.setattr(runner, "APP_DIR", root)
    monkeypatch.setattr(runner, "_cached_fingerprint", None)
    return root


def _fingerprint() -> str:
    runner._cached_fingerprint = None
    return runner.app_tree_fingerprint()


@pytest.mark.parametrize(
    "relpath",
    [
        "internal/guide/guide.go",
        "go.sum",
        # go:embed inputs that are not Go source: each would otherwise leave a
        # binary built from the old bytes.
        "internal/guide/topics/sources.md",
        "internal/install/install.sh",
        "internal/engine/engine.wasm",
        "internal/web/bootstrap.js",
        "internal/macos/Info.plist",
        "internal/printing/print_job.test",
    ],
)
def test_any_file_under_app_changes_the_cache_key(app, relpath) -> None:
    before = _fingerprint()
    path = app / relpath
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"one")
    created = _fingerprint()
    path.write_bytes(b"two")  # same size: content, not size or mtime, is the key
    assert len({before, created, _fingerprint()}) == 3


def test_the_build_environment_changes_the_cache_key(app, monkeypatch) -> None:
    before = _fingerprint()
    monkeypatch.setenv("CGO_ENABLED", "0")
    assert _fingerprint() != before


def test_the_key_is_stable_when_nothing_changes(app) -> None:
    assert _fingerprint() == _fingerprint()
