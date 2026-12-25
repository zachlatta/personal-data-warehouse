"""The file archive: what it copies, how slowly, and that it never loses a copy.

The NAS is a temporary folder reached by running the same shell locally; the
warehouse and the app are a fake. Every id, name and count here is invented.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path

import pytest

from personal_data_warehouse import file_archive
from personal_data_warehouse.file_archive import (
    DAY,
    DRIVE,
    SLACK,
    Archive,
    ArchiveError,
    Nas,
    Pdw,
    RateLimited,
    Settings,
    State,
    TryLater,
    Unfetchable,
    drive_listing_sql,
    slack_listing_sql,
)

START = 2_000_000_000.0


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakePdw:
    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.listings: dict[str, list[dict]] = {group: [] for group in file_archive.GROUPS}
        self.content: dict[str, bytes] = {}
        self.failures: dict[str, Exception] = {}
        self.fetched: list[tuple[str, float]] = []
        self.flags = 0
        self.audit_error: Exception | None = None

    def add(self, group: str, file_id: str, *, age: float = 30 * DAY, content: bytes | None = None, **extra) -> None:
        content = content if content is not None else f"bytes of {file_id}".encode()
        self.content[file_id] = content
        item = {
            "account": "someone@example.com", "file_id": file_id, "name": f"{file_id}.bin", "mime_type": "image/png",
            "size": len(content), "changed_at": self.clock.now - age, "hosted": True,
        }  # fmt: skip
        if group == DRIVE:
            item["md5"] = hashlib.md5(content).hexdigest()
        self.listings[group] = [i for i in self.listings[group] if i["file_id"] != file_id] + [item | extra]

    def sql(self, statement: str) -> list[dict]:
        if statement.startswith("SELECT count(*)"):
            return [{"files": 7, "bytes": 700}]
        if "base_google_drive" in statement:
            return self.listings[DRIVE]
        return next(rows for group, rows in self.listings.items() if group != DRIVE and file_archive.SLACK_GROUPS[group] in statement)

    def excessive_download_flags(self, since: float) -> int:
        if self.audit_error:
            raise self.audit_error
        return self.flags

    def describe(self, row) -> dict:
        return {"size_bytes": len(self.content[row["file_id"]]), "download_url": row["file_id"], "filename": row["name"]}

    def download(self, url: str, spool: Path) -> tuple[int, str, str]:
        self.fetched.append((url, self.clock.now))
        if url in self.failures:
            raise self.failures[url]
        body = self.content[url]
        spool.write_bytes(body)
        return len(body), hashlib.sha256(body).hexdigest(), hashlib.md5(body).hexdigest()

    @property
    def order(self) -> list[str]:
        return [url for url, _ in self.fetched]


class Rig:
    def __init__(self, tmp_path: Path, **settings) -> None:
        self.root = tmp_path / "nas"
        self.root.mkdir()
        self.tmp_path = tmp_path
        self.clock = Clock()
        self.pdw = FakePdw(self.clock)
        self.settings = Settings(
            root=str(self.root), ssh_host="nas.example.com", excluded_channels=("C0HELDOUT",),
            state_dir=tmp_path / "state", min_free_bytes=0, **settings,
        )  # fmt: skip
        self.archive = self.reopen("state.sqlite")

    def reopen(self, name: str) -> Archive:
        nas = Nas(str(self.root), ["bash", "-c"], min_free_bytes=self.settings.min_free_bytes)
        state = State(self.settings.state_dir / name)
        return Archive(self.settings, state=state, nas=nas, pdw=self.pdw, clock=self.clock, sleep=self.clock.sleep)

    def fill(self) -> None:
        """One old file in every group, so a full listing is never empty."""
        for number, group in enumerate(file_archive.GROUPS):
            self.pdw.add(group, f"F0FILL{number}")

    def stored(self) -> list[Path]:
        return sorted(p for p in self.root.glob("objects/**/*") if p.is_file() and p.suffix != ".json")


@pytest.fixture(autouse=True)
def roomy_spool(monkeypatch):
    monkeypatch.setattr(file_archive, "SPOOL_HEADROOM_BYTES", 0)


@pytest.fixture
def rig(tmp_path):
    rig = Rig(tmp_path)
    rig.fill()
    return rig


# --- storing ------------------------------------------------------------------


def test_a_file_is_stored_under_its_hash_with_a_record_beside_it(rig):
    rig.pdw.add(DRIVE, "D0REPORT", content=b"quarterly numbers")
    assert rig.archive.run(60) == []
    sha = hashlib.sha256(b"quarterly numbers").hexdigest()
    path = rig.root / f"objects/google_drive/someone@example.com/RT/D0REPORT/{sha}"
    assert path.read_bytes() == b"quarterly numbers"
    record = json.loads(Path(f"{path}.json").read_text())
    assert (record["source"], record["source_id"], record["size"], record["sha256"]) == (DRIVE, "D0REPORT", 17, sha)
    assert rig.archive.verify()["wrong"] == 0
    assert not list((rig.root / ".incoming").iterdir())
    assert not (rig.settings.state_dir / "spool" / "current").exists()


def test_a_changed_file_lands_beside_the_old_version_and_at_most_daily(rig):
    rig.pdw.add(DRIVE, "D0DRAFT", content=b"first")
    rig.archive.run(60)
    for text in (b"second", b"third"):
        rig.clock.now += 3600
        rig.pdw.add(DRIVE, "D0DRAFT", age=0, content=text)
        rig.archive.run(60)
    folder = rig.root / "objects/google_drive/someone@example.com/FT/D0DRAFT"
    contents = lambda: {p.read_bytes() for p in folder.iterdir() if p.suffix != ".json"}  # noqa: E731
    assert contents() == {b"first"}
    rig.clock.now += DAY
    rig.archive.run(60)
    assert contents() == {b"first", b"third"}


def test_a_file_deleted_at_the_source_keeps_its_copy(rig):
    rig.pdw.add(DRIVE, "D0GONE", content=b"keep me")
    rig.archive.run(60)
    rig.pdw.listings[DRIVE] = [i for i in rig.pdw.listings[DRIVE] if i["file_id"] != "D0GONE"]
    rig.clock.now += 2 * DAY
    rig.archive.run(60)
    assert b"keep me" in {p.read_bytes() for p in rig.stored()}


def test_an_existing_file_is_never_overwritten(tmp_path):
    root = tmp_path / "nas"
    root.mkdir()
    nas = Nas(str(root), ["bash", "-c"], min_free_bytes=0)
    body = b"original"
    sha = hashlib.sha256(body).hexdigest()
    assert nas.put("objects/x", body, size=8, sha256=sha) == "stored"
    assert nas.put("objects/x", body, size=8, sha256=sha) == "exists"
    with pytest.raises(Unfetchable):
        nas.put("objects/x", b"replaced", size=8, sha256=hashlib.sha256(b"replaced").hexdigest())
    assert (root / "objects/x").read_bytes() == body


@pytest.mark.parametrize(("size", "sha"), [(5, hashlib.sha256(b"abcd").hexdigest()), (4, "0" * 64)])
def test_a_copy_that_arrives_wrong_is_not_put_in_place(tmp_path, size, sha):
    nas = Nas(str(tmp_path), ["bash", "-c"], min_free_bytes=0)
    with pytest.raises(TryLater):
        nas.put("objects/x", b"abcd", size=size, sha256=sha)
    assert not (tmp_path / "objects/x").exists()
    assert not list((tmp_path / ".incoming").iterdir())


def test_a_missing_archive_folder_is_an_error_not_a_new_folder(tmp_path):
    nas = Nas(str(tmp_path / "unmounted"), ["bash", "-c"], min_free_bytes=0)
    with pytest.raises(ArchiveError, match="missing-root"):
        nas.put("objects/x", b"a", size=1, sha256=hashlib.sha256(b"a").hexdigest())
    assert not (tmp_path / "unmounted").exists()


def test_low_space_pauses_everything(tmp_path):
    rig = Rig(tmp_path)
    rig.fill()
    object.__setattr__(rig.settings, "min_free_bytes", 10**18)
    rig.archive = rig.reopen("state.sqlite")
    assert any("free-space floor" in problem for problem in rig.archive.run(60))
    assert rig.pdw.fetched == []


def test_a_checksum_that_differs_from_drives_is_not_stored(rig):
    rig.pdw.add(DRIVE, "D0MIX", content=b"served", md5="0" * 32)
    rig.archive.run(60)
    assert b"served" not in {p.read_bytes() for p in rig.stored()}
    row = rig.archive.state.rows("SELECT * FROM files WHERE file_id = 'D0MIX'")[0]
    assert row["status"] == "pending" and "checksum" in row["reason"]


def test_losing_the_local_state_does_not_download_again(rig):
    rig.archive.run(4 * 3600)
    assert len(rig.stored()) == 5
    rig.pdw.fetched.clear()
    rig.archive = rig.reopen("fresh.sqlite")
    rig.archive.run(60)
    assert rig.pdw.fetched == []


# --- order and pace -----------------------------------------------------------


def test_order_is_new_files_then_drive_then_each_slack_group(rig):
    rig.archive.refresh()
    rig.clock.now += 3600
    rig.pdw.add("slack_private", "F0NEW", age=0)
    rig.archive.run(12 * 3600)
    assert rig.pdw.order == ["F0NEW", "F0FILL4", "F0FILL0", "F0FILL1", "F0FILL2", "F0FILL3"]


def test_slack_is_spread_over_the_day_and_downtime_is_not_made_up(tmp_path):
    rig = Rig(tmp_path, slack_daily_limit=24)
    rig.fill()
    for number in range(60):
        rig.pdw.add("slack_dm", f"F0DM{number:03}")
    # One-hour windows: Slack stops when its audit log has not been read for two hours.
    for _ in range(24):
        rig.archive.run(3600)
    rig.clock.now += 5 * 3600
    for _ in range(4):
        rig.archive.run(3600)
    slack = [at for url, at in rig.pdw.fetched if url != "F0FILL4"]
    assert min(b - a for a, b in zip(slack, slack[1:])) >= 3600
    assert max(sum(1 for t in slack if start <= t < start + DAY) for start in slack) <= 24
    assert len(slack) > 24


def test_a_rate_limit_stops_slack_for_a_day_and_drive_goes_on(rig):
    rig.pdw.failures["F0FILL0"] = RateLimited()
    problems = rig.archive.run(6 * 3600)
    assert [url for url in rig.pdw.order if url != "F0FILL4"] == ["F0FILL0"]
    assert "F0FILL4" in rig.pdw.order
    assert any("slack downloads paused" in problem for problem in problems)
    del rig.pdw.failures["F0FILL0"]
    rig.clock.now += DAY
    assert rig.archive.run(6 * 3600) == []
    assert len(rig.stored()) == 5


def test_repeated_unexplained_slack_failures_are_treated_as_a_rate_limit(rig):
    for number in range(6):
        rig.pdw.add("slack_dm", f"F0BAD{number}")
        rig.pdw.failures[f"F0BAD{number}"] = TryLater("the app answered HTTP 502")
    rig.pdw.failures["F0FILL0"] = TryLater("the app answered HTTP 502")
    rig.archive.run(12 * 3600)
    assert len([url for url in rig.pdw.order if url != "F0FILL4"]) == file_archive.FAILURE_BREAKER


def test_a_drive_rate_limit_pauses_drive_for_an_hour_without_costing_a_try(rig):
    rig.pdw.add(DRIVE, "D0LIMITED", age=DAY)
    rig.pdw.failures["D0LIMITED"] = RateLimited()
    problems = rig.archive.run(1800)
    assert [url for url in rig.pdw.order if url in ("D0LIMITED", "F0FILL4")] == ["D0LIMITED"]
    assert any("google_drive downloads paused" in problem for problem in problems)
    assert rig.archive.state.rows("SELECT attempts FROM files WHERE file_id = 'D0LIMITED'")[0]["attempts"] == 0
    del rig.pdw.failures["D0LIMITED"]
    rig.clock.now += 3600
    rig.archive.run(1800)
    assert {"D0LIMITED", "F0FILL4"} <= set(rig.pdw.order[1:])


def test_repeated_unexplained_drive_failures_pause_drive_and_not_slack(rig):
    bad = [f"D0BAD{number}" for number in range(6)]
    for file_id in bad:
        rig.pdw.add(DRIVE, file_id, age=DAY)
        rig.pdw.failures[file_id] = TryLater("the app answered HTTP 502")
    problems = rig.archive.run(1800)
    assert len([url for url in rig.pdw.order if url in bad]) == file_archive.FAILURE_BREAKER
    assert "F0FILL4" not in rig.pdw.order and "F0FILL0" in rig.pdw.order
    assert any("google_drive downloads paused" in problem for problem in problems)
    assert not any("slack downloads paused" in problem for problem in problems)
    rig.clock.now += 3600
    rig.archive.run(1800)
    assert set(bad) <= set(rig.pdw.order)


def test_a_drive_success_between_failures_does_not_pause_drive(rig):
    for number in range(6):
        rig.pdw.add(DRIVE, f"D0MIXED{number}", age=DAY + number)
        if number % 3:
            rig.pdw.failures[f"D0MIXED{number}"] = TryLater("the app answered HTTP 502")
    problems = rig.archive.run(1800)
    assert "F0FILL4" in rig.pdw.order
    assert not any("google_drive downloads paused" in problem for problem in problems)


def test_files_slack_serves_in_a_special_way_do_not_look_like_a_rate_limit(rig):
    for number in range(6):
        rig.pdw.add("slack_dm", f"F0PAGE{number}", mime_type="text/html")
        rig.pdw.failures[f"F0PAGE{number}"] = TryLater("the provider returned a web page instead of the file")
    rig.archive.run(12 * 3600)
    assert {"F0FILL0", "F0FILL1", "F0FILL2", "F0FILL3"} <= set(rig.pdw.order)


def test_a_slack_flag_halts_slack_until_an_operator_resumes(rig):
    rig.pdw.flags = 1
    for _ in range(3):
        problems = rig.archive.run(3600)
        assert any("halted" in problem for problem in problems)
        rig.clock.now += DAY
    assert set(rig.pdw.order) == {"F0FILL4"}
    rig.pdw.flags = 0
    rig.archive.run(3600)
    assert set(rig.pdw.order) == {"F0FILL4"}, "a flag that ages out must not resume by itself"
    rig.archive.resume_slack()
    rig.archive.run(3600)
    assert len(rig.pdw.order) > 1


def test_an_unreadable_audit_log_stops_slack(rig):
    rig.pdw.audit_error = ArchiveError("the Slack audit log gave no answer")
    problems = rig.archive.run(3600)
    assert rig.pdw.order == ["F0FILL4"]
    assert any("audit log" in problem for problem in problems)


# --- scope and reasons --------------------------------------------------------


def test_held_out_channels_are_left_out_of_every_slack_listing():
    for group in file_archive.SLACK_GROUPS:
        assert "c.conversation_id NOT IN ('C0HELDOUT')" in slack_listing_sql(group, ("C0HELDOUT",))
    assert "is_excluded = 0" in drive_listing_sql() and "trashed = 0" in drive_listing_sql()


def test_status_names_what_is_excluded_and_is_not_complete_while_a_channel_is_held_out(rig):
    rig.archive.run(12 * 3600)
    status = json.loads((rig.root / "_status/status.json").read_text())
    assert status["excluded"]["held_out_private_channels"] == {"files": 7, "bytes": 700, "why": "excluded, waiting for Zach"}
    assert status["excluded"]["other_public_channel_files"]["why"] == "excluded by design"
    assert status["complete"] is False


def test_every_file_not_stored_has_a_reason(rig):
    rig.pdw.add("slack_dm", "F0EXTERNAL", hosted=False)
    rig.pdw.add("slack_dm", "F0DELETED")
    rig.pdw.failures["F0DELETED"] = Unfetchable("deleted at the source")
    rig.pdw.add(DRIVE, "D0FORM", mime_type="application/vnd.google-apps.form")
    rig.pdw.add(DRIVE, "D0FLAKY")
    rig.pdw.failures["D0FLAKY"] = TryLater("the app answered HTTP 502")
    for _ in range(20):
        rig.archive.run(3600)
        rig.clock.now += 2 * DAY
    rows = {row["file_id"]: (row["status"], row["reason"]) for row in rig.archive.state.rows("SELECT * FROM files WHERE reason <> ''")}
    assert rows["F0EXTERNAL"][0] == "failed" and "not hosted" in rows["F0EXTERNAL"][1]
    assert rows["F0DELETED"] == ("failed", "deleted at the source")
    assert rows["D0FORM"][0] == "failed" and "no export in Google's documentation" in rows["D0FORM"][1]
    assert rows["D0FLAKY"][0] == "failed" and "gave up after 5 tries" in rows["D0FLAKY"][1]
    assert not {"F0EXTERNAL", "D0FORM"} & set(rig.pdw.order)


@pytest.mark.parametrize(
    ("kind", "says"),
    [
        ("drawing", "Google Drawing: Google can export it, PDW does not"),
        ("vid", "Google Vids video: Google can export it, PDW does not"),
        ("script", "Google Apps Script: Google can export it, PDW does not"),
        ("shortcut", "points at another file"),
        ("map", "no export in Google's documentation"),
    ],
)
def test_a_skipped_google_type_says_whose_limit_it_is_also_when_listed_before(rig, kind, says):
    rig.pdw.add(DRIVE, "D0NATIVE", mime_type=f"application/vnd.google-apps.{kind}")
    rig.archive.refresh()
    rig.archive.state.db.execute("UPDATE files SET reason = 'an older reason' WHERE file_id = 'D0NATIVE'")
    rig.clock.now += DAY
    rig.archive.refresh()
    [row] = rig.archive.state.rows("SELECT status, reason FROM files WHERE file_id = 'D0NATIVE'")
    assert row["status"] == "failed" and says in row["reason"]


def test_a_listing_does_not_replace_why_a_download_failed(rig):
    rig.pdw.failures["F0FILL4"] = Unfetchable("deleted at the source")
    rig.archive.run(60)
    rig.clock.now += DAY
    rig.archive.refresh()
    assert rig.archive.state.rows("SELECT reason FROM files WHERE file_id = 'F0FILL4'")[0]["reason"] == "deleted at the source"


def test_a_file_in_two_groups_is_copied_once_as_the_first_group(rig):
    rig.pdw.add("slack_private", "F0BOTH")
    rig.pdw.add("slack_dm", "F0BOTH")
    rig.archive.run(12 * 3600)
    assert rig.pdw.order.count("F0BOTH") == 1
    assert rig.archive.state.rows("SELECT grp FROM files WHERE file_id = 'F0BOTH'")[0]["grp"] == "slack_dm"


def test_an_empty_full_listing_is_an_error(rig):
    rig.pdw.listings["slack_dm"] = []
    assert any("came back empty for slack_dm" in problem for problem in rig.archive.run(60))


def test_a_new_file_left_waiting_reads_as_behind(rig):
    rig.archive.refresh()
    rig.pdw.flags = 1
    rig.clock.now += 3600
    rig.pdw.add("slack_dm", "F0WAIT", age=0)
    rig.archive.run(60)
    rig.clock.now += 3 * DAY
    assert any("behind: 1 new file" in problem for problem in rig.archive.run(60))


def test_the_sample_takes_every_group_and_spends_the_same_budget(tmp_path):
    rig = Rig(tmp_path, slack_daily_limit=6)
    for group in file_archive.GROUPS:
        for number in range(5):
            rig.pdw.add(group, f"F0{group.upper().replace('_', '')}{number}")
    report = rig.archive.sample(2, 5.0, seed=1)
    assert report[DRIVE]["stored"] == 2
    assert sum(report[group]["stored"] for group in file_archive.SLACK_GROUPS) == 6
    assert "stopped" in report["slack_private"]
    assert rig.archive.state.downloads_since(SLACK, rig.clock.now - DAY) == 6


# --- settings and the app client ----------------------------------------------

ENV = {
    "PDW_FILE_ARCHIVE_ROOT": "/archive/",
    "PDW_FILE_ARCHIVE_SSH_HOST": "nas.example.com",
    "PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS": "C0AAA, G0BBB",
}


def test_settings():
    settings = Settings.from_env(ENV)
    assert (settings.root, settings.excluded_channels, settings.slack_daily_limit) == ("/archive", ("C0AAA", "G0BBB"), 250)
    assert settings.min_free_bytes == 2 * 10**12
    assert Settings.from_env(ENV | {"PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS": "none"}).excluded_channels == ()
    for name in ENV:
        with pytest.raises(ArchiveError, match=name):
            Settings.from_env({key: value for key, value in ENV.items() if key != name})
    with pytest.raises(ArchiveError, match="channel ids"):
        Settings.from_env(ENV | {"PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS": "x') OR 1=1"})


class FakeResponse:
    def __init__(self, status: int, body: bytes = b"", headers: dict | None = None) -> None:
        self.status_code, self.body, self.headers, self.text = status, body, headers or {}, body.decode()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def iter_content(self, _size):
        yield from (self.body[:2], self.body[2:])


class FakeSession:
    def __init__(self, response: FakeResponse) -> None:
        self.response = response
        self.headers: dict = {}

    def get(self, _url, **kwargs):
        self.headers = kwargs["headers"]
        assert kwargs["stream"] and not kwargs["allow_redirects"]
        return self.response


def test_download_streams_and_hashes(tmp_path):
    session = FakeSession(FakeResponse(200, b"hello", {"Content-Length": "5"}))
    size, sha, md5 = Pdw(binary="pdw", token="t0ken", session=session).download("https://app.example.com/x", tmp_path / "spool")
    assert (size, sha, md5) == (5, hashlib.sha256(b"hello").hexdigest(), hashlib.md5(b"hello").hexdigest())
    assert (tmp_path / "spool").read_bytes() == b"hello"
    assert session.headers["Authorization"] == "Bearer pdw-file-archive:t0ken"


@pytest.mark.parametrize(
    ("response", "error"),
    [
        (FakeResponse(200, b"hel", {"Content-Length": "5"}), TryLater),
        (FakeResponse(429), RateLimited),
        (FakeResponse(404), Unfetchable),
        (FakeResponse(403, b"blocked by policy: blocked:external"), Unfetchable),
        (FakeResponse(403, b"blocked by policy: blocked:redirect"), TryLater),
        (FakeResponse(403, b"invalid or expired link"), TryLater),
        (FakeResponse(413), file_archive.NeedsNewerApp),
        (FakeResponse(502), TryLater),
        (FakeResponse(503), TryLater),
    ],
)
def test_download_answers(tmp_path, response, error):
    with pytest.raises(error):
        Pdw(binary="pdw", session=FakeSession(response)).download("https://app.example.com/x", tmp_path / "spool")


DRIVE_403 = 'drive request failed: status 403: {"error": {"code": 403, "errors": [{"reason": "%s"}]}}'


@pytest.mark.parametrize(
    ("error", "raises"),
    [
        ("objectstore: provider rate limited", RateLimited),
        ("drive request failed: status 429: ", RateLimited),
        ("slack files.info: ratelimited", RateLimited),
        *(
            (DRIVE_403 % reason, RateLimited)
            for reason in (
                "userRateLimitExceeded", "rateLimitExceeded", "sharingRateLimitExceeded", "dailyLimitExceeded", "quotaExceeded",
            )
        ),
        (DRIVE_403 % "downloadQuotaExceeded", TryLater),
        (DRIVE_403 % "insufficientFilePermissions", TryLater),
        ("drive request failed: status 500: request 14290", TryLater),
        ("blocked by policy: blocked:external", Unfetchable),
    ],
)  # fmt: skip
def test_get_object_answers(tmp_path, error, raises):
    binary = tmp_path / "pdw"
    answer = tmp_path / "answer.json"
    answer.write_text(json.dumps({"error": error}))
    binary.write_text(f"#!/bin/sh\ncat > /dev/null\ncat '{answer}'\n")
    binary.chmod(0o755)
    with pytest.raises(raises):
        Pdw(binary=str(binary)).describe({"source": DRIVE, "account": "someone@example.com", "file_id": "D0X"})


# --- the service --------------------------------------------------------------


def test_the_service_resumes_itself_and_reports_under_its_own_pipeline():
    repo = Path(__file__).resolve().parent.parent
    unit = (repo / "ops/systemd/personal-data-warehouse-file-archive.service").read_text()
    wrapper = (repo / "bin/file-archive-systemd").read_text()
    assert "Restart=always" in unit and "WantedBy=default.target" in unit and "StartLimitIntervalSec=0" in unit
    assert "bin/file-archive-systemd" in unit
    assert f'pdw_post_heartbeat "{file_archive.PIPELINE}"' in wrapper
    from personal_data_warehouse.pipeline_health import pipeline

    entry = pipeline(file_archive.PIPELINE)
    assert entry.state is not None and entry.state.scope_value == file_archive.PIPELINE
    assert entry.expected_run_interval is not None


def test_a_failed_window_posts_its_reason_as_the_heartbeat(tmp_path):
    bin_dir = tmp_path / ".local/bin"
    bin_dir.mkdir(parents=True)
    posted = tmp_path / "posted"
    (bin_dir / "uv").write_text("#!/bin/sh\necho 'error: behind: 3 new file(s) waiting over two days' >&2\nexit 1\n")
    (bin_dir / "pdw").write_text(f'#!/bin/sh\nprintf "%s\\n" "$@" > {posted}\n')
    for stub in bin_dir.iterdir():
        stub.chmod(0o755)
    wrapper = Path(__file__).resolve().parent.parent / "bin/file-archive-systemd"
    done = subprocess.run([str(wrapper)], env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"}, timeout=60)
    assert done.returncode == 1
    args = posted.read_text().splitlines()
    assert args[args.index("--pipeline") + 1] == "file_archive"
    assert args[args.index("--exit-code") + 1] == "1"
    assert args[args.index("--error") + 1] == "behind: 3 new file(s) waiting over two days"
