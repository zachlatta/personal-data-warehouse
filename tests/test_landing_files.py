"""The landing rules in .intelligence/ name real paths, keep the merge queue live, and gate only solo-worthy files.

A rule for a path that moved away protects nothing and says nothing, so these tests read the files
as their own readers do (docs/agents/landing-rules.md). ``solo`` is reserved strictly for:
- breaking schema changes and destructive data purges/rewrites
- true auth/login boundaries
- secret-broker, encryption, and credential vaults
- deploy, release, container, and landing config

Additive tables/columns and ``CREATE OR REPLACE VIEW`` definitions batch normally and do not force
``solo``.
"""

import re
import subprocess
from fnmatch import fnmatchcase
from functools import cache
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LANDING = ".intelligence/landing.txt"
QUEUE = ".intelligence/queue.txt"

#: Files with DDL statements that never touch a warehouse table.
NOT_THE_WAREHOUSE = {
    "app/internal/uploaders/": "an uploader's own state file on its device",
    "app/internal/browsersessions/chromium/chromiumtest/": "a made-up browser profile for tests",
    "src/personal_data_warehouse_whatsapp/state.py": "the client's own state file",
    "src/personal_data_warehouse/collation_health.py": "names the repair in a message and runs none",
}

#: Breaking/destructive schema DDL that requires a solo train. Additive DDL
#: (CREATE TABLE IF NOT EXISTS, ALTER TABLE ... ADD COLUMN, CREATE OR REPLACE VIEW,
#: CREATE INDEX) and trigger clauses (AFTER TRUNCATE ON) intentionally do not match.
_BREAKING_SCHEMA_STATEMENT = re.compile(
    r"\b(?:"
    r"DROP\s+(?:TABLE|SCHEMA|COLUMN|DATABASE|ROLE|EXTENSION)\b"
    r"|TRUNCATE\s+(?:TABLE\s+)?(?![Oo][Nn]\b)[A-Za-z_@{\"]"
    r"|ALTER\s+TABLE\b[^;\n]*\b(?:DROP\s+COLUMN|RENAME\s+(?:TO|COLUMN)|SET\s+SCHEMA|ALTER\s+COLUMN\b[^;\n]*\bTYPE)\b"
    r")"
)


@cache
def _tracked() -> tuple[str, ...]:
    listed = subprocess.run(["git", "ls-files", "-z"], cwd=REPO_ROOT, check=True, capture_output=True, text=True)
    return tuple(filter(None, listed.stdout.split("\0")))


def _matches(rule: str, path: str) -> bool:
    """A folder is a literal prefix (a * in it is no wildcard); elsewhere * stays within one name."""
    if rule.endswith("/"):
        return path.startswith(rule)
    return rule.count("/") == path.count("/") and all(map(fnmatchcase, path.split("/"), rule.split("/")))


def _rules(name: str) -> list[list[str]]:
    lines = (REPO_ROOT / name).read_text().splitlines()
    return [line.split() for line in lines if line.strip() and not line.startswith("#")]


def _solo() -> list[str]:
    return [rule[1] for rule in _rules(QUEUE) if rule[0] == "solo"]


def _goes_alone(path: str) -> bool:
    return any(_matches(rule, path) for rule in _solo())


def test_queue_mode_is_land():
    modes = [rule[1] for rule in _rules(QUEUE) if rule[0] == "mode"]
    assert modes == ["land"], f"expected `mode land` in {QUEUE}, got {modes!r}"


def test_every_landing_rule_names_a_path_that_exists():
    paths = [rule[1] for name in (LANDING, QUEUE) for rule in _rules(name) if rule[0] != "mode"]
    assert paths
    stale = [rule for rule in paths if not any(_matches(rule, path) for path in _tracked())]
    assert not stale, f"no tracked file is at {stale}: name where it went, or remove the line"


def test_a_risk_path_stands_alone_on_its_line():
    """Later words are read as table names, and the path then counts for SQL files alone."""
    assert [rule for rule in _rules(LANDING) if len(rule) != 2] == []


def test_every_file_with_breaking_schema_changes_goes_alone():
    missed = [
        path
        for path in _tracked()
        if path.startswith(("src/", "app/"))
        and path.endswith((".py", ".go", ".sql"))
        and not path.endswith("_test.go")
        and not path.startswith(tuple(NOT_THE_WAREHOUSE))
        and _BREAKING_SCHEMA_STATEMENT.search((REPO_ROOT / path).read_text(encoding="utf-8"))
        and not _goes_alone(path)
    ]
    assert not missed, f"add a solo line to {QUEUE} for breaking schema file(s): {missed}"


def test_additive_schema_and_view_files_do_not_force_solo():
    """Additive columns and CREATE OR REPLACE VIEW definitions batch in normal trains."""
    batchable = (
        "src/personal_data_warehouse/postgres.py",
        "src/personal_data_warehouse/schema.py",
        "src/personal_data_warehouse/warehouse_catalog.json",
        "src/personal_data_warehouse/pipeline_health_views.py",
        "src/personal_data_warehouse/finance_views.py",
        "src/personal_data_warehouse/source_sla.py",
        "src/personal_data_warehouse/pipeline_health.py",
        "app/internal/selfupdate/trial_test.go",
        "app/internal/config/config_test.go",
        "app/internal/mcpproxy/oauth_test.go",
    )
    still_solo = [path for path in batchable if _goes_alone(path)]
    assert not still_solo, f"these non-breaking/test files should batch, not force solo: {still_solo}"


def test_auth_secret_breaking_migration_and_deploy_files_go_alone():
    """Core auth, secret-broker, breaking migration, and deploy/release files stay solo."""
    required_solo = (
        # Breaking schema migrations & destructive purges
        "src/personal_data_warehouse/schema_upgrade.py",
        "src/personal_data_warehouse/schema_migrations.py",
        "src/personal_data_warehouse/screen_timelapse_purge.py",
        # Auth / login
        "app/internal/auth/service.go",
        "app/internal/accesstokens/service.go",
        "app/internal/server/review_signin.go",
        "app/internal/server/ingest.go",
        "app/cmd/pdw-mcp/main.go",
        "mobile/src/app/login.tsx",
        # Secret broker / encryption / vaults
        "app/internal/config/config.go",
        "app/internal/config/mutation_staging.go",
        "src/personal_data_warehouse/config.py",
        "app/internal/sealedstore/store.go",
        "app/internal/mcpproxy/store.go",
        "app/internal/mcpproxy/oauth.go",
        "app/internal/onepassword/service.go",
        "app/internal/server/credential_ingest.go",
        "app/internal/objectstore/credentials.go",
        "src/personal_data_warehouse/agent_tool_proxy.py",
        "app/internal/logsafe/logsafe.go",
        # Deploy / release / queue config
        ".intelligence/queue.txt",
        ".intelligence/gates.yaml",
        ".intelligence/release.json",
        ".intelligence/environment.yaml",
        ".github/workflows/python-tests.yml",
        "Dockerfile",
        "app/Dockerfile",
        "docker/dagster.yaml",
        "app/internal/selfupdate/selfupdate.go",
        "app/internal/clirelease/clirelease.go",
    )
    missing = [path for path in required_solo if not _goes_alone(path)]
    assert not missing, f"required solo paths missing from {QUEUE}: {missing}"
