"""The landing rules in .intelligence/ name real paths, and every file that changes a table goes alone.

A rule for a path that moved away protects nothing and says nothing, so these tests read the files
as their own readers do (docs/agents/landing-rules.md).
"""

import ast
import re
import subprocess
from fnmatch import fnmatchcase
from functools import cache
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LANDING = ".intelligence/landing.txt"
QUEUE = ".intelligence/queue.txt"

#: Files with table statements that change no warehouse table.
NOT_THE_WAREHOUSE = {
    "app/internal/uploaders/": "an uploader's own state file on its device",
    "app/internal/browsersessions/chromium/chromiumtest/": "a made-up browser profile for tests",
    "src/personal_data_warehouse_whatsapp/state.py": "the client's own state file",
    "src/personal_data_warehouse/collation_health.py": "names the repair in a message and runs none",
}
_TABLE_STATEMENT = re.compile(
    r"\b(?:CREATE|ALTER|DROP)\s+(?:OR\s+REPLACE\s+)?(?:(?:TEMP|TEMPORARY|UNLOGGED|UNIQUE|MATERIALIZED)\s+)*"
    r"(?:TABLE|VIEW|INDEX|SCHEMA|TYPE|FUNCTION|TRIGGER|SEQUENCE|EXTENSION|DATABASE|ROLE)\b"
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


def test_every_landing_rule_names_a_path_that_exists():
    paths = [rule[1] for name in (LANDING, QUEUE) for rule in _rules(name) if rule[0] != "mode"]
    assert paths
    stale = [rule for rule in paths if not any(_matches(rule, path) for path in _tracked())]
    assert not stale, f"no tracked file is at {stale}: name where it went, or remove the line"


def test_a_risk_path_stands_alone_on_its_line():
    """Later words are read as table names, and the path then counts for SQL files alone."""
    assert [rule for rule in _rules(LANDING) if len(rule) != 2] == []


def test_every_file_that_changes_a_table_goes_alone():
    missed = [
        path
        for path in _tracked()
        if path.startswith(("src/", "app/"))
        and path.endswith((".py", ".go", ".sql"))
        and not path.endswith("_test.go")
        and not path.startswith(tuple(NOT_THE_WAREHOUSE))
        and _TABLE_STATEMENT.search((REPO_ROOT / path).read_text(encoding="utf-8"))
        and not _goes_alone(path)
    ]
    assert not missed, f"add a solo line to {QUEUE} for {missed}"


def test_every_module_the_timeline_adapters_are_built_from_goes_alone():
    """An adapter's SQL is its signature, so an edit there can restart a walk of its whole history."""
    package = "src/personal_data_warehouse/"
    built_from = [
        node.module.removeprefix("personal_data_warehouse.")
        for node in ast.parse((REPO_ROOT / package / "timeline.py").read_text(encoding="utf-8")).body
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("personal_data_warehouse.")
    ]
    assert built_from
    assert [name for name in built_from if not _goes_alone(f"{package}{name.replace('.', '/')}.py")] == []
