"""The selection rules of bin/pytest-fast (tests/incremental.py) that need no pytest run."""

from __future__ import annotations

from tests.incremental import (
    MODULE,
    NON_PYTHON,
    ParsedFile,
    glob_matches,
    module_name,
    program_prefixes,
)

SOURCE = '''
import os
from personal_data_warehouse import relations

LIMIT = 3


def helper(x):
    # a comment
    return x + 1


class Store:
    size = 2

    def put(self, value):
        from personal_data_warehouse.config import load
        return value

    def outer(self):
        def inner():
            return 1
        return inner()


@functools.cache
def memoised():
    return LIMIT
'''


def blocks(source: str) -> dict[str, str]:
    return ParsedFile("src/personal_data_warehouse/sample.py", source).blocks


def test_each_function_body_is_a_block_and_the_rest_is_the_module():
    found = blocks(SOURCE)
    assert set(found) == {MODULE, "helper", "Store.put", "Store.outer", "Store.outer.<locals>.inner"}


def test_comments_and_blank_lines_are_not_changes():
    edited = SOURCE.replace("    # a comment\n", "\n    # another comment\n\n")
    assert blocks(edited) == blocks(SOURCE)


def test_a_body_edit_changes_only_that_block():
    before, after = blocks(SOURCE), blocks(SOURCE.replace("return x + 1", "return x + 2"))
    assert {k for k in before if before[k] != after[k]} == {"helper"}


def test_a_nested_function_edit_leaves_its_parent_block_alone():
    before, after = blocks(SOURCE), blocks(SOURCE.replace("            return 1", "            return 2"))
    assert {k for k in before if before[k] != after[k]} == {"Store.outer.<locals>.inner"}


def test_constants_signatures_and_class_bodies_are_the_module_block():
    for edit in (("LIMIT = 3", "LIMIT = 4"), ("def helper(x):", "def helper(x, y=1):"), ("size = 2", "size = 3")):
        before, after = blocks(SOURCE), blocks(SOURCE.replace(*edit))
        assert {k for k in before if before[k] != after[k]} == {MODULE}, edit


def test_a_memoised_function_body_is_the_module_block():
    before, after = blocks(SOURCE), blocks(SOURCE.replace("return LIMIT", "return LIMIT + 1"))
    assert "memoised" not in before
    assert {k for k in before if before[k] != after[k]} == {MODULE}


def test_function_level_imports_stay_with_their_function():
    parsed = ParsedFile("src/personal_data_warehouse/sample.py", SOURCE)
    assert "personal_data_warehouse.config.load" in parsed.imports["Store.put"]
    assert "personal_data_warehouse.relations" in parsed.imports[MODULE]
    assert "personal_data_warehouse.config" not in parsed.imports[MODULE]


def test_code_objects_map_to_their_enclosing_block():
    parsed = ParsedFile("src/personal_data_warehouse/sample.py", SOURCE)
    assert parsed.block_for("helper") == ["helper"]
    assert parsed.block_for("Store.outer.<locals>.inner") == ["Store.outer.<locals>.inner"]
    assert parsed.block_for("helper.<locals>.<genexpr>") == ["helper"]
    assert parsed.block_for("Store") == [MODULE]
    assert parsed.block_for("memoised") == [MODULE]
    assert parsed.block_for("<module>") == [MODULE]


def test_module_names_follow_the_src_layout():
    assert module_name("src/personal_data_warehouse/postgres.py") == "personal_data_warehouse.postgres"
    assert module_name("src/personal_data_warehouse/defs/__init__.py") == "personal_data_warehouse.defs"
    assert module_name("tests/test_comma.py") == "tests.test_comma"


def test_programs_depend_on_what_they_can_read():
    assert NON_PYTHON in program_prefixes({("/usr/bin/go", "test", "./...", "cwd=/x/app")})
    assert program_prefixes({("git", "ls-files", "-z", "cwd=")}) == {""}
    assert program_prefixes({("/usr/bin/python3", "-c", "pass", "cwd=")}) == {""}
    # a system tool given only flags and outside paths reads nothing in the repository
    assert program_prefixes({("file", "-b", "/usr/bin/python3", "cwd=")}) == set()


def test_non_python_prefix_matches_every_path_but_python_files():
    assert glob_matches(NON_PYTHON, "tests/fixtures/cases.json")
    assert glob_matches(NON_PYTHON, "app/internal/feed/feed.go")
    assert not glob_matches(NON_PYTHON, "src/personal_data_warehouse/postgres.py")
    assert glob_matches("", "anything/at/all.py")
