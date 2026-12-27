"""Where the warehouse's own SQL and ensure code is written: one list of files.

``PostgresWarehouse`` is being split out of ``postgres.py`` into modules it
inherits from. A test that reads that code as text reads it through here, so the
code it guards can move between those files without the test losing sight of it.

Splitting another area out: add its file to ``WAREHOUSE_SOURCE_FILES``.
``test_every_module_the_warehouse_inherits_from_is_read_by_the_text_tests`` fails
until it is there.
"""

from __future__ import annotations

from pathlib import Path

SRC_ROOT = Path(__file__).resolve().parents[1] / "src/personal_data_warehouse"

WAREHOUSE_SOURCE_FILES: tuple[Path, ...] = (
    SRC_ROOT / "postgres.py",
    SRC_ROOT / "pipeline_health_views.py",
    SRC_ROOT / "search_functions.py",
    SRC_ROOT / "finance_views.py",
)


def warehouse_source() -> str:
    """The text of every file in the list."""
    return "\n".join(path.read_text(encoding="utf-8") for path in WAREHOUSE_SOURCE_FILES)


def warehouse_method_source(name: str) -> str:
    """The text of one warehouse method, after its name, from whichever file defines it."""
    found = [
        body.split("\n    def ", 1)[0]
        for path in WAREHOUSE_SOURCE_FILES
        for body in path.read_text(encoding="utf-8").split(f"\n    def {name}(")[1:]
    ]
    assert len(found) == 1, f"{name} is defined {len(found)} times in {[path.name for path in WAREHOUSE_SOURCE_FILES]}"
    return found[0]
