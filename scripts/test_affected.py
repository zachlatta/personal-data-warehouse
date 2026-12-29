#!/usr/bin/env python3
"""Select and run only the PDW tests affected by a commit range or working tree.

Used by `.intelligence/gates.yaml` so V2 container merge queue trains and lands
run targeted tests (typically seconds to a few minutes) instead of the full
multi-hour suite, while automatically falling back to the full pytest suite
whenever shared infrastructure, database schema/migrations, or unmapped source
files change.

Range resolution order:
  1. `--range <revspec>` CLI flag
  2. `INTELLIGENCE_LAND_RANGE` environment variable (set by Intelligence V2 trains/lands)
  3. `origin/main..HEAD` plus any uncommitted working tree changes

Exit codes:
  0: all selected checks passed
  non-zero: a check failed (or invalid invocation)
"""

from __future__ import annotations

import argparse
import ast
import os
import subprocess
import sys
from collections import defaultdict, deque
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# Changes to any of these paths or basenames always force the full pytest suite.
FULL_SUITE_PATHS = frozenset(
    {
        "pyproject.toml",
        "uv.lock",
        ".python-version",
        "tests/__init__.py",
        "tests/conftest.py",
        "tests/local_test_runtime.py",
        "src/personal_data_warehouse/postgres.py",
        "src/personal_data_warehouse/schema_upgrade.py",
        "src/personal_data_warehouse/schema_migrations.py",
        "src/personal_data_warehouse/warehouse_catalog.json",
        "scripts/test_affected.py",
        ".intelligence/gates.yaml",
        ".intelligence/environment.yaml",
    }
)
FULL_SUITE_BASENAMES = frozenset({"conftest.py"})

# Always-fast baseline tests for non-code/docs/config changes.
BASELINE_TESTS = (
    "tests/test_no_agent_output_tracked.py",
    "tests/test_landing_files.py",
)

# Directories containing Python packages/modules.
PYTHON_ROOTS = ("src", "tests")


@dataclass(frozen=True)
class SelectionPlan:
    full_python: bool
    reason: str
    python_tests: tuple[str, ...]
    run_go_tests: bool
    run_go_lint: bool
    changed_files: tuple[str, ...]


def _git_lines(root: Path, *args: str) -> list[str] | None:
    proc = subprocess.run(
        ["git", *args],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


def detect_changed_files(root: Path, rev_range: str | None = None) -> list[str] | None:
    """Return repo-relative POSIX paths changed in rev_range (or origin/main..HEAD + worktree)."""
    spec = (rev_range or "").strip() or os.environ.get("INTELLIGENCE_LAND_RANGE", "").strip()
    if spec:
        return _git_lines(root, "diff", "--name-only", spec)

    base_ref = None
    for candidate in ("origin/main", "main"):
        if _git_lines(root, "rev-parse", "--verify", "-q", f"{candidate}^{{commit}}") is not None:
            base_ref = candidate
            break
    if base_ref is None:
        return None

    committed = _git_lines(root, "diff", "--name-only", f"{base_ref}...HEAD")
    unstaged = _git_lines(root, "diff", "--name-only")
    staged = _git_lines(root, "diff", "--cached", "--name-only")
    untracked = _git_lines(root, "ls-files", "--others", "--exclude-standard")
    if committed is None or unstaged is None or staged is None or untracked is None:
        return None
    return sorted(set(committed) | set(unstaged) | set(staged) | set(untracked))


def _module_name_for(rel: Path) -> str | None:
    if rel.suffix != ".py":
        return None
    parts = rel.parts
    if not parts:
        return None
    if parts[0] == "src" and len(parts) >= 2:
        mod_parts = list(parts[1:])
    elif parts[0] == "tests":
        mod_parts = list(parts)
    else:
        return None
    if mod_parts[-1] == "__init__.py":
        mod_parts = mod_parts[:-1]
    else:
        mod_parts[-1] = mod_parts[-1][:-3]
    if not mod_parts:
        return None
    return ".".join(mod_parts)


def _is_test_file(rel_str: str) -> bool:
    p = Path(rel_str)
    return bool(p.parts) and p.parts[0] == "tests" and p.suffix == ".py" and p.name.startswith("test_")


def _parse_imported_modules(file_path: Path, module_name: str, is_package: bool) -> set[str]:
    try:
        source = file_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(file_path))
    except (OSError, SyntaxError, UnicodeDecodeError):
        return set()

    pkg_parts = module_name.split(".") if is_package else module_name.split(".")[:-1]
    imported: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level > 0:
                up = node.level - 1
                if up <= len(pkg_parts):
                    prefix = pkg_parts[: len(pkg_parts) - up]
                    full_base = ".".join([*prefix, *([base] if base else [])])
                else:
                    full_base = ""
            else:
                full_base = base

            if full_base:
                imported.add(full_base)
            for alias in node.names:
                if alias.name == "*":
                    continue
                if full_base:
                    imported.add(f"{full_base}.{alias.name}")
    return imported


def build_reverse_import_graph(root: Path) -> tuple[dict[str, str], dict[str, str], dict[str, set[str]]]:
    """Build file<->module maps and reverse dependency edges: target_mod -> set[importer_mod]."""
    file_to_mod: dict[str, str] = {}
    mod_to_file: dict[str, str] = {}
    is_pkg: dict[str, bool] = {}

    for top in PYTHON_ROOTS:
        base = root / top
        if not base.is_dir():
            continue
        for path in base.rglob("*.py"):
            rel = path.relative_to(root)
            rel_str = rel.as_posix()
            mod = _module_name_for(rel)
            if not mod:
                continue
            file_to_mod[rel_str] = mod
            mod_to_file[mod] = rel_str
            is_pkg[mod] = rel.name == "__init__.py"

    known_mods = set(mod_to_file.keys())
    rev_deps: dict[str, set[str]] = defaultdict(set)

    for rel_str, mod in file_to_mod.items():
        refs = _parse_imported_modules(root / rel_str, mod, is_pkg[mod])
        for ref in refs:
            # Match exact module or its longest known ancestor module (e.g. `from pkg.mod import fn` -> `pkg.mod`).
            cur = ref
            while cur:
                if cur in known_mods:
                    if cur != mod:
                        rev_deps[cur].add(mod)
                    break
                if "." not in cur:
                    break
                cur = cur.rsplit(".", 1)[0]

    return file_to_mod, mod_to_file, rev_deps


def select_plan(root: Path, changed_files: list[str] | None) -> SelectionPlan:
    """Decide which Python and Go tests/lints to run for changed_files."""
    if changed_files is None:
        return SelectionPlan(
            full_python=True,
            reason="could not determine changed files from git",
            python_tests=(),
            run_go_tests=True,
            run_go_lint=True,
            changed_files=(),
        )

    files = tuple(sorted(set(changed_files)))
    if not files:
        existing_base = tuple(p for p in BASELINE_TESTS if (root / p).is_file())
        return SelectionPlan(
            full_python=False,
            reason="no files changed",
            python_tests=existing_base,
            run_go_tests=False,
            run_go_lint=False,
            changed_files=(),
        )

    run_go = any(f.startswith("app/") or f == "scripts/go_lint.sh" for f in files)

    for f in files:
        if f in FULL_SUITE_PATHS or Path(f).name in FULL_SUITE_BASENAMES:
            return SelectionPlan(
                full_python=True,
                reason=f"full-suite trigger modified: {f}",
                python_tests=(),
                run_go_tests=run_go,
                run_go_lint=run_go,
                changed_files=files,
            )

    file_to_mod, mod_to_file, rev_deps = build_reverse_import_graph(root)

    seed_mods: set[str] = set()
    selected_tests: set[str] = set()
    touched_src_or_scripts = False

    for f in files:
        if _is_test_file(f):
            if (root / f).is_file():
                selected_tests.add(f)
            continue

        if f in file_to_mod:
            seed_mods.add(file_to_mod[f])
            if f.startswith("src/"):
                touched_src_or_scripts = True
            continue

        # Deleted Python file under src/ or tests/: seed its parent package if present.
        if f.endswith(".py") and (f.startswith("src/") or f.startswith("tests/")):
            if f.startswith("src/"):
                touched_src_or_scripts = True
            mod = _module_name_for(Path(f))
            if mod:
                seed_mods.add(mod)
                parent = mod.rsplit(".", 1)[0] if "." in mod else ""
                if parent in mod_to_file:
                    seed_mods.add(parent)
            continue

        # Non-Python file inside src/<pkg>/... (e.g., SQL, JSON, YAML): seed every module in that package dir.
        if f.startswith("src/"):
            touched_src_or_scripts = True
            pkg_dir = Path(f).parent.as_posix() + "/"
            for rel_str, mod in file_to_mod.items():
                if rel_str.startswith(pkg_dir):
                    seed_mods.add(mod)
            continue

        # scripts/*.py (e.g., contract_audit.py): match any test importing that script stem or mentioning it.
        if f.startswith("scripts/") and f.endswith(".py"):
            touched_src_or_scripts = True
            stem = Path(f).stem
            for rel_str in file_to_mod:
                if _is_test_file(rel_str):
                    try:
                        text = (root / rel_str).read_text(encoding="utf-8", errors="ignore")
                    except OSError:
                        continue
                    if stem in text:
                        selected_tests.add(rel_str)

    # Transitive reverse-dependency BFS from seed modules.
    visited: set[str] = set(seed_mods)
    queue: deque[str] = deque(seed_mods)
    while queue:
        cur = queue.popleft()
        rel = mod_to_file.get(cur)
        if rel and _is_test_file(rel) and (root / rel).is_file():
            selected_tests.add(rel)
        for dep in rev_deps.get(cur, ()):
            if dep not in visited:
                visited.add(dep)
                queue.append(dep)

    # Also include test_landing_files when .intelligence/ or queue/landing files changed.
    for base in BASELINE_TESTS:
        if (root / base).is_file():
            if any(f.startswith(".intelligence/") or f.startswith("docs/") for f in files):
                selected_tests.add(base)

    # Safety fallback: if Python source/script code changed and static graph found zero tests, run full suite.
    if touched_src_or_scripts and not selected_tests:
        return SelectionPlan(
            full_python=True,
            reason="changed src/ or scripts/ files matched no tests statically; running full suite",
            python_tests=(),
            run_go_tests=run_go,
            run_go_lint=run_go,
            changed_files=files,
        )

    # If only Go app/ files changed, no need to run unrelated Python tests (just keep baseline fast tests).
    if not selected_tests and not run_go:
        for base in BASELINE_TESTS:
            if (root / base).is_file():
                selected_tests.add(base)

    return SelectionPlan(
        full_python=False,
        reason=f"selected {len(selected_tests)} affected Python test file(s)" + (" + Go app/ tests" if run_go else ""),
        python_tests=tuple(sorted(selected_tests)),
        run_go_tests=run_go,
        run_go_lint=run_go,
        changed_files=files,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run affected PDW tests for the current diff.")
    parser.add_argument("--range", dest="rev_range", default=None, help="Git revision range (default: $INTELLIGENCE_LAND_RANGE or origin/main..HEAD)")
    parser.add_argument("--dry-run", action="store_true", help="Print the selected plan without running tests")
    parser.add_argument("--go-lint-if-needed", action="store_true", help="Run scripts/go_lint.sh only if app/ or scripts/go_lint.sh changed")
    args = parser.parse_args(argv)

    changed = detect_changed_files(REPO_ROOT, args.rev_range)
    plan = select_plan(REPO_ROOT, changed)

    if args.go_lint_if_needed:
        if not plan.run_go_lint:
            print("test_affected: no app/ files changed; skipping scripts/go_lint.sh")
            return 0
        print("test_affected: app/ changed; running scripts/go_lint.sh")
        if args.dry_run:
            return 0
        return subprocess.run(["bash", "scripts/go_lint.sh"], cwd=REPO_ROOT, check=False).returncode

    print(f"test_affected: {plan.reason} (from {len(plan.changed_files)} changed file(s))")
    if args.dry_run:
        if plan.full_python:
            print("  python: FULL SUITE (uv run --frozen pytest -q -rs)")
        elif plan.python_tests:
            print(f"  python ({len(plan.python_tests)}): " + " ".join(plan.python_tests))
        else:
            print("  python: none")
        print(f"  go: {'go -C app test ./...' if plan.run_go_tests else 'skipped'}")
        return 0

    status = 0
    if plan.full_python:
        res = subprocess.run(["uv", "run", "--frozen", "pytest", "-q", "-rs"], cwd=REPO_ROOT, check=False)
        if res.returncode != 0:
            status = res.returncode
    elif plan.python_tests:
        res = subprocess.run(["uv", "run", "--frozen", "pytest", "-q", "-rs", *plan.python_tests], cwd=REPO_ROOT, check=False)
        if res.returncode != 0:
            status = res.returncode

    if status == 0 and plan.run_go_tests:
        res = subprocess.run(["go", "-C", "app", "test", "./..."], cwd=REPO_ROOT, check=False)
        if res.returncode != 0:
            status = res.returncode

    return status


if __name__ == "__main__":
    raise SystemExit(main())
