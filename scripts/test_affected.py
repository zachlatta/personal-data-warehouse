#!/usr/bin/env python3
"""Select and run only the PDW tests affected by a commit range or working tree.

Used by `.intelligence/gates.yaml` so V2 container merge queue trains and lands
run targeted tests (typically seconds to a few minutes) instead of the full
multi-hour suite, while automatically falling back to the full pytest suite
whenever shared infrastructure, database schema/migrations, or unmapped source
files change.

Go tests and lint run on the changed packages and the packages that import them,
or on ./... when a change to app/ cannot be mapped to packages.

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

FULL_GO = ("./...",)
# Changes to any of these paths, or to a Go module file under app/, always force
# every Go package.
FULL_GO_PATHS = frozenset(
    {
        "app/.golangci.yml",
        "scripts/go_lint.sh",
        "scripts/test_affected.py",
        ".intelligence/gates.yaml",
        ".intelligence/environment.yaml",
    }
)
GO_MODULE_BASENAMES = frozenset({"go.mod", "go.sum", "go.work", "go.work.sum"})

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
    go_packages: tuple[str, ...]
    changed_files: tuple[str, ...]

    @property
    def full_go(self) -> bool:
        return self.go_packages == FULL_GO

    @property
    def run_go_tests(self) -> bool:
        return bool(self.go_packages)

    @property
    def run_go_lint(self) -> bool:
        return bool(self.go_packages)


def _git_paths(root: Path, *args: str) -> list[str] | None:
    proc = subprocess.run(
        ["git", *args, "-z"],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return [os.fsdecode(path) for path in proc.stdout.split(b"\0") if path]


def detect_changed_files(root: Path, rev_range: str | None = None) -> list[str] | None:
    """Return repo-relative POSIX paths changed in rev_range (or origin/main..HEAD + worktree)."""
    # A move can affect both packages, including when its destination is outside app/.
    diff = ("diff", "--name-only", "--no-renames")
    spec = (rev_range or "").strip() or os.environ.get("INTELLIGENCE_LAND_RANGE", "").strip()
    if spec:
        return _git_paths(root, *diff, spec)

    base_ref = None
    for candidate in ("origin/main", "main"):
        if subprocess.run(
            ["git", "rev-parse", "--verify", "-q", f"{candidate}^{{commit}}"], cwd=root, capture_output=True
        ).returncode == 0:
            base_ref = candidate
            break
    if base_ref is None:
        return None

    committed = _git_paths(root, *diff, f"{base_ref}...HEAD")
    unstaged = _git_paths(root, *diff)
    staged = _git_paths(root, *diff, "--cached")
    untracked = _git_paths(root, "ls-files", "--others", "--exclude-standard")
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


# Active source, object and embed inputs from go help list. CompiledGoFiles
# requires -compiled and includes generated outputs of these sources.
GO_PRODUCTION_FIELDS = (
    "GoFiles", "CgoFiles", "CFiles", "CXXFiles", "MFiles", "HFiles", "FFiles",
    "SFiles", "SwigFiles", "SwigCXXFiles", "SysoFiles", "EmbedFiles",
)

# -test resolves TestEmbedFiles and XTestEmbedFiles. Keep the original packages
# matched by ./..., excluding generated test binaries and recompiled variants.
GO_LIST_FORMAT = (
    '{{if and .Match (not .ForTest)}}'
    '{{.ImportPath}}\t{{.Dir}}\t{{join .Imports " "}}\t{{join .TestImports " "}}\t{{join .XTestImports " "}}'
    '\t{{.Incomplete}}\t{{if or .EmbedPatterns .TestEmbedPatterns .XTestEmbedPatterns}}embed{{end}}'
    + "".join('{{range .%s}}\tprod:{{.}}{{end}}' % field for field in GO_PRODUCTION_FIELDS)
    + '{{range .TestEmbedFiles}}\ttest:{{.}}{{end}}'
    '{{range .XTestEmbedFiles}}\ttest:{{.}}{{end}}'
    '{{end}}'
)


def _go_packages(root: Path, files: tuple[str, ...]) -> tuple[str, ...]:
    if FULL_GO_PATHS.intersection(files):
        return FULL_GO
    changed = [Path(f).relative_to("app") for f in files if f.startswith("app/")]
    if not changed:
        return ()
    if any(file.name in GO_MODULE_BASENAMES for file in changed):
        return FULL_GO
    app = root.resolve() / "app"
    if not app.is_dir() or app.is_symlink():
        return FULL_GO
    try:
        listed = subprocess.run(
            ["go", "-C", "app", "list", "-test", "-f", GO_LIST_FORMAT, "./..."],
            cwd=root, capture_output=True, text=True, timeout=60, check=False,
        )
        if listed.returncode:
            return FULL_GO
        return _affected_go_packages(app, changed, listed.stdout)
    except (OSError, subprocess.TimeoutExpired, ValueError, RuntimeError):
        # Missing tool, invalid listing or unresolved path: let the full checks diagnose it.
        return FULL_GO


def _affected_go_packages(app: Path, changed: list[Path], listing: str) -> tuple[str, ...]:
    packages: dict[Path, str] = {}
    patterns: dict[str, str] = {}
    embedding: set[Path] = set()
    production_readers: dict[Path, set[str]] = defaultdict(set)
    test_embedded_by: dict[Path, set[str]] = defaultdict(set)
    callers: dict[str, set[str]] = defaultdict(set)
    test_callers: dict[str, set[str]] = defaultdict(set)
    for row in listing.splitlines():
        name, directory, imports, tests, xtests, incomplete, embed, *assets = row.split("\t")
        path = Path(directory)
        rel = path.relative_to(app)
        if (not name or name in patterns or rel in packages or incomplete != "false"
                or embed not in ("", "embed") or not path.is_dir() or path.resolve() != path):
            return FULL_GO
        packages[rel] = name
        patterns[name] = f"./{rel.as_posix()}" if rel.parts else "."
        if embed:
            embedding.add(rel)
        for item in assets:
            kind, asset = item.split(":", 1)
            if kind not in {"prod", "test"} or not asset:
                return FULL_GO
            readers = production_readers if kind == "prod" else test_embedded_by
            readers[rel / asset].add(name)
        for dependency in imports.split():
            callers[dependency].add(name)
        for dependency in tests.split() + xtests.split():
            test_callers[dependency].add(name)

    production: set[str] = set()
    selected: set[str] = set()
    for file in changed:
        if (app / file).resolve() != app / file:
            return FULL_GO
        owner = next((parent for parent in file.parents if parent in packages), None)
        if owner is None or (file.suffix == ".go" and owner != file.parent):
            # A removed Go package must never be attributed to a surviving ancestor.
            return FULL_GO
        # Deleted assets no longer appear in the embedding ancestor's file list.
        if not (app / file).exists() and embedding.intersection(owner.parents):
            return FULL_GO
        package = packages[owner]
        production.update(production_readers[file])
        selected.update(test_embedded_by[file])
        if file.suffix == ".go":
            if file.name.endswith("_test.go"):
                selected.add(package)
            else:
                production.add(package)
                # TestNoDirectPGXOpenOutsidePGPool reads every production Go
                # source, including packages that pgpool never imports.
                if pgpool := packages.get(Path("internal/pgpool")):
                    selected.add(pgpool)
        elif package in production_readers[file] or package in test_embedded_by[file]:
            # Both sets of readers were seeded above, even when they overlap.
            continue
        elif not owner.parts:
            return FULL_GO
        else:
            production.add(package)

    # Only ordinary imports propagate. A package reached through a test edge
    # can still be reached separately through an ordinary edge or a direct edit.
    queue = deque(production)
    while queue:
        name = queue.popleft()
        selected.add(name)
        selected.update(test_callers[name])
        for caller in callers[name] - production:
            production.add(caller)
            queue.append(caller)
    return tuple(sorted(patterns[name] for name in selected))


def select_plan(root: Path, changed_files: list[str] | None) -> SelectionPlan:
    """Decide which Python and Go tests/lints to run for changed_files."""
    if changed_files is None:
        return SelectionPlan(
            full_python=True,
            reason="could not determine changed files from git",
            python_tests=(),
            go_packages=FULL_GO,
            changed_files=(),
        )

    files = tuple(sorted({Path(f).as_posix() for f in changed_files}))
    if not files:
        existing_base = tuple(p for p in BASELINE_TESTS if (root / p).is_file())
        return SelectionPlan(
            full_python=False,
            reason="no files changed",
            python_tests=existing_base,
            go_packages=(),
            changed_files=(),
        )

    go_packages = _go_packages(root, files)

    for f in files:
        if f in FULL_SUITE_PATHS or Path(f).name in FULL_SUITE_BASENAMES:
            return SelectionPlan(
                full_python=True,
                reason=f"full-suite trigger modified: {f}",
                python_tests=(),
                go_packages=go_packages,
                changed_files=files,
            )

    if all(f.startswith("app/") or f == "scripts/go_lint.sh" for f in files):
        return SelectionPlan(False, "Go changes only", (), go_packages, files)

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
            go_packages=go_packages,
            changed_files=files,
        )

    if not selected_tests and not go_packages:
        for base in BASELINE_TESTS:
            if (root / base).is_file():
                selected_tests.add(base)

    return SelectionPlan(
        full_python=False,
        reason=f"selected {len(selected_tests)} affected Python test file(s)" + (" + Go tests" if go_packages else ""),
        python_tests=tuple(sorted(selected_tests)),
        go_packages=go_packages,
        changed_files=files,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run affected PDW tests for the current diff.")
    parser.add_argument("--range", dest="rev_range", default=None, help="Git revision range (default: $INTELLIGENCE_LAND_RANGE or origin/main..HEAD)")
    parser.add_argument("--dry-run", action="store_true", help="Print the selected plan without running tests")
    parser.add_argument("--go-lint-if-needed", action="store_true", help="Run scripts/go_lint.sh for affected Go packages")
    args = parser.parse_args(argv)

    changed = detect_changed_files(REPO_ROOT, args.rev_range)
    plan = select_plan(REPO_ROOT, changed)

    print(f"test_affected: {plan.reason} (from {len(plan.changed_files)} changed file(s))")
    go_display = "./... (full Go)" if plan.full_go else " ".join(plan.go_packages) or "skipped"
    print(f"  go: {go_display}")
    if args.go_lint_if_needed:
        if args.dry_run or not plan.run_go_lint:
            return 0
        return subprocess.run(["bash", "scripts/go_lint.sh", *plan.go_packages], cwd=REPO_ROOT, check=False).returncode

    if args.dry_run:
        if plan.full_python:
            print("  python: FULL SUITE (uv run --frozen pytest -q -rs)")
        elif plan.python_tests:
            print(f"  python ({len(plan.python_tests)}): " + " ".join(plan.python_tests))
        else:
            print("  python: none")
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
        res = subprocess.run(["go", "-C", "app", "test", *plan.go_packages], cwd=REPO_ROOT, check=False)
        if res.returncode != 0:
            status = res.returncode

    return status


if __name__ == "__main__":
    raise SystemExit(main())
