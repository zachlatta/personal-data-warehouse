# The test runner

`uv run pytest` is the gate: CI runs it, and every change runs it before landing.
`bin/pytest-fast` is the inner loop. Both use the machinery in
`tests/local_test_runtime.py` and `tests/conftest.py`; this page is how it works and which
knobs it has.

## The owned Postgres

With no `POSTGRES_DATABASE_URL`, the run owns its Postgres (the warehouse image, with
`pg_textsearch`, `vector` and `pg_trgm`, and `fsync`, `synchronous_commit` and
`full_page_writes` off). An explicitly configured URL is used as is, with per-schema cleanup,
and refused if it already holds the warehouse.

- **Persistent (default outside CI; opted into by GitHub CI via `PDW_TEST_PG_PERSISTENT=1`).**
  One container per user, `pdw-test-pg-<uid>` (overridable via `PDW_TEST_PG_CONTAINER`), with
  its data directory on a 3 GiB tmpfs (`PDW_TEST_PG_TMPFS_SIZE`), `autovacuum` off, and
  `max_connections` defaulting to `300` (overridable via `PDW_TEST_PG_MAX_CONNECTIONS`; GitHub
  CI sets `400` for the concurrent child-token test), reused by every later run. Its
  cgroup cap is the tmpfs size plus 1 GiB, because tmpfs pages count against the cgroup.
  This disposable cluster uses minimal WAL and no replication senders.
  A container whose image or flags differ (its `pdw.test.config_hash` label) is replaced,
  but only when no live run is using it; otherwise the new run falls back to its own
  ephemeral container. At 1 GiB of tmpfs, `-n 16` filled the volume (ENOSPC, a crashed
  postmaster, about 200 errors; 2026-11-29).
- **Ephemeral.** Plain `CI` (without `PDW_TEST_PG_PERSISTENT=1`), `PDW_TEST_PG_EPHEMERAL=1`
  or `PDW_TEST_PG_PERSISTENT=0`: a fresh container per run on disk, removed at the end (the
  behaviour before 2026-11-30). A persistent start that fails falls back to this.

Each run gets a run id (`PDW_TEST_RUN_ID`). Its worker databases are `pdw_r<run>_gwN`, and
it holds an flock on `/tmp/pdw-test-pg-locks/run-<run>.lock` while alive. At close it drops
every `pdw_r<run>_*` database.

**The collector** runs at each persistent start (`collect_stale_templates`) and drops:

- templates not used for `PDW_TEST_TEMPLATE_TTL_SECONDS` (default 6 h);
- the least recently used templates idle for 10+ minutes while all templates exceed
  `PDW_TEST_TEMPLATE_BUDGET` (default `512m`);
- half-built staging databases (`pdw_tb_*`; builders hold the collector's advisory lock
  shared, so none is mid-build);
- every `pdw_r<run>_*` database whose run lock nobody holds (a crashed run).

## Templates

A test that calls an `@provisions_template` helper starts from a clone of a template that
helper built; every other Postgres test starts from the constructor template (a
`PostgresWarehouse` constructed in the test namespace: its schemas, query-role grants and
schema comments). Templates are built once per cluster under an advisory lock and published
by an atomic rename. A shared template's name hashes:

- every file under `src/` (code, the catalog JSON, data files), `tests/local_test_runtime.py`,
  `pyproject.toml`, `uv.lock`, the extension list and `PDW_QUERY_POSTGRES_ROLE`;
- for a helper, its own test module and every test module of a function it calls.

So any edit there builds new templates and old ones age out. A helper defined inside a test
(a closure) gets a per-worker template dropped at the worker's close.
`tests/test_warehouse_templates.py` proves, object by object, that each helper's clone equals
its fresh build. Do not decorate a helper whose result depends on anything but its warehouse.

## Warm slots

On the first clone of each template a worker records its catalog counts, seeded row hashes
and sequence values. Subsequent clones from that same template reuse this baseline and
take a new transaction ID boundary after creation.
Fixtures using `open_test_warehouse` reuse the initial schemas, grants and comments
only for the first namespace in the cloned database. Fresh databases, additional
namespaces and configured URLs still run the constructor setup.

A Postgres test normally reuses a clone. Each worker keeps up to two warm databases (one
per template it last used) and resets one after each test to what a fresh clone holds:

1. end every other backend and wait for each to exit (temporary objects go with them);
2. compare the catalogs with the fresh clone: a row count per catalog, and any catalog row
   written since the slot was last clean (its `xmin` at or after the slot's xid floor,
   compared circularly as Postgres compares xids; `age()` would race the other workers'
   xids), over ~50 per-database catalogs plus this database's rows of `pg_database` and
   `pg_db_role_setting`. DDL, `CREATE OR REPLACE`,
   `COMMENT`, `GRANT`, `ALTER TYPE ... ADD VALUE`, `ANALYZE`, `ALTER DATABASE ... SET` and any
   DROP all show up. Any change, a prepared transaction or a changed seeded row (a table
   that had rows in the template) discards the slot and clones a new one;
3. `TRUNCATE` every other table with a non-empty heap, plus every table holding a foreign key
   to one (if that set includes a seeded table, clone again instead), under
   `session_replication_role = replica` (append-only guards do not fire), and reset the
   database's statistics counters (`pg_stat_reset()`). A `DELETE` left dead tuples: the
   next test's scan pruned them and wrote WAL, which a Go test asserting that an idle
   refresh writes none caught (2026-11-30);
4. put every sequence back where the template left it (`setval`, not `RESTART`: a
   template's seeded rows already used the first values).

`@pytest.mark.fresh_db` gives a test an empty fresh clone; `PDW_TEST_WARM_SLOTS=0` turns
slots off (clone and drop per test). `tests/test_local_test_runtime.py` holds a test per
mutation kind the reset must catch.

Roles are cluster-wide, so on a reused cluster `pdw_query` already exists:
`test_a_cluster_without_the_query_role_creates_it_and_joins_it` names a fresh role so the
create-and-grant branch still runs every run.

## Workers

Outside CI, `-n auto` is half the idle CPUs (sampled from `/proc/stat`), capped at 12
(`PDW_PYTEST_MAX_WORKERS`), at half of MemAvailable and at the number of explicit `::` node
IDs. Under `CI` (where the runner VM is dedicated to one job), `-n auto` uses 1 worker per CPU
(ignoring startup `busy_cpus` noise, still bounded by `PDW_PYTEST_MAX_WORKERS`, half of
MemAvailable and explicit `::` node IDs). One or two explicit node IDs run in this process,
without xdist. `-n 0` for `--pdb`. Every run logs `pdw test runner: ...` with the active
worker count and Postgres mode, and GitHub CI passes `--durations=20` so slowdowns show early.
Tests run longest-first from the last run's durations in `.pytest_cache`. The default
work-stealing scheduler divides the list into contiguous queues, so the runner interleaves
the sorted items across those queues. Each worker starts with one of the longest tests.
Until the first measurement, the Go suite gets a 40-second estimate so a cold build
starts early. Its measured duration takes precedence on subsequent runs.
A fixture that calls a template provisioner marks its tests as database integrations even
when the fixture reads the URL directly.

Go: `tests/test_go_suite.py` runs `go test ./...` with the per-run Postgres and pytest
variables scrubbed, so Go's own test cache hits. The `go test -run` wrappers run binaries
compiled once into `.pytest_cache/pdw-go-bins/`, keyed by a content hash of all of `app/`
(embedded scripts, wasm, js and plist files included), the Go toolchain and its build
environment (`tests/go_test_runner.py`).

Proxies: a session fixture in `tests/conftest.py` removes `HTTP_PROXY`, `HTTPS_PROXY`,
`ALL_PROXY`, `NO_PROXY` and `GRPC_PROXY` (both spellings) in every worker, so tests and the
programs they start never see the caller's proxy; a test that needs one sets it with
`monkeypatch`. `pytest_configure` (the owned Postgres start) runs before the fixture and still
sees them. `tests/test_proxy_hermeticity.py` holds it.

## Measured (mew-dev, 24 vCPUs, 2026-11-30)

Interleaved with the previous runner at matched host load (1-minute load 9-14), median of 3:

| | previous (per-run container, per-test clone) | persistent, warm | persistent, cold (new container, every template built) |
|---|---:|---:|---:|
| `uv run pytest` | 152 s | 88 s | 92 s |
| one Postgres test | 5.6 s | 1.25 s | |
| one unit test | 4.8 s | 0.8 s | |

The sum of per-test durations is still ~1,700 s of CPU, so at `-n 12` the full run is bound
by that work and by the host's other load. During runs the tmpfs peaked at ~1.5 GB and the
container at ~1.8 GiB of its 4 GiB cap. The GitHub workflow now leaves `POSTGRES_DATABASE_URL`
unset and sets `PDW_TEST_PG_PERSISTENT=1` (`PDW_TEST_PG_MAX_CONNECTIONS=400`), so CI uses the
same owned tmpfs Postgres, templates, and warm slots (and caches the content-addressed agent
Docker image); only an explicitly configured `POSTGRES_DATABASE_URL` bypasses this machinery.

## The live agent tests

Two tests in `tests/test_agent_runner_live.py` (marker `subscription_agent`) send a small prompt
to a real model from the real agent image. They get to the model one of two ways:

- **A model gateway** (Codex only), when one is configured. The gateway holds and refreshes the
  provider login; the test host holds only a token for the gateway.
- **The Docker login volume**, otherwise: `uv run personal-data-warehouse-agent-auth login codex`.

The gateway's address is private and its token is a credential, so neither is in this repository.
Two settings name them, from the environment (or `.env`) or from
`~/.config/pdw/live-agent-gateway.env`, which every worktree of one user shares. The environment
wins:

```bash
PDW_TEST_AGENT_GATEWAY_BASE_URL=https://gateway.example.com/openai/v1
PDW_TEST_AGENT_GATEWAY_TOKEN_FILE=~/.config/pdw/live-agent-gateway-token
```

The token file is a regular file owned by the user who runs the tests, mode exactly 0600, holding
the token on one line and nothing else. Run them with
`uv run pytest tests/test_agent_runner_live.py -m subscription_agent -rs`.

| state | result |
| --- | --- |
| neither setting, no login | skipped, naming the login command and both settings |
| the token setting or its file is absent | skipped, naming what is missing |
| the token file exists but is loose, empty, a link or has no address with it | failed |
| the token is set and the gateway refuses, breaks or cannot be reached | failed |

Codex waits for an unreachable network without limit, so a gateway run is cut off after five
minutes: `timed out after 300s` usually means the container cannot reach the gateway.

Gateway mode exists only here: `agent_config_from_env` and `AgentResource` never set
`AgentContainerConfig.gateway`, so production always uses its login volume. The runner mounts the
token file read-only and runs the container as the file's owner (root without capabilities cannot
read another user's 0600 file). The entrypoint puts the token in Codex's environment, and Codex is
told to withhold that variable from the commands the model runs: without the exclusion, a plain
`env` prints it into the run events. A command can still read the mounted file, so the runner also
redacts the token from output and saved files, and fails the run that exposed it.

**What a gateway run does not test:** staging the login, Codex refreshing it, and saving the
refreshed login back, which every production run does. Those stay covered with fakes in
`tests/test_agent_runner.py` and `tests/test_agent_gateway.py`. The gateway path itself is covered
without a token by the `test_live_gateway_*` tests, which run the real image against
`tests/agent_gateway_stub.py`.

## `bin/pytest-fast`

`bin/pytest-fast [paths] [-- pytest args]` runs the tests whose recorded inputs changed since
the map's last sync; `--full` runs everything and rebuilds the map (`.pytest_cache/pdw-fast/`);
`--explain`, `--dry-run` and `--print-selection` show the selection without running it. The
rules are in the docstring of `tests/incremental.py`, and `tests/test_incremental.py` holds a
test per rule. In short, it selects every test that entered a changed function, every
importer of a module whose module-level code (or code run at import, or by a memoised or
module-state function) changed, every reader of a changed file, every test cloned from a
template whose build touched the change, every test that failed or is unmapped, and every
new test file. It runs everything when there is no map, when the environment, pytest
configuration, any `conftest.py`, the catalog or the runner itself changed, when a file the
map has never seen appears, or when the session's own startup used the change.

Measured the same day at load ~6: a no-op 0.11–0.13 s; a one-line function edit 17 s
(63 tests); a test-body edit 17 s (83 tests). The floor is ~43 tests that start programs
whose reads it cannot follow: shell harnesses (device wrappers, the heartbeat library), git,
child Pythons, and multiprocessing pools (the card scrub's, up to ~8 s each), plus xdist
start-up. A mutation check (break a template-only `ensure_*`, an import-time SQL builder, a
function body, the Luhn check, a fixture file and a Go function; run the full suite without
the selector) found every failing test selected, after the multiprocessing rule was added
for the one test it first missed.

It is conservative, not proof: a test that asserts a source line number, a network service
and the clock are outside what it records. `uv run pytest` stays the gate.
