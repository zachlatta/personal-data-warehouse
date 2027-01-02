# The test runner

Before pushing, run `uv run python scripts/test_affected.py`. It selects tests for the
branch diff and working tree. It falls back to the full local suite (`uv run pytest`)
for `postgres.py`, schema upgrades and migrations, `conftest.py`, the warehouse catalog,
other shared infrastructure, or source and script changes with no mapped tests.
Use `--dry-run` to see the selection. `bin/pytest-fast` is for the inner loop.

For Go changes, also run `uv run python scripts/test_affected.py --go-lint-if-needed`.
The `go-lint` check in `.intelligence/gates.yaml` uses that command to run the pinned
golangci-lint and nilaway tools when `app/` or `scripts/go_lint.sh` changes.

## Before landing a client change

Before landing changes to `app/` or its release workflow, check out the topic branch
and make sure its remote tip matches HEAD. Run
`gh workflow run pdw-cli-release.yml --ref "$(git branch --show-current)"`
and check that every build passes and Go tests pass or reuse a verified full suite.
This dry run saves build artifacts without tagging or publishing a release.

## Running one area

From the repository root, run a Go package with `go -C app test -count=1 ./internal/server`.
Replace `./internal/server` with the package directory. Use `go -C app list ./...` to find it.
The Postgres cases also need their Python harness. For example, the mutation stores run
under `uv run pytest tests/test_mutation_policies.py`. To locate the other harnesses,
run `rg -l 'run_go_test\(' tests/test_*.py`. The `go-suite` row runs every package.

For Python, use `uv run pytest tests/test_<module>.py` for a single file. These Bash commands
cover related files together. They include integration tests and use the usual worker limits.

| Area | Command |
| --- | --- |
| agent-containers | `uv run pytest tests/test_{agent_runner_live,agent_image}.py` |
| agent-runner | `uv run pytest tests/test_{agent_runner,agent_gateway,agent_delivery,agent_run_log_masking,agent_tool_proxy,ai_processing_claims,dagster_*}.py` |
| agent-sessions | `uv run pytest tests/test_{agent_sessions_*,ai_conversation_session_rollups,claude_desktop_*,chatgpt_*}.py` |
| android | `uv run pytest tests/test_android_*.py` |
| app-tools | `uv run pytest tests/test_{script_runs*,mcp_proxy,ingest_client,pgbackrest_image}.py` |
| apple | `uv run pytest tests/test_{apple_messages_*,apple_notes_*}.py` |
| calendar | `uv run pytest tests/test_calendar_*.py` |
| card-redaction | `uv run pytest tests/test_{card_redaction*,card_encoded_tokens,card_fixture_provenance,card_issuer_policy}.py` |
| collation | `uv run pytest tests/test_collation_health*.py` |
| contacts | `uv run pytest tests/test_{contact_*,contacts_*,apple_contacts_*}.py` |
| conversation-scrub | `uv run pytest tests/test_{card_scrub_*,conversation_card_storage,conversation_scrub_controller}.py` |
| credential-scrub | `uv run pytest tests/test_{credential_*,masked_log_reuse}.py` |
| devices | `uv run pytest tests/test_device_wrappers.py` |
| drive | `uv run pytest tests/test_{google_drive_*,attachment_text_extraction,file_attachment_enrichment,objectstore_*,scans_drive_ingest}.py` |
| external-feeds | `uv run pytest tests/test_{external_feeds,feed,kindle_feed_shelf_script}.py` |
| finance | `uv run pytest tests/test_{finance_*,plaid_*,simplefin_sync,manual_finance_*,securities_ledger,receipt_enrichment*}.py` |
| github | `uv run pytest tests/test_{github_api,github_defs,github_sync}.py` |
| gmail | `uv run pytest tests/test_{gmail_*,email_attachments_e2e,capital_one_*}.py` |
| go-suite | `uv run pytest tests/test_go_suite.py` |
| google-reconciliation | `uv run pytest tests/test_google_reconciliation.py` |
| hacker-news | `uv run pytest tests/test_hacker_news_*.py` |
| health | `uv run pytest tests/test_{whoop_*,openwhoop_*}.py` |
| intelligence | `uv run pytest tests/test_intelligence_*.py` |
| muse | `uv run pytest tests/test_muse_*.py` |
| mutations | `uv run pytest tests/test_{mutation_policies,mutation_approval_tokens,mutation_status_guide,mutation_worker_model,upstream_mutation*,stale_mutation_reconciliation,edited_mutations,google_write_once,request_status_ladder,review_signin,delegated_issuer,lost_answers}.py` |
| notifications | `uv run pytest tests/test_{timeline_notifications,mutation_notifications}.py` |
| other-sources | `uv run pytest tests/test_{resideo,comma,x_*,browser_history_*,onepassword}.py` |
| photos | `uv run pytest tests/test_photo*.py` |
| pipeline-health | `uv run pytest tests/test_pipeline_health*.py` |
| priority-benchmark | `uv run pytest tests/test_priority_benchmark*.py` |
| repo-contracts | `uv run pytest tests/test_{repo_contracts,contracts_doc,schema_reorg_contract,contract_audit*,no_agent_output_tracked,sql_corrections,agent_usage,build_info,github_actions_runner_policy,script_usage,command_startup,schedule_guards,browser_changes}.py` |
| schema-layers | `uv run pytest tests/test_{marts_layering,schema_upgrade}.py` |
| screen | `uv run pytest tests/test_screen_*.py` |
| search | `uv run pytest tests/test_{search_*,embeddings_deployment,context_lookup_plans,answer_benchmark*}.py` |
| slack | `uv run pytest tests/test_slack_*.py` |
| source-sla | `uv run pytest tests/test_source_sla.py` |
| tax-ids | `uv run pytest tests/test_tax_id_scrub.py` |
| test-runner | `uv run pytest tests/test_{warehouse_templates,local_test_runtime,outside_postgres,incremental,ci_parts,go_test_runner,proxy_hermeticity}.py` |
| timeline | `uv run pytest tests/test_{timeline,timeline_defs,timeline_fast_lane*,timeline_priority_contract}.py` |
| timeline-priority-automation | `uv run pytest tests/test_timeline_priority_automation.py` |
| uploader-runs | `uv run pytest tests/test_{uploader_run_failure_health,upload_heartbeat*,call_recordings_heartbeat}.py` |
| voice | `uv run pytest tests/test_{apple_voice_memos_*,alice_voice_*,voice_memo_*,paired_audio_*,audio_attachment_enrichment,google_recorder_*}.py` |
| warehouse-core | `uv run pytest tests/test_{postgres_*,schema_reaper,sync_locks}.py` |
| whatsapp | `uv run pytest tests/test_whatsapp_*.py` |

## The owned Postgres

With no `POSTGRES_DATABASE_URL`, the run owns its Postgres (the warehouse image, with
`pg_textsearch`, `vector` and `pg_trgm`, and `fsync`, `synchronous_commit` and
`full_page_writes` off). An explicitly configured URL is used as is, with per-schema cleanup,
and refused if it already holds the warehouse.

- **Persistent (default outside CI; opted into by GitHub CI via `PDW_TEST_PG_PERSISTENT=1`).**
  One container per user, `pdw-test-pg-<uid>` (overridable via `PDW_TEST_PG_CONTAINER`), with
  its data directory on tmpfs (`PDW_TEST_PG_TMPFS_SIZE`: default `3g` on `<=32 GiB` hosts, `6g`
  at `>=64 GiB`, `12g` at `>=96 GiB`), `autovacuum` off, `shared_buffers` (`64MB`, or `256MB`
  at `>=64 GiB`), and `max_connections` defaulting to `300` (`600` on `>=32` CPUs and `>=64 GiB`;
  overridable via `PDW_TEST_PG_MAX_CONNECTIONS`; GitHub CI sets `400` for the concurrent
  child-token test), reused by every later run. Its cgroup cap is the tmpfs size plus 1 GiB
  (`+2 GiB` on `>=6g` tmpfs), because tmpfs pages count against the cgroup. `/dev/shm` is a
  quarter of that headroom, `256m` or `512m` (`256m` on the ephemeral container): Docker's 64 MB
  cannot hold the growth of `pg_textsearch`'s cache, which all databases share (`_shm_size` has
  the arithmetic). Concurrent suites per host (`PDW_TEST_MAX_SUITES`) default to `3` (`4` on
  `>=32c/64 GiB`, `6` on `>=48c/96 GiB`).
  This disposable cluster uses minimal WAL and no replication senders.
  A container whose image or flags differ (its `pdw.test.config_hash` label) is replaced,
  but only when no live run is using it; otherwise the new run falls back to its own
  ephemeral container. At 1 GiB of tmpfs, `-n 16` filled the volume (ENOSPC, a crashed
  postmaster, about 200 errors; 2026-11-29).
- **Ephemeral.** Plain `CI` (without `PDW_TEST_PG_PERSISTENT=1`), `PDW_TEST_PG_EPHEMERAL=1`
  or `PDW_TEST_PG_PERSISTENT=0`: a fresh container per run on disk, removed at the end (the
  behaviour before 2026-11-30). A persistent start that fails falls back to this.

Parallel workers come from one pool for the whole server, and a plan that finds it empty runs
without them. Sessions may use 4 of its 8 by default (`ALTER ROLE ALL`, set at a run's start). A
test that must see a plan run on workers takes 3 of its own with `reserved_parallel_workers`, one
test at a time.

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

It then vacuums the shared catalogs: each clone writes about 540 rows there and autovacuum is
off. The server runs with `io_method=sync`, because Postgres 18's I/O workers slow every drop a
little more for as long as the server lives.

## A host without Docker

Two settings, both explicit; nothing detects a container.

- **`PDW_TEST_POSTGRES_SERVER_URL=postgresql://user:password@host:5432/pdw`** runs the suite on a
  throwaway server somebody else started from the warehouse image, exactly as on the persistent
  container: a run id and lock per pytest, a database per worker, templates, warm slots and the
  collector. Several pytests can share the server. It takes precedence over
  `POSTGRES_DATABASE_URL`, and the user must be a superuser. The run looks in every database on
  the server first and refuses one that holds the warehouse, because it creates and drops
  databases across all of it. All runs on one server must share `/tmp/pdw-test-pg-locks` (or
  `PDW_TEST_PG_LOCK_DIR`): the collector drops the databases of a run whose lock it finds free,
  so never point two machines or two containers with their own `/tmp` at one server.
- **`PDW_TEST_DOCKER=0`** skips the tests marked `docker_agent` (the agent image's, in
  `tests/test_agent_runner_live.py`). The two there that need a model login have their own
  switch, `RUN_LIVE_AGENT_TESTS=0`. Without the setting a missing Docker fails.
  `tests/test_outside_postgres.py` keeps it out of the GitHub workflows, where those tests run.

`PDW_TEST_RUN_ID` and `PDW_TEST_OWNED_POSTGRES_URL` are how a run tells its workers its name and
server: never set them. A preset run id is dropped, because nobody holds its lock: until it was,
the collector's own test took the suite for a crashed run and dropped the databases it was using.

## Templates

A test takes the `warehouse` fixture (`tests/conftest.py`), and common fakes come from `tests/fakes.py`.
A test that needs source tables calls `provision_every_table` (`tests/warehouse_setup.py`), which
runs production's own `provision_everything`. Do not write a helper for a few tables: each costs a
template build and a comparison, and a test that reaches two helpers gets no template at all.
A helper called where no template serves it (two helpers, a second warehouse, a database of the
test's own) fails the test, because building every table takes seconds. Where that is the point,
say why: `@pytest.mark.builds_schema("reason")`.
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

A Postgres test normally reuses a clone. Each worker keeps up to two warm databases on
`<=32 GiB` hosts (four at `>=64 GiB`, six at `>=96 GiB`; overridable via
`PDW_TEST_WARM_SLOTS_PER_WORKER`), one per template it last used, with a persistent reset
connection and prepared catalog/table queries on the hottest slots, and resets one after each
test to what a fresh clone holds:

1. end every other backend and wait for each to exit (temporary objects go with them);
2. ask Postgres's activity counters whether any catalog row was written since the last reset (about
   1 ms; they count only this database, so the two shared catalogs are still read). If so, or if
   somebody else reset the counters, compare the catalogs with the fresh clone: a row count per
   catalog, and any catalog row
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

Outside CI, `-n auto` is half the idle CPUs (sampled from `/proc/stat`), capped at 12 on
`<=32 GiB` hosts and scaling with host CPUs and total RAM up to 32 on high-capacity hosts
(overridable via `PDW_PYTEST_MAX_WORKERS`), at half of MemAvailable and at the number of explicit `::` node
IDs. When every target is a file or a node in a file, a local run starts with at least
four workers before applying the CPU, memory, worker and node limits. In a container with
cgroup v2 limits below the host's, those limits count instead: `cpu.max` (also for the four
workers), and `memory.max` less `memory.current` (without its reclaimable file cache). Under `CI`
(where the runner VM is dedicated to one job), `-n auto` uses 1 worker per CPU
(ignoring startup `busy_cpus` noise, still bounded by `PDW_PYTEST_MAX_WORKERS`, half of
MemAvailable and explicit `::` node IDs). One or two explicit node IDs run in this process,
without xdist. `-n 0` for `--pdb`. Every run logs `pdw test runner: ...` with the active
worker count and Postgres mode, and GitHub CI passes `--durations=20` so slowdowns show early.
Tests run longest-first from the last run's durations in `.pytest_cache`; a test it does not
name uses its weight in `tests/ci_part_weights.json`, if it has one. The default
work-stealing scheduler divides the list into contiguous queues, so the runner interleaves
the sorted items across those queues. Each worker starts with one of the longest tests.
A test counts as a database test when it reaches `open_test_warehouse`, a template helper, or a
helper or fixture that reads `POSTGRES_DATABASE_URL`. One that only opens the URL in its own body,
or gets its fixture through `getfixturevalue`, needs `@pytest.mark.local_integration`. Every other
test finds an unreachable URL there, in a full run as under `--unit-only`, so a missed one fails at
once instead of running without a slot.

Go: `tests/test_go_suite.py` runs `go test ./...` in two shares, with the per-run Postgres and
pytest variables scrubbed, so Go's own test cache hits. Outside CI each share starts half the
programs, because both can run at once. The `go test -run` wrappers run binaries
compiled once into `.pytest_cache/pdw-go-bins/`, keyed by a content hash of all of `app/`
(embedded scripts, wasm, js and plist files included), the Go toolchain and its build
environment (`tests/go_test_runner.py`).

Browser: the Go tests named `...InABrowser` run the app's pages in a headless Chromium
(`app/internal/browsertest`: `google-chrome` or `chromium` on `PATH`, else Playwright's cached
headless shell). The test answers every request over the DevTools pipe, so the browser opens no
connection: Chromium drops the ones it is opening whenever a container starts or stops on the
machine. The suite sets `PDW_REQUIRE_BROWSER`, so a missing browser fails; a plain `go test` skips
them. Install one with `npx playwright install --with-deps chromium`: the test of a page without
storage needs the full browser, because the headless shell ignores the cookie settings.

Proxies: a session fixture in `tests/conftest.py` removes `HTTP_PROXY`, `HTTPS_PROXY`,
`ALL_PROXY`, `NO_PROXY` and `GRPC_PROXY` (both spellings) in every worker, so tests and the
programs they start never see the caller's proxy; a test that needs one sets it with
`monkeypatch`. `pytest_configure` (the owned Postgres start) runs before the fixture and still
sees them. `tests/test_proxy_hermeticity.py` holds it.

## The suite on GitHub: parts and one gate

GitHub runs the suite as 17 parts on 17 free machines (`.github/workflows/python-tests.yml`,
job `tests`), and one job, `Contract suites`, is the overall result. `tests/ci_parts.py` holds
the split, `tests/test_ci_parts.py` its rules.

On a push to `main`, the matrix can reuse a completed, successful `Python tests` push
or manual run on the exact commit. The client release uses the same rule for Go tests.
`scripts/ci_commit_tests_passed.py` checks `Contract suites` and every part's job and
`Test suite` step. A skipped matrix cannot supply that proof. Missing evidence or an API
error runs the tests immediately. Pull requests and manual runs of `Python tests` always
run the full matrix. A verified skip on `main` still saves caches.

- **A part** is `uv run pytest --part=python-3 --part-report=DIR`, and runs the same way here.
  Kinds: `python` (12), `go` (2: tests that start Go programs), `gosuite` (2: one share each of
  `go test ./...`), `image` (1: the agent image and the PDF tools). The `go`
  machines fill up with ordinary tests. The plan is computed from the checkout, so a new test
  file needs no registration; it lands in exactly one part. A file over 20 s is divided test by
  test. Plain `uv run pytest` still runs everything.
- **The gate** checks the matrix result and accepts a skip only with that proof. For a fresh run, `python3
  tests/ci_parts.py wait` asks GitHub how each part's job ended, and `python3 tests/ci_parts.py
  gate DIR` reads one report per part. It fails unless every part's job succeeded, every part
  reported once, every test file was collected, and every collected test finished in exactly one
  part. A part that fails, is cancelled or never starts leaves the gate red.
- **Running a failed part again:** use "Re-run failed jobs" (`gh run rerun RUN --failed`), which
  runs the part and the gate. The gate reads the new attempt's job list, where GitHub repeats the
  parts that passed before, and their reports are kept.
- **Balance.** `tests/ci_part_weights.json` holds seconds per test. It decides only where a test
  runs, never whether. When one part is the slowest run after run, download the `part-*`
  artifacts of a few runs with warm caches into one directory and run
  `python3 tests/ci_parts.py weights DIR`. One slow run proves little: the free machines differ
  by half in speed (each part's setup step names its CPU). The free plan runs about 20 machines
  at once. Leave room for lint and formal models when adjusting the matrix.
- **Setup** is `scripts/ci_test_setup.sh`: the Python environment, the Postgres image and server,
  for `image` the PDF tools and the agent image, and for `gosuite` the `tesseract` and
  `heif-convert` the screen guard's Go tests run, side by side. A development machine needs both too.
  The slow downloads start in earlier steps, and the script waits for the status file each leaves
  (`start` and `await`): the Postgres image before the checkout, the agent image before the Python
  environment. The `gosuite` parts have no Postgres, and refuse a test that needs one.
- **The Go suite's balance** is `GO_PACKAGE_SECONDS` in `tests/test_go_suite.py`. Each `gosuite`
  part prints its packages' `ok` lines, with their seconds, at the end of its test step.
- **Caches** are saved only by runs on `main` (or `workflow_dispatch` with `save_caches`), after
  the gate, and every branch reads them: `.venv` with its Python, the Go build cache, and the
  agent image's layers. Tests never trust a cached *result*: Go runs with `-count=1`.
- **The agent image** is built by `scripts/ci_agent_image.sh` from layers earlier runs saved.
  Docker reuses a layer only while its inputs are unchanged, and the tag hashes all of them, so
  an edit to the Dockerfile, the entrypoint, the build flags or the CLI builds a fresh image and
  the live tests run that one. A saved layer is fetched only when something needs its files, which
  for the 723 MB node/npm layer was after the Go build; `prefetch` fetches it beside that build.
  The scope changes weekly, so no apt or npm layer is older than a week.

### Measured (GitHub, 2026-12-26)

Every figure is a range and a median, warm caches unless it says otherwise. "Before" is the 8
pushes to `main` of 2026-12-25 and 26. "Now" is 5 green runs in a row of one commit on
2026-12-26, slow ones included. The overall result is the end of `Contract suites`.

| | one machine | 17 parts, before | 17 parts and a waiting gate, now |
|---|---:|---:|---:|
| run's creation to overall result | | 114-169 s, median 130 s | 97-152 s, median 102 s |
| `agent-image` | | 25-109 s, median 59 s | 23-59 s, median 34 s |
| slowest `Test suite` step | 263 s | 56-103 s, median 59 s | 48-62 s, median 56 s |
| first test step's start to last one's end (what C31 counts) | 263 s | 74-130 s, median 89 s | 62-115 s, median 67 s |
| first part's start to last part's end | 263 s | 96-151 s, median 111 s | 84-135 s, median 90 s |
| start to overall result, cold caches | 416-433 s | 197 s (2026-12-24) | not measured |

**C31's target is 30 s and it is still not met, so C31 reads red.** Free machines cannot reach it:
the Go suite alone needs 48-62 s on two of them (`internal/server` is one package of 41-53 s), and
a part's own set-up takes 13 s at best before its first test. The machine GitHub hands out moves
every figure by half, and so does the wait for it: in the 152 s run `image` waited 61 s. Single tests of 15-28 s (a
repair over 7,000 rows, Codex retrying a broken gateway) mean that more splitting alone gains
little. The contract check (C31) counts from the first part's first test to the last part's last
one, because one part's time says nothing about the suite.

The `agent-image` figures flatter the change: the runs of "now" had an `app/` that `main` had
saved layers for, so nothing of the CLI was compiled, and most of the runs before had to compile
it. With the CLI rebuilt on purpose, as after an edit to `app/`, three runs each gave 42, 42 and
60 s with the prefetch (96-118 s to the overall result) and 58, 59 and 113 s without it
(113-185 s). When nothing is compiled the prefetch saves nothing.

The parts are for GitHub. A full local run is still one machine's work, about 1,500 seconds of
tests divided by the workers the host has room for: 191 s with 8 workers, 660 s with 3.

## Measured (mew-dev, 24 vCPUs, 2026-11-30)

Interleaved with the previous runner at matched host load (1-minute load 9-14), median of 3:

| | previous (per-run container, per-test clone) | persistent, warm | persistent, cold (new container, every template built) |
|---|---:|---:|---:|
| `uv run pytest` | 152 s | 88 s | 92 s |
| one Postgres test | 5.6 s | 1.25 s | |
| one unit test | 4.8 s | 0.8 s | |

The sum of per-test durations is still ~1,700 s of CPU, so at `-n 12` the full run is bound
by that work and by the host's other load. During runs the tmpfs peaked at ~1.5 GB and the
container at ~1.8 GiB of its 4 GiB cap. Each GitHub part leaves `POSTGRES_DATABASE_URL`
unset and sets `PDW_TEST_PG_PERSISTENT=1` (`PDW_TEST_PG_MAX_CONNECTIONS=400`), so CI uses the
same owned tmpfs Postgres, templates, and warm slots; only an explicitly configured
`POSTGRES_DATABASE_URL` bypasses this machinery.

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
and the clock are outside what it records. Use `uv run pytest` for the full suite.
