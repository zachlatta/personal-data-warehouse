# Warehouse schema detail

The layers and the catalog are in
[AGENTS.md](../../AGENTS.md#warehouse-schema-layout). This is the detail behind them.

## Where the code is

The top level of `src/personal_data_warehouse/`, by what a file is for:

| files | what they hold |
| --- | --- |
| `warehouse_catalog.json`, `warehouse_catalog.py`, `relations.py` | every managed object's name and schema, and the `@marker` expansion |
| `schema.py` | the column lists |
| `postgres.py` | `PostgresWarehouse`: the table specs, indexes, `ensure_*` methods, reads and writes |
| `finance_views.py`, `pipeline_health_views.py`, `search_functions.py`, `schema_migrations.py` | the SQL of one area each, in a class `PostgresWarehouse` inherits |
| `pipeline_health.py`, `source_sla.py` | which pipeline feeds each table, and the SLA of each source |
| the `timeline` module | the timeline adapters, their priority tiers and the sync engine |
| `search_index.py` | the chunks and embeddings behind hybrid search |
| `*_api.py`, `*_auth.py`, `*_sync.py` | a provider's client, its sign-in, and the poller that writes its `base_*` tables |
| `*_drive_ingest.py` | promotes a device's uploaded files from the Drive inbox into `base_*` tables |
| `*_enrichment.py`, `*_transcription.py`, `*_extraction.py`, `*_ledger.py` | passes and helpers that produce `derived_*` rows |
| `*_mutations.py`, `upstream_mutation_*.py` | reviewed changes to outside accounts |
| `config.py`, `definitions.py`, `defs/` | settings, and the Dagster assets, sensors and schedules that run the rest |

`postgres.py` is being split by area and may not grow: `test_postgres_py_does_not_grow_back` says
where new code belongs. A new area gets a module like `finance_views.py`, whose class holds the
methods that only publish views. Methods that create tables stay in `postgres.py`.

## Absence is the epoch, not NULL

Warehouse columns are overwhelmingly `NOT NULL`, and the `TableSpec` layer in `postgres.py`
gives timestamps a sentinel default. So "hasn't happened yet" and "never happened" are
stored as **`1970-01-01 00:00:00+00`**, not as `NULL`. Because the default is applied at
that shared layer, every source inherits the same representation — this is a warehouse-wide
convention, not a per-source quirk.

The symptom you will hit before you understand the cause: `base_whoop.cycles.end_at` holds
the epoch for the cycle still in progress, so `ORDER BY end_at DESC` ranks the *currently
running* cycle as the oldest row in the table. Measured 2026-08-23, the same shape is
everywhere — in the most recent 20,000 `base_apple_messages.messages` rows, `date_read` is
the sentinel 8,220 times and `date_delivered` 16,616 times, with **zero** NULLs in either;
all 18,284 of `base_whatsapp.messages.edited_at`'s absent values are the sentinel too. That
is 41% and 83% of recent messages, so `MIN(date_read)`, `ORDER BY date_read`, and any
"unread" predicate are wrong by default, not in some edge case.

**The `marts_*` read view is the sanctioned place to translate it back**, with
`NULLIF(col, '1970-01-01 00:00:00+00'::timestamptz)`. `marts_ops.pipeline_health` already
does exactly this for `last_write_at`, `newest_event_at`, `last_run_at`, `last_error_at`
and `collected_at`. A view that relies on this should say so in a comment, so the next
reader does not rediscover the convention through a mis-sorted query.

Two rules follow, and the second is the one that bites:

- **Translate every exposed timestamp column, or none.** Since the sources are internally
  consistent, a view that `NULLIF`s `date_read` but forgets `date_delivered` does not
  inherit an inconsistency — it *manufactures* one, and every downstream `ORDER BY`,
  `MIN()`, `COALESCE` and `IS NULL` then disagrees depending on which column was asked.
- **Test it per column.** Seed a row carrying the sentinel, read it back through the view,
  and assert `NULL`. `test_health_mart_reports_a_running_cycle_as_null_not_the_epoch`
  (`tests/test_marts_layering.py`) is the shape to copy; it is cheap to repeat once per
  exposed timestamp.

**The declared exceptions** are `NULLABLE_COLUMNS_BY_TABLE` in `postgres.py`, each with its
reason: `base_openwhoop.raw_ble_frames.strap_time` and `base_openwhoop.strap_events.value`
are NULL when absent, because the epoch or 0 would read as a real strap time or battery level.

Booleans are the sibling trap: they are `bigint` 0/1 here, not `boolean` (`is_from_me = 1`,
never `= true`). A conforming view over several sources should make the conformed column's
type explicit rather than mixing a bigint from one source with a bool from another.

## Migrating an old-layout database

`uv run python -m personal_data_warehouse.schema_upgrade --apply` is the one-shot upgrader
(preflight-only by default). It relocates tables with `ALTER ... SET SCHEMA` so large heaps
keep their filenode, rebuilds the marts/search layer from code, and validates the result. It
is deliberately not part of any `ensure_*` path: fresh provisioning only ever creates the
target layout.
