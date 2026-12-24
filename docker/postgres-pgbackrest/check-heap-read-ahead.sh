#!/usr/bin/env bash
# Runs inside the image build, against the pg_textsearch it has just built: a
# BM25 scan must return the same rows in the same order with its heap
# read-ahead on and off, and must read ahead when it is on. Latency limit 0 makes
# it read ahead always: here the operating system has every page cached.
set -euo pipefail

bin="$(pg_config --bindir)"
work="$(mktemp -d)"
chown postgres "$work"

as_postgres() { gosu postgres "$@"; }
sql() { as_postgres psql -X -qAt -v ON_ERROR_STOP=1 -h "$work" -d postgres "$@"; }

as_postgres "$bin/initdb" -D "$work/data" --no-sync -A trust >/dev/null
as_postgres "$bin/pg_ctl" -D "$work/data" -w -l "$work/log" start \
    -o "-k $work -c listen_addresses='' -c shared_preload_libraries=pg_textsearch -c fsync=off -c effective_io_concurrency=16" >/dev/null
trap 'cat "$work/log" >&2' ERR

sql >/dev/null <<'SQL'
CREATE EXTENSION pg_textsearch;
CREATE EXTENSION pg_buffercache;
CREATE TABLE doc (id bigint, grp int, body text, pad text);
ALTER TABLE doc ALTER pad SET STORAGE PLAIN;
INSERT INTO doc
SELECT g, g % 7, repeat('alpha ', 1 + (g * 7919) % 13) || 'filler' || (g % 97), repeat('x', 700)
FROM generate_series(1, 20000) AS g ORDER BY hashint8(g);
CREATE INDEX doc_bm25 ON doc USING bm25 (body) WITH (text_config = 'english');
VACUUM ANALYZE doc;
SQL

# Prints the ids, in order, that one case returns.
run_case() {
    sql -c "SET enable_seqscan = off" -c "SET enable_sort = off" \
        -c "SET pg_textsearch.default_limit = 50" \
        -c "SET pg_textsearch.heap_read_ahead = $1" \
        -c "SET pg_textsearch.heap_read_ahead_min_latency = ${3:-0}" -c "$2"
}

order="ORDER BY body <@> to_bm25query('alpha filler7', 'doc_bm25')"
while IFS= read -r query; do
    off="$(run_case off "$query")"
    on="$(run_case on "$query")"
    cached="$(run_case on "$query" 1000000)"
    test -n "$off"
    if [ "$off" != "$on" ] || [ "$off" != "$cached" ]; then
        echo "heap read-ahead changed the rows of: $query" >&2
        exit 1
    fi
done <<SQL
SELECT id FROM doc $order LIMIT 1
SELECT id FROM doc $order LIMIT 1500
SELECT id FROM doc WHERE grp = 3 $order LIMIT 900
SELECT g, z.id FROM generate_series(1, 3) g CROSS JOIN LATERAL (SELECT id FROM doc WHERE grp <> g $order LIMIT 200) z
SQL

# Table pages after $2 of 1,500 rows were fetched: how many are in the buffer
# cache, and how many the waiting scan keeps pinned. One read per row leaves only
# the pages of those rows; read-ahead is already past them. It must not keep them
# pinned: a scan that stopped at its LIMIT stays open until its query ends, and a
# backend's share of pins is small, so the scans after it in the same query (the
# three shards of a one-source search) would be back to one read at a time.
after_rows() {
    sql -c "SELECT pg_buffercache_evict_relation('doc')" >/dev/null
    sql <<SQL | tail -n 1
SET enable_seqscan = off;
SET enable_sort = off;
SET pg_textsearch.heap_read_ahead = $1;
SET pg_textsearch.heap_read_ahead_min_latency = ${3:-0};
BEGIN;
DECLARE c CURSOR FOR SELECT id FROM doc $order LIMIT 1500;
MOVE $2 IN c;
SELECT count(*), count(*) FILTER (WHERE pinning_backends > 0) FROM pg_buffercache WHERE relfilenode = pg_relation_filenode('doc') AND relforknumber = 0;
SQL
}
IFS='|' read -r serial serial_pins <<<"$(after_rows off 120)"
IFS='|' read -r ahead ahead_pins <<<"$(after_rows on 120)"
echo "table pages after 120 rows, without read-ahead: ${serial} cached, ${serial_pins} pinned; with it: ${ahead} cached, ${ahead_pins} pinned"
test "$ahead" -ge "$((serial + 8))"
test "$ahead_pins" -le "$serial_pins"

# Nor may it run far ahead of its rows: pages read and not yet used can be
# evicted by other searches and are then read twice. A backend's share of the
# buffer cache is the limit.
share="$(sql -c "SELECT setting::int / current_setting('max_connections')::int FROM pg_settings WHERE name = 'shared_buffers'")"
IFS='|' read -r serial _ <<<"$(after_rows off 600)"
IFS='|' read -r ahead _ <<<"$(after_rows on 600)"
echo "table pages after 600 rows: ${serial} without read-ahead, ${ahead} with it, a backend's share is ${share}"
test "$ahead" -le "$((serial + share))"

# Pages that the operating system already has are quicker to read directly than
# to hand to an I/O worker. With a limit that no read reaches, every read counts
# as cached and only the few timed pages are read before their rows.
IFS='|' read -r cached _ <<<"$(after_rows on 600 1000000)"
echo "table pages after 600 rows when reads count as cached: ${cached}"
test "$cached" -le "$((serial + 8))"

as_postgres "$bin/pg_ctl" -D "$work/data" -w -m fast stop >/dev/null
if grep -E 'PANIC|terminated by signal|leak' "$work/log" >&2; then exit 1; fi
rm -rf "$work"
echo "heap read-ahead: same rows, same order"
