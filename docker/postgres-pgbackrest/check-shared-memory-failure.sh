#!/usr/bin/env bash
# Runs inside the image build, against the pg_textsearch it has just built: when
# /dev/shm is full, a search must fail with an ordinary error, and its session,
# the server and the index's writers must all go on. Stock 1.5.1 crashes here.
set -euo pipefail

bin="$(pg_config --bindir)"
work="$(mktemp -d)"
filler=/dev/shm/check-shared-memory-failure
chown postgres "$work"
trap 'cat "$work/log" >&2' ERR

as_postgres() { gosu postgres "$@"; }
# A session that waits for its own lock ignores a cancel: only the time limit ends it.
sql() { as_postgres timeout 120 psql -X -qAt -h "$work" -d postgres "$@"; }
server() {
    as_postgres "$bin/pg_ctl" -D "$work/data" -w -l "$work/log" -m immediate "$1" \
        -o "-k $work -c listen_addresses='' -c shared_preload_libraries=pg_textsearch -c fsync=off -c autovacuum=off -c pg_textsearch.memtable_pages_threshold=0 -c pg_textsearch.bulk_load_threshold=0" >/dev/null
}

as_postgres "$bin/initdb" -D "$work/data" --no-sync -A trust >/dev/null
server start
sql -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE EXTENSION pg_textsearch;
CREATE TABLE doc (id bigint PRIMARY KEY, body text);
CREATE INDEX doc_bm25 ON doc USING bm25 (body) WITH (text_config = 'simple');
INSERT INTO doc SELECT g, 'alpha ' || md5(g::text) FROM generate_series(1, 20000) AS g;
SQL

score="SELECT 'score ' || (body <@> to_bm25query('alpha', 'doc_bm25')) FROM doc WHERE id = 7"
# Not a clean stop, which would move the rows from the cache to an index segment.
server restart

# Leave 3 MB: the cache's first segments fit, and the next one does not.
free_kb="$(df --output=avail -k /dev/shm | tail -n 1)"
test "$free_kb" -lt 1048576 # it is filled for real: never on a host's large one
as_postgres fallocate -l "$((free_kb - 3072))K" "$filler"

out="$(
    sql 2>&1 <<SQL
$score;
SELECT 'still connected';
INSERT INTO doc VALUES (20001, 'beta') RETURNING 'still writable';
\! truncate -s 0 $filler
$score;
SQL
)"
echo "$out"
grep -q 'ERROR:  could not resize shared memory segment' <<<"$out"
grep -qx 'still connected' <<<"$out"
grep -qx 'still writable' <<<"$out"

# With space again, that session built the cache a server without a failure builds.
server restart
test "$(grep '^score ' <<<"$out")" = "$(sql -c "$score")"

as_postgres "$bin/pg_ctl" -D "$work/data" -w -m fast stop >/dev/null
if grep -E 'PANIC|terminated by signal' "$work/log" >&2; then exit 1; fi
echo "with /dev/shm full: one failed statement, then the same session searches again"
