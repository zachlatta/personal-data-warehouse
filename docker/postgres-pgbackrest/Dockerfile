ARG POSTGRES_IMAGE=postgres:18.7-bookworm

FROM ${POSTGRES_IMAGE} AS pg-textsearch
ARG PG_TEXTSEARCH_VERSION=1.5.1
# The commit of the v1.5.1 tag. git verifies what it fetched against it.
ARG PG_TEXTSEARCH_COMMIT=fa142d049d08eac45a263f5abc250c8877ae076e
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential ca-certificates git libkrb5-dev postgresql-server-dev-18 \
    && rm -rf /var/lib/apt/lists/*
COPY pg_textsearch-heap-read-ahead.patch check-heap-read-ahead.sh pg_textsearch-shared-memory-failure.patch check-shared-memory-failure.sh /tmp/
# The flags are the ones upstream's own release workflow uses.
RUN set -eu; \
    git init -q /src; \
    cd /src; \
    git fetch -q --depth 1 https://github.com/timescale/pg_textsearch.git "${PG_TEXTSEARCH_COMMIT}"; \
    git checkout -q --detach FETCH_HEAD; \
    test "$(git rev-parse HEAD)" = "${PG_TEXTSEARCH_COMMIT}"; \
    grep -qx "default_version = '${PG_TEXTSEARCH_VERSION}'" pg_textsearch.control; \
    git apply --check /tmp/pg_textsearch-heap-read-ahead.patch; \
    git apply /tmp/pg_textsearch-heap-read-ahead.patch; \
    git apply --check /tmp/pg_textsearch-shared-memory-failure.patch; \
    git apply /tmp/pg_textsearch-shared-memory-failure.patch; \
    CFLAGS="-O3 -DNDEBUG" make -j"$(nproc)" with_llvm=no; \
    make install with_llvm=no; \
    make install with_llvm=no DESTDIR=/out; \
    bash /tmp/check-heap-read-ahead.sh; \
    bash /tmp/check-shared-memory-failure.sh

FROM ${POSTGRES_IMAGE}

LABEL org.opencontainers.image.title="personal-data-warehouse-postgres-pgbackrest"
LABEL org.opencontainers.image.description="Postgres with pgBackRest for S3-backed physical backups and WAL archiving"

# Upgrade the base image's packages too: the official postgres image is rebuilt
# only now and then, so without this a Debian security fix (OpenSSL
# CVE-2026-84782, deb12u2, on 2026-10-27) waits for upstream (sysadmin
# mew-coolify/2026-10-27-general-maintenance.md).
# The build cache reuses this layer until the base image changes, so a Debian
# fix that lands between base rebuilds needs a new stamp: zlib CVE-2026-85091
# (1:1.2.13.dfsg-1+deb12u1) on 2026-11-30 (sysadmin
# mew-coolify/2026-11-30-general-maintenance.md); util-linux CVE-2026-53613 (deb12u4)
# and glibc CVE-2026-136270 (deb12u15) on 2026-12-10.
ARG APT_UPGRADE_STAMP=2026-12-17
RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        pgbackrest \
        tini \
        zstd \
        # pgvector: ANN vector search for the hybrid (semantic + BM25)
        # timeline retrieval layer. Ships from the same pgdg apt repo the
        # base image installs Postgres from; needs only CREATE EXTENSION
        # vector per database (no shared_preload_libraries entry).
        postgresql-18-pgvector \
    && rm -rf /var/lib/apt/lists/*

# pg_textsearch: BM25 full-text search (https://github.com/timescale/pg_textsearch).
# Copying it in only ships the extension files; enabling it
# requires shared_preload_libraries to include pg_textsearch in the deployment's
# postgresql.conf, a restart, then CREATE EXTENSION pg_textsearch per database.
# pg_trgm needs no install step here: it ships with the base image's contrib
# modules and the warehouse creates the extension itself.
#
# Never below 1.4.0: 1.3.x reused index pages handed out by the non-crash-safe
# FSM, so after crash recovery it overwrote pages live segments still owned
# (upstream #426/#427/#430, fixed by #429). On 2026-10-06 one autovacuum
# segfault on 1.3.0 left every timeline BM25 index unreadable ("Invalid
# logical page", "corrupt segment: term length ...") and all search down.
# After bumping, the warehouse runs ALTER EXTENSION pg_textsearch UPDATE on
# its own; already-damaged indexes still need a REINDEX.
#
# Built from source, with two patches, so the release .deb cannot be used. A BM25
# scan knows its whole ordered result before it returns the first row, but
# PostgreSQL then fetches those heap rows one at a time, so a cold search waited
# on one chain of random reads on an idle host. The first patch reads the pages ahead
# (docs/agents/search.md, "BM25 heap read-ahead"); upstream has no equivalent as
# of 1.6.1. `pg_textsearch.heap_read_ahead = off` turns it off without a new
# image. The second one backports upstream #688 and #615: 1.5.1 crashed the whole
# server when its cache could not grow because /dev/shm was full. Drop it at the
# first release that has both (1.7.0 has only #615). To bump: change the version
# and commit, and rebase the patches; the build fails if one does not apply, if
# read-ahead changes any result, or if a full /dev/shm fails more than a statement.
COPY --from=pg-textsearch /out/ /

COPY entrypoint.sh /usr/local/bin/pdw-postgres-pgbackrest-entrypoint
COPY backup-loop.sh /usr/local/bin/pdw-pgbackrest-backup-loop
COPY restore.sh /usr/local/bin/pdw-pgbackrest-restore

RUN chmod +x \
        /usr/local/bin/pdw-postgres-pgbackrest-entrypoint \
        /usr/local/bin/pdw-pgbackrest-backup-loop \
        /usr/local/bin/pdw-pgbackrest-restore

ENTRYPOINT ["tini", "-g", "--", "pdw-postgres-pgbackrest-entrypoint"]
CMD ["postgres"]
