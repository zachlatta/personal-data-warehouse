#!/bin/sh
# Idempotent installer for the PDW Feed Kindle shelf job.
# Run as root on the Kindle from the directory containing pdw-feed-shelf.sh
# and pdw-feed-shelf.conf.
set -eu

SRC_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
PDW_DIR="${PDW_DIR:-/var/local/kindle-pdw}"

if [ "$(id -u)" -ne 0 ]; then
    echo "install-feed-shelf.sh: must run as root on the Kindle" >&2
    exit 1
fi

mkdir -p "$PDW_DIR/bin" "$PDW_DIR/logs" "$PDW_DIR/tmp"
chmod 700 "$PDW_DIR"

cp "$SRC_DIR/pdw-feed-shelf.sh" "$PDW_DIR/bin/pdw-feed-shelf.sh"
chmod 755 "$PDW_DIR/bin/pdw-feed-shelf.sh"

# Rootfs is mounted read-only on Kindle; remount rw only for the Upstart unit.
remount_ro=0
if command -v mntroot >/dev/null 2>&1; then
    mntroot rw
    remount_ro=1
    trap 'if [ "$remount_ro" -eq 1 ]; then mntroot ro || true; fi' EXIT INT TERM
fi

cp "$SRC_DIR/pdw-feed-shelf.conf" /etc/upstart/pdw-feed-shelf.conf
chmod 644 /etc/upstart/pdw-feed-shelf.conf

if [ "$remount_ro" -eq 1 ]; then
    mntroot ro
    remount_ro=0
fi

if command -v initctl >/dev/null 2>&1; then
    initctl stop pdw-feed-shelf >/dev/null 2>&1 || true
    initctl start pdw-feed-shelf
    initctl status pdw-feed-shelf
fi
