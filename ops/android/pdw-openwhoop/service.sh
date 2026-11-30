#!/system/bin/sh
# Magisk late_start service for the pdw-openwhoop module (the Pixel). The
# module is this directory plus bin/openwhoop-upload-android,
# bin/_pdw-upload-lib.sh and a release linux/arm64 pdw in its bin/, a
# module.prop and skip_mount; see docs/agents/health-sources.md, "OpenWhoop",
# for how it is assembled and installed.
#
# The OpenWhoop app (com.zachlatta.whoop) reads the WHOOP strap over
# Bluetooth and keeps heart rate about once a second, with every beat-to-beat
# interval, in its own database (open_whoop.db). This service sends what is
# new to PDW every five minutes. Nothing is lost while the phone sleeps or is
# offline: the app keeps every sample and the next run reads from where the
# last one stopped.
#
# The uploader never opens the database while its -wal/-shm files are absent
# (root would create them and lock the app out); it skips that run.
#
# Switch (a file in $STATE): `paused` stops uploads; nothing is lost while
# paused.
#
# $STATE and the app's data are credential-encrypted storage, so nothing here
# runs before the first unlock after a boot.

# Magisk starts service.sh under busybox ash with ASH_STANDALONE=1, which
# shadows /system/bin tools (sh, timeout, pgrep, pkill) with BusyBox applets.
# Re-exec under Android's /system/bin/sh (mksh) with ASH_STANDALONE cleared so
# timeout and the upload wrapper use the platform binaries and signal traps.
if [ "${ASH_STANDALONE:-}" = 1 ] && [ -x /system/bin/sh ]; then
  unset ASH_STANDALONE
  exec /system/bin/sh "$0" "$@"
fi

MODDIR=${0%/*}
STATE=/data/misc_ce/0/pdw-openwhoop
LOG=$STATE/logs/service.log
WAKE=pdw_openwhoop_run
FLOOR=300

umask 077

# /data/misc_ce/0 exists and ls /data/data succeeds before the first unlock too
# (the names are encrypted), so wait for Android to say CE storage is open.
until [ "$(getprop sys.boot_completed)" = 1 ] && [ "$(getprop sys.user.0.ce_available)" = true ] && [ -d /data/misc_ce/0 ] && ls /data/data >/dev/null 2>&1; do
  sleep 5
done
mkdir -p "$STATE/logs" "$STATE/home" "$STATE/tmp"
chmod 700 "$STATE"

# One supervisor at a time (Magisk at boot, or the installer).
if [ -f "$STATE/supervisor.pid" ]; then
  old=$(cat "$STATE/supervisor.pid")
  if kill -0 "$old" 2>/dev/null && grep -q pdw-openwhoop "/proc/$old/cmdline" 2>/dev/null; then
    exit 0
  fi
fi
echo $$ > "$STATE/supervisor.pid"

note() { echo "$(date '+%Y-%m-%d %H:%M:%S%z') $*" >> "$LOG"; }
note "started (every ${FLOOR}s)"

last=0
while :; do
  now=$(date +%s)
  if [ -f "$LOG" ] && [ "$(stat -c %s "$LOG")" -gt 262144 ]; then
    mv -f "$LOG" "$LOG.1"
  fi
  if [ ! -f "$STATE/paused" ] && [ $((now - last)) -ge $FLOOR ]; then
    # Hold the kernel wakelock 30s past the 360s timeout so it stays active
    # while openwhoop-upload-android traps TERM and waits for pdw to exit.
    echo "$WAKE 390000000000" > /sys/power/wake_lock 2>/dev/null
    timeout 360 sh "$MODDIR/bin/openwhoop-upload-android" >/dev/null 2>&1
    code=$?
    echo "$WAKE" > /sys/power/wake_unlock 2>/dev/null
    [ "$code" -ne 0 ] && note "upload run exited $code (see logs/openwhoop-upload.run.log)"
    last=$(date +%s)
  fi
  sleep 30
done
