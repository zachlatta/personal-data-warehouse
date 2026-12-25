#!/usr/bin/env bash
# Set up one CI machine for one part of the suite (tests/ci_parts.py): the
# Python environment and the warehouse Postgres, already running, plus the PDF
# tools and the agent image where a part needs them. What does not depend on
# another step runs beside it, and the script fails if any of them does.
#
# The slowest work starts in earlier steps of the job, and this waits for it:
# the Postgres image (pulled before the checkout, by the workflow) and the agent
# image.
#
# Usage: scripts/ci_test_setup.sh <part>
#        scripts/ci_test_setup.sh start <name> <command...>   run it in the background
#        scripts/ci_test_setup.sh await <name>                wait; fail if it failed
set -euo pipefail
part="${1:?usage: ci_test_setup.sh <part> | start <name> <command...> | await <name>}"
hand_over="${RUNNER_TEMP:-/tmp}/ci-setup"

# A later step's shell is not this one's parent, so it cannot `wait` for the
# process. The process leaves its exit status and seconds in a file instead.
start() {
  local name="$1"
  shift
  (
    trap '' HUP
    began=$SECONDS code=0
    "$@" >"$hand_over-$name.log" 2>&1 || code=$?
    echo "$code $((SECONDS - began))" >"$hand_over-$name.status"
  ) </dev/null >/dev/null 2>&1 &
  echo $! >"$hand_over-$name.pid"
}

await() {
  local name="$1" pid code took
  pid=$(cat "$hand_over-$name.pid" 2>/dev/null) || { echo "::error::$name was never started"; return 1; }
  until [[ -s "$hand_over-$name.status" ]]; do
    # Gone, and still no status: it was killed.
    if ! kill -0 "$pid" 2>/dev/null && [[ ! -s "$hand_over-$name.status" ]]; then
      echo "::error::$name died"
      cat "$hand_over-$name.log"
      return 1
    fi
    sleep 0.2
  done
  read -r code took <"$hand_over-$name.status"
  if [[ "$code" != 0 ]]; then
    echo "::error::$name failed"
    cat "$hand_over-$name.log"
    return 1
  fi
  echo "$name: ${took}s"
}

case "$part" in
  start | await)
    "$@"
    exit
    ;;
esac

# poppler-utils supplies pdftoppm, which the attachment and manual-finance
# extraction paths run for image-only PDFs. Install the binary rather than
# soften the error: in production a missing pdftoppm is a broken deployment.
# The runner's package lists are usually fresh enough; refresh them if not.
install_poppler() {
  sudo apt-get install -y -qq --no-install-recommends poppler-utils \
    || { sudo apt-get update -qq && sudo apt-get install -y -qq --no-install-recommends poppler-utils; }
}

# What the app's screen guard reads images with (as app/Dockerfile installs), for
# its Go tests; libde265 is the codec of the HEIC they open.
install_screenguard_tools() {
  sudo apt-get install -y -qq --no-install-recommends tesseract-ocr libheif-examples libheif-plugin-libde265 \
    || { sudo apt-get update -qq && sudo apt-get install -y -qq --no-install-recommends tesseract-ocr libheif-examples libheif-plugin-libde265; }
}

run() {
  local name="$1" start=$SECONDS
  shift
  "$@" >"$hand_over-$name.log" 2>&1 || { echo "::error::$name failed"; cat "$hand_over-$name.log"; return 1; }
  echo "$name: $((SECONDS - start))s"
}

python_environment() {
  # Restored whole from the cache, or installed now.
  [[ -x .venv/bin/python ]] || uv sync --frozen
  # A checkout has no bytecode; without this every xdist worker compiles src/.
  .venv/bin/python -m compileall -q -j 0 src
}

# pytest compiles each test module once per checkout and keeps the result. Done
# here it costs nothing, because the Postgres image is still on its way; left to
# the suite, every worker does it at once before the first test.
compile_tests() {
  .venv/bin/python -m pytest --unit-only --collect-only -q -n 0 "--part=$part"
}

# pytest finds this container running and reuses it.
start_postgres() {
  .venv/bin/python -c 'from tests.local_test_runtime import PostgresTestRuntime; PostgresTestRuntime().start()'
}

# The free machines are not all alike: the same part takes half as long again on some.
echo "machine: $(nproc) CPUs, $(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -1)"

pids=()
run python-environment python_environment & python=$!
if [[ "$part" == image ]]; then
  run poppler install_poppler & pids+=($!)
fi
if [[ "$part" == gosuite* ]]; then
  run screenguard-tools install_screenguard_tools & pids+=($!)
fi
status=0
if wait "$python"; then
  run test-modules compile_tests & pids+=($!)
  # The Go suite has no database (WITHOUT_POSTGRES in tests/ci_parts.py).
  if [[ "$part" != gosuite* ]]; then
    if await postgres-image; then run postgres start_postgres || status=1; else status=1; fi
  fi
else
  status=1
fi
for pid in "${pids[@]}"; do
  wait "$pid" || status=1
done
if [[ "$part" == image ]]; then
  await agent-image || status=1
  # The prefetch only helps that build, and may end after it.
  if [[ -s "$hand_over-agent-image-prefetch.status" ]]; then
    await agent-image-prefetch || status=1
  else
    echo "agent-image-prefetch: still running, and no longer needed"
  fi
  for name in agent-image-prefetch agent-image; do
    echo "::group::$name log"
    cat "$hand_over-$name.log"
    echo "::endgroup::"
  done
  # Which image the tests will run, and how much of it was built just now.
  log="$hand_over-agent-image.log"
  echo "agent image: $(grep -oE 'personal-data-warehouse-agent:[0-9a-f]+' "$log" | tail -1)," \
    "$(grep -cE ' CACHED$' "$log") steps reused, $(grep -cE '^#[0-9]+ DONE ' "$log") steps run"
fi
exit "$status"
