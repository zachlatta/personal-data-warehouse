#!/usr/bin/env bash
# Set up one CI machine for one part of the suite (tests/ci_parts.py): the
# Python environment and the warehouse Postgres, already running, plus the PDF
# tools and the agent image where a part needs them. What does not depend on
# another step runs beside it, and the script fails if any of them does.
#
# Usage: scripts/ci_test_setup.sh <part>   (needs PDW_POSTGRES_IMAGE)
set -euo pipefail
part="${1:?usage: ci_test_setup.sh <part>}"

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
  "$@" >"/tmp/ci-setup-$name.log" 2>&1 || { echo "::error::$name failed"; cat "/tmp/ci-setup-$name.log"; return 1; }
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
run postgres-image docker pull -q "${PDW_POSTGRES_IMAGE:?}" & image=$!
if [[ "$part" == image ]]; then
  run poppler install_poppler & pids+=($!)
  run agent-image scripts/ci_agent_image.sh load & pids+=($!)
fi
if [[ "$part" == gosuite* ]]; then
  run screenguard-tools install_screenguard_tools & pids+=($!)
fi
status=0
if wait "$python"; then
  run test-modules compile_tests & pids+=($!)
  if wait "$image"; then run postgres start_postgres || status=1; else status=1; fi
else
  status=1
fi
for pid in "${pids[@]}"; do
  wait "$pid" || status=1
done
if [[ "$part" == image ]]; then
  # Which image the tests will run, and how much of it was built just now.
  log=/tmp/ci-setup-agent-image.log
  echo "agent image: $(grep -oE 'personal-data-warehouse-agent:[0-9a-f]+' "$log" | tail -1)," \
    "$(grep -cE ' CACHED$' "$log") steps reused, $(grep -cE '^#[0-9]+ DONE ' "$log") steps run"
fi
exit "$status"
