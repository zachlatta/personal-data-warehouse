#!/usr/bin/env bash
# Build the agent image tests/test_agent_runner_live.py runs, from the layers
# earlier CI runs saved.
#
#   load   build it into this machine's Docker, under the tag `ensure_agent_image`
#          looks for, so the tests run it instead of building it themselves
#   prefetch
#          fetch and unpack the node/npm layer (723 MB) and nothing else, to run
#          beside `load`: a build that finds the layer saved leaves it there until
#          something needs its files, which is after the whole Go build
#   save   build it and save its layers for later runs
#
# Docker reuses a layer only while that layer's own inputs are unchanged, so an
# edit to the Dockerfile, the entrypoint, the build flags or the CLI builds a
# fresh image from there on, and the tests run that image. The scope changes
# weekly, which bounds the age of the apt and npm packages inside.
set -euo pipefail
mode="${1:?usage: ci_agent_image.sh load|prefetch|save}"
scope="agent-image-$(date -u +%G-%V)"

# Reads the image's inputs from the module that names its tag; standard library
# only, so it need not wait for the project's environment.
agent_runner() {
  PYTHONPATH=src python3 -c "import shlex; from personal_data_warehouse import agent_runner; print($1)"
}
# The tag hashes these flags, so the image under that tag must be built with them.
flags=$(agent_runner 'shlex.join(agent_runner.AGENT_IMAGE_BUILD_FLAGS)')
eval "flags=($flags)"
build=(docker buildx build --progress plain --provenance=false "${flags[@]}"
  --cache-from "type=gha,scope=$scope")
dockerfile=docker/agent.Dockerfile

case "$mode" in
  load)
    tag=$(agent_runner 'agent_runner.default_agent_docker_image()')
    "${build[@]}" -f "$dockerfile" --load -t "$tag" .
    ;;
  prefetch)
    # The same Dockerfile, so the same layer, and one more stage that runs on it.
    { cat "$dockerfile"; printf '\nFROM agent-tools\nRUN true\n'; } \
      | "${build[@]}" -f - --output type=cacheonly .
    ;;
  save) "${build[@]}" -f "$dockerfile" --cache-to "type=gha,mode=max,scope=$scope" . ;;
  *) echo "usage: ci_agent_image.sh load|prefetch|save" >&2; exit 2 ;;
esac
