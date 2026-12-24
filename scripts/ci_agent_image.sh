#!/usr/bin/env bash
# Build the agent image tests/test_agent_runner_live.py runs, from the layers
# earlier CI runs saved.
#
#   load   build it into this machine's Docker, under the tag `ensure_agent_image`
#          looks for, so the tests run it instead of building it themselves
#   save   build it and save its layers for later runs
#
# Docker reuses a layer only while that layer's own inputs are unchanged, so an
# edit to the Dockerfile, the entrypoint, the build flags or the CLI builds a
# fresh image from there on, and the tests run that image. The scope changes
# weekly, which bounds the age of the apt and npm packages inside.
set -euo pipefail
mode="${1:?usage: ci_agent_image.sh load|save}"
scope="agent-image-$(date -u +%G-%V)"

# Reads the image's inputs from the module that names its tag; standard library
# only, so it need not wait for the project's environment.
agent_runner() {
  PYTHONPATH=src python3 -c "import shlex; from personal_data_warehouse import agent_runner; print($1)"
}
# The tag hashes these flags, so the image under that tag must be built with them.
flags=$(agent_runner 'shlex.join(agent_runner.AGENT_IMAGE_BUILD_FLAGS)')
eval "flags=($flags)"
build=(docker buildx build --progress plain --provenance=false "${flags[@]}" -f docker/agent.Dockerfile
  --cache-from "type=gha,scope=$scope")

case "$mode" in
  load)
    tag=$(agent_runner 'agent_runner.default_agent_docker_image()')
    "${build[@]}" --load -t "$tag" .
    ;;
  save) "${build[@]}" --cache-to "type=gha,mode=max,scope=$scope" . ;;
  *) echo "usage: ci_agent_image.sh load|save" >&2; exit 2 ;;
esac
