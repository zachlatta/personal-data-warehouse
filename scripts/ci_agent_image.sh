#!/usr/bin/env bash
# Build the agent image tests/test_agent_runner_live.py runs, from the layers
# earlier CI runs saved.
#
#   load   build it into this machine's Docker, under the tag `ensure_agent_image`
#          looks for, so the tests run it instead of building it themselves
#   save   build it and save its layers for later runs
#
# Docker reuses a layer only while that layer's own inputs are unchanged, so an
# edit to the Dockerfile, the entrypoint or the CLI builds a fresh image from
# there on, and the tests run that image. The scope changes weekly, which bounds
# the age of the apt and npm packages inside.
set -euo pipefail
mode="${1:?usage: ci_agent_image.sh load|save}"
scope="agent-image-$(date -u +%G-%V)"
build=(docker buildx build --progress plain --provenance=false -f docker/agent.Dockerfile
  --cache-from "type=gha,scope=$scope")

case "$mode" in
  load)
    # Hashes the image's inputs; standard library only, so it need not wait for
    # the project's environment.
    tag=$(PYTHONPATH=src python3 -c 'from personal_data_warehouse.agent_runner import default_agent_docker_image as tag; print(tag())')
    "${build[@]}" --load -t "$tag" .
    ;;
  save) "${build[@]}" --cache-to "type=gha,mode=max,scope=$scope" . ;;
  *) echo "usage: ci_agent_image.sh load|save" >&2; exit 2 ;;
esac
