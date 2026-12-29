#!/usr/bin/env bash
# The Go strictness wall for app/: golangci-lint (app/.golangci.yml: errcheck,
# exhaustive, govet, ineffassign, staticcheck, unused) and nilaway through
# `go vet -vettool`. Either finding exits non-zero. The landing gate runs
# this script when app/ or this script changes.
#
# Usage: scripts/go_lint.sh [packages...]   (default ./..., relative to app/)
#
# Both tools are pinned and installed on first use into a per-version cache
# directory (PDW_GO_LINT_TOOLS overrides it), never into the module's go.mod.
set -euo pipefail

golangci_lint_version="v2.15.0"
nilaway_version="v0.0.0-20261130002130-cadf3902e013"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
app="$here/app"
tools="${PDW_GO_LINT_TOOLS:-${XDG_CACHE_HOME:-$HOME/.cache}/pdw-go-lint/golangci-lint-$golangci_lint_version-nilaway-$nilaway_version}"

if [[ ! -x "$tools/golangci-lint" ]]; then
  GOBIN="$tools" go install "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$golangci_lint_version"
fi
if [[ ! -x "$tools/nilaway" ]]; then
  GOBIN="$tools" go install "go.uber.org/nilaway/cmd/nilaway@$nilaway_version"
fi

packages=("$@")
if [[ ${#packages[@]} -eq 0 ]]; then
  packages=(./...)
fi

cd "$app"
status=0
"$tools/golangci-lint" run "${packages[@]}" || status=1
# Only this module's packages: analysing the standard library reports its
# internal nil flows (http.Client.Do's unassigned resp) as ours. Test files are
# excluded: a nil dereference there fails the test that hits it.
go vet -vettool="$tools/nilaway" \
  -include-pkgs="$(go list -m)" \
  -exclude-test-files \
  "${packages[@]}" || status=1
exit "$status"
