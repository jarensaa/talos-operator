#!/usr/bin/env bash
# Builds and tests the operator against the newest Talos libraries, pre-releases included, when
# those are newer than what go.mod names, and says in Markdown what broke. What it prints ends up
# in an issue (.github/workflows/release-watch.yml). It changes go.mod and go.sum: run it in a
# checkout of its own.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

module=github.com/siderolabs/talos/pkg/machinery
have=$(go list -m -f '{{.Version}}' "$module")
# go lists versions in their order, the newest last.
newest=$(go list -m -versions -f '{{join .Versions "\n"}}' "$module" | tail -n 1)

if [[ "$newest" == "$have" ]]; then
  exit 0
fi

# A release of the minor go.mod is on is Dependabot's to propose (docs/dev/dependencies.md).
if [[ "${newest%.*}" == "${have%.*}" && "$newest" != *-* ]]; then
  exit 0
fi

log=$(mktemp)
trap 'rm -f "$log"' EXIT

printf '### Talos libraries %s\n\nThe operator is built with %s. ' "$newest" "$have"

# The packages that hold what the libraries know: which documents exist, how they are read, and
# which versions go together. The controllers follow from those.
if go get "$module@$newest" >"$log" 2>&1 && go mod tidy >>"$log" 2>&1 && go vet ./... >>"$log" 2>&1 &&
  go test ./internal/classify ./internal/render ./internal/talos/... ./internal/releases ./internal/adopt/... >>"$log" 2>&1; then
  printf 'It builds with the new ones, and the tests that depend on them pass.\n\n'
else
  # shellcheck disable=SC2016 # the backticks are Markdown's
  printf 'With the new ones this fails:\n\n```\n%s\n```\n\n' "$(grep -vE '^(ok|go: downloading|\?)' "$log" | tail -n 60 | cut -c1-300 | tr -d '`')"
fi
