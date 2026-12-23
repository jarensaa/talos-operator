#!/usr/bin/env bash
# Which changes need the e2e cluster (docs/dev/e2e.md, "What runs the cluster"). Reads changed
# paths, one a line, and prints those that need it: nothing printed, no cluster.
#
#   git diff --no-renames --name-only origin/main... | hack/e2e/scope.sh
#
# It lists what does not need the cluster, so a path nobody thought of runs it. A path belongs on
# the list when the operator process holds none of it and the suite's cluster shows nothing about
# it that a quicker check does not. hack/e2e/scope-check.sh holds the list to the first half.
set -euo pipefail

needs_cluster() {
  case "$1" in
    # The suite, and the package of which some tests run against the cluster.
    test/e2e/* | internal/talos/*) return 0 ;;

    # Prose, and the unit tests of everything else.
    *.md | docs/* | LICENSE | *_test.go) return 1 ;;

    # What works on a repository's files or a Git host and never on a node: the commands a
    # repository runs, and the proposer, which is a process of its own (docs/scope.md §16). The
    # suite runs the proposer against the same stand-in for GitHub as the unit tests do.
    cmd/bump.go | cmd/propose.go | cmd/validate.go) return 1 ;;
    internal/bump/* | internal/githost/* | internal/manifests/* | internal/proposer/* | internal/validate/*) return 1 ;;
    charts/talos-operator/templates/proposer.yaml) return 1 ;;

    # Encrypting a backup of etcd and putting it into a bucket. The operator does hold this, but
    # the suite takes no backup, so its cluster shows nothing about it (docs/dev/e2e.md). It is the
    # one exception, and scope-check.sh names it.
    internal/backup/*) return 1 ;;

    # Nothing in the suite's cluster reads these; promtool and the exporter's tests do.
    charts/talos-operator/files/alerts.yaml | charts/talos-operator/files/dashboard*.json) return 1 ;;

    # The suite installs the chart. What the chart takes from here is copied into it by
    # `make manifests`, and it is the copy that counts.
    config/*) return 1 ;;

    # CI other than the workflow that builds the cluster, and tooling that is in no image.
    .github/workflows/e2e.yml) return 0 ;;
    .github/* | .agents/* | .claude/* | .codex/* | .gitignore | .golangci.yml | .releaserc.json) return 1 ;;
    package.json | pnpm-lock.yaml | PROJECT) return 1 ;;
    hack/chart/* | hack/hooks/* | hack/notes/* | hack/release/* | hack/tools/* | hack/e2e/scope*.sh) return 1 ;;

    *) return 0 ;;
  esac
}

while IFS= read -r path; do
  if [ -n "$path" ] && needs_cluster "$path"; then printf '%s\n' "$path"; fi
done
