#!/usr/bin/env bash
# Checks hack/e2e/scope.sh: that everything the operator process is built from runs the cluster,
# whatever it imports by now, and that some paths are judged as they should be.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

failed=0
fail() { printf 'e2e scope: %s\n' "$*" >&2; failed=1; }

runs() { [ -n "$(hack/e2e/scope.sh <<<"$1")" ] || fail "$1 must run the cluster"; }
skips() { [ -z "$(hack/e2e/scope.sh <<<"$1")" ] || fail "$1 must not run the cluster"; }

# cmd/main.go alone is the operator: the other files of cmd are the image's other commands.
module=$(go list -m)
# shellcheck disable=SC2016 # a Go template
sources=$(go list -deps -f '{{$p := .}}{{range .GoFiles}}{{$p.ImportPath}}/{{.}}{{"\n"}}{{end}}' ./cmd/main.go |
  sed -n "s|^$module/||p")
grep -q '^internal/controller/' <<<"$sources" || { fail "the operator's sources were not found"; exit 1; }
while IFS= read -r file; do
  case "$file" in
    # The one part of the operator that skips the cluster: the suite never runs it. What calls it,
    # internal/controller, is not excepted. Nothing the suite does run belongs here.
    internal/backup/*) skips "$file" ;;
    *) runs "$file" ;;
  esac
done <<<"$sources"

for path in cmd/main.go go.mod go.sum Dockerfile Makefile .github/workflows/e2e.yml \
  test/e2e/githost_test.go internal/talos/integration_test.go hack/e2e/cluster-up.sh hack/e2e/deploy.sh \
  charts/talos-operator/values.yaml charts/talos-operator/templates/deployment.yaml \
  charts/talos-operator/files/admission-policies.yaml internal/controller/etcdbackup.go internal/somethingnew/new.go somethingnew; do
  runs "$path"
done

for path in README.md docs/scope.md internal/githost/github.go internal/githost/githosttest/server.go \
  internal/backup/s3.go internal/backup/backuptest/server.go internal/proposer/pass.go cmd/propose.go internal/plan/rollout_test.go config/samples/kustomization.yaml \
  charts/talos-operator/files/alerts.yaml .github/workflows/test.yml hack/release/commits.sh; do
  skips "$path"
done

# One path that needs the cluster is enough, wherever it stands.
[ "$(printf 'README.md\ngo.mod\ndocs/guide.md\n' | hack/e2e/scope.sh)" = go.mod ] ||
  fail "a change of several files is judged by each of them"

exit "$failed"
