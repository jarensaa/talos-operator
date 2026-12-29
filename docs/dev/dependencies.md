# Dependencies

Pinned set (machinery raised on 2026-12-29 and tested; the rest verified on 2026-10-09) by building and vetting a module that imports every package the operator plans to use (beads `talos-w3y.9`).

| Module | Version | Why this version |
|--------|---------|------------------|
| Go toolchain | `go 1.26.5` | Minimum required by machinery v1.14.x and go-kubernetes v0.2.43. `GOTOOLCHAIN=auto` downloads it. |
| `github.com/siderolabs/talos/pkg/machinery` | `v1.15.0` | The newest Talos minor supported, reviewed as its record says (docs/scope.md §15). While it is a release candidate, the operator upgrades to nothing newer of that minor. Its minor must be ≥ the newest Talos minor managed (docs/scope.md §4.3). |
| `github.com/siderolabs/go-kubernetes` | `v0.2.43` | Upgrade path/checks, manifests, SSA. It requires machinery v1.14.2 itself. |
| `sigs.k8s.io/controller-runtime` | `v0.25.2` | First line built on `k8s.io/*` v0.37 (v0.24.x is on v0.36). |
| `k8s.io/api`, `apimachinery`, `client-go` | `v0.37.0` | Shared by machinery, go-kubernetes and controller-runtime. |

Packages verified to build together: machinery
- `client`, `client/config`
- `compatibility`, `role`
- `config`, `config/{generate,generate/secrets,generate/stdpatches,configpatcher,configdiff,configloader}`
- `resources/{runtime,config,cluster,hardware,k8s,etcd}`

and go-kubernetes `kubernetes/{upgrade,manifests,ssa}`, plus controller-runtime and `pkg/envtest`.

## Keeping them current

Dependabot proposes the bumps (`.github/dependabot.yml`): weekly, a few days after a release came out, grouped so that what has to move together does. A pull request that changes `go.mod` runs the e2e like any other.

- **machinery and go-kubernetes, patch releases.** These carry what the operator knows about Talos and Kubernetes: which Kubernetes a Talos release runs, which steps an upgrade may take, what a Kubernetes release removed. The operator keeps no table of its own (docs/scope.md §7.5), so merging these is how that knowledge stays current. They are committed as `fix(deps)` and therefore released.
- **A new minor of machinery** is a new Talos to support, not a bump. Dependabot's bump arrives as a pull request of its own and is not merged by itself. A weekly task of Jensbot's proposes the work, from the first release candidate on (docs/scope.md §15.6), and the bump stays open until that is done: the config version contract, the versions the e2e runs, and the table above.
- **`k8s.io/*` and controller-runtime** move together, in one pull request. The envtest binaries follow them: the `Makefile` reads their version from `go.mod`.
- **GitHub Actions and the release tooling** are committed as `ci` and `chore`, and release nothing.
- **The release tooling is judged by `pnpm test:release`**, which runs the plugins `.releaserc.json` configures on sample commits and writes their release notes, as the release job does. A bump of one of them that the others cannot work with fails there, on its pull request, and not in the release after it was merged: a major of `conventional-changelog-conventionalcommits` that needs a newer changelog writer than the stable `@semantic-release/release-notes-generator` loads waits until the generator has one.

**What Jensbot merges** ([Jensbot](https://github.com/jarensaa/jensbot), a GitHub App, with the policy in `.github/jensbot.yml`), once every required check has passed:

| | Jensbot merges | Waits for a person |
|---|---|---|
| The Talos libraries: machinery, go-kubernetes, the COSI runtime | patch releases | a new minor or major |
| Every other Go module | every release | |
| GitHub Actions, release tooling | every release | a major of an action the fix workflow uses |

The checks are the judge of a bump, whatever its size (decided by the owner, 2026-10-11). The one exception is what the checks cannot judge: a new minor of machinery is a new Talos to support, and the operator would start saying it knows a Talos release that no test here has run. Jensbot asks Claude, through its fixer App, to review such a bump for the owner, and to adapt the code when a bump fails its checks; a bump the fixer changed waits for the owner too. Jensbot merges only a pull request whose every commit Dependabot wrote and that changes nothing but that ecosystem's manifests and lock files.

- The checks are the ones every pull request needs, the e2e on one control plane included. Three control planes run weekly, after the fact.
- A pull request's checks never run the steps that publish. A bump of an action that only publishing uses, a new major included, is first tried by the next release, and is fixed there if it breaks it.
- Nobody reads a bump Jensbot merges, and the release it starts ships it. What stands between a release of a dependency that should not have been made and the operator's image is the five days Dependabot waits before proposing one, and the checks.
- **The merge runs `test.yml` on `main`.** Jensbot merges with its own App's token, so GitHub starts the push workflows as for a person's merge: a `fix(deps)` bump is verified again on `main` and released at once.

Not covered, and bumped by hand: the Go toolchain, the tools the `Makefile` pins (golangci-lint, which `lint.yml` names too, controller-gen and kustomize), promtool (`hack/tools/promtool.sh`, a version and the checksums of its release archives), and the `talosctl`, Talos and Kubernetes versions of the e2e (docs/dev/e2e.md).

## Notes

- **No `replace` directives are needed.** machinery's go.mod replaces `github.com/mdlayher/ethtool` with a Sidero fork. Downstream modules ignore that, and none of the packages above need the fork's extra APIs: the build resolves upstream `ethtool v0.6.1` and compiles cleanly. Revisit if we import machinery network helpers.
- **Never import** `github.com/siderolabs/talos` (the main module) or anything under `cmd/talosctl`. See `CLAUDE.md`.
- **`GOPROXY=direct` does not work.** `github.com/google/cel-go v0.31.0`, which machinery requires, is served by `proxy.golang.org`, but its tag is no longer present on GitHub (`git ls-remote` stops at v0.30.0). Builds need a module proxy: the Go default `GOPROXY=https://proxy.golang.org,direct`. Checksums are still verified against `sum.golang.org`. CI uses the default.
