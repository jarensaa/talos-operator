/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package validate_test

import (
	"cmp"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jarensaa/talos-operator/internal/catalog"
	"github.com/jarensaa/talos-operator/internal/manifests"
	"github.com/jarensaa/talos-operator/internal/talos/talostest"
	"github.com/jarensaa/talos-operator/internal/validate"
)

const (
	schematic = talostest.SchematicID
	other     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

// repository is the manifests of one cluster as a repository holds them, next to things that are
// none of the operator's.
type repository struct {
	talos, kubernetes string
	// contract is the version contract; empty is v1.13, which every Talos of these tests takes.
	contract string
	// rollout is the YAML of spec.rollout, workers what the worker pool adds, and patch a
	// config document of the worker pool.
	rollout, workers, patch string
	// extra is appended to the TalosCluster's spec.
	extra string
	// acknowledged is spec.versions.acknowledged.
	acknowledged []string
	// controlPlanes is the YAML of the control-plane pool's config.
	controlPlanes string
}

func valid() repository { return repository{talos: "v1.14.2", kubernetes: "1.37.1"} }

func indent(text, by string) string {
	if text == "" {
		return ""
	}

	return by + strings.ReplaceAll(strings.TrimRight(text, "\n"), "\n", "\n"+by) + "\n"
}

func (r repository) write(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()

	cluster := `apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosCluster
metadata:
  name: my-cluster
  namespace: talos-operator
spec:
  clusterName: my-cluster
  controlPlaneEndpoint: https://cluster.example.com:6443
  versions:
    talos: ` + r.talos + `
    kubernetes: ` + r.kubernetes + `
    acknowledged: [` + strings.Join(r.acknowledged, ", ") + `]
  configGeneration:
    versionContract: ` + cmp.Or(r.contract, "v1.13") + `
    installer:
      factoryURL: https://factory.example.com
      platform: metal
      schematicID: ` + schematic + "\n"
	if r.rollout != "" {
		cluster += "  rollout:\n" + indent(r.rollout, "    ")
	}

	cluster += indent(r.extra, "  ")

	controlPlanes := ""
	if r.controlPlanes != "" {
		controlPlanes = "  config:\n" + indent(r.controlPlanes, "    ")
	}

	pools := `apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosMachinePool
metadata:
  name: control-plane
  namespace: talos-operator
spec:
  clusterRef: {name: my-cluster}
  role: ControlPlane
` + controlPlanes + `---
apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosMachinePool
metadata:
  name: workers
  namespace: talos-operator
spec:
  clusterRef: {name: my-cluster}
  role: Worker
  config:
    - configRef: {name: labels}
` + indent(r.patch, "    ") + indent(r.workers, "  ")

	machines := `apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosMachine
metadata:
  name: node-a
  namespace: talos-operator
spec:
  poolRef: {name: control-plane}
  address: 10.0.0.11
  identity: {systemUUID: aaaaaaaa-bbbb-4ccc-8ddd-000000000001}
---
apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosMachine
metadata:
  name: node-b
  namespace: talos-operator
spec:
  poolRef: {name: workers}
  address: 10.0.0.12
  identity: {systemUUID: aaaaaaaa-bbbb-4ccc-8ddd-000000000002}
---
apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosMachineConfig
metadata:
  name: labels
  namespace: talos-operator
spec:
  documents: |
    apiVersion: v1alpha1
    kind: KubeNodeConfig
    labels:
      example.com/zone: a
`

	// What else a repository holds: other kinds, and YAML that is no object at all.
	others := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: unrelated}\ndata: {versions: nonsense}\n---\njust: values\n"

	for name, content := range map[string]string{
		"cluster.yaml": cluster, "pools.yaml": pools, "nested/machines.yml": machines, "other.yaml": others, "README.md": "not YAML: [",
	} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	return dir
}

func upstream() *catalog.Fake {
	return &catalog.Fake{
		Installers: map[string]bool{schematic + " v1.14.2": true, schematic + " v1.14.1": true, schematic + " v1.13.5": true},
		Latest:     map[string]string{"1.37": "1.37.1"},
		Tags:       map[string]bool{"v1.36.2": true, "v1.37.0": true, "v1.35.4": true},
	}
}

func run(t *testing.T, opts validate.Options) (problems, skipped []string) {
	t.Helper()

	findings, err := validate.Run(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}

	for _, f := range findings {
		if !f.Problem() {
			skipped = append(skipped, f.String())
		} else {
			problems = append(problems, f.String())
		}
	}

	return problems, skipped
}

func TestAValidRepositoryPasses(t *testing.T) {
	dir := valid().write(t)

	problems, skipped := run(t, validate.Options{Paths: []string{dir}, Source: upstream()})
	if len(problems) != 0 || len(skipped) != 0 {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}

	// Offline it passes too, and says what it did not ask.
	problems, skipped = run(t, validate.Options{Paths: []string{dir}})
	if len(problems) != 0 || len(skipped) != 1 || !strings.Contains(skipped[0], "offline") {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}

	// Files can be named one by one as well.
	problems, _ = run(t, validate.Options{
		Paths:  []string{filepath.Join(dir, "cluster.yaml"), filepath.Join(dir, "pools.yaml"), filepath.Join(dir, "nested")},
		Source: upstream(),
	})
	if len(problems) != 0 {
		t.Fatalf("problems %q", problems)
	}
}

func TestProblems(t *testing.T) {
	down := upstream()
	down.Err = errors.New("no route to host")

	with := func(mutate func(*repository)) repository {
		r := valid()
		mutate(&r)

		return r
	}

	tests := []struct {
		name   string
		repo   repository
		base   *repository
		source catalog.Source
		// want is part of the one problem that is expected.
		want string
	}{
		// What the pull request that prompted this check would have been: an installer that does
		// not exist.
		{"a Talos release Image Factory does not build", with(func(r *repository) { r.talos = "v1.14.9" }), nil, upstream(),
			"no installer of Talos v1.14.9"},
		{"a pool's own schematic that does not exist", with(func(r *repository) { r.workers = "installer: {schematicID: " + other + "}" }),
			nil, upstream(), "for schematic " + other},
		// The images a Kubernetes upgrade would pull, as the rendered configs name them.
		{"a Kubernetes release whose images do not exist", with(func(r *repository) { r.kubernetes = "1.37.9" }), nil, upstream(),
			"the image ghcr.io/siderolabs/kubelet:v1.37.9 does not exist"},
		// Not knowing is not passing.
		{"upstream cannot be asked", valid(), nil, down, "could not be checked: no route to host"},
		{"a Talos this operator does not support", with(func(r *repository) { r.talos = "v1.16.0" }), nil, upstream(),
			"newer than this operator"},
		{"a Talos that does not run the Kubernetes named", with(func(r *repository) { r.kubernetes = "1.38.0" }), nil, upstream(),
			"does not run Kubernetes 1.38.0"},
		// The step from what the base asks for.
		{"a Talos downgrade", with(func(r *repository) { r.talos = "v1.14.1" }), new(valid()), upstream(), "downgrades are not supported"},
		{"a Kubernetes downgrade", with(func(r *repository) { r.kubernetes = "1.37.0" }), new(valid()), upstream(), "not downgraded"},
		{"a contract newer than the Talos asked for", with(func(r *repository) {
			r.talos, r.kubernetes, r.contract = "v1.13.5", "1.36.2", "v1.14"
		}), nil, upstream(), "versionContract: the version contract v1.14 is newer than Talos v1.13.5"},
		{"a contract no Talos has", with(func(r *repository) { r.contract = "v1.99" }), nil, upstream(), "the version contract v1.99 is newer"},
		// What the API server takes as a string.
		{"a schedule that is none", with(func(r *repository) { r.rollout = "maintenanceWindows:\n  - {schedule: \"61 2 * * *\", duration: 1h}" }),
			nil, upstream(), "maintenanceWindows[0]"},
		{"a time zone that is none", with(func(r *repository) {
			r.rollout = "maintenanceWindows:\n  - {schedule: \"0 2 * * *\", duration: 1h, timeZone: Europe/Atlantis}"
		}), nil, upstream(), "Europe/Atlantis"},
		{"a gate that does not compile", with(func(r *repository) {
			r.rollout = "gates:\n  - name: storage\n    object: {apiVersion: v1, kind: ConfigMap, name: storage}\n" +
				"    expression: object.data.health =="
		}), nil, upstream(), "gate storage: the expression does not compile"},
		{"a backup whose time is none", with(func(r *repository) {
			r.extra = "backup:\n  requiredBefore: [TalosUpgrade]\n  maxAge: 6h\n" +
				"  object: {apiVersion: v1, kind: ConfigMap, name: etcd-offsite}\n  takenAt: object.data.takenAt != ''"
		}), nil, upstream(), "backup: takenAt: the expression is a bool"},
		{"a backup encrypted to a key with a typo", with(func(r *repository) {
			r.extra = "backup:\n  etcd:\n    recipients: [age1pq1qqqq]\n" +
				"    s3: {endpoint: \"https://s3.example.com\", bucket: etcd, credentialsSecret: bucket}"
		}), nil, upstream(), "backup: etcd: recipients[0] is not a post-quantum public key"},
		// A config document Talos does not take.
		{"a config that does not render", with(func(r *repository) {
			r.patch = "- inline: |\n    apiVersion: v1alpha1\n    kind: NoSuchConfig\n    name: x"
		}), nil, upstream(), "TalosMachine talos-operator/node-b: its config does not render"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := validate.Options{Paths: []string{tt.repo.write(t)}, Source: tt.source}
			if tt.base != nil {
				opts.Base = []string{tt.base.write(t)}
			}

			problems, _ := run(t, opts)
			if len(problems) == 0 || !strings.Contains(strings.Join(problems, "\n"), tt.want) {
				t.Fatalf("got %q, want a problem about %q", problems, tt.want)
			}

			for _, p := range problems {
				if !strings.HasPrefix(p, "TalosCluster talos-operator/my-cluster: ") && !strings.HasPrefix(p, "TalosMachine ") {
					t.Fatalf("a problem must say what it is about: %q", p)
				}
			}
		})
	}
}

// A bump is checked against where the base left the cluster: an upgrade passes, in whichever
// order Talos and Kubernetes have to go.
func TestTheStepFromTheBase(t *testing.T) {
	base := repository{talos: "v1.13.5", kubernetes: "1.36.2"}
	next := valid()

	next.acknowledged = []string{
		"talos-1.14/flexvolume", "talos-1.14/nts", "talos-1.14/tls-1.3", "talos-1.14/dhcp-search-domains", "talos-1.14/etcd-metrics-port",
	}

	problems, _ := run(t, validate.Options{Paths: []string{next.write(t)}, Base: []string{base.write(t)}, Source: upstream()})
	if len(problems) != 0 {
		t.Fatalf("an upgrade of both, Talos first, must pass: %q", problems)
	}

	// A base that names no versions yet says nothing about the step.
	empty := t.TempDir()
	bare := "apiVersion: talos.jarensaa.github.io/v1alpha1\nkind: TalosCluster\n" +
		"metadata: {name: my-cluster, namespace: talos-operator}\nspec: {}\n"
	if err := os.WriteFile(filepath.Join(empty, "cluster.yaml"), []byte(bare), 0o600); err != nil {
		t.Fatal(err)
	}

	problems, _ = run(t, validate.Options{Paths: []string{next.write(t)}, Base: []string{empty}, Source: upstream()})
	if len(problems) != 0 {
		t.Fatalf("problems %q", problems)
	}

	// And a cluster that names none itself, as before adoption, has nothing to check about them.
	problems, skipped := run(t, validate.Options{Paths: []string{empty}, Source: upstream()})
	if len(problems) != 0 || len(skipped) != 1 || !strings.Contains(skipped[0], "names no versions yet") {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}
}

// What the release on the way asks for is checked against the base: that is what the nodes run when
// the upgrade starts.
func TestWhatTheReleasesAskFor(t *testing.T) {
	const (
		ipvs = "- inline: |\n    apiVersion: v1alpha1\n    kind: KubeProxyConfig\n    mode: ipvs\n"
		// A reservation that says nothing of memory is what a human is asked about.
		reserved = "- inline: |\n    apiVersion: v1alpha1\n    kind: KubeletConfig\n    config:\n      systemReserved: {cpu: 100m}\n"
		module   = "- inline: |\n    apiVersion: v1alpha1\n    kind: KernelModuleConfig\n    name: ip_vs\n"
		secret   = "- secretKeyRef: {name: registry-credentials, key: config.yaml}\n"
	)

	source := upstream()
	source.Installers[schematic+" v1.15.0"] = true

	at := func(talos, contract, config string, acknowledged ...string) repository {
		repo := valid()
		repo.talos, repo.contract, repo.acknowledged = talos, contract, acknowledged

		repo.controlPlanes = config

		return repo
	}

	check := func(base, next repository) (problems, skipped []string) {
		return run(t, validate.Options{Paths: []string{next.write(t)}, Base: []string{base.write(t)}, Source: source})
	}

	all := []string{"talos-1.15/system-reserved"}

	// Nothing is wrong, and nobody said they looked.
	problems, skipped := check(at("v1.14.2", "v1.14", reserved), at("v1.15.0", "v1.14", reserved))
	if len(problems) != 1 || !strings.Contains(problems[0], "spec.versions.acknowledged lists "+all[0]) {
		t.Fatalf("problems %q", problems)
	}

	// What is only good to know is said, and is no problem.
	if !slices.ContainsFunc(skipped, func(s string) bool { return strings.Contains(s, "talos-1.15/image-gc") }) {
		t.Fatalf("skipped %q", skipped)
	}

	// What only a node knows is left to the operator, and that is said.
	last := skipped[len(skipped)-1]
	for _, said := range []string{"talos-1.15/etc-kubernetes", "talos-1.15/ipvs", "talos-1.15/ipvs-in-use", "status.readiness"} {
		if !strings.Contains(last, said) {
			t.Fatalf("%s is not said: %q", said, skipped)
		}
	}

	if problems, _ = check(at("v1.14.2", "v1.14", reserved), at("v1.15.0", "v1.14", reserved, all...)); len(problems) != 0 {
		t.Fatalf("acknowledged: %q", problems)
	}

	// A repair does not come with the upgrade it is for: the nodes do not run it yet.
	problems, _ = check(at("v1.14.2", "v1.14", ipvs), at("v1.15.0", "v1.14", ipvs+module, all...))
	if len(problems) != 1 || !strings.Contains(problems[0], "talos-1.15/ipvs-kube-proxy") ||
		!strings.Contains(problems[0], "a change of its own") {
		t.Fatalf("problems %q", problems)
	}

	if problems, _ = check(at("v1.14.2", "v1.14", ipvs+module), at("v1.15.0", "v1.14", ipvs+module, all...)); len(problems) != 0 {
		t.Fatalf("repaired before: %q", problems)
	}

	// With a part of the config in a Secret nothing is certain, and nothing is claimed.
	problems, skipped = check(at("v1.14.2", "v1.14", ipvs+secret), at("v1.15.0", "v1.14", ipvs+secret, all...))
	if len(problems) != 0 || !strings.Contains(strings.Join(skipped, "\n"), "talos-1.15/ipvs-kube-proxy") {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}
}

func TestWhatIsNotCheckedIsSaid(t *testing.T) {
	repo := valid()
	repo.patch = "- secretKeyRef: {name: registry-credentials, key: config.yaml}"

	problems, skipped := run(t, validate.Options{Paths: []string{repo.write(t)}, Source: upstream()})
	if len(problems) != 0 || len(skipped) != 1 || !strings.Contains(skipped[0], "TalosMachine talos-operator/node-b") ||
		!strings.Contains(skipped[0], "1 of its config sources come from a Secret") {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}

	// What is not in the Secret is checked all the same.
	repo.patch += "\n- inline: |\n    apiVersion: v1alpha1\n    kind: NoSuchConfig\n    name: x"

	problems, skipped = run(t, validate.Options{Paths: []string{repo.write(t)}, Source: upstream()})
	if len(problems) != 1 || !strings.Contains(problems[0], "TalosMachine talos-operator/node-b: its config does not render") ||
		!strings.Contains(problems[0], "rendered without its 1 config source(s) from a Secret") || len(skipped) != 1 {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}
}

// A repository may hold the cluster and none of its machines: the operator wrote those when it
// adopted the cluster. The images a Kubernetes version brings are looked for all the same, as a
// control plane rendered from the cluster alone names them.
func TestAClusterWithoutItsMachinesNamesItsImages(t *testing.T) {
	alone := func(r repository) string {
		dir := r.write(t)

		for _, name := range []string{"pools.yaml", "nested"} {
			if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
				t.Fatal(err)
			}
		}

		return dir
	}

	problems, skipped := run(t, validate.Options{Paths: []string{alone(valid())}, Source: upstream()})
	if len(problems) != 0 || len(skipped) != 0 {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}

	unpublished := valid()
	unpublished.kubernetes = "1.37.9"

	problems, _ = run(t, validate.Options{Paths: []string{alone(unpublished)}, Source: upstream()})
	if len(problems) != 5 || !strings.Contains(strings.Join(problems, "\n"), "the image ghcr.io/siderolabs/kubelet:v1.37.9 does not exist") {
		t.Fatalf("problems %q", problems)
	}

	// With part of the cluster's own config in a Secret, a control plane is rendered without it, which
	// is said, and the images are looked for all the same.
	secret := unpublished
	secret.extra = "config:\n  - secretKeyRef: {name: registry-credentials, key: config.yaml}"

	problems, skipped = run(t, validate.Options{Paths: []string{alone(secret)}, Source: upstream()})
	if len(problems) != 5 || len(skipped) != 1 || !strings.Contains(skipped[0], "1 of the cluster's own config sources come from a Secret") {
		t.Fatalf("problems %q, skipped %q", problems, skipped)
	}
}

// What a repository builds to is checked like files, and against what it built to before a change.
func TestWhatIsBuiltIsCheckedLikeFiles(t *testing.T) {
	dir := valid().write(t)

	built := func(from, to string) []manifests.Document {
		var out []manifests.Document

		if err := filepath.WalkDir(dir, func(file string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || filepath.Ext(file) != ".yaml" {
				return err
			}

			raw, err := os.ReadFile(file)
			out = append(out, manifests.Document{From: file, Content: []byte(strings.Replace(string(raw), from, to, 1))})

			return err
		}); err != nil {
			t.Fatal(err)
		}

		return out
	}

	opts := validate.Options{BaseBuilt: built("", ""), Source: upstream()}

	opts.Built = built("kubernetes: 1.37.1", "kubernetes: 1.37.0")
	if problems, _ := run(t, opts); len(problems) != 1 || !strings.Contains(problems[0], "not downgraded") {
		t.Fatalf("problems %q", problems)
	}

	opts.Built = built("talos: v1.14.2", "talos: v1.14.9")
	if problems, _ := run(t, opts); len(problems) != 1 || !strings.Contains(problems[0], "no installer of Talos v1.14.9") {
		t.Fatalf("problems %q", problems)
	}

	opts.Built = opts.BaseBuilt
	if problems, _ := run(t, opts); len(problems) != 0 {
		t.Fatalf("problems %q", problems)
	}

	if _, err := validate.Run(context.Background(), validate.Options{Source: upstream()}); err == nil {
		t.Fatal("nothing to check is an error")
	}
}

func TestWhatCannotBeReadIsAnError(t *testing.T) {
	ctx := context.Background()

	// A field the API does not have is a typo, and the API server would drop it without a word.
	typo := valid()
	typo.extra = "pasued: true"

	if _, err := validate.Run(ctx, validate.Options{Paths: []string{typo.write(t)}}); err == nil || !strings.Contains(err.Error(), "pasued") {
		t.Fatalf("got %v", err)
	}

	if _, err := validate.Run(ctx, validate.Options{Paths: []string{filepath.Join(t.TempDir(), "missing")}}); err == nil {
		t.Fatal("a path that does not exist must be an error")
	}

	// Files without a TalosCluster are not a cluster that passes.
	none := t.TempDir()
	unrelated := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x}\n")
	if err := os.WriteFile(filepath.Join(none, "other.yaml"), unrelated, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := validate.Run(ctx, validate.Options{Paths: []string{none}}); err == nil || !strings.Contains(err.Error(), "no TalosCluster") {
		t.Fatalf("got %v", err)
	}

	gone := []string{filepath.Join(none, "gone")}
	if _, err := validate.Run(ctx, validate.Options{Paths: []string{valid().write(t)}, Base: gone}); err == nil {
		t.Fatal("a base that does not exist must be an error")
	}
}

// The clock only matters to a window's schedule, which is checked the same at any time.
func TestTheClockDoesNotDecide(t *testing.T) {
	repo := valid()
	repo.rollout = "maintenanceWindows:\n  - {schedule: \"0 2 * * 6\", duration: 3h, timeZone: Europe/Oslo}"
	dir := repo.write(t)

	for _, now := range []time.Time{time.Date(2026, 3, 7, 2, 30, 0, 0, time.UTC), time.Date(2026, 3, 4, 12, 0, 0, 0, time.UTC)} {
		problems, _ := run(t, validate.Options{Paths: []string{dir}, Source: upstream(), Now: func() time.Time { return now }})
		if len(problems) != 0 {
			t.Fatalf("at %s: %q", now, problems)
		}
	}
}
