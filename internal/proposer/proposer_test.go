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

package proposer

import (
	"context"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/catalog"
	"github.com/jarensaa/talos-operator/internal/githost/githosttest"
	"github.com/jarensaa/talos-operator/internal/manifests"
	"github.com/jarensaa/talos-operator/internal/releases"
)

const (
	schematic = "376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba"
	namespace = "talos-operator"
	name      = "my-cluster"
	file      = "clusters/home/cluster.yaml"
	// secretNode is a name that belongs in no pull request.
	secretNode = "node-with-a-name"
)

const written = `# The cluster at home.
apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosCluster
metadata:
  name: my-cluster
  namespace: talos-operator
spec:
  clusterName: my-cluster
  controlPlaneEndpoint: https://cluster.example.com:6443
  versions:
    talos: v1.14.2  # the system
    kubernetes: 1.37.1
  configGeneration:
    versionContract: v1.14
    installer:
      factoryURL: https://factory.example.com
      platform: metal
      schematicID: ` + schematic + `
      secureBoot: false
`

// unwrittenCluster is the same as somebody writes it who leaves the rest to adoption.
const unwrittenCluster = `apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosCluster
metadata:
  name: my-cluster
  namespace: talos-operator
spec:
  clusterName: my-cluster
  controlPlaneEndpoint: https://cluster.example.com:6443
`

// world is a cluster with Flux, a repository, and a proposer between them.
type world struct {
	t      *testing.T
	client client.Client
	host   *githosttest.Server
	source *catalog.Fake
	r      *Reconciler
	now    time.Time
}

func fluxObject(kind, group, of string, spec map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: group, Version: "v1", Kind: kind})
	obj.SetName(of)
	obj.SetNamespace("flux-system")
	obj.SetGeneration(1)

	return obj
}

func newWorld(t *testing.T, content string) *world {
	t.Helper()

	host, err := githosttest.New(t.TempDir(), map[string]string{
		file: content, "clusters/away/cluster.yaml": "kind: Other\napiVersion: example.com/v1\nmetadata: {name: other}\n",
		".github/workflows/check.yml": "on: push\n",
	})
	if err != nil {
		t.Fatal(err)
	}

	server := httptest.NewTLSServer(host)
	t.Cleanup(server.Close)

	scheme := runtime.NewScheme()
	if err := talosv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	w := &world{t: t, host: host, now: time.Now().Truncate(time.Second)}

	host.Now = func() time.Time { return w.now }

	cluster := &talosv1alpha1.TalosCluster{}
	if err := yaml.UnmarshalStrict([]byte(written), cluster); err != nil {
		t.Fatal(err)
	}

	cluster.Generation = 1
	cluster.Spec.Management = talosv1alpha1.Management{Config: talosv1alpha1.ConfigManagementManage, Upgrades: talosv1alpha1.CapabilityEnabled}

	pool := &talosv1alpha1.TalosMachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: "control-planes", Namespace: namespace},
		Spec: talosv1alpha1.TalosMachinePoolSpec{
			ClusterRef: corev1.LocalObjectReference{Name: name}, Role: talosv1alpha1.MachineRoleControlPlane,
		},
	}
	machine := &talosv1alpha1.TalosMachine{
		ObjectMeta: metav1.ObjectMeta{Name: secretNode, Namespace: namespace},
		Spec:       talosv1alpha1.TalosMachineSpec{PoolRef: corev1.LocalObjectReference{Name: "control-planes"}, Address: "10.0.0.11"},
	}

	proposer := &talosv1alpha1.TalosProposer{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Generation: 1},
		Spec: talosv1alpha1.TalosProposerSpec{
			ClusterRef: talosv1alpha1.LocalReference{Name: name},
			Flux:       talosv1alpha1.ProposerFlux{KustomizationRef: talosv1alpha1.NamespacedReference{Name: "home", Namespace: "flux-system"}},
			GitHub: talosv1alpha1.ProposerGitHub{
				APIURL: server.URL + "/api", App: talosv1alpha1.GitHubApp{AppID: githosttest.AppID, InstallationID: githosttest.InstallationID},
			},
			Propose: talosv1alpha1.Propose{
				Talos:      talosv1alpha1.ProposeVersions{UpTo: talosv1alpha1.ProposeMinor},
				Kubernetes: talosv1alpha1.ProposeVersions{UpTo: talosv1alpha1.ProposeMinor},
			},
		},
	}

	kustomization := fluxObject("Kustomization", "kustomize.toolkit.fluxcd.io", "home", map[string]any{
		"path": "./clusters/home", "sourceRef": map[string]any{"kind": "GitRepository", "name": "infrastructure"},
	})
	repository := fluxObject("GitRepository", "source.toolkit.fluxcd.io", "infrastructure", map[string]any{
		"url": server.URL + "/" + githosttest.Owner + "/" + githosttest.Name + ".git", "ref": map[string]any{"branch": githosttest.Main},
	})

	w.client = fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&talosv1alpha1.TalosProposer{}, &talosv1alpha1.TalosCluster{}).
		WithObjects(cluster, pool, machine, proposer, kustomization, repository).Build()

	w.source = &catalog.Fake{
		Talos: []string{"v1.14.2"}, Installers: map[string]bool{}, Latest: map[string]string{"1.37": "1.37.1"}, Tags: map[string]bool{},
	}
	w.release("v1.14.2")

	w.r = &Reconciler{
		Client: w.client, APIReader: w.client, Source: w.source, HTTP: server.Client(),
		Key: func() ([]byte, error) { return host.Key, nil }, Now: func() time.Time { return w.now },
	}

	w.atRest(nil)
	w.flux()

	return w
}

// release makes Talos releases exist.
func (w *world) release(tags ...string) {
	for _, tag := range tags {
		if !slices.Contains(w.source.Talos, tag) {
			w.source.Talos = append(w.source.Talos, tag)
		}

		w.source.Installers[schematic+" "+tag] = true
	}
}

func (w *world) cluster(change func(tc *talosv1alpha1.TalosCluster)) {
	w.t.Helper()

	tc := &talosv1alpha1.TalosCluster{}
	key := client.ObjectKey{Namespace: namespace, Name: name}

	if err := w.client.Get(context.Background(), key, tc); err != nil {
		w.t.Fatal(err)
	}

	status := tc.DeepCopy()
	change(status)

	spec := status.DeepCopy()
	if err := w.client.Update(context.Background(), spec); err != nil {
		w.t.Fatal(err)
	}

	spec.Status = status.Status
	if err := w.client.Status().Update(context.Background(), spec); err != nil {
		w.t.Fatal(err)
	}
}

// atRest has the cluster run what its spec says, and the operator say so.
func (w *world) atRest(readiness *talosv1alpha1.Readiness) {
	w.t.Helper()

	w.cluster(func(tc *talosv1alpha1.TalosCluster) {
		now := metav1.NewTime(w.now)
		tc.Status.ObservedGeneration = tc.Generation
		tc.Status.Adoption = &talosv1alpha1.AdoptionStatus{AdoptedAt: &now}
		tc.Status.Operation = nil
		tc.Status.Readiness = readiness
		tc.Status.Conditions = nil
		tc.Status.Versions = nil

		if tc.Spec.Versions != nil {
			tc.Status.Versions = &talosv1alpha1.VersionsStatus{Talos: tc.Spec.Versions.Talos, Kubernetes: tc.Spec.Versions.Kubernetes}
		}

		for _, c := range []string{
			talosv1alpha1.ConditionHealthy, talosv1alpha1.ConditionVersionsReachable, talosv1alpha1.ConditionTalosUpToDate,
			talosv1alpha1.ConditionKubernetesUpToDate, talosv1alpha1.ConditionConfigInSync, talosv1alpha1.ConditionInstallerBootable,
		} {
			tc.Status.Conditions = append(tc.Status.Conditions, metav1.Condition{
				Type: c, Status: metav1.ConditionTrue, Reason: "Succeeded", LastTransitionTime: now, ObservedGeneration: tc.Generation,
			})
		}
	})
}

// flux applies what the repository has, as Flux would.
func (w *world) flux() {
	w.t.Helper()

	content, err := w.host.Read(githosttest.Main, file)
	if err != nil {
		w.t.Fatal(err)
	}

	applied := &talosv1alpha1.TalosCluster{}
	if err := yaml.UnmarshalStrict([]byte(content), applied); err != nil {
		w.t.Fatal(err)
	}

	w.cluster(func(tc *talosv1alpha1.TalosCluster) {
		if applied.Spec.Versions != nil {
			tc.Spec.Versions = applied.Spec.Versions
		}

		if applied.Spec.ConfigGeneration != nil {
			tc.Spec.ConfigGeneration = applied.Spec.ConfigGeneration
		}

		tc.Spec.Config = applied.Spec.Config
	})

	commit, err := w.host.Commit(githosttest.Main)
	if err != nil {
		w.t.Fatal(err)
	}

	w.kustomization(func(status map[string]any) {
		status["lastAppliedRevision"] = githosttest.Main + "@sha1:" + commit
		status["observedGeneration"] = int64(1)
		status["conditions"] = []any{map[string]any{"type": "Ready", "status": "True"}}
	})
}

func (w *world) kustomization(change func(status map[string]any)) {
	w.t.Helper()

	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: "kustomize.toolkit.fluxcd.io", Version: "v1", Kind: "Kustomization"})

	if err := w.client.Get(context.Background(), client.ObjectKey{Namespace: "flux-system", Name: "home"}, obj); err != nil {
		w.t.Fatal(err)
	}

	status, _ := obj.Object["status"].(map[string]any)
	if status == nil {
		status = map[string]any{}
	}

	change(status)
	obj.Object["status"] = status

	if err := w.client.Update(context.Background(), obj); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) proposer(change func(tp *talosv1alpha1.TalosProposer)) *talosv1alpha1.TalosProposer {
	w.t.Helper()

	tp := &talosv1alpha1.TalosProposer{}
	if err := w.client.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, tp); err != nil {
		w.t.Fatal(err)
	}

	if change != nil {
		change(tp)

		if err := w.client.Update(context.Background(), tp); err != nil {
			w.t.Fatal(err)
		}
	}

	return tp
}

// pass runs one pass, and a second one that must not change anything any more.
func (w *world) pass() *talosv1alpha1.TalosProposer {
	w.t.Helper()

	req := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: namespace, Name: name}}

	for i := range 2 {
		if i > 0 {
			w.host.Writes()
		}

		if _, err := w.r.Reconcile(context.Background(), req); err != nil {
			w.t.Fatal(err)
		}

		if writes := w.host.Writes(); i > 0 && len(writes) > 0 {
			w.t.Fatalf("a second pass wrote again: %v", writes)
		}
	}

	return w.proposer(nil)
}

// one is the pull request that is open, the only one.
func (w *world) one(title string) githosttest.Pull {
	w.t.Helper()

	open := w.host.OpenPulls()
	if len(open) != 1 || open[0].Title != title {
		tp := w.proposer(nil)
		w.t.Fatalf("expected %q to be open, not %+v\nstatus: %+v", title, open, tp.Status)
	}

	return open[0]
}

func (w *world) none(waiting string) {
	w.t.Helper()

	tp := w.proposer(nil)
	if open := w.host.OpenPulls(); len(open) != 0 {
		w.t.Fatalf("nothing should be open: %+v", open)
	}

	said := message(tp, talosv1alpha1.ConditionReady)
	if !strings.Contains(said, waiting) {
		w.t.Fatalf("Ready says %q, not %q", said, waiting)
	}
}

func message(tp *talosv1alpha1.TalosProposer, condition string) string {
	for _, c := range tp.Status.Conditions {
		if c.Type == condition {
			return string(c.Status) + " " + c.Reason + ": " + c.Message
		}
	}

	return "there is no condition " + condition
}

func (w *world) merge(pr githosttest.Pull) {
	w.t.Helper()

	if err := w.host.Merge(pr.Number); err != nil {
		w.t.Fatal(err)
	}

	w.flux()
}

func (w *world) has(branch, content string) {
	w.t.Helper()

	got, err := w.host.Read(branch, file)
	if err != nil {
		w.t.Fatal(err)
	}

	if got != content {
		w.t.Fatalf("the file on %s is:\n%s", branch, got)
	}

	changed, err := w.host.Changed(branch)
	if err != nil || !slices.Equal(changed, []string{file}) {
		w.t.Fatalf("%s changes %v (%v)", branch, changed, err)
	}
}

func item(id string) talosv1alpha1.ReadinessItem {
	return talosv1alpha1.ReadinessItem{ID: id, Message: "found on " + secretNode + " at 10.0.0.11"}
}

// TestFromTheRecordToTheContract takes a cluster through a year: what adoption filled in, a patch,
// a change a release asks for first, the release, Kubernetes, and what follows.
func TestFromTheRecordToTheContract(t *testing.T) {
	w := newWorld(t, unwrittenCluster)
	w.release("v1.14.9", "v1.15.0")
	w.source.Latest["1.38"] = "1.38.0"

	w.pass()
	record := w.one("Record the versions the cluster was adopted with")

	if !slices.Equal(record.Labels, []string{labelRecord}) {
		t.Errorf("labels %v", record.Labels)
	}

	w.merge(record)

	recorded, err := w.host.Read(githosttest.Main, file)
	if err != nil || !strings.HasPrefix(recorded, unwrittenCluster) || !strings.Contains(recorded, "schematicID: "+schematic) {
		t.Fatalf("the record is:\n%s", recorded)
	}

	w.atRest(nil)
	w.pass()

	patch := w.one("Upgrade Talos to v1.14.9")
	if !slices.Equal(patch.Labels, []string{labelPatch}) {
		t.Errorf("labels %v", patch.Labels)
	}

	w.has(patch.Branch, strings.Replace(recorded, "v1.14.2", "v1.14.9", 1))
	w.merge(patch)

	// Merged, but not rolled out: the condition is of an older generation, or an operation runs.
	w.cluster(func(tc *talosv1alpha1.TalosCluster) {
		tc.Status.Operation = &talosv1alpha1.Operation{Type: "TalosUpgrade"}
	})
	w.pass()
	w.none("an operation is in flight")

	// The next minor needs something first.
	w.atRest(&talosv1alpha1.Readiness{Talos: &talosv1alpha1.ReleaseReadiness{
		Minor: "v1.15", State: talosv1alpha1.ReadinessActionRequired,
		Findings:    []talosv1alpha1.ReadinessItem{item("talos-1.15/ipvs-kube-proxy")},
		Acknowledge: []talosv1alpha1.ReadinessItem{item("talos-1.15/api-access")},
	}})
	w.pass()

	first := w.one("Prepare for the next release: talos-1.15/ipvs-kube-proxy")
	w.merge(first)

	// Merged, and the operator has not looked again. It is not opened twice.
	w.pass()
	w.none("the operator has not found it done yet")

	w.atRest(&talosv1alpha1.Readiness{Talos: &talosv1alpha1.ReleaseReadiness{
		Minor: "v1.15", State: talosv1alpha1.ReadinessAcknowledge,
		Acknowledge: []talosv1alpha1.ReadinessItem{item("talos-1.15/api-access")},
		Notes:       []talosv1alpha1.ReadinessItem{item("talos-1.15/image-gc")},
	}})
	w.pass()

	minor := w.one("Upgrade Talos to v1.15.0")
	proposed, err := w.host.Read(minor.Branch, file)

	if err != nil || !strings.Contains(proposed, "talos: v1.15.0") || !strings.Contains(proposed, "# acknowledged:") ||
		!strings.Contains(proposed, "talos-1.15/api-access") || !strings.Contains(minor.Body, releases.Do("talos-1.15/api-access")) {
		t.Fatalf("the file is:\n%s\nand the pull request:\n%s", proposed, minor.Body)
	}

	// What is only good to know is said, and is nothing to uncomment.
	if strings.Contains(proposed, "image-gc") || !strings.Contains(minor.Body, releases.Do("talos-1.15/image-gc")) {
		t.Fatalf("the file is:\n%s\nand the pull request:\n%s", proposed, minor.Body)
	}

	w.merge(minor)

	// Every node runs it. The contract waits, and Kubernetes goes first.
	soon := metav1.NewTime(w.now.Add(24 * time.Hour))
	after := []talosv1alpha1.Migration{{ID: "talos-1.15/version-contract", Message: "found on " + secretNode, NotBefore: &soon}}
	w.atRest(&talosv1alpha1.Readiness{
		TalosMinor: "v1.15", Migrations: after,
		Kubernetes: &talosv1alpha1.ReleaseReadiness{Minor: "1.38", State: talosv1alpha1.ReadinessReady},
	})
	w.pass()
	w.merge(w.one("Upgrade Kubernetes to 1.38.0"))

	w.atRest(&talosv1alpha1.Readiness{TalosMinor: "v1.15", Migrations: after})

	if tp := w.pass(); tp.Status.Next == nil || !strings.HasPrefix(tp.Status.Next.WaitingFor, "not before ") {
		t.Fatalf("the contract does not wait: %+v", tp.Status.Next)
	}

	w.now = w.now.Add(25 * time.Hour)
	w.pass()

	contract := w.one("Raise the version contract after the upgrade")
	w.merge(contract)

	if got, err := w.host.Read(githosttest.Main, file); err != nil || !strings.Contains(got, "versionContract: v1.15") {
		t.Fatalf("the file is:\n%s", got)
	}

	w.atRest(&talosv1alpha1.Readiness{TalosMinor: "v1.15"})
	w.pass()
	w.none("there is nothing to propose")

	// Nothing of the cluster may be in what is published for good.
	messages, err := w.host.Messages()
	if err != nil {
		t.Fatal(err)
	}

	for _, pr := range w.host.Pulls() {
		messages += pr.Title + pr.Body + pr.Branch
	}

	for _, secret := range []string{secretNode, "10.0.0.11", "found on", "cluster.example.com"} {
		if strings.Contains(messages, secret) {
			t.Errorf("%q is in a pull request or a commit:\n%s", secret, messages)
		}
	}
}

// All there has to be in a file for a cluster to be adopted is its name.
func TestTheRecordOfAnEmptyCluster(t *testing.T) {
	head, _, _ := strings.Cut(unwrittenCluster, "spec:")

	for title, content := range map[string]string{
		"no spec": head, "an empty one": head + "spec: {}\n", "one with a comment": head + "spec:\n  # Filled in by adoption.\n  paused: false\n",
	} {
		t.Run(title, func(t *testing.T) {
			t.Parallel()

			w := newWorld(t, content)
			w.cluster(func(tc *talosv1alpha1.TalosCluster) {
				tc.Spec.Versions.Talos, tc.Spec.Versions.Channel = "v1.15.0-rc.0", talosv1alpha1.ChannelCandidate
			})
			w.release("v1.15.0-rc.0")
			w.pass()
			w.merge(w.one("Record the versions the cluster was adopted with"))

			got, err := w.host.Read(githosttest.Main, file)
			if err != nil || !strings.Contains(got, "channel: Candidate") || !strings.Contains(got, "versionContract: v1.14") {
				t.Fatalf("the file is:\n%s", got)
			}

			w.pass()
			w.none("there is nothing to propose")
		})
	}
}

// ready is a cluster that the next minor of Talos asks nothing of.
func ready() *talosv1alpha1.Readiness {
	return &talosv1alpha1.Readiness{Talos: &talosv1alpha1.ReleaseReadiness{Minor: "v1.15", State: talosv1alpha1.ReadinessReady}}
}

func TestAPatchTakesThePlaceOfAMinor(t *testing.T) {
	w := newWorld(t, written)
	w.release("v1.15.0")
	w.atRest(ready())
	w.pass()

	minor := w.one("Upgrade Talos to v1.15.0")

	w.release("v1.14.9")
	w.pass()

	patch := w.one("Upgrade Talos to v1.14.9")
	if closed := w.host.Pulls()[0]; closed.Number != minor.Number || !slices.Contains(closed.Labels, labelOvertaken) {
		t.Fatalf("the minor is %+v", closed)
	}

	w.merge(patch)
	w.atRest(ready())
	w.pass()

	// It comes back: the proposer closed it, and nobody said no.
	if again := w.one("Upgrade Talos to v1.15.0"); again.Number == minor.Number {
		t.Fatal("the old one is open again")
	}
}

// TestAPatchWaitsForNoTime has a wait set, which is for minors alone.
func TestAPatchWaitsForNoTime(t *testing.T) {
	w := newWorld(t, written)
	w.proposer(func(tp *talosv1alpha1.TalosProposer) {
		tp.Spec.Propose.Talos.MinimumAge = &metav1.Duration{Duration: 72 * time.Hour}
		tp.Spec.Propose.Kubernetes.MinimumAge = &metav1.Duration{Duration: 72 * time.Hour}
	})
	w.release("v1.14.9", "v1.15.0")
	w.atRest(ready())
	w.pass()

	w.merge(w.one("Upgrade Talos to v1.14.9"))
	w.source.Latest["1.37"] = "1.37.9"
	w.atRest(ready())
	w.pass()

	w.merge(w.one("Upgrade Kubernetes to 1.37.9"))
	w.atRest(ready())
	w.pass()
	w.none("not before ")
}

func TestClosingIsANo(t *testing.T) {
	w := newWorld(t, written)
	w.release("v1.14.8")
	w.pass()
	w.host.CloseUnmerged(w.one("Upgrade Talos to v1.14.8").Number)

	if tp := w.pass(); !slices.Equal(tp.Status.Declined, []string{"v1.14.8"}) {
		t.Fatalf("status %+v", tp.Status)
	}

	w.none("")

	// The next one says something else.
	w.release("v1.14.9")
	w.pass()
	w.one("Upgrade Talos to v1.14.9")
}

func TestABranchThatAHumanPushedToIsTheirs(t *testing.T) {
	w := newWorld(t, written)
	w.release("v1.14.8")
	w.pass()

	pr := w.one("Upgrade Talos to v1.14.8")
	if err := w.host.Push(pr.Branch, "Mine now", map[string]string{"notes.md": "mine\n"}); err != nil {
		t.Fatal(err)
	}

	w.release("v1.14.9")

	tp := w.pass()
	if w.one("Upgrade Talos to v1.14.8").Number != pr.Number || !tp.Status.Open[0].Theirs {
		t.Fatalf("status %+v", tp.Status)
	}
}

func TestWhatIsOpenFollowsTheBranch(t *testing.T) {
	w := newWorld(t, written)
	w.release("v1.14.9")
	w.pass()

	pr := w.one("Upgrade Talos to v1.14.9")
	other := strings.Replace(written, "# The cluster at home.", "# The cluster in the cellar.", 1)

	if err := w.host.Push(githosttest.Main, "Moved", map[string]string{file: other}); err != nil {
		t.Fatal(err)
	}

	w.pass()
	w.has(pr.Branch, strings.Replace(written, "v1.14.2", "v1.14.9", 1))
}

func TestWhatItWaitsFor(t *testing.T) {
	for title, tc := range map[string]struct {
		change  func(w *world)
		waiting string
	}{
		"a minor that is new": {func(w *world) {
			w.source.Talos = []string{"v1.14.2"}
			w.release("v1.15.0")
			w.atRest(ready())
			w.proposer(func(tp *talosv1alpha1.TalosProposer) {
				tp.Spec.Propose.Talos.MinimumAge = &metav1.Duration{Duration: 72 * time.Hour}
			})
		}, "not before "},
		"a branch that anybody may push to": {func(w *world) { w.host.Set(false, false, false) }, "BranchUnprotected"},
		"an App that may only read":         {func(w *world) { w.host.Set(true, true, false) }, "NotWritable"},
		"suspended": {func(w *world) {
			w.proposer(func(tp *talosv1alpha1.TalosProposer) { tp.Spec.Suspend = true })
		}, "Suspended"},
		"Flux is behind": {func(w *world) {
			if err := w.host.Push(githosttest.Main, "Something", map[string]string{"notes.md": "x\n"}); err != nil {
				w.t.Fatal(err)
			}
		}, "Flux has not applied the newest commit"},
		"Flux failed": {func(w *world) {
			w.kustomization(func(status map[string]any) { status["conditions"] = []any{} })
		}, "not Ready"},
		"somebody else changes the cluster": {func(w *world) {
			w.cluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.ControlPlaneEndpoint = "https://other.example.com:6443" })
		}, "spec.controlPlaneEndpoint of the TalosCluster my-cluster is not what the repository says"},
		"upgrades are off": {func(w *world) {
			w.cluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Management.Upgrades = "" })
		}, "management.upgrades is not Enabled"},
		"patches only": {func(w *world) {
			w.source.Talos = []string{"v1.14.2", "v1.15.0"}
			w.proposer(func(tp *talosv1alpha1.TalosProposer) { tp.Spec.Propose.Talos.UpTo = talosv1alpha1.ProposePatch })
		}, "nothing to propose"},
		"a minor nobody looked into": {func(w *world) {
			w.source.Talos = []string{"v1.14.2"}
			w.release("v1.15.0")
		}, "what v1.15 asks for is not known yet"},
		"a change only a human can make": {func(w *world) {
			w.source.Talos = []string{"v1.14.2"}
			w.release("v1.15.0")
			w.atRest(&talosv1alpha1.Readiness{Talos: &talosv1alpha1.ReleaseReadiness{
				Minor: "v1.15", State: talosv1alpha1.ReadinessActionRequired,
				Findings: []talosv1alpha1.ReadinessItem{item("talos-1.15/containerd-v4")},
			}})
		}, "by hand first"},
		"files that do not build": {func(w *world) {
			if err := w.host.Push(githosttest.Main, "Broken", map[string]string{
				"clusters/home/kustomization.yaml": "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources: [gone.yaml]\n",
			}); err != nil {
				w.t.Fatal(err)
			}
		}, "could not be built"},
	} {
		t.Run(title, func(t *testing.T) {
			t.Parallel()

			w := newWorld(t, written)
			w.release("v1.14.9")
			tc.change(w)
			w.pass()
			w.none(tc.waiting)
		})
	}
}

// TestWhatRunsDecides has the repository, and everything the operator looks after, one step ahead of
// what is lowest in the cluster: a node nobody upgrades. What the repository's versions allow is
// then not what the cluster can run.
func TestWhatRunsDecides(t *testing.T) {
	const ahead = "v1.15.0"

	minor := func(w *world) {
		w.source.Talos = []string{ahead}
		w.source.Latest["1.38"] = "1.38.0"
		w.release(ahead)
	}

	for title, tc := range map[string]struct {
		talos, kubernetes string
		running           *talosv1alpha1.VersionsStatus
		change            func(w *world)
		waiting           string // empty when the upgrade is proposed
		title             string
	}{
		"Kubernetes, on a Talos that runs it": {
			ahead, "1.37.1", &talosv1alpha1.VersionsStatus{Talos: ahead, Kubernetes: "1.37.1"}, minor, "", "Upgrade Kubernetes to 1.38.0",
		},
		"Kubernetes, with a node on an older Talos": {
			ahead, "1.37.1", &talosv1alpha1.VersionsStatus{Talos: "v1.14.2", Kubernetes: "1.37.1"}, minor,
			"a node of the cluster runs Talos v1.14.2: Talos v1.14.2 does not run Kubernetes 1.38.0", "",
		},
		"Kubernetes, with a node that was not read": {
			ahead, "1.37.1", &talosv1alpha1.VersionsStatus{Kubernetes: "1.37.1"}, minor, "were not all read", "",
		},
		"Talos, with a kubelet it does not run": {
			"v1.14.2", "1.37.1", &talosv1alpha1.VersionsStatus{Talos: "v1.14.2", Kubernetes: "1.32.0"},
			func(w *world) { w.release(ahead) }, "Talos v1.15.0 does not support Kubernetes 1.32.0, which the cluster runs", "",
		},
		"Talos, with nothing known of what runs": {
			"v1.14.2", "1.37.1", nil, func(w *world) { w.release("v1.14.9") }, "were not all read", "",
		},
	} {
		t.Run(title, func(t *testing.T) {
			t.Parallel()

			w := newWorld(t, strings.NewReplacer("v1.14.2", tc.talos, "1.37.1", tc.kubernetes).Replace(written))
			tc.change(w)

			readiness := ready()
			readiness.Kubernetes = &talosv1alpha1.ReleaseReadiness{Minor: "1.38", State: talosv1alpha1.ReadinessReady}
			w.atRest(readiness)
			w.cluster(func(c *talosv1alpha1.TalosCluster) { c.Status.Versions = tc.running })
			w.pass()

			if tc.waiting == "" {
				w.one(tc.title)

				return
			}

			w.none(tc.waiting)
		})
	}
}

func TestAChangeByHandIsCalledFor(t *testing.T) {
	w := newWorld(t, written)
	w.release("v1.15.0")
	w.atRest(&talosv1alpha1.Readiness{Talos: &talosv1alpha1.ReleaseReadiness{
		Minor: "v1.15", State: talosv1alpha1.ReadinessActionRequired,
		Findings: []talosv1alpha1.ReadinessItem{item("talos-1.15/containerd-v4")},
	}})

	if got := message(w.pass(), talosv1alpha1.ConditionActionRequired); !strings.HasPrefix(got, "True") {
		t.Fatal(got)
	}
}

// What would refuse an upgrade once it is merged holds back its pull request, and nothing else.
func TestAnUpgradeWaitsForWhatWouldRefuseIt(t *testing.T) {
	says := func(name string, status metav1.ConditionStatus) func(*talosv1alpha1.TalosCluster) {
		return func(tc *talosv1alpha1.TalosCluster) {
			meta.SetStatusCondition(&tc.Status.Conditions, metav1.Condition{
				Type: name, Status: status, Reason: "Said", Message: "found on " + secretNode, ObservedGeneration: tc.Generation,
			})
		}
	}
	needsBackup := func(tc *talosv1alpha1.TalosCluster) {
		tc.Spec.Backup = &talosv1alpha1.Backup{RequiredBefore: []talosv1alpha1.BackedUpOperation{"TalosUpgrade"}}
	}

	const (
		bootable = talosv1alpha1.ConditionInstallerBootable
		recent   = talosv1alpha1.ConditionBackupRecent
	)

	for _, release := range []string{"v1.14.9", "v1.15.0"} {
		t.Run(release, func(t *testing.T) {
			t.Parallel()

			w := newWorld(t, written)
			w.release(release)
			w.atRest(ready())

			w.cluster(says(bootable, metav1.ConditionFalse))

			tp := w.pass()
			w.none("would not boot the installer")

			if got := message(tp, talosv1alpha1.ConditionActionRequired); !strings.HasPrefix(got, "True") || strings.Contains(got, secretNode) {
				t.Fatal(got)
			}

			w.cluster(says(bootable, metav1.ConditionUnknown))
			w.pass()
			w.none("is not known")

			// A backup makes itself: nobody is called for it.
			w.cluster(says(bootable, metav1.ConditionTrue))
			w.cluster(needsBackup)
			w.pass()
			w.none("whether there is a recent backup of etcd is not known")

			w.cluster(says(recent, metav1.ConditionFalse))

			tp = w.pass()
			w.none("asks for a recent backup of etcd and there is none")

			if got := message(tp, talosv1alpha1.ConditionActionRequired); !strings.HasPrefix(got, "False") {
				t.Fatal(got)
			}

			w.cluster(says(recent, metav1.ConditionTrue))
			w.pass()

			open := w.one("Upgrade Talos to " + release)

			// It gets old while somebody reads the pull request, which stays.
			w.cluster(says(recent, metav1.ConditionFalse))
			w.pass()

			if again := w.one("Upgrade Talos to " + release); again.Number != open.Number {
				t.Fatal("the pull request was opened again")
			}
		})
	}

	t.Run("not what comes before the upgrade", func(t *testing.T) {
		t.Parallel()

		w := newWorld(t, written)
		w.release("v1.15.0")
		w.atRest(&talosv1alpha1.Readiness{Talos: &talosv1alpha1.ReleaseReadiness{
			Minor: "v1.15", State: talosv1alpha1.ReadinessActionRequired,
			Findings: []talosv1alpha1.ReadinessItem{item("talos-1.15/ipvs-kube-proxy")},
		}})
		w.cluster(says(bootable, metav1.ConditionFalse))
		w.pass()
		w.one("Prepare for the next release: talos-1.15/ipvs-kube-proxy")
	})
}

// A Git host that is down is no reason to do anything, and is asked again.
func TestAHostThatIsDown(t *testing.T) {
	w := newWorld(t, written)
	w.host.Set(true, false, true)

	_, err := w.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: namespace, Name: name}})
	got := message(w.proposer(nil), talosv1alpha1.ConditionReady)

	if err == nil || !strings.HasPrefix(got, "False Failed: ") {
		t.Fatalf("%v, %s", err, got)
	}
}

func TestTwoClustersWithOneNameHaveTheirOwnBranches(t *testing.T) {
	tp := &talosv1alpha1.TalosProposer{ObjectMeta: metav1.ObjectMeta{Namespace: namespace}}
	tp.Spec.ClusterRef.Name = name

	at := func(path string) string {
		return prefix(tp, &source{flux: &manifests.Flux{Kustomization: fluxObject("Kustomization", "g", "k", map[string]any{"path": path})}})
	}

	if at("./clusters/home") == at("./clusters/away") {
		t.Fatal("they share one")
	}
}
