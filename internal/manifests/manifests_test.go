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

package manifests_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jarensaa/talos-operator/internal/manifests"
)

const cluster = `# The cluster.
apiVersion: talos.jarensaa.github.io/v1alpha1
kind: TalosCluster
metadata:
  name: my-cluster
  namespace: talos-operator
spec:
  versions:
    talos: v1.14.1  # the system
    kubernetes: 1.37.0
  config:
  - inline: |
      kind: One

      # v1.14.1 is only said here
  configGeneration:
    versionContract: v1.14
`

func flux(t *testing.T, spec string) *manifests.Flux {
	t.Helper()

	obj, err := manifests.FluxKustomization([]byte("apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\n"+
		"metadata: {name: talos, namespace: flux-system}\nspec:\n"+spec), "")
	if err != nil {
		t.Fatal(err)
	}

	out := &manifests.Flux{Kustomization: obj}
	t.Cleanup(func() { _ = out.Close() })

	return out
}

func kustomization(lines string) []byte {
	return []byte("apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\n" + lines)
}

func overlay(name string) []byte {
	return []byte("apiVersion: talos.jarensaa.github.io/v1alpha1\nkind: TalosCluster\nmetadata: {name: " + name +
		", namespace: talos-operator}\nspec:\n  versions:\n    talos: v1.14.1\n")
}

// Where a version is changed is decided by what is built, for every layout of docs/scope.md §15.5.
func TestAVersionIsWrittenWhereItChangesTheResult(t *testing.T) {
	const ours = "  path: ./clusters/home\n"

	unversioned := strings.Replace(cluster, "    talos: v1.14.1  # the system\n", "", 1)

	tests := []struct {
		name string
		spec string
		tree manifests.Tree
		// file is where it is written, or refused part of why it is not.
		file, refused string
	}{
		{"a plain file in a plain directory", ours, manifests.Tree{"clusters/home/talos.yaml": []byte(cluster)}, "clusters/home/talos.yaml", ""},
		{"a base that an overlay adds to", ours, manifests.Tree{
			"base/cluster.yaml": []byte(cluster), "base/kustomization.yaml": kustomization("resources: [cluster.yaml]\n"),
			"clusters/home/kustomization.yaml": kustomization("resources: [../../base]\nnamespace: other\n"),
		}, "base/cluster.yaml", ""},
		{"an overlay that hides the base", ours, manifests.Tree{
			"base/cluster.yaml": []byte(cluster), "base/kustomization.yaml": kustomization("resources: [cluster.yaml]\n"),
			"clusters/home/kustomization.yaml": kustomization("resources: [../../base]\npatches: [{path: patch.yaml}]\n"),
			"clusters/home/patch.yaml":         overlay("my-cluster"),
		}, "clusters/home/patch.yaml", ""},
		{"a patch written into the kustomization.yaml", ours, manifests.Tree{
			"clusters/home/cluster.yaml": []byte(unversioned),
			"clusters/home/kustomization.yaml": kustomization("resources: [cluster.yaml]\npatches:\n- target: {kind: TalosCluster}\n  patch: |-\n" +
				"    - {op: add, path: /spec/versions/talos, value: v1.14.1}\n"),
		}, "clusters/home/kustomization.yaml", ""},
		{"a patch of the Flux Kustomization", ours + "  patches:\n  - target: {kind: TalosCluster}\n    patch: |-\n" +
			"      - {op: replace, path: /spec/versions/talos, value: v1.14.1}\n",
			manifests.Tree{"clusters/home/talos.yaml": []byte(cluster)}, "",
			"a patch or a substitution of Flux Kustomization flux-system/talos sets it"},
		{"a substitution", ours + "  postBuild: {substitute: {TALOS: v1.14.1}}\n",
			manifests.Tree{"clusters/home/talos.yaml": []byte(strings.Replace(cluster, "talos: v1.14.1", "talos: ${TALOS}", 1))}, "",
			"a patch or a substitution of Flux Kustomization flux-system/talos sets it"},
		{"the default of a substitution", ours + "  postBuild: {substitute: {OTHER: x}}\n",
			manifests.Tree{"clusters/home/talos.yaml": []byte(strings.Replace(cluster, "talos: v1.14.1", "talos: ${TALOS:=v1.14.1}", 1))},
			"clusters/home/talos.yaml", ""},
		{"a base of two clusters", ours, manifests.Tree{
			"base/cluster.yaml": []byte(cluster), "base/kustomization.yaml": kustomization("resources: [cluster.yaml]\n"),
			"clusters/home/kustomization.yaml": kustomization("resources: [../../base]\n"),
			"clusters/away/kustomization.yaml": kustomization("resources: [../../base]\nnameSuffix: -away\n"),
		}, "", "base/cluster.yaml:9, which is also part of clusters/away/kustomization.yaml"},
		{"a path of two Flux Kustomizations", ours, manifests.Tree{
			"clusters/home/talos.yaml": []byte(cluster),
			"flux/a.yaml": []byte("apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\n" +
				"metadata: {name: talos}\nspec: {path: clusters/home}\n"),
			"flux/b.yaml": []byte("apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\n" +
				"metadata: {name: talos-b}\nspec: {path: ./clusters/home/}\n"),
		}, "", "also part of Flux Kustomization talos-b in flux/b.yaml"},
		{"its own Flux Kustomization is no other", ours, manifests.Tree{
			"clusters/home/talos.yaml": []byte(cluster),
			"flux/a.yaml": []byte("apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\n" +
				"metadata: {name: talos}\nspec: {path: clusters/home}\n"),
		}, "clusters/home/talos.yaml", ""},
		{"an anchor used twice", ours, manifests.Tree{"clusters/home/talos.yaml": []byte(strings.NewReplacer(
			"  namespace: talos-operator\n", "  namespace: talos-operator\n  labels: {talos: &v v1.14.1}\n",
			"talos: v1.14.1  #", "talos: *v  #").Replace(cluster))}, "", "would change more than that"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()

			// Something of somebody else's with the same version, which is not to be touched.
			tt.tree["clusters/home/other.yaml"] = []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}\ndata: {tool: v1.14.1}\n")
			if file, ok := tt.tree["clusters/home/kustomization.yaml"]; ok {
				tt.tree["clusters/home/kustomization.yaml"] = []byte(strings.Replace(string(file), "resources: [", "resources: [other.yaml, ", 1))
			}

			repo, err := manifests.Open(ctx, tt.tree, flux(t, tt.spec))
			if err != nil {
				t.Fatal(err)
			}

			clusters := manifests.Clusters(repo.Objects)
			if len(clusters) != 1 {
				t.Fatalf("clusters %v", clusters)
			}

			after, at, err := repo.Change(ctx, clusters[0], "versions.talos", "v1.14.1", manifests.Set("v1.14.2", "versions", "talos"),
				manifests.Occurrences(repo.Tree, "v1.14.1", "v1.14.2"))

			if tt.refused != "" {
				var refused *manifests.Refusal
				if !errors.As(err, &refused) || !strings.Contains(refused.Why, tt.refused) {
					t.Fatalf("got %v, at %s", err, at)
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			if at.File != tt.file {
				t.Fatalf("written to %s", at)
			}

			for name, content := range tt.tree {
				want := string(content)
				if name == tt.file {
					// One line differs, and in nothing but the version.
					lines := strings.Split(want, "\n")
					lines[at.Line-1] = strings.Replace(lines[at.Line-1], "v1.14.1", "v1.14.2", 1)
					want = strings.Join(lines, "\n")
				}

				if got := string(after.Tree[name]); got != want {
					t.Errorf("%s is now:\n%s", name, got)
				}
			}
		})
	}
}

// What cannot be built the way Flux builds it is refused, and nothing is fetched for it.
func TestWhatIsNotBuilt(t *testing.T) {
	variable := []byte(strings.Replace(cluster, "talos: v1.14.1", "talos: ${TALOS}", 1))

	tests := []struct {
		name, spec string
		tree       manifests.Tree
		want       string
	}{
		{"a path that is not there", "  path: ./nowhere\n", manifests.Tree{"a.yaml": []byte(cluster)}, "which the repository does not have"},
		{"a path outside", "  path: ../../etc\n", manifests.Tree{"a.yaml": []byte(cluster)}, "./etc, which the repository does not have"},
		{"a remote base", "  path: .\n", manifests.Tree{
			"kustomization.yaml": kustomization("resources: ['https://example.com/base.yaml']\n")}, "example.com"},
		{"a file outside", "  path: ./a\n", manifests.Tree{
			"a/kustomization.yaml": kustomization("resources: [../../../../../../../etc/hostname]\n")}, "etc/hostname"},
		{"a name outside", "  path: .\n", manifests.Tree{"../a.yaml": []byte(cluster)}, "no name of a file in a repository"},
		{"a variable from a Secret", "  path: .\n  postBuild: {substituteFrom: [{kind: Secret, name: vars}]}\n",
			manifests.Tree{"a.yaml": variable}, "uses TALOS, which Flux Kustomization flux-system/talos takes from a ConfigMap or a Secret"},
		{"an encrypted resource", "  path: .\n", manifests.Tree{"a.yaml": append([]byte(cluster), "sops: {version: 3.9.0}\n"...)},
			"is encrypted"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := manifests.Open(context.Background(), tt.tree, flux(t, tt.spec))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v", err)
			}

			if strings.Contains(err.Error(), "talos-operator-build-") {
				t.Fatalf("the error names the directory of the build: %v", err)
			}
		})
	}

	// A variable that is set inline is known, whatever else there is.
	repo, err := manifests.Open(context.Background(), manifests.Tree{"a.yaml": variable, "skip.yaml": []byte("not: [yaml"),
		".sourceignore": []byte("skip.yaml\n")},
		flux(t, "  path: .\n  postBuild: {substitute: {TALOS: v1.14.1}, substituteFrom: [{kind: Secret, name: vars}]}\n"))
	if err != nil {
		t.Fatal(err)
	}

	docs, err := manifests.YAML(repo.Objects)
	if err != nil || len(docs) != 1 || !strings.Contains(string(docs[0].Content), "talos: v1.14.1") {
		t.Fatalf("%v: %s", err, docs)
	}
}

// Something new is written at the end of what it belongs to, and leaves every other line alone.
func TestSomethingNewIsWritten(t *testing.T) {
	layer := map[string]any{"inline": "kind: Two\n"}
	add := func(tree manifests.Tree) []manifests.Candidate {
		return manifests.Append(tree, "TalosCluster", layer, "config")
	}
	added := manifests.Add(layer, "config")
	installer := func(tree manifests.Tree) []manifests.Candidate {
		return manifests.Insert(tree, "TalosCluster", "metal", "configGeneration", "installer", "platform")
	}
	platform := manifests.Set("metal", "configGeneration", "installer", "platform")
	head := "apiVersion: talos.jarensaa.github.io/v1alpha1\nkind: TalosCluster\nmetadata: {name: my-cluster}\n"

	tests := []struct {
		name       string
		content    string
		intended   func(map[string]any) error
		candidates func(manifests.Tree) []manifests.Candidate
		// after is the line it follows, and lines what it is; want the whole file where that is shorter.
		after, lines, want string
	}{
		{"an item behind the last", cluster, added, add, "      # v1.14.1 is only said here\n", "  - inline: |\n      kind: Two\n", ""},
		{"an indented list", head + "spec:\n  config:\n    - inline: \"a: b\"\n\n  # last\n  paused: true\n", added, add,
			"    - inline: \"a: b\"\n", "    - inline: |\n        kind: Two\n", ""},
		{"a list that is not there", head + "spec:\n  paused: true\n", added, add, "  paused: true\n",
			"  config:\n  - inline: |\n      kind: Two\n", ""},
		{"a list that is empty", head + "spec:\n  config: []  # none\n  paused: true\n", added, add, "", "",
			head + "spec:\n  config:  # none\n    - inline: |\n        kind: Two\n  paused: true\n"},
		{"a field with what it is in", cluster, platform, installer, "    versionContract: v1.14\n",
			"    installer:\n      platform: metal\n", ""},
		{"an empty spec", head + "spec: {}\n", platform, installer, "", "",
			head + "spec:\n  configGeneration:\n    installer:\n      platform: metal\n"},
		{"without a line end at the end", strings.TrimSuffix(cluster, "\n"), platform, installer, "", "",
			cluster + "    installer:\n      platform: metal\n"},
		{"Windows line ends", strings.ReplaceAll(cluster, "\n", "\r\n"), platform, installer, "    versionContract: v1.14\r\n",
			"    installer:\r\n      platform: metal\r\n", ""},
		{"written inline", head + "spec: {paused: true}\n", platform, installer, "", "", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()

			repo, err := manifests.Open(ctx, manifests.Tree{"a.yaml": []byte("kind: Other\n---\n" + tt.content +
				"---\nkind: Last\n")}, manifests.Plain{})
			if tt.name == "without a line end at the end" {
				repo, err = manifests.Open(ctx, manifests.Tree{"a.yaml": []byte(tt.content)}, manifests.Plain{})
			}

			if err != nil {
				t.Fatal(err)
			}

			after, at, err := repo.Change(ctx, repo.Objects[0], "it", "", tt.intended, tt.candidates(repo.Tree))

			if tt.after == "" && tt.want == "" {
				if err == nil {
					t.Fatalf("written:\n%s", after.Tree["a.yaml"])
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			want := tt.want
			if want == "" {
				want = strings.Replace(tt.content, tt.after, tt.after+tt.lines, 1)
			}

			got := string(after.Tree["a.yaml"])
			if inner, ok := strings.CutPrefix(got, "kind: Other\n---\n"); ok {
				got = strings.TrimSuffix(inner, "---\nkind: Last\n")
			}

			if got != want {
				t.Fatalf("at %s, now:\n%s", at, got)
			}
		})
	}
}

// What a human has to look at is offered as a comment, so the file asks for nothing more, and
// taking the comment signs away lists it.
func TestAnOffer(t *testing.T) {
	ctx := context.Background()
	notes := []manifests.Note{{Item: "talos-1.15/ipvs", Why: "make sure of\n this"}, {Item: "talos-1.15/image-gc", Why: "and this"}}

	listed := strings.Replace(cluster, "    kubernetes: 1.37.0\n", "    acknowledged:\n      - talos-1.14/nts\n    kubernetes: 1.37.0\n", 1)

	for name, content := range map[string]string{"no list yet": cluster, "a list": listed} {
		before, err := manifests.Open(ctx, manifests.Tree{"a.yaml": []byte("a: b\n---\n" + content)}, manifests.Plain{})
		if err != nil {
			t.Fatal(err)
		}

		offered, ok := manifests.Offer(before.Tree["a.yaml"], 11, "acknowledged", "Uncomment.", notes)
		if !ok {
			t.Fatalf("%s: no place for it", name)
		}

		after, err := manifests.Open(ctx, manifests.Tree{"a.yaml": offered}, manifests.Plain{})
		if err != nil || !after.Same(before) {
			t.Fatalf("%s: the comment changes something: %v\n%s", name, err, offered)
		}

		text := strings.NewReplacer("# acknowledged:", "acknowledged:", "# - talos", "- talos").Replace(string(offered))

		signed, err := manifests.Open(ctx, manifests.Tree{"a.yaml": []byte(text)}, manifests.Plain{})
		if err != nil {
			t.Fatalf("%s: %v\n%s", name, err, text)
		}

		versions, _ := signed.Objects[0].Object["spec"].(map[string]any)["versions"].(map[string]any)
		list, _ := versions["acknowledged"].([]any)

		if !slices.Contains(list, any("talos-1.15/ipvs")) || !slices.Contains(list, any("talos-1.15/image-gc")) {
			t.Fatalf("%s: listed %v in\n%s", name, list, text)
		}
	}

	if _, ok := manifests.Offer([]byte(strings.Replace(cluster, "    kubernetes: 1.37.0\n", "", 1)), 2, "acknowledged", "", notes); ok {
		t.Fatal("a line that is no version has no place for it")
	}
}
