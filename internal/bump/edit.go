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

package bump

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/adopt"
	"github.com/jarensaa/talos-operator/internal/catalog"
	"github.com/jarensaa/talos-operator/internal/manifests"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/releases"
	"github.com/jarensaa/talos-operator/internal/validate"
)

// Writer makes changes to a repository's files, one kind for each thing that is ever written. A
// change is made where building the files shows that it does what is meant and nothing else
// (manifests.Repository.Change), and has to pass the validate check. It writes no file: what it
// returns is the repository as it would be.
type Writer struct {
	Source catalog.Source
	Now    func() time.Time
	// Applied returns what a cluster has once objects are applied to it, for the check to look at:
	// with the fields and the objects that are in no file, because adoption filled them in. Nil
	// means that there is nothing else.
	Applied func(objects []manifests.Object) ([]manifests.Object, error)

	// root is the directory the names of the files are from.
	root string
}

// Written is a change that was made, or why it was not.
type Written struct {
	Repository *manifests.Repository
	// File is where the change is, and Line where in it. With several, the first.
	File string
	Line int
	// Problems is why nothing was written.
	Problems []string
	// Acknowledge is what the change waits for: nothing is wrong with it.
	Acknowledge []validate.Finding
	// Notes is what the change makes different, and waits for nothing.
	Notes []validate.Finding
}

// Version writes the next Talos or Kubernetes version of a cluster.
func (w *Writer) Version(ctx context.Context, repo *manifests.Repository, cluster manifests.Object,
	step plan.VersionStep) (*Written, error) {
	key := "talos"
	if step.Kind == plan.StepKubernetes {
		key = "kubernetes"
	}

	return w.write(ctx, repo, func(repo *manifests.Repository) (*manifests.Repository, manifests.Candidate, error) {
		return repo.Change(ctx, cluster, "versions."+key, step.From, manifests.Set(step.To, "versions", key),
			manifests.Occurrences(repo.Tree, step.From, step.To))
	})
}

// Migration writes what follows an upgrade: a newer version contract, and the layers that go with
// it.
func (w *Writer) Migration(ctx context.Context, repo *manifests.Repository, cluster manifests.Object,
	item releases.Item) (*Written, error) {
	tc, err := typed(cluster)
	if err != nil {
		return nil, err
	}

	if !strings.HasSuffix(item.ID, "/version-contract") || tc.Spec.Versions == nil {
		return &Written{Problems: []string{"this operator does not write it"}}, nil
	}

	from := adopt.VersionContract(&tc.Spec)
	to := contractOf(tc.Spec.Versions.Talos)

	edits := []func(*manifests.Repository) (*manifests.Repository, manifests.Candidate, error){
		func(repo *manifests.Repository) (*manifests.Repository, manifests.Candidate, error) {
			return repo.Change(ctx, cluster, "configGeneration.versionContract", from,
				manifests.Set(to, "configGeneration", "versionContract"), manifests.Occurrences(repo.Tree, from, to))
		},
	}

	for _, layer := range item.Layers {
		if !says(repo, layer) {
			edits = append(edits, addLayer(ctx, cluster, layer))
		}
	}

	return w.write(ctx, repo, edits...)
}

// Repair adds the config documents that do what a check asks for before an upgrade.
func (w *Writer) Repair(ctx context.Context, repo *manifests.Repository, cluster manifests.Object, layer string) (*Written, error) {
	return w.write(ctx, repo, addLayer(ctx, cluster, layer))
}

// Field is a field of a TalosCluster's spec and its value.
type Field struct {
	Path  []string
	Value any
}

// Record writes fields that a cluster has and its files do not.
func (w *Writer) Record(ctx context.Context, repo *manifests.Repository, cluster manifests.Object, fields []Field) (*Written, error) {
	edits := make([]func(*manifests.Repository) (*manifests.Repository, manifests.Candidate, error), 0, len(fields))

	for _, f := range fields {
		edits = append(edits, func(repo *manifests.Repository) (*manifests.Repository, manifests.Candidate, error) {
			return repo.Change(ctx, cluster, strings.Join(f.Path, "."), "", manifests.Set(f.Value, f.Path...),
				manifests.Insert(repo.Tree, "TalosCluster", f.Value, f.Path...))
		})
	}

	return w.write(ctx, repo, edits...)
}

func addLayer(ctx context.Context, cluster manifests.Object,
	layer string) func(*manifests.Repository) (*manifests.Repository, manifests.Candidate, error) {
	return func(repo *manifests.Repository) (*manifests.Repository, manifests.Candidate, error) {
		item := map[string]any{"inline": layer}

		return repo.Change(ctx, cluster, "config", "", manifests.Add(item, "config"),
			manifests.Append(repo.Tree, "TalosCluster", item, "config"))
	}
}

// says reports whether the operator's resources have config documents of the kind a layer is about
// already. Then somebody decided about it.
func says(repo *manifests.Repository, layer string) bool {
	docs, err := manifests.YAML(repo.Objects)
	if err != nil {
		return false
	}

	for line := range strings.Lines(layer) {
		if kind := strings.TrimSpace(line); strings.HasPrefix(kind, "kind: ") &&
			slices.ContainsFunc(docs, func(doc manifests.Document) bool { return strings.Contains(string(doc.Content), kind) }) {
			return true
		}
	}

	return false
}

func contractOf(talos string) string {
	parts := strings.SplitN(talos, ".", 3)

	return strings.Join(parts[:min(2, len(parts))], ".")
}

func typed(object manifests.Object) (*talosv1alpha1.TalosCluster, error) {
	tc := &talosv1alpha1.TalosCluster{}

	return tc, runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, tc)
}

// write makes edits one after the other and checks what comes of them.
func (w *Writer) write(ctx context.Context, repo *manifests.Repository,
	edits ...func(*manifests.Repository) (*manifests.Repository, manifests.Candidate, error),
) (*Written, error) {
	out := &Written{Repository: repo}

	for _, edit := range edits {
		next, at, err := edit(out.Repository)

		var refused *manifests.Refusal
		if errors.As(err, &refused) {
			return &Written{Problems: []string{refused.Why}}, nil
		}

		if err != nil {
			return nil, err
		}

		out.Repository = next

		if out.File == "" {
			out.File, out.Line = at.File, at.Line
		}
	}

	found, err := w.check(ctx, out.Repository, repo)
	if err != nil {
		return nil, err
	}

	for _, f := range found {
		switch {
		case f.Skipped:
		case f.Note:
			out.Notes = append(out.Notes, f)
		case f.Acknowledge != "":
			out.Acknowledge = append(out.Acknowledge, f)
		default:
			out.Problems = append(out.Problems, f.String())
		}
	}

	return out, nil
}

// check runs the validate check on what a repository builds to, against what it was before.
func (w *Writer) check(ctx context.Context, repo, before *manifests.Repository) ([]validate.Finding, error) {
	documents := func(objects []manifests.Object) ([]manifests.Document, error) {
		if w.Applied != nil {
			var err error
			if objects, err = w.Applied(objects); err != nil {
				return nil, err
			}
		}

		return manifests.YAML(objects)
	}

	built, err := documents(repo.Objects)
	if err != nil {
		return nil, err
	}

	opts := validate.Options{Built: built, Source: w.Source, Now: w.Now}

	if before != nil {
		if opts.BaseBuilt, err = documents(before.Objects); err != nil {
			return nil, err
		}
	}

	return validate.Run(ctx, opts)
}
