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

// Package bump writes the next Talos or Kubernetes version into the manifests of a cluster
// (docs/scope.md §7.5): what a repository runs on a schedule, so that a cluster is upgraded
// without anyone picking versions. It needs no cluster and no secret.
//
// It is not the operator choosing a version. The operator in a cluster rolls out what its spec
// asks for and never changes that; this edits a file, and whoever runs it commits the file or
// does not. What it writes is one step: the next release of Talos, or else of Kubernetes, that
// this operator upgrades to from what the file asks for, and that the validate check passes.
package bump

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/version"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/adopt"
	"github.com/jarensaa/talos-operator/internal/catalog"
	"github.com/jarensaa/talos-operator/internal/manifests"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/releases"
	"github.com/jarensaa/talos-operator/internal/talos"
	"github.com/jarensaa/talos-operator/internal/validate"
)

// Options says what to bump.
type Options struct {
	// Paths are the files and directories that hold the manifests. With Flux it is one directory,
	// the root of the repository.
	Paths []string
	// Flux builds the manifests as a Flux Kustomization does. Nil takes the files for what they say.
	Flux *manifests.Flux
	// Source answers what exists upstream. There is no bumping without one.
	Source catalog.Source
	// Talos and Kubernetes say which of the two may be bumped. Neither means either.
	Talos, Kubernetes bool
	// PatchOnly keeps a cluster on the minors its file names.
	PatchOnly bool
	// DryRun works out the bump and writes nothing.
	DryRun bool
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// Outcome is what a run did about one TalosCluster.
type Outcome struct {
	// Object is the cluster, such as "TalosCluster default/my-cluster", and File where it is, or
	// where it was changed.
	Object, File string
	// Step is the bump that was written, or that a dry run would write. Nil when there is none.
	Step *plan.VersionStep
	// Migrated is what Migrate wrote, and Migrations what is left to follow the last upgrade.
	Migrated, Migrations []string
	// Acknowledge names what the release asks for and a human has to look at. The upgrade waits
	// until spec.versions.acknowledged lists each, which is theirs to write.
	Acknowledge []validate.Finding
	// Notes is what will be different after the upgrade. Nothing waits for it.
	Notes []validate.Finding
	// Held says what was not taken although nothing is wrong: a release this operator does not
	// upgrade to, or one whose turn has not come.
	Held []string
	// Problems says what stood in the way of a bump and should not have: a question upstream
	// that was not answered, a release the check turned down.
	Problems []string
}

// Result is what a run did.
type Result struct {
	// Outcomes has one entry for every TalosCluster, in the order the files hold them.
	Outcomes []Outcome
	// Invalid is what the check finds wrong with the manifests as they are. Nothing is bumped on
	// top of that, and Outcomes is empty.
	Invalid []validate.Finding
	// NotChecked is what the check says it did not check.
	NotChecked []validate.Finding
}

// Run bumps every TalosCluster the files hold by one step and returns what it did. An error is a
// failure to read, build or write them.
func Run(ctx context.Context, opts Options) (*Result, error) {
	return each(ctx, opts, func(w *Writer, repo *manifests.Repository, object manifests.Object, tc *talosv1alpha1.TalosCluster,
		out *Outcome,
	) (*manifests.Repository, error) {
		if tc.Spec.Versions == nil || tc.Spec.Versions.Talos == "" || tc.Spec.Versions.Kubernetes == "" {
			out.Held = append(out.Held, "it names no versions yet (adoption fills them in), so there is none to bump")

			return repo, nil
		}

		for _, item := range outstanding(tc) {
			out.Migrations = append(out.Migrations, item.Message)
		}

		for _, choice := range Next(ctx, opts, tc) {
			if choice.Held != "" {
				out.Held = append(out.Held, choice.Held)
			}

			if choice.Problem != "" {
				out.Problems = append(out.Problems, choice.Problem)
			}

			if !choice.Taken() {
				continue
			}

			written, err := w.Version(ctx, repo, object, choice.Step)
			if err != nil {
				return repo, err
			}

			if len(written.Problems) > 0 {
				for _, why := range written.Problems {
					out.Problems = append(out.Problems, fmt.Sprintf("%s was not written: %s", choice.Step, why))
				}

				continue
			}

			step := choice.Step
			out.Step, out.Acknowledge, out.Notes = &step, written.Acknowledge, written.Notes
			out.File = filepath.Join(w.root, written.File)

			return written.Repository, nil
		}

		return repo, nil
	})
}

// Migrate writes what is to follow once the Talos a file names runs on every node: the version
// contract of that Talos, with the config layers a record says go with it (docs/scope.md §15.5).
func Migrate(ctx context.Context, opts Options) (*Result, error) {
	return each(ctx, opts, func(w *Writer, repo *manifests.Repository, object manifests.Object, tc *talosv1alpha1.TalosCluster,
		out *Outcome,
	) (*manifests.Repository, error) {
		for _, item := range outstanding(tc) {
			written, err := w.Migration(ctx, repo, object, item)
			if err != nil {
				return repo, err
			}

			if len(written.Problems) > 0 {
				for _, why := range written.Problems {
					out.Problems = append(out.Problems, fmt.Sprintf("%s was not written: %s", item.ID, why))
				}

				continue
			}

			repo, out.File = written.Repository, filepath.Join(w.root, written.File)
			out.Migrated = append(out.Migrated, item.ID+": "+item.Message)
		}

		return repo, nil
	})
}

// outstanding is what the Talos a cluster's file names asks to be changed after the upgrade to it.
func outstanding(tc *talosv1alpha1.TalosCluster) []releases.Item {
	if tc.Spec.Versions == nil {
		return nil
	}

	return releases.After(tc.Spec.Versions.Talos, adopt.VersionContract(&tc.Spec))
}

// open reads and builds what the options name, and returns the directory its files are under.
func open(ctx context.Context, opts Options) (*manifests.Repository, string, error) {
	if opts.Flux == nil {
		tree, err := manifests.ReadFiles(opts.Paths)
		if err != nil {
			return nil, "", err
		}

		repo, err := manifests.Open(ctx, tree, manifests.Plain{})

		return repo, "", err
	}

	if len(opts.Paths) != 1 {
		return nil, "", errors.New("with a Flux Kustomization, name one directory: the root of the repository it applies")
	}

	tree, err := manifests.ReadTree(opts.Paths[0])
	if err != nil {
		return nil, "", err
	}

	repo, err := manifests.Open(ctx, tree, opts.Flux)

	return repo, opts.Paths[0], err
}

// each checks the files as they are, has fn change them for every TalosCluster in turn, and
// writes what was changed.
func each(ctx context.Context, opts Options, fn func(*Writer, *manifests.Repository, manifests.Object,
	*talosv1alpha1.TalosCluster, *Outcome) (*manifests.Repository, error),
) (*Result, error) {
	if opts.Source == nil {
		return nil, errors.New("which releases exist cannot be asked without a source")
	}

	repo, root, err := open(ctx, opts)
	if err != nil {
		return nil, err
	}

	result := &Result{}
	w := &Writer{Source: opts.Source, Now: opts.Now, root: root}

	// The manifests as they are come first: a change on top of something that is wrong would be
	// turned down for that, and would be blamed for it.
	found, err := w.check(ctx, repo, nil)
	if err != nil {
		return nil, err
	}

	for _, f := range found {
		if f.Problem() {
			result.Invalid = append(result.Invalid, f)
		} else {
			result.NotChecked = append(result.NotChecked, f)
		}
	}

	if len(result.Invalid) > 0 {
		return result, nil
	}

	before := repo.Tree

	for _, object := range manifests.Clusters(repo.Objects) {
		tc := &talosv1alpha1.TalosCluster{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, tc); err != nil {
			return nil, fmt.Errorf("%s: %w", object.Key(), err)
		}

		out := Outcome{Object: "TalosCluster " + tc.Name, File: object.File}
		if tc.Namespace != "" {
			out.Object = "TalosCluster " + tc.Namespace + "/" + tc.Name
		}

		if files := twice(repo, object, tc); len(files) > 0 {
			out.Problems = append(out.Problems, fmt.Sprintf("it names its versions in more than one file (%s), and which of them is applied "+
				"cannot be told: say which Flux Kustomization applies it (--flux-kustomization)", strings.Join(files, ", ")))
		} else if repo, err = fn(w, repo, object, tc, &out); err != nil {
			return nil, err
		}

		result.Outcomes = append(result.Outcomes, out)
	}

	if opts.DryRun {
		return result, nil
	}

	for _, file := range repo.Tree.Files() {
		if bytes.Equal(repo.Tree[file], before[file]) {
			continue
		}

		// The file exists, and keeps the mode it has.
		if err := os.WriteFile(filepath.Join(root, file), repo.Tree[file], 0o600); err != nil {
			return nil, err
		}
	}

	return result, nil
}

// twice is the files that name the versions of one cluster, where those are several: a base and
// an overlay, taken for what they say.
func twice(repo *manifests.Repository, object manifests.Object, tc *talosv1alpha1.TalosCluster) []string {
	if object.File == "" || tc.Spec.Versions == nil {
		return nil
	}

	var files []string

	for _, other := range manifests.Clusters(repo.Objects) {
		if _, ok, _ := unstructured.NestedMap(other.Object, "spec",
			"versions"); ok && other.Key() == object.Key() { //nolint:errcheck // no map is none
			files = append(files, other.File)
		}
	}

	if len(files) < 2 {
		return nil
	}

	return files
}

// Choice is the next release of Talos or of Kubernetes for a cluster.
type Choice struct {
	// Step is the way there; its To is empty when there is no newer release.
	Step plan.VersionStep
	// Held says why it is not taken although nothing is wrong, and Problem that it could not be
	// found out.
	Held, Problem string
}

// Taken reports whether the release may be written.
func (c Choice) Taken() bool { return c.Step.To != "" && c.Held == "" && c.Problem == "" }

// Next is what a cluster is bumped to: one choice for each of what the options allow, in the order
// they are tried. Talos comes first, as it does where the operator could upgrade either
// (plan.PlanVersions): a newer Talos never runs fewer of the Kubernetes versions still ahead.
func Next(ctx context.Context, opts Options, tc *talosv1alpha1.TalosCluster) []Choice {
	r := &run{ctx: ctx, opts: opts}

	var out []Choice

	if opts.Talos || !opts.Kubernetes {
		c := Choice{Step: plan.VersionStep{Kind: plan.StepTalos, From: tc.Spec.Versions.Talos}}
		c.Step.To, c.Held, c.Problem = r.nextTalos(tc)
		out = append(out, c)
	}

	if opts.Kubernetes || !opts.Talos {
		c := Choice{Step: plan.VersionStep{Kind: plan.StepKubernetes, From: tc.Spec.Versions.Kubernetes}}
		c.Step.To, c.Held, c.Problem = r.nextKubernetes(tc)
		out = append(out, c)
	}

	return out
}

// run is one question for the next releases.
type run struct {
	ctx  context.Context //nolint:containedctx // lives for one Next
	opts Options
}

// nextTalos is the Talos release a cluster is bumped to: the newest of the minor its file names,
// and once it is on that, the newest of the next minor. held says that there is one and why it
// is not taken; problem, that it could not be found out.
func (r *run) nextTalos(tc *talosv1alpha1.TalosCluster) (to, held, problem string) {
	from := tc.Spec.Versions.Talos

	gen := tc.Spec.ConfigGeneration
	if gen == nil || gen.Installer == nil || gen.Installer.FactoryURL == "" {
		return "", "it names no Image Factory (configGeneration.installer.factoryURL), so which Talos releases exist was not asked", ""
	}

	tags, err := r.opts.Source.TalosVersions(r.ctx, gen.Installer.FactoryURL,
		tc.Spec.Versions.Channel == talosv1alpha1.ChannelCandidate)
	if err != nil {
		return "", "", fmt.Sprintf("which Talos releases exist could not be asked: %v", err)
	}

	if to = newerTalos(from, tags, r.opts.PatchOnly); to == "" {
		return "", "", ""
	}

	// The rules are the ones the operator refuses an upgrade by: its own range of Talos, the
	// steps Talos takes, and the Kubernetes version a Talos release runs.
	if why := talos.UpgradeProblem(from, to, tc.Spec.Versions.Kubernetes); why != "" {
		return to, fmt.Sprintf("Talos %s exists and is not taken: %s", to, why), ""
	}

	return to, "", ""
}

// newerTalos picks, of the releases an Image Factory lists, the one to go to from a release: the
// newest of the same minor, and where there is none newer, the newest of the minor after it.
// Talos is upgraded to the last release of a minor before it is upgraded to the next.
func newerTalos(from string, tags []string, patchOnly bool) string {
	current, err := version.ParseSemantic(from)
	if err != nil {
		return ""
	}

	var patch, minor *version.Version

	for _, tag := range tags {
		v, err := version.ParseSemantic(tag)
		if err != nil || v.Major() != current.Major() || !current.LessThan(v) {
			continue
		}

		switch {
		case v.Minor() == current.Minor() && (patch == nil || patch.LessThan(v)):
			patch = v
		case v.Minor() == current.Minor()+1 && (minor == nil || minor.LessThan(v)):
			minor = v
		}
	}

	switch {
	case patch != nil:
		return "v" + patch.String()
	case minor != nil && !patchOnly:
		return "v" + minor.String()
	}

	return ""
}

// nextKubernetes is the Kubernetes release a cluster is bumped to: the newest of the minor its
// file names, and once it is on that, the newest of the next minor. Kubernetes skips no minor.
func (r *run) nextKubernetes(tc *talosv1alpha1.TalosCluster) (to, held, problem string) {
	from := tc.Spec.Versions.Kubernetes

	current, err := version.ParseGeneric(from)
	if err != nil {
		return "", "", fmt.Sprintf("%q is no Kubernetes version", from)
	}

	minors := []uint{current.Minor()}
	if !r.opts.PatchOnly {
		minors = append(minors, current.Minor()+1)
	}

	for _, minor := range minors {
		latest, err := r.opts.Source.KubernetesLatest(r.ctx, fmt.Sprintf("%d.%d", current.Major(), minor))
		if errors.Is(err, catalog.ErrNotFound) {
			// A minor that is no longer listed, or not released yet.
			continue
		}

		if err != nil {
			return "", "", fmt.Sprintf("which Kubernetes releases exist could not be asked: %v", err)
		}

		if v, err := version.ParseGeneric(latest); err == nil && current.LessThan(v) {
			to = latest

			break
		}
	}

	if to == "" {
		return "", "", ""
	}

	why := talos.RunsKubernetes(tc.Spec.Versions.Talos, to)
	if why == "" {
		// No node is asked here: only whether Kubernetes has an upgrade from the one to the other.
		why = talos.KubernetesUpgradeProblem(from, to, nil)
	}

	if why != "" {
		return to, fmt.Sprintf("Kubernetes %s exists and is not taken: %s", to, why), ""
	}

	return to, "", ""
}
