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

// Package manifests is the files a cluster is applied from: what they build to, and where in them
// something is written (docs/scope.md §16.4). It is what the bump and migrate commands and the
// proposer change files with.
//
// A version may be in the TalosCluster's file, in an overlay or in a patch, and a change to the
// wrong one does nothing, or something to another cluster. So no change is trusted for where it
// was made: the files are built before and after it, and the one difference has to be the one
// intended. It reaches neither a cluster nor the network.
package manifests

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
)

// Tree is files by their name: for a repository the path from its root, with slashes.
type Tree map[string][]byte

// The most a tree may hold. A repository of manifests is far below it, and what is above it is
// not read into memory.
const (
	MaxFiles = 20000
	MaxFile  = 4 << 20
	MaxTree  = 128 << 20
)

// ReadTree reads every file under a directory. Links are left out, as is what Git keeps for
// itself: a build that needs a link fails, and says which file it misses.
func ReadTree(dir string) (Tree, error) {
	out := Tree{}
	size := int64(0)

	err := filepath.WalkDir(dir, func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if entry.IsDir() {
			if entry.Name() == ".git" {
				return fs.SkipDir
			}

			return nil
		}

		if !entry.Type().IsRegular() {
			return nil
		}

		info, err := entry.Info()
		if err != nil {
			return err
		}

		// Nothing Flux builds is this large. It stays out, and a build that needs it says so.
		if info.Size() > MaxFile {
			return nil
		}

		if size += info.Size(); size > MaxTree || len(out) >= MaxFiles {
			return fmt.Errorf("%s holds more than a repository of manifests does", dir)
		}

		name, err := filepath.Rel(dir, file)
		if err != nil {
			return err
		}

		content, err := os.ReadFile(file) //nolint:gosec // the directory the caller named
		if err != nil {
			return err
		}

		out[filepath.ToSlash(name)] = content

		return nil
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

// ReadFiles reads the .yaml and .yml files given, and those under the directories given, by the
// name they are reached by.
func ReadFiles(paths []string) (Tree, error) {
	out := Tree{}

	for _, name := range paths {
		err := filepath.WalkDir(name, func(file string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if entry.IsDir() || !IsYAML(file) {
				return nil
			}

			out[file], err = os.ReadFile(file) //nolint:gosec // the files the caller named

			return err
		})
		if err != nil {
			return nil, err
		}
	}

	return out, nil
}

// IsYAML reports whether a file is named as one that holds manifests.
func IsYAML(name string) bool {
	return slices.Contains([]string{".yaml", ".yml"}, path.Ext(name))
}

// Files are the names of the tree's files, sorted.
func (t Tree) Files() []string { return slices.Sorted(maps.Keys(t)) }

// With is the tree with one file replaced.
func (t Tree) With(name string, content []byte) Tree {
	out := maps.Clone(t)
	out[name] = content

	return out
}

// Object is one object the files build to.
type Object struct {
	*unstructured.Unstructured
	// File is where it is written; empty when it is built from more than a file.
	File string
}

// Key names the object, for comparing two builds.
func (o Object) Key() string {
	return o.GroupVersionKind().GroupKind().String() + " " + o.GetNamespace() + "/" + o.GetName()
}

// Ours reports whether the object is of one of the operator's kinds.
func (o Object) Ours() bool { return o.GroupVersionKind().Group == talosv1alpha1.GroupVersion.Group }

// Builder turns files into the objects that are applied from them.
type Builder interface {
	Build(ctx context.Context, tree Tree) ([]Object, error)
	// SharedBy says what else is built from a file, for a message; empty when nothing is.
	SharedBy(tree Tree, file string) []string
	// Prefers reports whether a file is the better place for something that could be in several.
	Prefers(file string) bool
	// Elsewhere says where a value is set that no file of the tree changes; empty when unknown.
	Elsewhere(value string) string
}

// Plain takes files for what they say, without Kustomize or Flux: the objects of the operator's
// kinds that are written in them.
type Plain struct{}

// Build implements Builder.
func (Plain) Build(_ context.Context, tree Tree) ([]Object, error) {
	var out []Object

	for _, name := range tree.Files() {
		if !IsYAML(name) {
			continue
		}

		docs, err := documents(tree[name])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}

		for _, doc := range docs {
			if ourKind(doc) == "" {
				continue
			}

			obj := &unstructured.Unstructured{}
			if err := yaml.Unmarshal(doc, &obj.Object); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}

			out = append(out, Object{Unstructured: obj, File: name})
		}
	}

	return out, nil
}

// SharedBy implements Builder: a file that is taken for what it says is nobody else's.
func (Plain) SharedBy(Tree, string) []string { return nil }

// Prefers implements Builder.
func (Plain) Prefers(string) bool { return true }

// Elsewhere implements Builder.
func (Plain) Elsewhere(string) string { return "" }

// documents splits a file into its documents.
func documents(content []byte) ([][]byte, error) {
	reader := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(content)))

	var out [][]byte

	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return out, nil
		}

		if err != nil {
			return nil, err
		}

		out = append(out, bytes.Clone(doc))
	}
}

// ourKind is the kind of a document that is one of the operator's, or "".
func ourKind(doc []byte) string {
	var meta metav1.TypeMeta
	if err := yaml.Unmarshal(doc, &meta); err != nil {
		return ""
	}

	if gv, err := schema.ParseGroupVersion(meta.APIVersion); err != nil || gv.Group != talosv1alpha1.GroupVersion.Group {
		return ""
	}

	return meta.Kind
}

// Document is one object as YAML, and where it is from, for a message.
type Document struct {
	From    string
	Content []byte
}

// YAML writes the objects of the operator's kinds as documents, which is what the validate check
// reads.
func YAML(objects []Object) ([]Document, error) {
	var out []Document

	for _, obj := range objects {
		if !obj.Ours() {
			continue
		}

		doc, err := yaml.Marshal(obj.Object)
		if err != nil {
			return nil, err
		}

		from := obj.File
		if from == "" {
			from = "as built"
		}

		out = append(out, Document{From: from, Content: doc})
	}

	return out, nil
}

// Clusters are the TalosClusters among objects, in their order.
func Clusters(objects []Object) []Object {
	return slices.DeleteFunc(slices.Clone(objects), func(o Object) bool { return !o.Ours() || o.GetKind() != "TalosCluster" })
}

// Repository is a tree and how it is built.
type Repository struct {
	Tree    Tree
	Builder Builder
	// Objects are what the tree builds to.
	Objects []Object
}

// Open builds a tree.
func Open(ctx context.Context, tree Tree, builder Builder) (*Repository, error) {
	objects, err := builder.Build(ctx, tree)
	if err != nil {
		return nil, err
	}

	return &Repository{Tree: tree, Builder: builder, Objects: objects}, nil
}

// Candidate is a place where a change could be made: a file as it would be after it.
type Candidate struct {
	File    string
	Content []byte
	// Line is where, counted from one.
	Line int
}

func (c Candidate) String() string { return fmt.Sprintf("%s:%d", c.File, c.Line) }

// maxCandidates bounds the builds one change costs.
const maxCandidates = 200

// Refusal is why a change was not made. It says where to look, and is no failure of anything.
type Refusal struct{ Why string }

func (r *Refusal) Error() string { return r.Why }

func refuse(format string, args ...any) error { return &Refusal{Why: fmt.Sprintf(format, args...)} }

// Change makes the one candidate that turns the object into what intended makes of it and changes
// nothing else that is built, and returns the repository after it. There has to be exactly one.
//
// The value that is replaced, if there is one, is only for saying where else it may be set.
func (r *Repository) Change(ctx context.Context, object Object, what, value string, intended func(spec map[string]any) error,
	candidates []Candidate,
) (*Repository, Candidate, error) {
	if len(candidates) > maxCandidates {
		return nil, Candidate{}, refuse("%s: it could be written in %d places, which is too many to try", what, len(candidates))
	}

	want, err := r.want(object, intended)
	if err != nil {
		return nil, Candidate{}, fmt.Errorf("%s: %w", what, err)
	}

	type made struct {
		repository *Repository
		at         Candidate
	}

	var (
		works         []made
		more, unbuilt []string
	)

	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, Candidate{}, err
		}

		after, err := Open(ctx, r.Tree.With(c.File, c.Content), r.Builder)
		if err != nil {
			unbuilt = append(unbuilt, c.String())

			continue
		}

		switch {
		case same(after.Objects, want):
			works = append(works, made{after, c})
		case same(after.Objects, r.Objects):
			// Overridden, or no part of this at all.
		case achieves(after.Objects, object, intended):
			more = append(more, c.String())
		}
	}

	var shared []string

	works = slices.DeleteFunc(works, func(m made) bool {
		by := r.Builder.SharedBy(r.Tree, m.at.File)
		if len(by) > 0 {
			shared = append(shared, fmt.Sprintf("%s, which is also part of %s", m.at, strings.Join(by, ", ")))
		}

		return len(by) > 0
	})

	if len(works) > 1 && slices.ContainsFunc(works, func(m made) bool { return r.Builder.Prefers(m.at.File) }) {
		works = slices.DeleteFunc(works, func(m made) bool { return !r.Builder.Prefers(m.at.File) })
	}

	switch {
	case len(works) == 1:
		return works[0].repository, works[0].at, nil
	case len(works) > 1:
		var places []string
		for _, m := range works {
			places = append(places, m.at.String())
		}

		return nil, Candidate{}, refuse("%s: it can be written in more than one place: %s", what, strings.Join(places, ", "))
	case len(shared) > 0:
		return nil, Candidate{}, refuse("%s: it is written in %s", what, strings.Join(shared, "; "))
	case len(more) > 0:
		return nil, Candidate{}, refuse("%s: writing it at %s would change more than that", what, strings.Join(more, ", "))
	case len(unbuilt) > 0:
		return nil, Candidate{}, refuse("%s: the files no longer build with it written at %s", what, strings.Join(unbuilt, ", "))
	}

	if why := r.Builder.Elsewhere(value); value != "" && why != "" {
		return nil, Candidate{}, refuse("%s: no file that is applied has it, because %s", what, why)
	}

	return nil, Candidate{}, refuse("%s: there is no place in the files where writing it has that effect", what)
}

// want is what is to be built after a change.
func (r *Repository) want(object Object, intended func(map[string]any) error) ([]Object, error) {
	out := slices.Clone(r.Objects)
	found := false

	for i, obj := range out {
		if obj.Key() != object.Key() || obj.File != object.File {
			continue
		}

		if found {
			return nil, refuse("%s is there more than once", object.Key())
		}

		found = true
		changed := obj.DeepCopy()

		if changed.Object["spec"] == nil {
			changed.Object["spec"] = map[string]any{}
		}

		spec, ok := changed.Object["spec"].(map[string]any)
		if !ok {
			return nil, errors.New("its spec is no mapping")
		}

		if err := intended(spec); err != nil {
			return nil, err
		}

		out[i].Unstructured = changed
	}

	if !found {
		return nil, refuse("%s is not there", object.Key())
	}

	return out, nil
}

// Same reports whether two builds have the same objects.
func (r *Repository) Same(other *Repository) bool { return same(r.Objects, other.Objects) }

func same(a, b []Object) bool {
	return slices.EqualFunc(a, b, func(x, y Object) bool {
		return x.File == y.File && equality.Semantic.DeepEqual(plain(x.Object), plain(y.Object))
	})
}

// plain makes numbers comparable: a built object has them as int64, and one read from a file as
// float64.
func plain(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, inner := range v {
			out[key] = plain(inner)
		}

		return out
	case []any:
		out := make([]any, len(v))
		for i, inner := range v {
			out[i] = plain(inner)
		}

		return out
	case int:
		return float64(v)
	case int32:
		return float64(v)
	case int64:
		return float64(v)
	}

	return value
}

// achieves reports whether the object is what was intended in some respect at least: making the
// change once more changes nothing.
func achieves(objects []Object, object Object, intended func(map[string]any) error) bool {
	once := &Repository{Objects: objects}

	twice, err := once.want(object, intended)

	return err == nil && same(objects, twice)
}
