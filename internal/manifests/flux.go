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

package manifests

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/fluxcd/pkg/envsubst"
	"github.com/fluxcd/pkg/kustomize"
	"github.com/fluxcd/pkg/sourceignore"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/resource"
	"sigs.k8s.io/yaml"
)

const fluxKustomizations = "kustomize.toolkit.fluxcd.io"

// Flux builds a repository as the kustomize-controller builds one Kustomization of it: its path,
// with its patches, components, images and substitutions, by Flux's own library. It runs no
// plugin and fetches nothing, so a path with a remote base is refused, and it reads no Secret and
// no ConfigMap: one of our resources that takes a variable from there is refused too.
type Flux struct {
	// Kustomization is the Flux Kustomization, as it is in the cluster or in a file.
	Kustomization *unstructured.Unstructured
	// Ignore is spec.ignore of the source the Kustomization names, if that has one.
	Ignore string

	mu sync.Mutex
	// dir holds written, the tree as it was last built from.
	dir     string
	written Tree
	// uses is what else builds from a file of the tree it was worked out for.
	uses    map[string][]string
	usesFor string
}

// FluxKustomization reads a Flux Kustomization from the content of a file. A name chooses one
// where the file has several.
func FluxKustomization(content []byte, name string) (*unstructured.Unstructured, error) {
	docs, err := documents(content)
	if err != nil {
		return nil, err
	}

	var found []*unstructured.Unstructured

	for _, doc := range docs {
		obj := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(doc, &obj.Object); err != nil || !isFluxKustomization(obj) || name != "" && obj.GetName() != name {
			continue
		}

		found = append(found, obj)
	}

	switch len(found) {
	case 0:
		return nil, errors.New("it holds no such Flux Kustomization")
	case 1:
		return found[0], nil
	}

	return nil, errors.New("it holds several Flux Kustomizations: name one, as in file.yaml#name")
}

func isFluxKustomization(obj *unstructured.Unstructured) bool {
	return obj.GetKind() == "Kustomization" && obj.GroupVersionKind().Group == fluxKustomizations
}

// Path is the directory the Kustomization applies, from the root of the repository.
func (f *Flux) Path() string {
	value, _, _ := unstructured.NestedString(f.Kustomization.Object, "spec", "path") //nolint:errcheck // no string is no path

	return cleanPath(value)
}

func cleanPath(value string) string { return path.Clean(strings.TrimLeft(path.Clean("/"+value), "/")) }

func (f *Flux) name() string {
	return "Flux Kustomization " + f.Kustomization.GetNamespace() + "/" + f.Kustomization.GetName()
}

// Close removes what was written for building.
func (f *Flux) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.dir == "" {
		return nil
	}

	dir := f.dir
	f.dir, f.written = "", nil

	return os.RemoveAll(dir)
}

// Build implements Builder.
func (f *Flux) Build(ctx context.Context, tree Tree) ([]Object, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if err := f.write(tree); err != nil {
		return nil, err
	}

	dir := filepath.Join(f.dir, filepath.FromSlash(f.Path()))
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%s applies ./%s, which the repository does not have", f.name(), f.Path())
	}

	manifest, file, action, err := kustomize.NewGenerator(f.dir, *f.Kustomization).GenerateManifest(dir)
	if err != nil {
		return nil, f.clean(err)
	}

	if err := os.WriteFile(file, manifest, 0o600); err != nil {
		return nil, err
	}

	built, err := kustomize.SecureBuild(f.dir, dir, false)

	// The tree is put back as it was: the next build starts from it.
	if action == kustomize.CreatedAction {
		err = errors.Join(err, os.Remove(file))
	} else if name, relErr := filepath.Rel(f.dir, file); relErr == nil {
		err = errors.Join(err, os.WriteFile(file, f.written[filepath.ToSlash(name)], 0o600))
	}

	if err != nil {
		return nil, f.clean(err)
	}

	var out []Object

	for _, res := range built.Resources() {
		obj, err := f.object(ctx, res)
		if err != nil {
			return nil, err
		}

		out = append(out, obj)
	}

	return out, nil
}

// clean takes the directory of the build, which means nothing to anybody, out of an error.
func (f *Flux) clean(err error) error {
	return errors.New(strings.ReplaceAll(strings.ReplaceAll(err.Error(), f.dir+"/", ""), f.dir, "the repository"))
}

func (f *Flux) object(ctx context.Context, res *resource.Resource) (Object, error) {
	read := func(res *resource.Resource) (Object, error) {
		content, err := res.Map()

		return Object{Unstructured: &unstructured.Unstructured{Object: content}}, err
	}

	obj, err := read(res)
	if err != nil || !obj.Ours() {
		// The rest is only compared, before and after a change, and is not substituted: it may use
		// variables that are not known here.
		return obj, err
	}

	if obj.Object["sops"] != nil {
		return Object{}, refuse("%s is encrypted", obj.Key())
	}

	if err := f.unknownVariables(obj, res); err != nil {
		return Object{}, err
	}

	strategy, _, _ := unstructured.NestedString(f.Kustomization.Object, "spec", "postBuild",
		"substituteStrategy") //nolint:errcheck // or none

	done, err := kustomize.SubstituteVariables(ctx, nil, *f.Kustomization, res,
		kustomize.SubstituteWithDryRun(true), kustomize.SubstituteWithAlways(strategy == "Always"))
	if err != nil {
		return Object{}, fmt.Errorf("%s: %w", obj.Key(), err)
	}

	if done == nil {
		// Substitution is switched off for this object.
		return obj, nil
	}

	return read(done)
}

// unknownVariables refuses an object that uses a variable which may come from a ConfigMap or a
// Secret. What it would be built to is not known.
func (f *Flux) unknownVariables(obj Object, res *resource.Resource) error {
	from, _, _ := unstructured.NestedSlice(f.Kustomization.Object, "spec", "postBuild",
		"substituteFrom") //nolint:errcheck // or none
	if len(from) == 0 || obj.GetLabels()[substituteKey] == kustomize.DisabledValue ||
		obj.GetAnnotations()[substituteKey] == kustomize.DisabledValue {
		return nil
	}

	inline, _, _ := unstructured.NestedStringMap(f.Kustomization.Object, "spec", "postBuild",
		"substitute") //nolint:errcheck // or none

	raw, err := res.AsYAML()
	if err != nil {
		return err
	}

	unknown := map[string]bool{}

	if _, err := envsubst.Eval(string(raw), func(name string) (string, bool) {
		value, ok := inline[name]
		if !ok {
			unknown[name] = true
		}

		return value, true
	}); err != nil {
		return fmt.Errorf("%s: %w", obj.Key(), err)
	}

	if len(unknown) > 0 {
		return refuse("%s uses %s, which %s takes from a ConfigMap or a Secret: that is not read", obj.Key(),
			strings.Join(slices.Sorted(maps.Keys(unknown)), ", "), f.name())
	}

	return nil
}

const substituteKey = fluxKustomizations + "/substitute"

// write brings the directory of the build to a tree: what differs from the last one.
func (f *Flux) write(tree Tree) error {
	fresh := f.dir == ""

	if fresh {
		dir, err := os.MkdirTemp("", "talos-operator-build-")
		if err != nil {
			return err
		}

		// The build resolves links, and a temporary directory may be behind one.
		if f.dir, err = filepath.EvalSymlinks(dir); err != nil {
			return err
		}
	}

	f.written = maps.Clone(f.written)
	if f.written == nil {
		f.written = Tree{}
	}

	for name := range f.written {
		if _, ok := tree[name]; !ok {
			if err := os.Remove(f.file(name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}

			delete(f.written, name)
		}
	}

	for name, content := range tree {
		if have, ok := f.written[name]; ok && bytes.Equal(have, content) {
			continue
		}

		// Names come from a repository somebody else writes to.
		if !filepath.IsLocal(filepath.FromSlash(name)) {
			return fmt.Errorf("%q is no name of a file in a repository", name)
		}

		if err := os.MkdirAll(filepath.Dir(f.file(name)), 0o700); err != nil {
			return err
		}

		if err := os.WriteFile(f.file(name), content, 0o600); err != nil {
			return err
		}

		f.written[name] = content
	}

	return f.ignore()
}

func (f *Flux) file(name string) string { return filepath.Join(f.dir, filepath.FromSlash(name)) }

// ignore removes what the source leaves out of what Flux gets to see.
func (f *Flux) ignore() error {
	domain := strings.Split(f.dir, string(filepath.Separator))

	patterns, err := sourceignore.LoadIgnorePatterns(f.dir, domain)
	if err != nil {
		return f.clean(err)
	}

	patterns = append(patterns, sourceignore.ReadPatterns(strings.NewReader(f.Ignore), domain)...)
	matcher := sourceignore.NewDefaultMatcher(patterns, domain)

	for name := range f.written {
		// The patterns themselves are read again for the next tree.
		if path.Base(name) == sourceignore.IgnoreFile || !matcher.Match(strings.Split(f.file(name), string(filepath.Separator)), false) {
			continue
		}

		if err := os.Remove(f.file(name)); err != nil {
			return err
		}

		delete(f.written, name)
	}

	return nil
}

// Prefers implements Builder: what is under the path is for this cluster, and a base may not be.
func (f *Flux) Prefers(file string) bool { return under(file, f.Path()) }

func under(file, dir string) bool {
	return dir == "." || file == dir || strings.HasPrefix(file, dir+"/")
}

// Elsewhere implements Builder.
func (f *Flux) Elsewhere(value string) string {
	spec, err := yaml.Marshal(f.Kustomization.Object["spec"])
	if err != nil {
		return ""
	}

	for at := 0; ; {
		i := bytes.Index(spec[at:], []byte(value))
		if i < 0 || value == "" {
			return ""
		}

		if word(spec, at+i, at+i+len(value)) {
			return "a patch or a substitution of " + f.name() + " sets it"
		}

		at += i + len(value)
	}
}

// SharedBy implements Builder. A file is shared when another Flux Kustomization of the
// repository applies it, or a Kustomize directory uses it that is no part of what this one
// applies. What that would build to is not asked: a change there is not this cluster's alone.
func (f *Flux) SharedBy(tree Tree, file string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	if key := fingerprint(tree); f.uses == nil || f.usesFor != key {
		f.uses, f.usesFor = f.users(tree), key
	}

	return f.uses[file]
}

// fingerprint tells trees with other files apart. Which files a file refers to is not changed by
// anything this package writes.
func fingerprint(tree Tree) string { return strings.Join(tree.Files(), "\n") }

func (f *Flux) users(tree Tree) map[string][]string {
	refs := references(tree)
	mine := reach(tree, refs, append([]string{f.Path()}, f.componentDirs()...)...)
	out := map[string][]string{}
	covered := maps.Clone(mine)

	add := func(files map[string]bool, name string) {
		for file := range files {
			out[file] = append(out[file], name)
		}
	}

	// The one that is ours may be in the repository too, once.
	own := false

	for _, file := range tree.Files() {
		if !IsYAML(file) {
			continue
		}

		docs, err := documents(tree[file])
		if err != nil {
			continue
		}

		for _, doc := range docs {
			obj := &unstructured.Unstructured{}
			if err := yaml.Unmarshal(doc, &obj.Object); err != nil || !isFluxKustomization(obj) {
				continue
			}

			other := &Flux{Kustomization: obj}
			if _, ok, _ := unstructured.NestedString(obj.Object, "spec", "path"); !ok { //nolint:errcheck // or none
				continue
			}

			if !own && obj.GetName() == f.Kustomization.GetName() && other.Path() == f.Path() {
				own = true

				continue
			}

			reached := reach(tree, refs, append([]string{other.Path()}, other.componentDirs()...)...)
			maps.Copy(covered, reached)
			add(reached, "Flux Kustomization "+obj.GetName()+" in "+file)
		}
	}

	for dir := range refs {
		if file := kustomizationFile(tree, dir); file != "" && !covered[file] {
			add(reach(tree, refs, dir), file)
		}
	}

	for file := range out {
		slices.Sort(out[file])
	}

	return out
}

func (f *Flux) componentDirs() []string {
	components, _, _ := unstructured.NestedStringSlice(f.Kustomization.Object, "spec", "components") //nolint:errcheck // or none

	out := make([]string, 0, len(components))
	for _, c := range components {
		out = append(out, path.Join(f.Path(), c))
	}

	return out
}

var kustomizationFiles = []string{"kustomization.yaml", "kustomization.yml", "Kustomization"}

func kustomizationFile(tree Tree, dir string) string {
	for _, name := range kustomizationFiles {
		if _, ok := tree[path.Join(dir, name)]; ok {
			return path.Join(dir, name)
		}
	}

	return ""
}

// references is, for every directory with a kustomization.yaml, what of the repository that
// names: every string in it that is a file or a directory from there. That is more than Kustomize
// would read, which errs on the side of a file being shared.
func references(tree Tree) map[string][]string {
	dirs := map[string]bool{}

	for file := range tree {
		for dir := path.Dir(file); ; dir = path.Dir(dir) {
			dirs[dir] = true

			if dir == "." {
				break
			}
		}
	}

	out := map[string][]string{}

	for dir := range dirs {
		file := kustomizationFile(tree, dir)
		if file == "" {
			continue
		}

		out[dir] = []string{file}

		var content any
		if err := yaml.Unmarshal(tree[file], &content); err != nil {
			continue
		}

		var walk func(any)

		walk = func(value any) {
			switch v := value.(type) {
			case map[string]any:
				for _, inner := range v {
					walk(inner)
				}
			case []any:
				for _, inner := range v {
					walk(inner)
				}
			case string:
				// A generator names a file as key=file.
				_, named, _ := strings.Cut(v, "=")

				for _, name := range []string{v, named} {
					if name == "" || strings.ContainsAny(name, "\n") {
						continue
					}

					target := path.Join(dir, name)
					if _, ok := tree[target]; ok || dirs[target] && target != dir {
						out[dir] = append(out[dir], target)
					}
				}
			}
		}
		walk(content)
	}

	return out
}

// reach is every file that is built from directories or files.
func reach(tree Tree, refs map[string][]string, from ...string) map[string]bool {
	out, seen := map[string]bool{}, map[string]bool{}

	var visit func(string)

	visit = func(target string) {
		if seen[target] {
			return
		}

		seen[target] = true

		if _, ok := tree[target]; ok {
			out[target] = true

			return
		}

		if to, ok := refs[target]; ok {
			for _, next := range to {
				visit(next)
			}

			return
		}

		// A directory without a kustomization.yaml: Flux takes every manifest under it, and a
		// directory below that has one, by that.
		for file := range tree {
			if !under(file, target) || !IsYAML(file) {
				continue
			}

			below := ""

			for dir := path.Dir(file); dir != target && dir != "."; dir = path.Dir(dir) {
				if _, ok := refs[dir]; ok {
					below = dir
				}
			}

			if below != "" {
				visit(below)
			} else {
				out[file] = true
			}
		}
	}

	for _, target := range from {
		visit(target)
	}

	return out
}
