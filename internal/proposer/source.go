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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"reflect"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/githost"
	"github.com/jarensaa/talos-operator/internal/manifests"
)

// source is where Flux applies the cluster from.
type source struct {
	repository githost.Repository
	branch     string
	flux       *manifests.Flux
	// applied is the revision Flux applied last, and wait why it has not caught up.
	applied, wait string
}

func nested(obj *unstructured.Unstructured, fields ...string) string {
	value, _, _ := unstructured.NestedString(obj.Object, fields...) //nolint:errcheck // "" if it is no string

	return value
}

// source reads the Flux Kustomization the proposer names, and its GitRepository.
func (r *Reconciler) source(ctx context.Context, tp *talosv1alpha1.TalosProposer) (*source, error) {
	ref := tp.Spec.Flux.KustomizationRef
	if ref.Namespace == "" {
		ref.Namespace = tp.Namespace
	}

	kustomization, err := r.fluxObject(ctx, "kustomize.toolkit.fluxcd.io", "Kustomization", ref.Namespace, ref.Name)
	if err != nil {
		return nil, err
	}

	not := func(format string, args ...any) error {
		return stopped(talosv1alpha1.ConditionRepositoryMatchesCluster, talosv1alpha1.ReasonNotBuildable, format, args...)
	}

	if kind := nested(kustomization, "spec", "sourceRef", "kind"); kind != "GitRepository" {
		return nil, not("the Kustomization applies a %s, and only a GitRepository can be written to", kind)
	}

	if there(kustomization.Object, "spec", "kubeConfig") {
		return nil, not("the Kustomization applies to another cluster (spec.kubeConfig)")
	}

	namespace := nested(kustomization, "spec", "sourceRef", "namespace")
	if namespace == "" {
		namespace = ref.Namespace
	}

	repository, err := r.fluxObject(ctx, "source.toolkit.fluxcd.io", "GitRepository", namespace,
		nested(kustomization, "spec", "sourceRef", "name"))
	if err != nil {
		return nil, err
	}

	for _, field := range []string{"tag", "semver", "name", "commit"} {
		if nested(repository, "spec", "ref", field) != "" {
			return nil, not("the GitRepository follows a %s and not a branch, so there is nothing to merge into", field)
		}
	}

	for _, field := range []string{"include", "sparseCheckout"} {
		if there(repository.Object, "spec", field) {
			return nil, not("the GitRepository uses spec.%s, which is not built here", field)
		}
	}

	out := &source{branch: nested(repository, "spec", "ref", "branch"), applied: nested(kustomization, "status", "lastAppliedRevision")}
	if out.branch == "" {
		out.branch = "master"
	}

	if out.repository, err = githost.ParseURL(nested(repository, "spec", "url")); err != nil {
		return nil, not("%v", err)
	}

	if err := sameHost(tp.Spec.GitHub.APIURL, out.repository.Host); err != nil {
		return nil, not("%v", err)
	}

	out.flux = &manifests.Flux{Kustomization: kustomization, Ignore: nested(repository, "spec", "ignore")}
	out.wait = behind(kustomization)

	return out, nil
}

// sameHost checks that the API is that of the host the repository is on. Another one would have
// another repository by the same name.
func sameHost(api, host string) error {
	parsed, err := url.Parse(api)
	if err != nil {
		return errors.New("spec.github.apiURL is no URL")
	}

	host, _, _ = strings.Cut(host, ":")
	if host == "github.com" || host == "ssh.github.com" {
		host = "api.github.com"
	}

	if parsed.Hostname() != host {
		return fmt.Errorf("the GitRepository is on %s, and spec.github.apiURL on %s", host, parsed.Hostname())
	}

	return nil
}

func (r *Reconciler) fluxObject(ctx context.Context, group, kind, namespace, name string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: group, Version: "v1", Kind: kind})

	err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, obj)

	switch {
	case apierrors.IsNotFound(err), meta.IsNoMatchError(err):
		return nil, stopped(talosv1alpha1.ConditionRepositoryMatchesCluster, talosv1alpha1.ReasonNotFound,
			"there is no %s %s/%s", kind, namespace, name)
	case apierrors.IsForbidden(err):
		return nil, stopped(talosv1alpha1.ConditionRepositoryMatchesCluster, talosv1alpha1.ReasonNotFound,
			"the %s %s/%s may not be read: name it in the chart's values (flux.kustomization, flux.gitRepository)", kind, namespace, name)
	case err != nil:
		return nil, err
	}

	return obj, nil
}

// behind says why a Kustomization has not caught up with itself, or returns "".
func behind(kustomization *unstructured.Unstructured) string {
	suspended, _, err := unstructured.NestedBool(kustomization.Object, "spec", "suspend")
	if suspended || err != nil {
		return "the Flux Kustomization is suspended"
	}

	seen, _, err := unstructured.NestedInt64(kustomization.Object, "status", "observedGeneration")
	if err != nil || seen < kustomization.GetGeneration() {
		return "Flux has not looked at the Kustomization since it changed"
	}

	conditions, _, _ := unstructured.NestedSlice(kustomization.Object, "status", "conditions") //nolint:errcheck // none, if it is no list
	for _, c := range conditions {
		if one, ok := c.(map[string]any); ok && one["type"] == "Ready" && one["status"] == "True" {
			return ""
		}
	}

	return "the Flux Kustomization is not Ready"
}

// caughtUp says why the cluster does not have what a commit builds to, or returns "". Flux may
// have that commit still to come, or somebody else may be changing the cluster.
func (r *Reconciler) caughtUp(ctx context.Context, source *source, commit string, repo *manifests.Repository) (string, error) {
	if source.wait != "" {
		return source.wait, nil
	}

	if !strings.HasSuffix(source.applied, ":"+commit) && !strings.HasSuffix(source.applied, "/"+commit) {
		return "Flux has not applied the newest commit of the branch yet", nil
	}

	for _, obj := range repo.Objects {
		if !obj.Ours() {
			continue
		}

		live, fresh := typedOf(obj.GetKind())
		if live == nil {
			continue
		}

		err := r.Get(ctx, types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}, live)
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("the cluster does not have the %s %s/%s of the repository", obj.GetKind(), obj.GetNamespace(), obj.GetName()), nil
		}

		if err != nil {
			return "", err
		}

		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, fresh); err != nil {
			return "", err
		}

		at, err := differs(fresh, live)
		if err != nil {
			return "", err
		}

		if at != "" {
			return fmt.Sprintf("%s of the %s %s is not what the repository says", at, obj.GetKind(), obj.GetName()), nil
		}
	}

	return "", nil
}

// typedOf is two empty objects of one of the operator's kinds that a cluster is described with.
func typedOf(kind string) (live, fresh client.Object) {
	switch kind {
	case "TalosCluster":
		return &talosv1alpha1.TalosCluster{}, &talosv1alpha1.TalosCluster{}
	case "TalosMachinePool":
		return &talosv1alpha1.TalosMachinePool{}, &talosv1alpha1.TalosMachinePool{}
	case "TalosMachine":
		return &talosv1alpha1.TalosMachine{}, &talosv1alpha1.TalosMachine{}
	case "TalosMachineConfig":
		return &talosv1alpha1.TalosMachineConfig{}, &talosv1alpha1.TalosMachineConfig{}
	}

	return nil, nil
}

// specOf is an object's spec as JSON has it, written the way the API types write it.
func specOf(obj client.Object) (map[string]any, error) {
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}

	var out struct {
		Spec map[string]any `json:"spec"`
	}

	return out.Spec, json.Unmarshal(raw, &out)
}

// differs is the path of the first thing the files say of an object that it does not have, or "".
// What the object has besides, by defaulting or because adoption filled it in, is no difference.
func differs(fresh, live client.Object) (string, error) {
	want, err := specOf(fresh)
	if err != nil {
		return "", err
	}

	have, err := specOf(live)

	return lacks("spec", want, have), err
}

func lacks(at string, want, have any) string {
	switch w := want.(type) {
	case map[string]any:
		h, ok := have.(map[string]any)
		if !ok && len(w) > 0 {
			return at
		}

		for _, key := range slices.Sorted(maps.Keys(w)) {
			if inner, isMap := w[key].(map[string]any); isMap && len(inner) == 0 {
				continue
			}

			if path := lacks(at+"."+key, w[key], h[key]); path != "" {
				return path
			}
		}

		return ""
	case []any:
		h, _ := have.([]any) //nolint:errcheck // none then
		if len(h) != len(w) {
			return at
		}

		for i := range w {
			if path := lacks(fmt.Sprintf("%s[%d]", at, i), w[i], h[i]); path != "" {
				return path
			}
		}

		return ""
	}

	// The API types write some fields that are empty and nobody set.
	if want == nil || want == "" {
		return ""
	}

	if !reflect.DeepEqual(want, have) {
		return at
	}

	return ""
}

// applied returns what the cluster has once objects are applied to it: with what is there and in no
// file, such as the fields, the pools and the machines that adoption filled in. The check needs
// them to render a machine's config, and they are never written or published.
func (p *pass) applied(ctx context.Context) (func([]manifests.Object) ([]manifests.Object, error), error) {
	var (
		pools    talosv1alpha1.TalosMachinePoolList
		machines talosv1alpha1.TalosMachineList
		configs  talosv1alpha1.TalosMachineConfigList
		live     []manifests.Object
	)

	for _, list := range []client.ObjectList{&pools, &machines, &configs} {
		if err := p.List(ctx, list, client.InNamespace(p.tc.Namespace)); err != nil {
			return nil, err
		}
	}

	add := func(kind string, obj client.Object) error {
		spec, err := specOf(obj)
		live = append(live, manifests.Object{File: "the cluster", Unstructured: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": talosv1alpha1.GroupVersion.String(), "kind": kind,
			"metadata": map[string]any{"name": obj.GetName(), "namespace": obj.GetNamespace()}, "spec": spec,
		}}})

		return err
	}

	err := add("TalosCluster", p.tc)

	for i := range pools.Items {
		err = errors.Join(err, add("TalosMachinePool", &pools.Items[i]))
	}

	for i := range machines.Items {
		err = errors.Join(err, add("TalosMachine", &machines.Items[i]))
	}

	for i := range configs.Items {
		err = errors.Join(err, add("TalosMachineConfig", &configs.Items[i]))
	}

	return func(objects []manifests.Object) ([]manifests.Object, error) {
		out := slices.Clone(objects)

		for _, one := range live {
			at := slices.IndexFunc(out, func(o manifests.Object) bool { return o.Key() == one.Key() })
			if at < 0 {
				out = append(out, one)

				continue
			}

			changed := out[at].DeepCopy()
			changed.Object["spec"] = over(changed.Object["spec"], one.Object["spec"])
			out[at].Unstructured = changed
		}

		return out, nil
	}, err
}

// over is what is there once a value is applied over another: the fields it does not name stay.
func over(value, there any) any {
	fields, isMap := value.(map[string]any)
	below, wasMap := there.(map[string]any)

	switch {
	case value == nil:
		return there
	case !isMap || !wasMap:
		return value
	}

	out := maps.Clone(below)
	for key, v := range fields {
		out[key] = over(v, below[key])
	}

	return out
}
