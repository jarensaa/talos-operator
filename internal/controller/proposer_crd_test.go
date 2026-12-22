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

package controller

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
)

// The controller of this kind is in internal/proposer, and tested there against a client without
// an API server. What only an API server does is here: the defaults, and what is refused.
var _ = Describe("The TalosProposer kind", func() {
	written := func(name string, change func(spec map[string]any)) *unstructured.Unstructured {
		spec := map[string]any{
			"clusterRef": map[string]any{"name": "my-cluster"},
			"flux":       map[string]any{"kustomizationRef": map[string]any{"name": "home"}},
			"github":     map[string]any{"app": map[string]any{"appID": int64(1), "installationID": int64(1)}},
		}
		change(spec)

		obj := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
		obj.SetGroupVersionKind(talosv1alpha1.GroupVersion.WithKind("TalosProposer"))
		obj.SetNamespace(metav1.NamespaceDefault)
		obj.SetName(name)

		return obj
	}

	It("fills in what is proposed unless something else is said", func() {
		obj := written("proposer-defaults", func(map[string]any) {})
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, obj)).To(Succeed()) })

		got := &talosv1alpha1.TalosProposer{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), got)).To(Succeed())
		Expect(got.Spec.GitHub.APIURL).To(Equal("https://api.github.com"))
		Expect(got.Spec.Propose.Record).To(HaveValue(BeTrue()))
		Expect(got.Spec.Propose.Migrations).To(HaveValue(BeTrue()))

		for _, versions := range []talosv1alpha1.ProposeVersions{got.Spec.Propose.Talos, got.Spec.Propose.Kubernetes} {
			Expect(versions.UpTo).To(Equal(talosv1alpha1.ProposeMinor))
			Expect(versions.MinimumAge.Duration).To(Equal(24 * time.Hour))
		}
	})

	DescribeTable("refuses", func(name string, change func(spec map[string]any)) {
		Expect(k8sClient.Create(ctx, written(name, change), client.DryRunAll)).NotTo(Succeed())
	},
		Entry("an API without TLS", "proposer-http", func(spec map[string]any) {
			spec["github"].(map[string]any)["apiURL"] = "http://git.example.com/api/v3" //nolint:forcetypeassert // made above
		}),
		Entry("a credential in the URL", "proposer-user", func(spec map[string]any) {
			spec["github"].(map[string]any)["apiURL"] = "https://someone@git.example.com/api/v3" //nolint:forcetypeassert // made above
		}),
		Entry("a negative age", "proposer-age", func(spec map[string]any) {
			spec["propose"] = map[string]any{"talos": map[string]any{"minimumAge": "-1h"}}
		}),
		Entry("no cluster", "proposer-none", func(spec map[string]any) { delete(spec, "clusterRef") }),
	)
})
