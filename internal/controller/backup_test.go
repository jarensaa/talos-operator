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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/catalog"
	"github.com/jarensaa/talos-operator/internal/talos/fake"
)

// An upgrade that waits for a backup its owner takes (docs/scope.md §8.5.4).
var _ = Describe("An upgrade that needs a recent backup", func() {
	const maxAge = 6 * time.Hour

	var h *rolloutHarness

	BeforeEach(func() { h = startRollout() })

	// takenAt records when the newest backup was taken, as whoever takes them would.
	takenAt := func(at string) {
		GinkgoHelper()

		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "etcd-offsite", Namespace: h.ns}}
		_, err := controllerutil.CreateOrUpdate(ctx, k8sClient, cm, func() error {
			cm.Data = map[string]string{"takenAt": at}

			return nil
		})
		Expect(err).NotTo(HaveOccurred())
	}

	ago := func(d time.Duration) string { return h.clock.Add(-d).UTC().Format(time.RFC3339) }

	require := func(before ...talosv1alpha1.BackedUpOperation) func(*talosv1alpha1.TalosCluster) {
		return func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled
			tc.Spec.Backup = &talosv1alpha1.Backup{
				RequiredBefore: before,
				MaxAge:         &metav1.Duration{Duration: maxAge},
				Object:         &talosv1alpha1.GateObject{APIVersion: "v1", Kind: "ConfigMap", Namespace: h.ns, Name: "etcd-offsite"},
				TakenAt:        "object.data.takenAt",
			}
		}
	}

	waits := func(says string) {
		GinkgoHelper()
		h.advance(time.Minute)

		Expect(h.operation()).To(BeNil())
		Expect(h.blocked()).NotTo(BeNil())
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonBackupNotRecent))
		Expect(h.blocked().Message).To(ContainSubstring(says))
	}

	It("starts a Talos upgrade once there is one, and never asks again while it runs", func() {
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			require("TalosUpgrade")(tc)
			tc.Spec.Versions.Talos = newerTalosVersion
		})

		waits("does not exist")
		Expect(condition(h.tc, talosv1alpha1.ConditionTalosUpToDate).Reason).To(Equal(talosv1alpha1.ReasonBackupNotRecent))

		takenAt("yesterday")
		waits("not a time in RFC 3339")
		Expect(h.blocked().Message).NotTo(ContainSubstring("yesterday"))

		old := ago(maxAge + time.Hour)
		takenAt(old)
		waits(old)

		takenAt(ago(-time.Hour))
		waits("in the future")
		Expect(h.scenario.CallsFor(fake.MethodImagePull)).To(BeEmpty())

		takenAt(ago(time.Hour))
		h.runUntil("the upgrade starts", h.started)
		h.advance(time.Second)
		Expect(h.blocked()).To(BeNil())

		// The backup gets old while the upgrade runs.
		takenAt(old)
		h.runUntil("worker-1 is rebooted", func() bool { return h.scenario.Down(workerAddr) })
		Expect(h.scenario.Boot(workerAddr)).To(BeTrue())
		h.runUntil("worker-2 is rebooted", func() bool { return h.scenario.Down(h.node(worker2).addr) })
	})

	It("asks Image Factory nothing while it waits", func() {
		factory := &catalog.Fake{}
		h.reconciler.Signers = factory
		h.scenario.UpdateNode(workerAddr, func(n *fake.Node) { n.SecureBoot = true })
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			require("TalosUpgrade")(tc)
			tc.Spec.Versions.Talos = newerTalosVersion
			tc.Spec.ConfigGeneration.Installer.SecureBoot = true
		})

		waits("does not exist")
		Expect(h.scenario.CallsFor(fake.MethodSecureBootDB)).To(BeEmpty(), "nor a node for its firmware's db")
		Expect(factory.Asked).To(BeZero())
	})

	It("starts a Kubernetes upgrade once there is one", func() {
		const patch = "1.37.1"

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			require("KubernetesUpgrade")(tc)
			tc.Spec.Versions.Kubernetes = patch
		})

		waits("does not exist")
		Expect(condition(h.tc, talosv1alpha1.ConditionKubernetesUpToDate).Reason).To(Equal(talosv1alpha1.ReasonBackupNotRecent))

		takenAt(ago(time.Minute))
		h.runUntil("the upgrade starts", h.started)
		Expect(h.operation().Type).To(Equal(talosv1alpha1.OperationKubernetesUpgrade))
	})

	It("holds up nothing it is not required before", func() {
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			require("KubernetesUpgrade")(tc)
			tc.Spec.Versions.Talos = newerTalosVersion
		})
		h.runUntil("the upgrade starts", h.started)
		Expect(h.operation().Type).To(Equal(talosv1alpha1.OperationTalosUpgrade))
	})

	It("says when upgrades are enabled and do not wait for one", func() {
		required := func() *metav1.Condition { return condition(h.tc, talosv1alpha1.ConditionBackupRequired) }
		h.advance(time.Minute)
		Expect(required()).To(BeNil(), "without upgrades there is nothing to say")

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled })
		h.advance(time.Minute)
		Expect(required().Status).To(Equal(metav1.ConditionFalse))
		Expect(required().Message).To(ContainSubstring("TalosUpgrade and KubernetesUpgrade"))

		h.updateCluster(require("TalosUpgrade"))
		h.advance(time.Minute)
		Expect(required().Status).To(Equal(metav1.ConditionFalse))
		Expect(required().Message).To(HavePrefix("KubernetesUpgrade starts"))

		h.updateCluster(require("TalosUpgrade", "KubernetesUpgrade"))
		h.advance(time.Minute)
		Expect(required().Status).To(Equal(metav1.ConditionTrue))
	})

	It("says at rest whether an upgrade would find one", func() {
		recent := func() *metav1.Condition { return condition(h.tc, talosv1alpha1.ConditionBackupRecent) }
		upgrades := func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled }

		h.updateCluster(upgrades)
		h.advance(time.Minute)
		Expect(recent()).To(BeNil(), "none is asked for")

		h.updateCluster(require("KubernetesUpgrade"))
		h.advance(time.Minute)
		Expect(recent().Status).To(Equal(metav1.ConditionFalse))
		Expect(recent().Message).To(ContainSubstring("does not exist"))

		takenAt(ago(maxAge - time.Hour))
		h.advance(time.Minute)
		Expect(recent().Status).To(Equal(metav1.ConditionTrue))
		Expect(recent().ObservedGeneration).To(Equal(h.tc.Generation))

		By("noticing that it got old, although nothing else changed")
		h.clock = h.clock.Add(2 * time.Hour)
		h.settle(nil)
		Expect(recent().Status).To(Equal(metav1.ConditionFalse))
		Expect(recent().Reason).To(Equal(talosv1alpha1.ReasonBackupNotRecent))

		By("saying nothing once upgrades are off")
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityDisabled })
		h.advance(time.Minute)
		Expect(recent()).To(BeNil())
	})

	It("is refused by the API server when it could never be met", func() {
		for _, spoil := range []func(*talosv1alpha1.Backup){
			func(b *talosv1alpha1.Backup) { b.MaxAge = &metav1.Duration{} },
			func(b *talosv1alpha1.Backup) { b.MaxAge = nil },
			func(b *talosv1alpha1.Backup) { b.RequiredBefore = nil },
			func(b *talosv1alpha1.Backup) { b.RequiredBefore, b.MaxAge = nil, nil },
			func(b *talosv1alpha1.Backup) { b.TakenAt = "" },
			func(b *talosv1alpha1.Backup) { b.Object, b.TakenAt = nil, "" },
			func(b *talosv1alpha1.Backup) { b.RequiredBefore = []talosv1alpha1.BackedUpOperation{"ConfigRollout"} },
		} {
			tc := h.tc.DeepCopy()
			require("TalosUpgrade")(tc)
			spoil(tc.Spec.Backup)
			Expect(k8sClient.Update(ctx, tc)).NotTo(Succeed())
		}
	})
})
