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
	"bytes"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/siderolabs/talos/pkg/machinery/config"
	talosmachine "github.com/siderolabs/talos/pkg/machinery/config/machine"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/talos/fake"
)

// Raising the version contract (docs/scope.md §15.4). The nodes run a config of the 1.13 contract,
// which holds the cluster's identity in other places than one of the 1.14 contract does.
var _ = Describe("Raising the version contract", func() {
	const (
		// The default of 1.14 that only a reboot brings about. The spec leaves it out.
		noIsolation = "apiVersion: v1alpha1\nkind: SecurityProfileConfig\n$patch: delete\n"
		newForm     = "kind: KubeClusterConfig"
	)

	var h *rolloutHarness

	raise := func(contract string, documents ...string) {
		GinkgoHelper()

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.ConfigGeneration.VersionContract = contract
			tc.Spec.Config = nil

			for _, d := range documents {
				tc.Spec.Config = append(tc.Spec.Config, talosv1alpha1.ConfigSource{Inline: d})
			}
		})
		h.advance(time.Minute)
	}

	// A cluster that was adopted on Talos 1.13 and upgraded since: its contract stayed where it was.
	BeforeEach(func() {
		h = startRollout()

		for _, n := range rolloutNodes {
			role := talosmachine.TypeWorker
			if n.role == talosv1alpha1.MachineRoleControlPlane {
				role = talosmachine.TypeControlPlane
			}

			old := liveConfigAt(config.TalosVersion1_13, role)
			h.scenario.UpdateNode(n.addr, func(n *fake.Node) { n.Config.Active = old })
		}

		raise("v1.13")
		Expect(h.inSync().Status).To(Equal(metav1.ConditionTrue), h.inSync().Message)
		Expect(h.applies()).To(BeEmpty())
	})

	It("rolls the new form out once a human has approved what it brings along", func() {
		raise("v1.14", noIsolation)

		Expect(h.operation()).To(BeNil())
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonAwaitingApproval), h.blocked().Message)
		Expect(h.tc.Status.Approval.Machines).To(ContainElement(And(HavePrefix(cp1Machine), ContainSubstring("stored unencrypted"))))
		Expect(h.tc.Status.Approval.Machines).To(ContainElement(And(HavePrefix(worker1), ContainSubstring("VolumeConfig/EPHEMERAL"))))
		Expect(h.applies()).To(BeEmpty())

		h.annotate(talosv1alpha1.AnnotationApproveDiff, h.tc.Status.Approval.Hash)
		h.runUntil("the contract is raised", func() bool { return h.idle() && len(h.tc.Status.History) == 1 })
		h.settle(nil)

		Expect(h.tc.Status.History[0].Outcome).To(Equal(talosv1alpha1.OperationSucceeded), h.tc.Status.History[0].Message)
		Expect(h.inSync().Status).To(Equal(metav1.ConditionTrue), h.inSync().Message)

		for _, n := range rolloutNodes {
			Expect(bytes.Contains(h.scenario.Node(n.addr).Config.Active, []byte(newForm))).To(BeTrue(), n.name)
		}
	})

	It("goes on to the contract of 1.15, which moves etcd's authority", func() {
		for _, n := range rolloutNodes {
			role := talosmachine.TypeWorker
			if n.role == talosv1alpha1.MachineRoleControlPlane {
				role = talosmachine.TypeControlPlane
			}

			next := liveConfig(role)
			h.scenario.UpdateNode(n.addr, func(n *fake.Node) { n.Config.Active, n.Version.Tag = next, "v1.15.0" })
		}

		raise("v1.15")
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonMigrationDelayed), h.blocked().Message)

		h.advance(plan.DefaultMigrationDelay)
		h.runUntil("the contract is raised", func() bool { return h.idle() && len(h.tc.Status.History) == 1 })
		h.settle(nil)

		Expect(h.tc.Status.History[0].Outcome).To(Equal(talosv1alpha1.OperationSucceeded), h.tc.Status.History[0].Message)
		Expect(h.inSync().Status).To(Equal(metav1.ConditionTrue), h.inSync().Message)
		Expect(h.tc.Status.Readiness.Migrations).To(BeEmpty())
		Expect(string(h.scenario.Node(cpAddr).Config.Active)).To(ContainSubstring("kind: EtcdCAConfig"))
	})

	It("refuses it while the change also touches the cluster's identity", func() {
		raise("v1.14", noIsolation, "apiVersion: v1alpha1\nkind: KubeNetworkConfig\ndnsDomain: other.local\n")

		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonProtectedChange), h.blocked().Message)
		Expect(h.blocked().Message).To(ContainSubstring("KubeNetworkConfig"))
		Expect(h.blocked().Message).NotTo(ContainSubstring("KubeClusterConfig"), "what only moved is not what stands in the way")
		Expect(h.applies()).To(BeEmpty())
	})

	It("does not start while a node runs an older Talos than the contract", func() {
		h.scenario.UpdateNode(workerAddr, func(n *fake.Node) { n.Version.Tag = "v1.13.9" })
		raise("v1.14", noIsolation)

		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonAwaitingUpgrade))
		Expect(h.blocked().Message).To(ContainSubstring("newer than Talos v1.13.9"))
		Expect(h.applies()).To(BeEmpty())
	})
})
