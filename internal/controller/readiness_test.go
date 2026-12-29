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
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/siderolabs/talos/pkg/machinery/config"
	talosmachine "github.com/siderolabs/talos/pkg/machinery/config/machine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/talos"
	"github.com/jarensaa/talos-operator/internal/talos/fake"
)

// What the releases ask of a cluster before and after an upgrade (docs/scope.md §15.3, §16.3).
var _ = Describe("What a release asks for", func() {
	const (
		nextTalos = "v1.15.0"
		ipvs      = "apiVersion: v1alpha1\nkind: KubeProxyConfig\nmode: ipvs\n"
	)

	var h *rolloutHarness

	BeforeEach(func() { h = startRollout() })

	readiness := func() *talosv1alpha1.Readiness {
		GinkgoHelper()
		Expect(h.tc.Status.Readiness).NotTo(BeNil())

		return h.tc.Status.Readiness
	}

	ids := func(items []talosv1alpha1.ReadinessItem) []string {
		out := make([]string, 0, len(items))
		for _, i := range items {
			out = append(out, i.ID)
		}

		return out
	}

	upToDate := func() *metav1.Condition {
		GinkgoHelper()

		c := condition(h.tc, talosv1alpha1.ConditionTalosUpToDate)
		Expect(c).NotTo(BeNil())

		return c
	}

	// mayConfigureNetwork is a workload that could use IPVS in a network of its own.
	mayConfigureNetwork := func(mutate func(pod *corev1.PodSpec)) string {
		GinkgoHelper()

		job := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: "balances", Namespace: h.tc.Namespace}}
		job.Spec.Schedule = "0 3 * * *"
		job.Spec.JobTemplate.Spec.Template.Spec = corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{Name: "a", Image: "registry.example.com/a:1", SecurityContext: &corev1.SecurityContext{
				Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"NET_ADMIN"}}}}},
		}

		if mutate != nil {
			mutate(&job.Spec.JobTemplate.Spec.Template.Spec)
		}

		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, job))).To(Succeed()) })

		// The workloads were listed when the cluster came to rest, and are again after a while.
		h.clock = h.clock.Add(workloadsInterval)

		return job.Namespace + "/" + job.Name
	}

	everyNode := func(mutate func(role talosmachine.Type, n *fake.Node)) {
		for _, n := range rolloutNodes {
			role := talosmachine.TypeWorker
			if n.role == talosv1alpha1.MachineRoleControlPlane {
				role = talosmachine.TypeControlPlane
			}

			h.scenario.UpdateNode(n.addr, func(n *fake.Node) { mutate(role, n) })
		}
	}

	runTalos := func(version string) {
		everyNode(func(_ talosmachine.Type, n *fake.Node) { n.Version.Tag = version })
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Versions.Talos = version })
		h.settle(nil)
		// The config follows: it names the installer the nodes now run.
		h.runUntil("the config follows", func() bool { return h.idle() && h.inSync().Status == metav1.ConditionTrue })
		h.settle(nil)
	}

	It("is said at rest, before anybody asks for the version", func() {
		h.settle(nil)

		Expect(readiness().TalosMinor).To(Equal("v1.14"))
		Expect(readiness().TalosMinorSince).To(BeNil(), "nobody saw the nodes come to it")
		Expect(readiness().Migrations).To(BeEmpty())

		next := readiness().Talos
		Expect(next.Minor).To(Equal("v1.15"))
		Expect(next.State).To(Equal(talosv1alpha1.ReadinessReady))
		Expect(next.Findings).To(BeEmpty())
		Expect(next.Unread).To(BeEmpty())
		Expect(next.Acknowledge).To(BeEmpty(), "no node has an IPVS service, and no workload could have one of its own")
		Expect(ids(next.Notes)).To(ConsistOf("talos-1.15/image-gc"))

		Expect(readiness().Kubernetes).To(BeNil(), "Talos 1.14 runs no Kubernetes newer than the cluster's")
		Expect(h.scenario.CallsFor(fake.MethodKubernetesUpgradeChecks)).To(BeEmpty())

		By("writing nothing while nothing changes")
		before := h.tc.ResourceVersion
		h.advance(10 * time.Minute)
		Expect(h.tc.ResourceVersion).To(Equal(before))
	})

	It("asks about /etc/kubernetes only where a workload mounts it", func() {
		const asked = "talos-1.15/etc-kubernetes"

		job := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: "reads-the-node", Namespace: h.tc.Namespace}}
		job.Spec.Schedule = "0 3 * * *"
		job.Spec.JobTemplate.Spec.Template.Spec = corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: "a", Image: "registry.example.com/a:1"}},
			Volumes: []corev1.Volume{{Name: "a", VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/etc/kubernetes"}}}},
		}
		// What this cluster mounts is not this spec's alone to say, and so is asked by name.
		who := h.tc.Namespace + "/" + job.Name

		h.scenario.UpdateNode(cpAddr, func(n *fake.Node) { n.SELinuxEnforcing = true })
		h.settle(nil)
		Expect(ids(readiness().Talos.Acknowledge)).NotTo(ContainElement(asked))

		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, job))).To(Succeed()) })

		h.clock = h.clock.Add(workloadsInterval)
		h.settle(nil)

		next := readiness().Talos.Acknowledge
		at := slices.IndexFunc(next, func(i talosv1alpha1.ReadinessItem) bool { return i.ID == asked })
		Expect(at).To(BeNumerically(">=", 0), "%v", next)
		Expect(next[at].Message).To(ContainSubstring(who + " (/etc/kubernetes)"))
		Expect(next[at].Machines).To(Equal([]string{cp1Machine}))

		By("not asking where SELinux only watches")
		h.scenario.UpdateNode(cpAddr, func(n *fake.Node) { n.SELinuxEnforcing = false })
		h.settle(nil)
		Expect(ids(readiness().Talos.Acknowledge)).NotTo(ContainElement(asked))
	})

	It("asks about IPVS only for a workload that could use it where no node shows it", func() {
		who := mayConfigureNetwork(nil)
		h.settle(nil)

		next := readiness().Talos
		Expect(next.State).To(Equal(talosv1alpha1.ReadinessAcknowledge))
		Expect(ids(next.Acknowledge)).To(ConsistOf("talos-1.15/ipvs"))
		Expect(next.Acknowledge[0].Message).To(ContainSubstring(who))
	})

	It("does not ask about one on the host's network, whose services the nodes show", func() {
		mayConfigureNetwork(func(pod *corev1.PodSpec) { pod.HostNetwork = true })
		h.settle(nil)
		Expect(readiness().Talos.Acknowledge).To(BeEmpty())
	})

	It("refuses the upgrade while a node has IPVS services and nothing loads the modules", func() {
		h.scenario.UpdateNode(workerAddr, func(n *fake.Node) { n.IPVS = []string{"rr"} })
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Versions.Talos = nextTalos
			tc.Spec.Versions.Acknowledged = []string{"talos-1.15/ipvs"}
			tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled
		})
		h.advance(time.Minute)

		Expect(h.operation()).To(BeNil())
		Expect(upToDate().Reason).To(Equal(talosv1alpha1.ReasonIncompatible), upToDate().Message)
		Expect(ids(readiness().Talos.Findings)).To(Equal([]string{"talos-1.15/ipvs-in-use"}))
		Expect(readiness().Talos.Findings[0].Message).To(ContainSubstring("ip_vs, ip_vs_rr"))

		By("waiting while a node does not say")
		h.scenario.UpdateNode(workerAddr, func(n *fake.Node) { n.IPVS = nil })
		h.scenario.FailNext(fake.MethodIPVSSchedulers, workerAddr, status.Error(codes.PermissionDenied, "refused"))
		h.advance(time.Minute)
		Expect(h.operation()).To(BeNil())
		Expect(upToDate().Reason).To(Equal(talosv1alpha1.ReasonUnverified), upToDate().Message)

		By("going on once every node says that it has none")
		h.scenario.FailNext(fake.MethodIPVSSchedulers, workerAddr, nil)
		h.settle(h.started)
		Expect(h.operation().Type).To(Equal(talosv1alpha1.OperationTalosUpgrade))
	})

	It("holds the upgrade of every node until somebody acknowledged it", func() {
		mayConfigureNetwork(nil)
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Versions.Talos = nextTalos
			tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled
		})
		h.advance(time.Minute)

		Expect(h.operation()).To(BeNil())
		Expect(upToDate().Reason).To(Equal(talosv1alpha1.ReasonAcknowledgementRequired), upToDate().Message)
		Expect(upToDate().Message).To(ContainSubstring("talos-1.15/ipvs"))
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonAcknowledgementRequired))

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Versions.Acknowledged = ids(readiness().Talos.Acknowledge)
		})
		h.settle(h.started)
		Expect(h.operation().Type).To(Equal(talosv1alpha1.OperationTalosUpgrade))
	})

	It("refuses the upgrade for what has to be changed first, on whichever node", func() {
		everyNode(func(role talosmachine.Type, n *fake.Node) {
			if role == talosmachine.TypeControlPlane {
				n.Config.Active = liveConfig(role, ipvs)
			}
		})
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Versions.Talos = nextTalos
			tc.Spec.Versions.Acknowledged = []string{"talos-1.15/ipvs"}
			tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled
		})
		h.advance(time.Minute)

		Expect(h.operation()).To(BeNil())
		Expect(upToDate().Reason).To(Equal(talosv1alpha1.ReasonIncompatible), upToDate().Message)
		Expect(upToDate().Message).To(ContainSubstring("talos-1.15/ipvs-kube-proxy (" + cp1Machine + ")"))
		Expect(readiness().Talos.State).To(Equal(talosv1alpha1.ReadinessActionRequired))
		Expect(ids(readiness().Talos.Findings)).To(Equal([]string{"talos-1.15/ipvs-kube-proxy"}))
	})

	It("refuses the upgrade while a volume that would keep the kubelet from starting is not ready", func() {
		const volume = "apiVersion: v1alpha1\nkind: UserVolumeConfig\nname: data\n" +
			"provisioning:\n  diskSelector: {match: disk.transport == \"nvme\"}\n  minSize: 1GiB\n  maxSize: 2GiB\n" +
			"encryption:\n  provider: luks2\n  keys: [{slot: 0, tpm: {}}]\n"

		phase := func(phase string) {
			everyNode(func(role talosmachine.Type, n *fake.Node) {
				if role == talosmachine.TypeControlPlane {
					n.Config.Active = liveConfig(role, volume)
					n.Volumes = []talos.Volume{{Name: "u-data", Phase: phase}}
				}
			})
			h.settle(nil)
		}

		phase("waiting")
		Expect(ids(readiness().Talos.Findings)).To(Equal([]string{"talos-1.15/tpm-volumes"}))
		Expect(readiness().Talos.Findings[0].Message).To(ContainSubstring("u-data"))

		phase("ready")
		Expect(readiness().Talos.Findings).To(BeEmpty())
		Expect(readiness().Talos.Unread).To(BeEmpty())
	})

	It("looks ahead at the next Kubernetes minor now and then, once Talos runs it", func() {
		h.scenario.SetRemovedInKubernetes("1.38.0", "kubelet on w-1 is started with --old, which the new version removed")
		runTalos(nextTalos)

		next := readiness().Kubernetes
		Expect(next).NotTo(BeNil())
		Expect(next.Minor).To(Equal("1.38"))
		Expect(next.State).To(Equal(talosv1alpha1.ReadinessActionRequired))
		Expect(ids(next.Findings)).To(ContainElement("kubernetes-1.38/removed"))
		Expect(ids(next.Acknowledge)).To(ContainElement("kubernetes-1.38/env-files"))
		Expect(readiness().Talos).To(BeNil(), "there is no Talos after it that this operator supports")

		asked := len(h.scenario.CallsFor(fake.MethodKubernetesUpgradeChecks))
		h.advance(10 * time.Minute)
		Expect(h.scenario.CallsFor(fake.MethodKubernetesUpgradeChecks)).To(HaveLen(asked), "the nodes are not read again in every pass")

		h.scenario.SetRemovedInKubernetes("1.38.0")
		h.clock = h.clock.Add(aheadRetry)
		h.settle(nil)
		Expect(ids(readiness().Kubernetes.Findings)).NotTo(ContainElement("kubernetes-1.38/removed"))
	})

	It("keeps the config in the form a node can go back to for a day after the upgrade", func() {
		pending := func() *metav1.Condition { return condition(h.tc, talosv1alpha1.ConditionMigrationsPending) }

		everyNode(func(role talosmachine.Type, n *fake.Node) {
			n.Config.Active = liveConfigAt(config.TalosVersion1_13, role)
		})
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.ConfigGeneration.VersionContract = "v1.13" })
		runTalos("v1.13.9")
		Expect(readiness().TalosMinorSince).To(BeNil())
		Expect(pending().Status).To(Equal(metav1.ConditionFalse), pending().Message)

		By("counting from when the last node came to it")
		h.scenario.UpdateNode(workerAddr, func(n *fake.Node) { n.Version.Tag = talosVersion })
		h.settle(nil)
		Expect(readiness().TalosMinor).To(Equal("v1.13"))

		runTalos(talosVersion)
		Expect(readiness().TalosMinor).To(Equal("v1.14"))
		Expect(readiness().TalosMinorSince).NotTo(BeNil())
		Expect(readiness().Migrations).To(HaveLen(1))
		Expect(readiness().Migrations[0].ID).To(Equal("talos-1.14/version-contract"))
		Expect(readiness().Migrations[0].NotBefore.Time).To(Equal(readiness().TalosMinorSince.Add(plan.DefaultMigrationDelay)))
		Expect(pending().Status).To(Equal(metav1.ConditionTrue))
		Expect(pending().Reason).To(Equal(talosv1alpha1.ReasonMigrationDelayed))

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.ConfigGeneration.VersionContract = "v1.14" })
		h.advance(time.Minute)
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonMigrationDelayed), h.blocked().Message)
		Expect(readiness().Migrations).To(BeEmpty(), "the spec asks for it")

		By("then letting it go on to what stands in its way otherwise")
		h.clock = h.clock.Add(plan.DefaultMigrationDelay)
		h.settle(nil)
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonRequiresReinstall), h.blocked().Message)

		By("or at once, for who does not want to wait")
		h.clock = h.clock.Add(-plan.DefaultMigrationDelay)
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Rollout.MigrationDelay = &metav1.Duration{} })
		h.settle(nil)
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonRequiresReinstall), h.blocked().Message)
	})
})
