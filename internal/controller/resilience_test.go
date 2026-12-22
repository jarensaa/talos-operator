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
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/talos/fake"
)

// ownedBy is the owner of a pod that something brings back once it is evicted.
func ownedBy(name string) []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: name, UID: "aaaaaaaa-bbbb-4ccc-8ddd-0000000000aa", Controller: new(true),
	}}
}

// refusingEvictor evicts nothing: it answers for some pods with an error, and for the rest as if
// they went. It keeps who was asked.
type refusingEvictor struct {
	errs  map[string]error
	asked []string
}

func (e *refusingEvictor) Evict(_ context.Context, pod *corev1.Pod) error {
	e.asked = append(e.asked, pod.Name)

	return e.errs[pod.Name]
}

// What an upgrade that nobody watches gets through by itself (docs/scope.md §8.3).
var _ = Describe("An unattended Talos upgrade", func() {
	const otherTalosVersion = "v1.14.9"

	var h *rolloutHarness

	BeforeEach(func() { h = startRollout() })

	upgradeTo := func(version string) {
		GinkgoHelper()

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Versions.Talos = version
			tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled
		})
	}

	down := func(machine string) func() bool {
		return func() bool { return h.scenario.Down(h.node(machine).addr) }
	}

	cordoned := func(machine string) bool {
		GinkgoHelper()

		kube := &corev1.Node{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: h.node(machine).node}, kube)).To(Succeed())

		return kube.Spec.Unschedulable
	}

	healthy := func(machine string, yes bool) {
		h.scenario.UpdateNode(h.node(machine).addr, func(n *fake.Node) {
			n.UnhealthyWhen = nil
			if !yes {
				n.UnhealthyWhen = func([]byte) bool { return true }
			}
		})
	}

	goesOn := func() bool { return !h.failed() }

	completes := func(machine string) func() bool {
		return func() bool {
			return h.operation() != nil && len(h.operation().Completed) > 0 && h.operation().Completed[0] == machine
		}
	}

	addPod := func(name string, owners []metav1.OwnerReference) *corev1.Pod {
		GinkgoHelper()

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: h.ns, Labels: map[string]string{"app": name}, OwnerReferences: owners},
			Spec: corev1.PodSpec{
				NodeName: h.node(worker1).node, TerminationGracePeriodSeconds: new(int64),
				Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/app:1"}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())

		// The next spec has a node of the same name.
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)))).To(Succeed())
		})

		return pod
	}

	It("judges a node that comes back by what was installed, not by what the spec asks for since", func() {
		upgradeTo(newerTalosVersion)
		h.runUntil("worker-1 is rebooted", down(worker1))

		upgradeTo(otherTalosVersion)
		Expect(h.scenario.Boot(workerAddr)).To(BeTrue())
		h.runUntil("the operation ends or halts", func() bool { return h.failed() || len(h.tc.Status.History) > 0 })

		Expect(h.failed()).To(BeFalse())
		Expect(h.tc.Status.History[0].Completed).To(Equal([]string{worker1}))
		Expect(h.tc.Status.History[0].Outcome).To(Equal(talosv1alpha1.OperationSuperseded), "the rest is planned afresh")
		Expect(cordoned(worker1)).To(BeFalse())

		h.runUntil("the next upgrade starts", h.started)
		Expect(h.operation().Plan).To(ContainElement(worker1))
	})

	DescribeTable("tries again by itself what left the node as it was",
		func(method string, answer error, reason string) {
			h.scenario.FailNext(method, workerAddr, answer)
			upgradeTo(newerTalosVersion)
			h.runUntil("the upgrade halts", h.failed)

			failure := h.operation().Failure.DeepCopy()
			Expect(failure.Reason).To(Equal(reason))
			Expect(failure.RetryAt.Sub(failure.At.Time)).To(Equal(30 * time.Second))
			Expect(failure.Remediation).To(ContainSubstring("by itself"))

			h.settle(nil)
			Expect(h.operation().Failure.Token).To(Equal(failure.Token), "not before its time")

			h.scenario.FailNext(method, workerAddr, nil)
			h.runUntil("worker-1 is rebooted", down(worker1))
			Expect(h.operation().Current.Attempt).To(BeEquivalentTo(2))
		},
		Entry("a registry that is down for a moment", fake.MethodImagePull,
			status.Error(codes.NotFound, "error pulling image: unexpected status 503 Service Unavailable"), plan.FailImagePull),
		Entry("an install another replica began", fake.MethodInstall,
			status.Error(codes.FailedPrecondition, "another installation/upgrade is already in progress"), plan.FailInstall),
	)

	It("leaves to a human what Talos refuses for what it was asked", func() {
		h.scenario.FailNext(fake.MethodImagePull, workerAddr, status.Error(codes.InvalidArgument, "invalid image reference"))
		upgradeTo(newerTalosVersion)
		h.runUntil("the upgrade halts", h.failed)
		Expect(h.operation().Failure.RetryAt).To(BeNil())

		h.scenario.FailNext(fake.MethodImagePull, workerAddr, nil)
		h.advance(24 * time.Hour)
		Expect(h.failed()).To(BeTrue())
		Expect(h.scenario.CallsFor(fake.MethodImagePull)).To(HaveLen(1))
	})

	It("begins nothing by itself while it is paused", func() {
		h.scenario.FailNext(fake.MethodImagePull, workerAddr, status.Error(codes.Unknown, "no"))
		upgradeTo(newerTalosVersion)
		h.runUntil("the upgrade halts", h.failed)
		h.scenario.FailNext(fake.MethodImagePull, workerAddr, nil)

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Paused = true })
		h.advance(time.Hour)
		Expect(h.failed()).To(BeTrue())

		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Paused = false })
		h.runUntil("it goes on", goesOn)
	})

	It("outlasts another node that is unhealthy before anything was touched", func() {
		upgradeTo(newerTalosVersion)
		h.runUntil("worker-1 is up", h.stepIs(worker1, plan.StepPulling))
		healthy(worker2, false)
		h.runEvery(time.Minute, "the upgrade halts", h.failed)
		Expect(h.operation().Failure.Reason).To(Equal(plan.FailTimeout))
		Expect(h.operation().Failure.RetryAt).NotTo(BeNil())
		Expect(h.scenario.CallsFor(fake.MethodImagePull)).To(BeEmpty())

		healthy(worker2, true)
		h.runUntil("worker-1 is rebooted", down(worker1))
	})

	It("takes back a node that comes back late, once it was healthy for the soak", func() {
		upgradeTo(newerTalosVersion)
		h.runUntil("worker-1 is rebooted", down(worker1))
		h.runEvery(time.Minute, "the upgrade halts", h.failed)
		Expect(h.operation().Failure.RetryAt).To(BeNil(), "a node that was rebooted is not begun again")

		h.advance(time.Hour)
		Expect(h.failed()).To(BeTrue(), "it is still away")
		Expect(cordoned(worker1)).To(BeTrue())

		Expect(h.scenario.Boot(workerAddr)).To(BeTrue())
		h.settle(nil)
		Expect(h.failed()).To(BeTrue(), "it has yet to stay healthy")

		h.runUntil("worker-1 is done", completes(worker1))
		Expect(cordoned(worker1)).To(BeFalse())
		Expect(h.scenario.CallsFor(fake.MethodReboot)).To(HaveLen(1), "it is not rebooted again")
	})

	It("stays halted at a node that never gets healthy on the new system", func() {
		upgradeTo(newerTalosVersion)
		h.runUntil("worker-1 is rebooted", down(worker1))
		healthy(worker1, false)
		Expect(h.scenario.Boot(workerAddr)).To(BeTrue())
		h.runEvery(time.Minute, "the upgrade halts", h.failed)

		token := h.operation().Failure.Token
		h.advance(24 * time.Hour)
		Expect(h.failed()).To(BeTrue())
		Expect(h.operation().Failure.Token).To(Equal(token))
	})

	It("goes on without a node that fell back once a human leaves it out", func() {
		h.scenario.UpdateNode(workerAddr, func(n *fake.Node) { n.FallsBack = true })
		upgradeTo(newerTalosVersion)
		h.runUntil("worker-1 is rebooted", down(worker1))
		Expect(h.scenario.Boot(workerAddr)).To(BeTrue())
		h.runUntil("the upgrade halts", h.failed)
		Expect(h.operation().Failure.Reason).To(Equal(plan.FailFellBack))
		Expect(h.operation().Failure.RetryAt).To(BeNil())
		Expect(cordoned(worker1)).To(BeTrue())

		h.annotate(talosv1alpha1.AnnotationSkipMachine, h.operation().Failure.Token)
		h.runUntil("worker-2 is rebooted", down(worker2))
		Expect(cordoned(worker1)).To(BeFalse())
		Expect(h.operation().Skipped).To(Equal([]string{worker1}))
	})

	It("asks every pod to go, whatever became of the one before it, and names those that stay", func() {
		for _, name := range []string{"a-bad", "b-held", "c-good"} {
			addPod(name, ownedBy(name))
		}

		evictor := &refusingEvictor{errs: map[string]error{
			"a-bad":  apierrors.NewInternalError(errors.New("this pod has more than one PodDisruptionBudget")),
			"b-held": apierrors.NewTooManyRequests("the budget has nothing to give", 10),
		}}
		h.reconciler.Evictor = evictor

		upgradeTo(newerTalosVersion)
		h.runUntil("the pods are asked", func() bool { return len(evictor.asked) >= 3 })
		Expect(evictor.asked[:3]).To(ConsistOf("a-bad", "b-held", "c-good"))

		c := condition(h.tc, talosv1alpha1.ConditionTalosUpToDate)
		Expect(c.Message).To(And(ContainSubstring("holds 1 of them back"), ContainSubstring("a-bad"), ContainSubstring("more than one")))

		h.runEvery(time.Minute, "the drain times out", h.failed)
		Expect(h.operation().Failure.Reason).To(Equal(plan.FailDrainTimeout))
		Expect(h.operation().Failure.Message).To(ContainSubstring("b-held"))
		Expect(h.operation().Failure.RetryAt).To(BeNil(), "its node is cordoned")
	})

	It("takes nothing from a node with a pod that nothing would bring back", func() {
		bare := addPod("bare", nil)

		upgradeTo(newerTalosVersion)
		h.runUntil("worker-1 is up", h.stepIs(worker1, plan.StepPulling))
		h.advance(time.Minute)
		Expect(h.scenario.CallsFor(fake.MethodImagePull)).To(BeEmpty())
		Expect(cordoned(worker1)).To(BeFalse())
		Expect(condition(h.tc, talosv1alpha1.ConditionTalosUpToDate).Message).To(ContainSubstring(h.ns + "/bare"))

		h.runEvery(time.Minute, "the upgrade halts", h.failed)
		Expect(h.operation().Failure.Message).To(ContainSubstring("no controller"))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(bare), bare)).To(Succeed())

		Expect(k8sClient.Delete(ctx, bare)).To(Succeed())
		h.runUntil("worker-1 is rebooted", down(worker1))
	})

	It("does not evict a pod without a controller that came after the node was found drainable", func() {
		evictor := &refusingEvictor{}
		h.reconciler.Evictor = evictor

		held, refused, err := h.reconciler.evict(ctx, []corev1.Pod{*addPod("bare", nil), *addPod("app", ownedBy("app"))})
		Expect(err).NotTo(HaveOccurred())
		Expect(held).To(BeZero())
		Expect(refused).To(ConsistOf(ContainSubstring("bare")))
		Expect(evictor.asked).To(Equal([]string{"app"}))
	})

	It("names the budgets a drain may not get past before it cordons the node, and is not held up by them", func() {
		addPod("app", ownedBy("app"))

		budget := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: "never", Namespace: h.ns},
			Spec: policyv1.PodDisruptionBudgetSpec{
				MinAvailable: new(intstr.FromInt32(1)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "app"}},
			},
		}
		Expect(k8sClient.Create(ctx, budget)).To(Succeed())
		budget.Status = policyv1.PodDisruptionBudgetStatus{
			ObservedGeneration: budget.Generation, ExpectedPods: 1, CurrentHealthy: 1, DesiredHealthy: 1,
		}
		Expect(k8sClient.Status().Update(ctx, budget)).To(Succeed())

		upgradeTo(newerTalosVersion)
		h.runUntil("worker-1 is to be installed", h.stepIs(worker1, plan.StepInstalling))
		Expect(cordoned(worker1)).To(BeFalse())
		Expect(drain(h.recorder)).To(ContainElement(And(ContainSubstring(eventDrainMayStall), ContainSubstring(h.ns+"/never"))))

		h.runUntil("worker-1 is cordoned", func() bool { return cordoned(worker1) })
	})
})
