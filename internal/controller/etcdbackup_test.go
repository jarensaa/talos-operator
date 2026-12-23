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
	"encoding/pem"
	"io"
	"net/http/httptest"
	"time"

	"filippo.io/age"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/backup/backuptest"
	"github.com/jarensaa/talos-operator/internal/talos/fake"
)

// The backups of etcd the operator takes (docs/scope.md §8.5.4).
var _ = Describe("Backing up etcd", func() {
	const (
		interval = 6 * time.Hour
		database = "every secret of the cluster"
	)

	var (
		h      *rolloutHarness
		bucket *backuptest.Server
		web    *httptest.Server
		key    *age.HybridIdentity
	)

	BeforeEach(func() {
		h = startRollout()

		for _, n := range rolloutNodes {
			h.scenario.UpdateNode(n.addr, func(f *fake.Node) { f.Snapshot = backuptest.Snapshot([]byte(database)) })
		}

		bucket = &backuptest.Server{Bucket: "etcd"}
		web = httptest.NewTLSServer(bucket)
		DeferCleanup(web.Close)

		var err error
		key, err = age.GenerateHybridIdentity()
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "bucket", Namespace: h.ns},
			Data: map[string][]byte{
				backupAccessKeyID: []byte(backuptest.AccessKeyID), backupSecretAccessKey: []byte("generated-for-the-test"),
				backupCA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: web.Certificate().Raw}),
			},
		})).To(Succeed())
	})

	takeBackups := func(tc *talosv1alpha1.TalosCluster) {
		tc.Spec.Backup = &talosv1alpha1.Backup{Etcd: &talosv1alpha1.EtcdBackup{
			Interval: metav1.Duration{Duration: interval}, Recipients: []string{key.Recipient().String()},
			S3: talosv1alpha1.S3Bucket{
				Endpoint: web.URL, Bucket: "etcd", Region: "us-east-1", Prefix: "nightly/", PathStyle: true, CredentialsSecret: "bucket",
			},
		}}
	}

	// look runs the controller once, and returns how long it waits before it looks again.
	look := func() time.Duration {
		GinkgoHelper()

		r := &EtcdBackupReconciler{Client: k8sClient, Resolver: h.reconciler.Resolver, Now: func() time.Time { return h.clock }}
		result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(h.tc)})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(h.tc), h.tc)).To(Succeed())

		return result.RequeueAfter
	}

	snapshots := func() []fake.Call { return h.scenario.CallsFor(fake.MethodEtcdSnapshot) }

	current := func() *metav1.Condition {
		GinkgoHelper()
		h.settle(nil)

		return condition(h.tc, talosv1alpha1.ConditionBackupCurrent)
	}

	It("puts an encrypted snapshot into the bucket every interval", func() {
		Expect(look()).To(BeZero())
		Expect(snapshots()).To(BeEmpty(), "nothing asks for backups")
		Expect(current()).To(BeNil())

		h.updateCluster(takeBackups)
		Expect(current().Status).To(Equal(metav1.ConditionUnknown))

		took := h.clock
		Expect(look()).To(Equal(interval))

		name := "nightly/" + h.tc.Name + "/etcd-" + took.UTC().Format("20060102T150405Z") + ".db.age"
		Expect(bucket.Names()).To(Equal([]string{name}))

		st := h.tc.Status.Backup
		Expect(st.TakenAt.Time.Equal(took)).To(BeTrue())
		Expect(st.Object).To(Equal(name))
		Expect(st.Size).To(BeEquivalentTo(len(bucket.Object(name))))
		Expect(st.Failure).To(BeNil())
		Expect(current().Status).To(Equal(metav1.ConditionTrue))

		plain, err := age.Decrypt(bytes.NewReader(bucket.Object(name)), key)
		Expect(err).NotTo(HaveOccurred())
		Expect(io.ReadAll(plain)).To(Equal(backuptest.Snapshot([]byte(database))))

		h.clock = h.clock.Add(interval - time.Minute)
		Expect(look()).To(Equal(time.Minute))
		Expect(snapshots()).To(HaveLen(1), "not before the interval has passed")

		h.clock = h.clock.Add(time.Minute)
		look()
		Expect(bucket.Names()).To(HaveLen(2), "and the first is left where it is")
	})

	It("takes them while the operator only observes", func() {
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Management = talosv1alpha1.Management{Config: talosv1alpha1.ConfigManagementObserve}
			takeBackups(tc)
		})
		look()
		Expect(bucket.Names()).To(HaveLen(1))
	})

	It("says why one failed, tries again ever later, and says so once the newest is too old", func() {
		h.updateCluster(takeBackups)
		look()

		h.clock = h.clock.Add(interval)
		bucket.Fail("QuotaExceeded")
		Expect(look()).To(Equal(5 * time.Minute))
		Expect(h.tc.Status.Backup.Failure.Attempts).To(BeEquivalentTo(1))
		Expect(h.tc.Status.Backup.Failure.Message).To(ContainSubstring("refused by the test's bucket"))
		Expect(h.tc.Status.Backup.TakenAt).NotTo(BeNil(), "the backup there is stays on record")
		Expect(current().Status).To(Equal(metav1.ConditionTrue), "one failure is no reason to raise an alarm")

		Expect(look()).To(Equal(5 * time.Minute))
		Expect(snapshots()).To(HaveLen(2), "it is not tried again at once")

		h.clock = h.clock.Add(5 * time.Minute)
		Expect(look()).To(Equal(10 * time.Minute))

		h.clock = h.clock.Add(interval)
		Expect(current().Status).To(Equal(metav1.ConditionFalse))
		Expect(current().Reason).To(Equal(talosv1alpha1.ReasonFailed))

		bucket.Fail("")
		look()
		Expect(h.tc.Status.Backup.Failure).To(BeNil())
		Expect(current().Status).To(Equal(metav1.ConditionTrue))
	})

	It("stores nothing of a snapshot that is not whole", func() {
		for _, n := range rolloutNodes {
			h.scenario.UpdateNode(n.addr, func(f *fake.Node) { f.Snapshot = f.Snapshot[:len(f.Snapshot)-1] })
		}

		h.updateCluster(takeBackups)
		look()
		Expect(h.tc.Status.Backup.Failure.Message).To(ContainSubstring("not whole"))
		Expect(bucket.Names()).To(BeEmpty())
		Expect(bucket.Unfinished()).To(BeZero())
	})

	It("asks etcd for nothing when there is nowhere to put it", func() {
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			takeBackups(tc)
			tc.Spec.Backup.Etcd.S3.CredentialsSecret = "no-such-secret"
		})
		look()
		Expect(h.tc.Status.Backup.Failure.Message).To(ContainSubstring("no-such-secret"))
		Expect(snapshots()).To(BeEmpty())
	})

	It("begins none while nodes are being changed", func() {
		h.setPoolConfig(talosv1alpha1.MachineRoleWorker, labelConfig("one"))
		h.runUntil("the rollout starts", h.started)
		h.updateCluster(takeBackups)

		Expect(look()).To(Equal(time.Minute))
		Expect(snapshots()).To(BeEmpty())

		h.runUntil("the rollout ends", h.idle)
		look()
		Expect(bucket.Names()).To(HaveLen(1))
	})

	It("lets an upgrade that needs a recent backup go by its own", func() {
		h.updateCluster(func(tc *talosv1alpha1.TalosCluster) {
			takeBackups(tc)
			tc.Spec.Backup.RequiredBefore = []talosv1alpha1.BackedUpOperation{"TalosUpgrade", "KubernetesUpgrade"}
			tc.Spec.Backup.MaxAge = &metav1.Duration{Duration: interval + time.Hour}
			tc.Spec.Management.Upgrades = talosv1alpha1.CapabilityEnabled
			tc.Spec.Versions.Talos = newerTalosVersion
		})
		h.advance(time.Minute)
		Expect(h.operation()).To(BeNil())
		Expect(h.blocked().Reason).To(Equal(talosv1alpha1.ReasonBackupNotRecent))
		Expect(h.blocked().Message).To(ContainSubstring("has taken none yet"))

		look()
		h.runUntil("the upgrade starts", h.started)
	})

	It("is refused by the API server when it could not work", func() {
		classical, err := age.GenerateX25519Identity() //nolint:staticcheck // what is to be refused
		Expect(err).NotTo(HaveOccurred())

		for _, spoil := range []func(*talosv1alpha1.Backup){
			func(b *talosv1alpha1.Backup) { b.Etcd.Recipients = nil },
			func(b *talosv1alpha1.Backup) { b.Etcd.Recipients = []string{classical.Recipient().String()} },
			func(b *talosv1alpha1.Backup) { b.Etcd.Recipients = []string{key.String()} },
			func(b *talosv1alpha1.Backup) { b.Etcd.Interval.Duration = time.Minute },
			func(b *talosv1alpha1.Backup) { b.Etcd.S3.Endpoint = "s3.example.com" },
			func(b *talosv1alpha1.Backup) {
				b.RequiredBefore, b.MaxAge = []talosv1alpha1.BackedUpOperation{"TalosUpgrade"}, &metav1.Duration{Duration: interval}
			},
		} {
			tc := h.tc.DeepCopy()
			takeBackups(tc)
			spoil(tc.Spec.Backup)

			err := k8sClient.Update(ctx, tc)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.backup"))
		}
	})
})
