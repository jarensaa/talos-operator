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
	"fmt"
	"net/netip"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/backup"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/talos"
	"github.com/jarensaa/talos-operator/internal/target"
)

// The backups of etcd the operator takes (docs/scope.md §8.5.4).

const (
	// backupTimeout bounds one backup, from the request for the snapshot to the last look at the bucket.
	backupTimeout = 30 * time.Minute
	// backupRecheck is how soon a backup that waits for an operation to end is looked at again.
	backupRecheck = time.Minute
	// maxBackupFailure bounds what is kept of why a backup failed.
	maxBackupFailure = 1024
)

// The keys of the Secret spec.backup.etcd.s3.credentialsSecret names.
const (
	backupAccessKeyID     = "accessKeyID"
	backupSecretAccessKey = "secretAccessKey"
	backupCA              = "ca.crt"
)

// EtcdBackupReconciler backs up etcd to the bucket spec.backup.etcd names. It is a controller of
// its own because a backup takes as long as the bucket takes, and a node that is being changed
// cannot wait for that. It writes status.backup and nothing else, and nobody else writes that.
type EtcdBackupReconciler struct {
	client.Client
	Resolver *target.Resolver
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

func (r *EtcdBackupReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}

// Reconcile takes a backup if one is due, and comes back when the next one is.
func (r *EtcdBackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	tc := &talosv1alpha1.TalosCluster{}
	if err := r.Get(ctx, req.NamespacedName, tc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !tc.Spec.Backup.TakesEtcd() || !tc.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	interval := tc.Spec.Backup.Etcd.Interval.Duration

	if wait := plan.NextBackup(backupRecord(tc), interval, r.now()); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, nil
	}

	// None is begun while nodes are being changed: the next one may be the member it is taken of.
	// An operation that failed may stay for days, and does not keep a backup from being taken.
	if op := tc.Status.Operation; op != nil && op.Failure == nil {
		return ctrl.Result{RequeueAfter: backupRecheck}, nil
	}

	original := tc.DeepCopy()
	began := r.now()

	done, err := r.take(ctx, tc, began)

	switch {
	case errors.Is(err, target.ErrKubernetesAPI) || ctx.Err() != nil:
		// Not a fact about the backup: the operator could not look, or is being stopped.
		return ctrl.Result{}, err
	case err != nil:
		if tc.Status.Backup == nil {
			tc.Status.Backup = &talosv1alpha1.BackupStatus{}
		}

		failure := &talosv1alpha1.BackupFailure{
			At: metav1.NewTime(r.now().Truncate(time.Second)), Message: clip(err.Error(), maxBackupFailure), Attempts: 1,
		}
		if before := tc.Status.Backup.Failure; before != nil {
			failure.Attempts = before.Attempts + 1
		}

		tc.Status.Backup.Failure = failure

		logf.FromContext(ctx).Info("the backup of etcd failed", "attempts", failure.Attempts, "error", failure.Message)
	default:
		tc.Status.Backup = done

		logf.FromContext(ctx).Info("etcd was backed up", "object", done.Object, "size", done.Size, "took", r.now().Sub(began).String())
	}

	// Only what this controller owns is in the patch, so it needs no version to be written on top of.
	if err := r.Status().Patch(ctx, tc, client.MergeFrom(original)); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Never at once, whatever the clock did meanwhile.
	return ctrl.Result{RequeueAfter: max(backupRecheck, plan.NextBackup(backupRecord(tc), interval, r.now()))}, nil
}

func backupRecord(tc *talosv1alpha1.TalosCluster) plan.BackupRecord {
	st := tc.Status.Backup
	if st == nil {
		return plan.BackupRecord{}
	}

	record := plan.BackupRecord{Taken: timeOf(st.TakenAt)}
	if f := st.Failure; f != nil {
		record.Failed, record.Attempts = f.At.Time, f.Attempts
	}

	return record
}

// take takes one backup. Everything it needs is looked up before etcd is asked for anything.
func (r *EtcdBackupReconciler) take(ctx context.Context, tc *talosv1alpha1.TalosCluster, at time.Time,
) (*talosv1alpha1.BackupStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, backupTimeout)
	defer cancel()

	spec := tc.Spec.Backup.Etcd

	to, err := backup.Recipients(spec.Recipients)
	if err != nil {
		return nil, fmt.Errorf("spec.backup.etcd: %w", err)
	}

	store, err := r.bucket(ctx, tc)
	if err != nil {
		return nil, err
	}

	node, err := r.member(ctx, tc)
	if err != nil {
		return nil, err
	}

	snapshotter, err := r.Resolver.ResolveSnapshotter(ctx, tc, talos.SelectOptions{})
	if err != nil {
		return nil, fmt.Errorf("connect to the Talos API: %w", err)
	}

	snapshot, err := snapshotter.EtcdSnapshot(ctx, node)
	if err != nil {
		return nil, err
	}

	defer snapshot.Close() //nolint:errcheck // read to its end, or given up

	name := fmt.Sprintf("%s%s/etcd-%s.db.age", spec.S3.Prefix, tc.Name, at.UTC().Format("20060102T150405Z"))

	size, err := backup.Save(ctx, store, name, snapshot, to)
	if err != nil {
		return nil, err
	}

	taken := metav1.NewTime(at.Truncate(time.Second))

	return &talosv1alpha1.BackupStatus{TakenAt: &taken, Object: name, Size: size}, nil
}

// bucket opens the bucket with the credentials its Secret holds now.
func (r *EtcdBackupReconciler) bucket(ctx context.Context, tc *talosv1alpha1.TalosCluster) (backup.Store, error) {
	s3 := tc.Spec.Backup.Etcd.S3
	secret := &corev1.Secret{}

	switch err := r.Get(ctx, client.ObjectKey{Namespace: tc.Namespace, Name: s3.CredentialsSecret}, secret); {
	case apierrors.IsNotFound(err):
		return nil, fmt.Errorf("the Secret %s with the bucket's credentials does not exist", s3.CredentialsSecret)
	case err != nil:
		return nil, fmt.Errorf("%w: read the bucket's credentials: %w", target.ErrKubernetesAPI, err)
	}

	for _, key := range []string{backupAccessKeyID, backupSecretAccessKey} {
		if len(secret.Data[key]) == 0 {
			return nil, fmt.Errorf("the Secret %s with the bucket's credentials has no %s", s3.CredentialsSecret, key)
		}
	}

	return backup.Bucket{
		Endpoint: s3.Endpoint, Region: s3.Region, Name: s3.Bucket, PathStyle: s3.PathStyle,
		AccessKeyID: string(secret.Data[backupAccessKeyID]), SecretAccessKey: string(secret.Data[backupSecretAccessKey]),
		CA: secret.Data[backupCA],
	}.Open()
}

// member chooses the control plane the snapshot is taken of, from what its TalosMachine says.
func (r *EtcdBackupReconciler) member(ctx context.Context, tc *talosv1alpha1.TalosCluster) (netip.Addr, error) {
	machines, err := machinesOf(ctx, r.Client, tc.Namespace, tc.Name)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("%w: %w", target.ErrKubernetesAPI, err)
	}

	var members []plan.BackupMember

	addresses := map[string]string{}

	for i := range machines {
		tm := &machines[i]
		if etcd := tm.Status.Etcd; tm.IsMember() && etcd != nil && etcd.MemberID != "" && !etcd.IsLearner {
			members = append(members, plan.BackupMember{
				Name: tm.Name, Ready: tm.Status.Talos != nil && tm.Status.Talos.Ready, Leader: etcd.Leader,
			})
			addresses[tm.Name] = tm.Spec.Address
		}
	}

	name, ok := plan.BackupFrom(members, backupRecord(tc).Attempts)
	if !ok {
		return netip.Addr{}, errors.New("no control plane with an etcd member is known to be ready")
	}

	address, err := netip.ParseAddr(addresses[name])
	if err != nil {
		return netip.Addr{}, fmt.Errorf("the address of %s: %w", name, err)
	}

	return address, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *EtcdBackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		// Its own status, and everybody else's, is no reason to look again: time is.
		For(&talosv1alpha1.TalosCluster{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// What fails here is the Kubernetes API, after a backup as well as before one. A backup that
		// could not be written down is taken again, so not in a hurry.
		WithOptions(controller.Options{
			RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](backupRecheck, time.Hour),
		}).
		Named("etcdbackup").
		Complete(r)
}

// reportBackupCurrent owns BackupCurrent: whether the backups the operator takes succeed.
func reportBackupCurrent(tc *talosv1alpha1.TalosCluster, now time.Time) {
	if !tc.Spec.Backup.TakesEtcd() {
		meta.RemoveStatusCondition(&tc.Status.Conditions, talosv1alpha1.ConditionBackupCurrent)

		return
	}

	report := func(status metav1.ConditionStatus, reason, message string) {
		setCondition(&tc.Status, tc.Generation, talosv1alpha1.ConditionBackupCurrent, status, reason, message)
	}

	record := backupRecord(tc)
	newest := "etcd was never backed up"

	if !record.Taken.IsZero() {
		newest = "the newest backup of etcd was taken at " + record.Taken.UTC().Format(time.RFC3339)

		if !plan.BackupOverdue(record.Taken, tc.Spec.Backup.Etcd.Interval.Duration, now) {
			report(metav1.ConditionTrue, talosv1alpha1.ReasonSucceeded, newest)

			return
		}
	}

	switch {
	case record.Attempts > 0:
		report(metav1.ConditionFalse, talosv1alpha1.ReasonFailed, newest+": "+tc.Status.Backup.Failure.Message)
	case record.Taken.IsZero():
		report(metav1.ConditionUnknown, talosv1alpha1.ReasonAwaitingStatus, "the first backup of etcd was not taken yet")
	default:
		report(metav1.ConditionFalse, talosv1alpha1.ReasonOverdue, newest+", more than two intervals ago")
	}
}
