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
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/gates"
	"github.com/jarensaa/talos-operator/internal/plan"
)

// The rollout policy of a cluster as it stands in this pass (docs/scope.md §6.4): whether a
// maintenance window is open, and what the user's gates say. internal/plan decides what follows
// from it; this file only finds out.

// gateReadTimeout bounds the reading and evaluating of one gate.
const gateReadTimeout = 10 * time.Second

// policy evaluates spec.rollout's windows and gates. It also returns when the answer about the
// windows changes next, if it does: the cluster is looked at again then.
//
// Nothing here is an error of the pass. A window that cannot be understood and a gate that
// cannot be read are both answers: closed, with the reason.
func (r *TalosClusterReconciler) policy(ctx context.Context, tc *talosv1alpha1.TalosCluster) (plan.Policy, time.Time) {
	policy := plan.Policy{Paused: tc.Spec.Paused}

	// Timings under which a tried config could never be confirmed start nothing.
	if err := plan.TimingOf(tc.Spec.Rollout).Validate(); err != nil {
		policy.Invalid = "spec.rollout: " + err.Error()
	}

	windows := make([]plan.Window, 0, len(tc.Spec.Rollout.MaintenanceWindows))
	for _, w := range tc.Spec.Rollout.MaintenanceWindows {
		windows = append(windows, plan.Window{Schedule: w.Schedule, Duration: w.Duration.Duration, TimeZone: w.TimeZone})
	}

	window, changes, err := plan.Windows(windows, r.now())
	if !window.Open {
		policy.OutsideWindow, policy.WindowsInvalid = window.Reason, err != nil
	}

	for _, gate := range tc.Spec.Rollout.Gates {
		if why := r.gateClosed(ctx, gate); why != "" {
			policy.GateClosed = fmt.Sprintf("gate %s: %s", gate.Name, why)

			break
		}
	}

	return policy, changes
}

// gateClosed says why a gate is closed, or returns "" for one that is open: its object exists,
// could be read, and the expression is true of it.
func (r *TalosClusterReconciler) gateClosed(ctx context.Context, gate talosv1alpha1.RolloutGate) string {
	ctx, cancel := context.WithTimeout(ctx, gateReadTimeout)
	defer cancel()

	if err := gates.Check(gate.Expression); err != nil {
		return err.Error()
	}

	obj, what, why := r.readNamed(ctx, gate.Object)
	if why != "" {
		return why
	}

	open, err := gates.Evaluate(ctx, gate.Expression, obj)
	switch {
	case err != nil:
		return err.Error()
	case !open:
		return fmt.Sprintf("%s is false of %s", gate.Expression, what)
	}

	return ""
}

// noBackup says why there is no recent backup of etcd that an operation of this type may start
// on, or returns "" when there is one, or none is asked for. As with a gate, everything that
// keeps the time of the backup from being known is an answer: there is none.
func (r *TalosClusterReconciler) noBackup(ctx context.Context, tc *talosv1alpha1.TalosCluster, of talosv1alpha1.OperationType) string {
	if !tc.Spec.Backup.RequiredFor(of) {
		return ""
	}

	backup := tc.Spec.Backup

	const unknown = "spec.backup asks for a recent backup of etcd, and when the newest was taken is not known: "

	// The CRD asks for it; an object that never passed that validation has no backup recent enough.
	if backup.MaxAge == nil {
		return unknown + "maxAge is not set"
	}

	// Without an object to go by, the backups are the operator's own.
	if backup.Object == nil {
		if !backup.TakesEtcd() || tc.Status.Backup == nil || tc.Status.Backup.TakenAt == nil {
			return "spec.backup asks for a recent backup of etcd, and the operator has taken none yet"
		}

		return plan.BackupProblem(tc.Status.Backup.TakenAt.Time, backup.MaxAge.Duration, r.now())
	}

	ctx, cancel := context.WithTimeout(ctx, gateReadTimeout)
	defer cancel()

	if err := gates.CheckTime(backup.TakenAt); err != nil {
		return unknown + err.Error()
	}

	obj, what, why := r.readNamed(ctx, *backup.Object)
	if why != "" {
		return unknown + why
	}

	taken, err := gates.EvaluateTime(ctx, backup.TakenAt, obj)
	if err != nil {
		return unknown + what + ": " + err.Error()
	}

	return plan.BackupProblem(taken, backup.MaxAge.Duration, r.now())
}

// upgrades are the operations that may wait for a recent backup of etcd.
var upgrades = []talosv1alpha1.OperationType{talosv1alpha1.OperationTalosUpgrade, talosv1alpha1.OperationKubernetesUpgrade}

// reportBackupRecent owns BackupRecent. It runs at rest, and says before anybody asks for an upgrade
// what one would be told when it starts: whoever proposes one can wait for the backup first.
func (r *TalosClusterReconciler) reportBackupRecent(ctx context.Context, tc *talosv1alpha1.TalosCluster) {
	st, gen := &tc.Status, tc.Generation

	at := slices.IndexFunc(upgrades, tc.Spec.Backup.RequiredFor)
	if at < 0 || !tc.Spec.Management.MayUpgrade() {
		meta.RemoveStatusCondition(&st.Conditions, talosv1alpha1.ConditionBackupRecent)

		return
	}

	// What makes a backup recent is the same for both.
	if why := r.noBackup(ctx, tc, upgrades[at]); why != "" {
		setCondition(st, gen, talosv1alpha1.ConditionBackupRecent, metav1.ConditionFalse, talosv1alpha1.ReasonBackupNotRecent, why)

		return
	}

	setCondition(st, gen, talosv1alpha1.ConditionBackupRecent, metav1.ConditionTrue, talosv1alpha1.ReasonSucceeded,
		"the newest backup of etcd is recent enough for an upgrade to start")
}

// reportBackupRequired owns BackupRequired: an upgrade that starts whether or not there is a backup should
// not come as a surprise to whoever enabled upgrades.
func reportBackupRequired(tc *talosv1alpha1.TalosCluster) {
	if !tc.Spec.Management.MayUpgrade() {
		meta.RemoveStatusCondition(&tc.Status.Conditions, talosv1alpha1.ConditionBackupRequired)

		return
	}

	var without []string

	for _, of := range upgrades {
		if !tc.Spec.Backup.RequiredFor(of) {
			without = append(without, string(of))
		}
	}

	if len(without) > 0 {
		setCondition(&tc.Status, tc.Generation, talosv1alpha1.ConditionBackupRequired, metav1.ConditionFalse, talosv1alpha1.ReasonNotRequired,
			strings.Join(without, " and ")+" starts without asking for a recent backup of etcd; spec.backup makes it wait for one")

		return
	}

	setCondition(&tc.Status, tc.Generation, talosv1alpha1.ConditionBackupRequired, metav1.ConditionTrue, talosv1alpha1.ReasonRequired,
		"no upgrade starts unless the newest backup of etcd was taken within "+tc.Spec.Backup.MaxAge.Duration.String())
}

// readNamed reads the object a user named for the operator to look at. It returns what the object
// is called in a message, and why it could not be read, if it could not.
func (r *TalosClusterReconciler) readNamed(ctx context.Context, ref talosv1alpha1.GateObject) (obj map[string]any, what, why string) {
	what = fmt.Sprintf("%s %s", ref.Kind, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name})

	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return nil, what, fmt.Sprintf("apiVersion %q: %v", ref.APIVersion, err)
	}

	read := &unstructured.Unstructured{}
	read.SetGroupVersionKind(gv.WithKind(ref.Kind))

	// Uncached: a user may name any kind, and a cache would watch every object of it.
	switch err := r.apiReader().Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, read); {
	case err == nil:
		return read.Object, what, ""
	case apierrors.IsNotFound(err):
		return nil, what, what + " does not exist"
	case apierrors.IsForbidden(err):
		return nil, what, fmt.Sprintf("the operator may not read %s; grant it get on the kind in the chart's gates.rules", what)
	case meta.IsNoMatchError(err):
		return nil, what, fmt.Sprintf("the cluster has no kind %s in %s", ref.Kind, ref.APIVersion)
	default:
		logf.FromContext(ctx).Info("reading an object the spec names failed", "object", what, "error", err.Error())

		return nil, what, fmt.Sprintf("%s could not be read: %v", what, err)
	}
}
