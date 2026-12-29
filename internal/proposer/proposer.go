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

// Package proposer opens pull requests for the changes a cluster needs to its files, in the
// repository that Flux applies them from (docs/scope.md §16). It is a process of its own: it reads
// what the operator says in status and never writes an object but its own, it has no access to
// Talos or to any Secret, and it never merges. What comes next is decided in plan.PlanProposal,
// and where in the files it is written in package manifests.
package proposer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/version"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/catalog"
	"github.com/jarensaa/talos-operator/internal/githost"
	"github.com/jarensaa/talos-operator/internal/manifests"
	"github.com/jarensaa/talos-operator/internal/plan"
)

const (
	// DefaultInterval is how often the repository is looked at when nothing else brings a pass.
	DefaultInterval = 5 * time.Minute
	// passTimeout bounds one pass, questions to upstream included.
	passTimeout = 10 * time.Minute
)

// Reconciler reconciles a TalosProposer.
type Reconciler struct {
	client.Client
	// APIReader reads the Flux objects a proposer names: those two and no others.
	APIReader client.Reader
	// Source answers what exists upstream.
	Source catalog.Source
	// Key returns the GitHub App's private key.
	Key func() ([]byte, error)
	// HTTP is the client for the Git host; nil means one with a timeout.
	HTTP     *http.Client
	Interval time.Duration
	Now      func() time.Time

	mu    sync.Mutex
	hosts map[types.NamespacedName]*known
}

// known is what is kept between the passes of one proposer. Losing it costs a few requests.
type known struct {
	key  string
	host githost.Host
	// commit is what tree was read from.
	commit string
	tree   manifests.Tree
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}

func (r *Reconciler) interval() time.Duration {
	if r.Interval > 0 {
		return r.Interval
	}

	return DefaultInterval
}

// SetupWithManager registers the controller. A TalosCluster brings a pass when it comes to rest or
// has something new to ask for, not whenever its status changes.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	news := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok := e.ObjectOld.(*talosv1alpha1.TalosCluster)
		after, isCluster := e.ObjectNew.(*talosv1alpha1.TalosCluster)

		return ok && isCluster && (plan.ClusterWait(before) != plan.ClusterWait(after) || upgradesWait(before) != upgradesWait(after) ||
			!equality.Semantic.DeepEqual(before.Status.Readiness, after.Status.Readiness))
	}}

	return ctrl.NewControllerManagedBy(mgr).
		For(&talosv1alpha1.TalosProposer{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&talosv1alpha1.TalosCluster{}, handler.EnqueueRequestsFromMapFunc(r.proposersOf), builder.WithPredicates(news)).
		Named("talosproposer").
		Complete(r)
}

// upgradesWait is what holds up the upgrades of a cluster, of either product.
func upgradesWait(tc *talosv1alpha1.TalosCluster) [2]string {
	forTalos, _ := plan.UpgradeWait(tc, talosv1alpha1.ProposalTalos)
	forKubernetes, _ := plan.UpgradeWait(tc, talosv1alpha1.ProposalKubernetes)

	return [2]string{forTalos, forKubernetes}
}

func (r *Reconciler) proposersOf(ctx context.Context, cluster client.Object) []reconcile.Request {
	var list talosv1alpha1.TalosProposerList
	if err := r.List(ctx, &list, client.InNamespace(cluster.GetNamespace())); err != nil {
		logf.FromContext(ctx).Error(err, "which proposers are for the cluster could not be read")

		return nil
	}

	var out []reconcile.Request

	for _, tp := range list.Items {
		if tp.Spec.ClusterRef.Name == cluster.GetName() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&tp)})
		}
	}

	return out
}

// problem is why a pass ended early, for a condition.
type problem struct{ condition, reason, message string }

func (p *problem) Error() string { return p.message }

func stopped(condition, reason, format string, args ...any) error {
	return &problem{condition, reason, fmt.Sprintf(format, args...)}
}

// Reconcile implements reconcile.Reconciler.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, passTimeout)
	defer cancel()

	tp := &talosv1alpha1.TalosProposer{}
	if err := r.Get(ctx, req.NamespacedName, tp); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(req.NamespacedName)
		}

		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !tp.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	before := tp.DeepCopy()
	err := r.propose(ctx, tp)
	tp.Status.ObservedGeneration = tp.Generation

	var why *problem

	switch {
	case errors.As(err, &why):
		if why.condition != talosv1alpha1.ConditionReady {
			set(tp, why.condition, metav1.ConditionFalse, why.reason, why.message)
		}

		set(tp, talosv1alpha1.ConditionReady, metav1.ConditionFalse, why.reason, why.message)

		err = nil
	case err != nil:
		// It is retried. What the error says may come from the Git host or a build, and names files.
		set(tp, talosv1alpha1.ConditionReady, metav1.ConditionFalse, talosv1alpha1.ReasonFailed, err.Error())
	}

	if !equality.Semantic.DeepEqual(before.Status, tp.Status) {
		if patchErr := r.Status().Patch(ctx, tp, client.MergeFrom(before)); patchErr != nil {
			return ctrl.Result{}, errors.Join(err, client.IgnoreNotFound(patchErr))
		}
	}

	if err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: r.interval()}, nil
}

func set(tp *talosv1alpha1.TalosProposer, condition string, status metav1.ConditionStatus, reason, message string) {
	const most = 2000
	if len(message) > most {
		message = message[:most] + "…"
	}

	meta.SetStatusCondition(&tp.Status.Conditions, metav1.Condition{
		Type: condition, Status: status, Reason: reason, Message: message, ObservedGeneration: tp.Generation,
	})
}

func (r *Reconciler) forget(name types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.hosts, name)
}

// waits records that nothing is done now, and why. That is no failure.
func waits(tp *talosv1alpha1.TalosProposer, why string) {
	if tp.Status.Next != nil {
		tp.Status.Next.WaitingFor = why
	}

	set(tp, talosv1alpha1.ConditionReady, metav1.ConditionTrue, talosv1alpha1.ReasonAwaitingStatus, "nothing is proposed now: "+why)
}

// propose is one pass.
func (r *Reconciler) propose(ctx context.Context, tp *talosv1alpha1.TalosProposer) error {
	if tp.Spec.Suspend {
		return stopped(talosv1alpha1.ConditionReady, talosv1alpha1.ReasonSuspended, "spec.suspend is set")
	}

	tc := &talosv1alpha1.TalosCluster{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: tp.Namespace, Name: tp.Spec.ClusterRef.Name}, tc); err != nil {
		if apierrors.IsNotFound(err) {
			return stopped(talosv1alpha1.ConditionReady, talosv1alpha1.ReasonNotFound, "there is no TalosCluster %s", tp.Spec.ClusterRef.Name)
		}

		return err
	}

	// While something happens in the cluster nobody else is asked anything.
	if why := plan.ClusterWait(tc); why != "" {
		waits(tp, why)

		return nil
	}

	source, err := r.source(ctx, tp)
	if err != nil {
		return err
	}

	kept, err := r.host(tp, source)
	if err != nil {
		return err
	}

	host := kept.host

	if err := host.Access(ctx); err != nil {
		if githost.Unavailable(err) {
			return err
		}

		return stopped(talosv1alpha1.ConditionRepositoryWritable, talosv1alpha1.ReasonNotWritable, "%v", err)
	}

	// Before the branch, so that one that is merged in between is seen as merged only together
	// with what it changed.
	open, err := host.Open(ctx, prefix(tp, source))
	if err != nil {
		return err
	}

	branch, err := host.Branch(ctx, source.branch)
	if err != nil {
		return fmt.Errorf("the branch %s: %w", source.branch, err)
	}

	if !branch.Protected {
		return stopped(talosv1alpha1.ConditionRepositoryWritable, talosv1alpha1.ReasonBranchUnprotected,
			"the branch %s is not protected: whoever has the App's key could change the cluster without anybody looking", source.branch)
	}

	set(tp, talosv1alpha1.ConditionRepositoryWritable, metav1.ConditionTrue, talosv1alpha1.ReasonSucceeded,
		"the App may open pull requests, and the branch is protected")

	repo, err := kept.build(ctx, branch.Commit, source)
	if err != nil {
		return err
	}
	defer source.flux.Close() //nolint:errcheck // a temporary directory

	pass := &pass{
		Reconciler: r, tp: tp, tc: tc, host: host, source: source, base: branch.Commit, repo: repo, prefix: prefix(tp, source),
	}

	return pass.run(ctx, open)
}

// host returns the client of the repository, kept between passes with its token.
func (r *Reconciler) host(tp *talosv1alpha1.TalosProposer, source *source) (*known, error) {
	app := tp.Spec.GitHub.App
	key := fmt.Sprintf("%s %s %d %d", tp.Spec.GitHub.APIURL, source.repository, app.AppID, app.InstallationID)

	r.mu.Lock()
	defer r.mu.Unlock()

	name := client.ObjectKeyFromObject(tp)
	if kept := r.hosts[name]; kept != nil && kept.key == key {
		return kept, nil
	}

	if r.Key == nil {
		return nil, stopped(talosv1alpha1.ConditionRepositoryWritable, talosv1alpha1.ReasonNotWritable, "there is no private key of the App")
	}

	kept := &known{key: key, host: &githost.GitHub{
		API: tp.Spec.GitHub.APIURL, Repository: source.repository, AppID: app.AppID, InstallationID: app.InstallationID,
		Key: r.Key, Client: r.HTTP, Now: r.Now,
	}}

	if r.hosts == nil {
		r.hosts = map[types.NamespacedName]*known{}
	}

	r.hosts[name] = kept

	return kept, nil
}

// build reads and builds what the branch has.
func (k *known) build(ctx context.Context, commit string, source *source) (*manifests.Repository, error) {
	if k.commit != commit {
		tree, err := k.host.Tree(ctx, commit)
		if err != nil {
			return nil, fmt.Errorf("the files of the repository: %w", err)
		}

		k.commit, k.tree = commit, tree
	}

	repo, err := manifests.Open(ctx, k.tree, source.flux)
	if err != nil {
		return nil, stopped(talosv1alpha1.ConditionRepositoryMatchesCluster, talosv1alpha1.ReasonNotBuildable,
			"what Flux applies could not be built: %v", err)
	}

	return repo, nil
}

// remember returns when a release was first seen: now, if it was not before.
func remember(tp *talosv1alpha1.TalosProposer, now time.Time, kind talosv1alpha1.ProposalKind, v string) time.Time {
	for _, seen := range tp.Status.FirstSeen {
		if seen.Kind == kind && seen.Version == v {
			return seen.At.Time
		}
	}

	at := metav1.NewTime(now.Truncate(time.Second))
	tp.Status.FirstSeen = append(tp.Status.FirstSeen, talosv1alpha1.SeenRelease{Kind: kind, Version: v, At: at})

	return at.Time
}

// forgetReached forgets the releases that the repository has reached. One that a patch release
// came before is still to come, and keeps its time.
func forgetReached(tp *talosv1alpha1.TalosProposer, versions *talosv1alpha1.Versions) {
	tp.Status.FirstSeen = slices.DeleteFunc(tp.Status.FirstSeen, func(seen talosv1alpha1.SeenRelease) bool {
		has := versions.Talos
		if seen.Kind == talosv1alpha1.ProposalKubernetes {
			has = versions.Kubernetes
		}

		a, errA := version.ParseSemantic(seen.Version)
		b, errB := version.ParseSemantic(has)

		return errA != nil || errB != nil || !b.LessThan(a)
	})
}

// prefix begins the names of a proposer's branches. Two clusters of one repository may have the
// same name, and are told apart by where their files are.
func prefix(tp *talosv1alpha1.TalosProposer, source *source) string {
	return "talos-operator/" + tp.Spec.ClusterRef.Name + "-" +
		short(tp.Namespace, tp.Spec.ClusterRef.Name, source.flux.Path()) + "/"
}

func branchName(prefix, name string) string { return prefix + strings.ReplaceAll(name, "/", "-") }
