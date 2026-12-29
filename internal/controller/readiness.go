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
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/version"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/adopt"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/releases"
	"github.com/jarensaa/talos-operator/internal/render"
	"github.com/jarensaa/talos-operator/internal/talos"
)

// What the release records (internal/releases) say of a cluster: what stands before an upgrade
// that is asked for, and, at rest, before the next one and after the last (docs/scope.md §15.3,
// §16.3).

const (
	// aheadInterval is how often the checks of a Kubernetes upgrade nobody asked for are run
	// again, and aheadRetry how soon after they found something or failed.
	aheadInterval = 6 * time.Hour
	aheadRetry    = time.Hour
	// maxReadinessItems bounds what status holds of one release.
	maxReadinessItems = 64
)

// releaseMachines is what the records are asked about: the members, or those of them that only
// names. A machine is judged by the config its node has, which is what the new release starts
// with: an upgrade changes the system first and the config after it (docs/scope.md §7.3).
func (f *fleet) releaseMachines(ctx context.Context, only []string) []releases.Machine {
	out := make([]releases.Machine, 0, len(f.members))

	for i := range f.members {
		tm := &f.members[i]
		if only != nil && !slices.Contains(only, tm.Name) {
			continue
		}

		b := f.of(tm)
		m := releases.Machine{Name: tm.Name, ControlPlane: b.controlPlane()}

		switch {
		case b.node == nil:
			m.Unread = "it has no node"
		case len(b.node.activeConfig) == 0:
			m.Unread = "the node did not answer"
		default:
			m.SecureBoot, m.SELinuxEnforcing = b.node.secureBoot, b.node.selinuxEnforcing
			m.Volumes = volumePhases(tm.Status.Health)

			cfg, err := talos.ParseMachineConfig(b.node.activeConfig)
			if err != nil {
				m.Unread, m.Refused = err.Error(), err.Error()

				break
			}

			m.Config = cfg

			// What machinery says may quote a value, and a layer from a Secret holds one that must not
			// be repeated.
			if m.Refused = render.Refused(cfg); m.Refused != "" {
				if v, err := f.view(ctx, tm); err != nil || v.rendered == nil || v.withhold {
					m.Refused = "what it says of it may quote a Secret and is left out"
				}
			}
		}

		out = append(out, m)
	}

	return out
}

// volumePhases is the phase of every volume of a machine, or nil when not all are known: status
// holds only what was read, and only so many.
func volumePhases(health *talosv1alpha1.NodeHealth) map[string]string {
	if health == nil || len(health.Volumes) == 0 || len(health.Volumes) >= maxHealthEntries {
		return nil
	}

	out := make(map[string]string, len(health.Volumes))
	for _, v := range health.Volumes {
		out[v.Name] = v.Phase
	}

	return out
}

// releasePreflight is what stands before the Talos upgrade of the pending machines. Machines that
// are to go the same way are asked about together.
func (r *TalosClusterReconciler) releasePreflight(ctx context.Context, tc *talosv1alpha1.TalosCluster, obs observation, f *fleet,
	pending []string,
) plan.Release {
	type way struct{ from, to string }

	var (
		ways  []way
		names = map[way][]string{}
	)

	for _, name := range pending {
		m := f.of(f.member(name))
		if m.node == nil {
			continue
		}

		w := way{m.node.version, m.install.Version}
		if names[w] == nil {
			ways = append(ways, w)
		}

		names[w] = append(names[w], name)
	}

	var out plan.Release

	for _, w := range ways {
		found := releaseBlocks(r.beforeTalos(ctx, obs.reader, f, w.from, w.to, acknowledged(tc), f.releaseMachines(ctx, names[w])))
		out.Problems = append(out.Problems, found.Problems...)
		out.Unread = append(out.Unread, found.Unread...)

		for _, id := range found.Unacknowledged {
			if !slices.Contains(out.Unacknowledged, id) {
				out.Unacknowledged = append(out.Unacknowledged, id)
			}
		}
	}

	return out
}

func acknowledged(tc *talosv1alpha1.TalosCluster) []string {
	if tc.Spec.Versions == nil {
		return nil
	}

	return tc.Spec.Versions.Acknowledged
}

// releaseBlocks is a preflight as the planners take it.
func releaseBlocks(p releases.Preflight) plan.Release {
	var out plan.Release

	if p.Problem != "" {
		out.Problems = append(out.Problems, p.Problem)
	}

	for _, i := range p.Findings {
		out.Problems = append(out.Problems, i.String())
	}

	for _, i := range p.Unknown {
		out.Unread = append(out.Unread, i.String())
	}

	for _, i := range p.Acknowledge {
		out.Unacknowledged = append(out.Unacknowledged, i.ID)
	}

	return out
}

// observeMinor records when the last node came to the Talos minor the cluster runs. A minor the
// operator did not see begin has no time: it may have been any.
func (r *TalosClusterReconciler) observeMinor(tc *talosv1alpha1.TalosCluster, obs observation) {
	runs, err := version.ParseSemantic(running(obs).Talos)
	if err != nil {
		return
	}

	if tc.Status.Readiness == nil {
		tc.Status.Readiness = &talosv1alpha1.Readiness{}
	}

	ready := tc.Status.Readiness

	minor := fmt.Sprintf("v%d.%d", runs.Major(), runs.Minor())
	if ready.TalosMinor == minor {
		return
	}

	before, err := version.ParseGeneric(ready.TalosMinor)
	ready.TalosMinor, ready.TalosMinorSince = minor, nil

	if err == nil && before.LessThan(runs) {
		now := metav1.NewTime(r.now())
		ready.TalosMinorSince = &now
	}
}

// migrationsFrom is when changes that end the way back to the Talos minor before may be rolled
// out, or nil when that is now.
func (r *TalosClusterReconciler) migrationsFrom(tc *talosv1alpha1.TalosCluster) *metav1.Time {
	if tc.Status.Readiness == nil || tc.Status.Readiness.TalosMinorSince == nil {
		return nil
	}

	from := metav1.NewTime(tc.Status.Readiness.TalosMinorSince.Add(plan.TimingOf(tc.Spec.Rollout).MigrationDelay))
	if !from.After(r.now()) {
		return nil
	}

	return &from
}

// contractWait says why the contract the spec pins waits although every node runs that Talos: the
// nodes came to it so recently that going back may still be wanted, and the Talos they would go
// back to does not know its documents (docs/scope.md §15.3).
func (r *TalosClusterReconciler) contractWait(tc *talosv1alpha1.TalosCluster) string {
	from := r.migrationsFrom(tc)
	if from == nil || adopt.VersionContract(&tc.Spec) != tc.Status.Readiness.TalosMinor {
		return ""
	}

	return fmt.Sprintf("the nodes came to Talos %s only at %s, and a config of its contract could not be read by the one before, which "+
		"each could still go back to: it waits until %s (spec.rollout.migrationDelay)", tc.Status.Readiness.TalosMinor,
		tc.Status.Readiness.TalosMinorSince.UTC().Format(time.RFC3339), from.UTC().Format(time.RFC3339))
}

// reportReadiness owns status.readiness, but for the minor, and MigrationsPending. It runs at rest.
func (r *TalosClusterReconciler) reportReadiness(ctx context.Context, tc *talosv1alpha1.TalosCluster, obs observation, f *fleet) {
	current := running(obs)

	ready := tc.Status.Readiness
	if ready == nil || current.Talos == "" {
		return
	}

	machines := f.releaseMachines(ctx, nil)

	var asked talosv1alpha1.Versions
	if tc.Spec.Versions != nil {
		asked = *tc.Spec.Versions
	}

	ready.Talos, ready.Kubernetes = nil, nil

	if to := nextMinor(releases.Talos, current.Talos, asked.Talos); to != "" {
		if ok, _ := talos.SupportsTalos(to); ok {
			ready.Talos = readinessOf(minorOf(to), r.beforeTalos(ctx, obs.reader, f, current.Talos, to, asked.Acknowledged, machines))
		}
	}

	if current.Kubernetes != "" {
		to := strings.TrimPrefix(nextMinor(releases.Kubernetes, current.Kubernetes, ""), "v")
		if to != "" && talos.RunsKubernetes(current.Talos, to) == "" {
			found := releases.Before(releases.Kubernetes, current.Kubernetes, to, asked.Acknowledged, machines)
			r.lookAhead(ctx, tc, obs, plan.KubernetesHop{From: current.Kubernetes, To: to, Version: to}, &found)
			ready.Kubernetes = readinessOf(strings.TrimPrefix(minorOf(to), "v"), found)
		}
	}

	ready.Migrations = nil
	from := r.migrationsFrom(tc)

	for _, m := range releases.After(current.Talos, adopt.VersionContract(&tc.Spec)) {
		ready.Migrations = append(ready.Migrations, talosv1alpha1.Migration{ID: m.ID, Message: m.Message, NotBefore: from})
	}

	reportMigrations(tc)
}

func reportMigrations(tc *talosv1alpha1.TalosCluster) {
	st, gen := &tc.Status, tc.Generation

	if len(st.Readiness.Migrations) == 0 {
		setCondition(st, gen, talosv1alpha1.ConditionMigrationsPending, metav1.ConditionFalse, talosv1alpha1.ReasonUpToDate,
			"the spec asks for everything the Talos version the cluster runs wants changed after an upgrade")

		return
	}

	said := make([]string, 0, len(st.Readiness.Migrations))
	reason := talosv1alpha1.ReasonPlanned

	for _, m := range st.Readiness.Migrations {
		said = append(said, m.ID+": "+m.Message)

		if m.NotBefore != nil {
			reason = talosv1alpha1.ReasonMigrationDelayed
			said[len(said)-1] += "; it is not rolled out before " + m.NotBefore.UTC().Format(time.RFC3339)
		}
	}

	setCondition(st, gen, talosv1alpha1.ConditionMigrationsPending, metav1.ConditionTrue, reason, strings.Join(said, "; "))
}

// nextMinor is the first release of the minor after the one that runs, or of the minor asked for
// where that is further ahead; empty when there is no record of it.
func nextMinor(product, runs, asked string) string {
	v, err := version.ParseGeneric(runs)
	if err != nil {
		return ""
	}

	minor := v.Minor() + 1
	if a, err := version.ParseGeneric(asked); err == nil && a.Major() == v.Major() && a.Minor() > minor {
		minor = a.Minor()
	}

	if _, ok := releases.Find(product, minor); !ok {
		return ""
	}

	return fmt.Sprintf("v%d.%d.0", v.Major(), minor)
}

// minorOf is a version's minor, as status names it.
func minorOf(v string) string { return v[:strings.LastIndex(v, ".")] }

func readinessOf(minor string, p releases.Preflight) *talosv1alpha1.ReleaseReadiness {
	items := func(in []releases.Item) []talosv1alpha1.ReadinessItem {
		in = in[:min(len(in), maxReadinessItems)]

		out := make([]talosv1alpha1.ReadinessItem, 0, len(in))
		for _, i := range in {
			out = append(out, talosv1alpha1.ReadinessItem{ID: i.ID, Message: i.Message, Machines: i.Machines})
		}

		return out
	}

	out := &talosv1alpha1.ReleaseReadiness{
		Minor: minor, State: talosv1alpha1.ReadinessReady,
		Findings: items(p.Findings), Unread: items(p.Unknown), Acknowledge: items(p.Acknowledge),
		Notes: items(p.Notes),
	}

	if p.Problem != "" {
		out.Findings = append(out.Findings, talosv1alpha1.ReadinessItem{ID: minor, Message: p.Problem})
	}

	switch {
	case len(out.Findings) > 0:
		out.State = talosv1alpha1.ReadinessActionRequired
	case len(out.Unread) > 0:
		out.State = talosv1alpha1.ReadinessUnknown
	case len(out.Acknowledge) > 0:
		out.State = talosv1alpha1.ReadinessAcknowledge
	}

	return out
}

// aheadCache holds, for every cluster, what the checks of the next Kubernetes minor found last.
// They read from every node and list objects of the Kubernetes API, for an upgrade nobody asked
// for: that is not worth doing in every pass.
type aheadCache struct {
	mu    sync.Mutex
	found map[types.NamespacedName]ahead
}

type ahead struct {
	// about is what was asked, and of which configs: another answer is asked for when it changes.
	about     string
	at        time.Time
	problems  []string
	unchecked string
}

// lookAhead adds to what the records say of the next Kubernetes minor what the checks of its
// upgrade find (checkKubernetes): the flags it removed, and the objects of APIs it no longer
// serves.
func (r *TalosClusterReconciler) lookAhead(ctx context.Context, tc *talosv1alpha1.TalosCluster, obs observation, hop plan.KubernetesHop,
	p *releases.Preflight,
) {
	key := types.NamespacedName{Namespace: tc.Namespace, Name: tc.Name}

	about := hop.From + " " + hop.Version
	for _, n := range obs.facts.nodes {
		about += " " + n.version + " " + talos.HashConfig(n.activeConfig)
	}

	r.ahead.mu.Lock()
	known, ok := r.ahead.found[key]
	r.ahead.mu.Unlock()

	fresh := aheadInterval
	if len(known.problems) > 0 || known.unchecked != "" {
		fresh = aheadRetry
	}

	if !ok || known.about != about || r.now().Sub(known.at) >= fresh {
		problems, unchecked := r.checkKubernetes(ctx, obs, hop)
		slices.Sort(problems)
		known = ahead{about: about, at: r.now(), problems: problems, unchecked: unchecked}

		r.ahead.mu.Lock()
		if r.ahead.found == nil {
			r.ahead.found = map[types.NamespacedName]ahead{}
		}

		r.ahead.found[key] = known
		r.ahead.mu.Unlock()
	}

	id := fmt.Sprintf("%s-%s/removed", releases.Kubernetes, strings.TrimPrefix(minorOf(hop.Version), "v"))

	for _, problem := range known.problems {
		p.Findings = append(p.Findings, releases.Item{ID: id, Message: problem})
	}

	if known.unchecked != "" {
		// Why is in the log. It may be worded differently every time, which status should not follow.
		p.Unknown = append(p.Unknown, releases.Item{ID: id, Message: "what the version removed could not all be looked for"})
	}
}
