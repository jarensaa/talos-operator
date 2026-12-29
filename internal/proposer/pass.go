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

package proposer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/adopt"
	"github.com/jarensaa/talos-operator/internal/bump"
	"github.com/jarensaa/talos-operator/internal/githost"
	"github.com/jarensaa/talos-operator/internal/manifests"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/releases"
	"github.com/jarensaa/talos-operator/internal/talos"
)

// The labels of pull requests. An owner's own rules may go by them, to merge patch releases say.
const (
	labelPatch     = "talos-operator/patch"
	labelMinor     = "talos-operator/minor"
	labelMigration = "talos-operator/migration"
	labelRecord    = "talos-operator/record"
	// labelOvertaken is on one the proposer closed itself. A closed one without it is a no.
	labelOvertaken = "talos-operator/overtaken"
)

// trailer ends the message of the proposer's commits. A branch whose newest commit has none was
// pushed to by somebody else.
const trailer = "Talos-Operator-Change: "

// change is a proposal with what it takes to write it.
type change struct {
	plan.Proposal
	step   plan.VersionStep
	layer  string
	item   releases.Item
	fields []bump.Field
	notes  []manifests.Note
	// said is what an upgrade will make different, and nothing waits for.
	said []manifests.Note
}

// pass is one pass with everything that was read.
type pass struct {
	*Reconciler
	tp     *talosv1alpha1.TalosProposer
	tc     *talosv1alpha1.TalosCluster
	host   githost.Host
	source *source
	// base is the commit repo was built from.
	base   string
	repo   *manifests.Repository
	prefix string
	// cluster is the TalosCluster as the repository builds it, and written the same, typed.
	cluster manifests.Object
	written *talosv1alpha1.TalosCluster
	// held says what exists upstream and is not taken.
	held []string
}

func (p *pass) run(ctx context.Context, open []githost.PullRequest) error {
	if err := p.find(); err != nil {
		return err
	}

	wait, err := p.caughtUp(ctx, p.source, p.base, p.repo)
	if err != nil {
		return err
	}

	if wait == "" {
		set(p.tp, talosv1alpha1.ConditionRepositoryMatchesCluster, metav1.ConditionTrue, talosv1alpha1.ReasonSucceeded,
			"the cluster has what the repository says")
	} else {
		set(p.tp, talosv1alpha1.ConditionRepositoryMatchesCluster, metav1.ConditionFalse, talosv1alpha1.ReasonFluxNotCaughtUp, wait)
	}

	changes, err := p.changes(ctx)
	if err != nil {
		return err
	}

	state := plan.ProposalState{Now: p.now(), Wait: wait, Declined: map[string]bool{}}

	pulls := map[string]githost.PullRequest{}
	heads := map[string]githost.Head{}

	p.tp.Status.Open = nil

	for _, pr := range open {
		head, err := p.host.Head(ctx, pr.Branch)
		if err != nil {
			return fmt.Errorf("the branch of %s: %w", pr.URL, err)
		}

		kind, to, patch := p.about(pr.Branch, changes, pr.Labels)
		one := plan.OpenProposal{Branch: pr.Branch, Kind: kind, Patch: patch, Theirs: mark(head.Message) == ""}
		state.Open = append(state.Open, one)
		pulls[pr.Branch], heads[pr.Branch] = pr, head
		p.tp.Status.Open = append(p.tp.Status.Open, talosv1alpha1.PullRequest{Kind: kind, To: to, URL: pr.URL, Theirs: one.Theirs})
	}

	for i, c := range changes {
		if _, ok := pulls[c.Branch]; ok {
			continue
		}

		closed, err := p.host.Closed(ctx, c.Branch)
		if err != nil {
			return err
		}

		merged := slices.ContainsFunc(closed, func(pr githost.PullRequest) bool { return pr.Merged })
		declined := slices.ContainsFunc(closed, func(pr githost.PullRequest) bool { return !slices.Contains(pr.Labels, labelOvertaken) })

		switch {
		case merged && c.Kind == talosv1alpha1.ProposalBeforeUpgrade:
			// What a release asks for is read from the nodes, a while after a change reached them.
			changes[i].Blocked = "its pull request was merged, and the operator has not found it done yet"
		case declined:
			state.Declined[c.Branch] = true
		}
	}

	return p.carryOut(ctx, state, changes, pulls, heads)
}

// carryOut asks the planner what to do and does it. A change that turns out not to be writable is
// one more thing the planner has to know, so it is asked again.
func (p *pass) carryOut(ctx context.Context, state plan.ProposalState, changes []change,
	pulls map[string]githost.PullRequest, heads map[string]githost.Head,
) error {
	closed := map[string]bool{}

	for range len(changes) + 1 {
		state.Wanted = nil
		for _, c := range changes {
			state.Wanted = append(state.Wanted, c.Proposal)
		}

		result := plan.PlanProposal(state)

		var draft *draft

		if result.Write != nil {
			at := slices.IndexFunc(changes, func(c change) bool { return c.Branch == result.Write.Branch })

			made, why, err := p.draft(ctx, changes[at])
			if err != nil {
				return err
			}

			if why != "" {
				changes[at].Blocked, changes[at].Manual = "it cannot be written: "+why, true

				continue
			}

			draft = made
		}

		for _, branch := range result.Close {
			if closed[branch] {
				continue
			}

			if err := p.host.Close(ctx, pulls[branch], labelOvertaken); err != nil {
				return fmt.Errorf("closing %s: %w", pulls[branch].URL, err)
			}

			logf.FromContext(ctx).Info("a pull request was closed, because another change took its place", "url", pulls[branch].URL)

			closed[branch] = true
			p.tp.Status.Open = slices.DeleteFunc(p.tp.Status.Open, func(o talosv1alpha1.PullRequest) bool { return o.URL == pulls[branch].URL })
		}

		if draft != nil {
			if err := p.publish(ctx, draft, pulls, heads); err != nil {
				return err
			}
		}

		p.report(result)

		return nil
	}

	return errors.New("no change could be decided on")
}

// report writes to status what was decided.
func (p *pass) report(result plan.ProposalPlan) {
	status := &p.tp.Status
	status.Declined, status.Next = result.Declined, nil

	set(p.tp, talosv1alpha1.ConditionActionRequired, metav1.ConditionFalse, talosv1alpha1.ReasonNothingToDo,
		"nothing waits for a change by hand")

	if result.Next == nil {
		message := "there is nothing to propose"
		if len(p.held) > 0 {
			message += ": " + strings.Join(p.held, "; ")
		}

		set(p.tp, talosv1alpha1.ConditionReady, metav1.ConditionTrue, talosv1alpha1.ReasonNothingToDo, message)

		return
	}

	status.Next = &talosv1alpha1.NextProposal{Kind: result.Next.Kind, To: result.Next.To, WaitingFor: result.Waiting}

	if result.Next.Manual && result.Next.Blocked != "" {
		set(p.tp, talosv1alpha1.ConditionActionRequired, metav1.ConditionTrue, talosv1alpha1.ReasonPreconditionUnmet,
			fmt.Sprintf("%s: %s", result.Next.To, result.Next.Blocked))
	}

	if result.Waiting != "" {
		set(p.tp, talosv1alpha1.ConditionReady, metav1.ConditionTrue, talosv1alpha1.ReasonAwaitingStatus,
			"the next change waits: "+result.Waiting)

		return
	}

	set(p.tp, talosv1alpha1.ConditionReady, metav1.ConditionTrue, talosv1alpha1.ReasonSucceeded,
		"the pull request for the next change is open")
}

// find finds the TalosCluster in what the repository builds to.
func (p *pass) find() error {
	for _, object := range manifests.Clusters(p.repo.Objects) {
		if object.GetName() == p.tc.Name && object.GetNamespace() == p.tc.Namespace {
			p.cluster, p.written = object, &talosv1alpha1.TalosCluster{}

			return runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, p.written)
		}
	}

	return stopped(talosv1alpha1.ConditionRepositoryMatchesCluster, talosv1alpha1.ReasonNotFound,
		"the Flux Kustomization does not apply the TalosCluster %s/%s", p.tc.Namespace, p.tc.Name)
}

func on(setting *bool) bool { return setting == nil || *setting }

// changes is every change there is to make, the most pressing first.
func (p *pass) changes(ctx context.Context) ([]change, error) {
	if fields := p.unrecorded(); len(fields) > 0 {
		if !on(p.tp.Spec.Propose.Record) {
			return nil, stopped(talosv1alpha1.ConditionReady, talosv1alpha1.ReasonPreconditionUnmet,
				"the repository does not name the versions, the contract and the installer of the cluster, and propose.record is off: "+
					"nothing can be proposed before they are written")
		}

		var parts []string
		for _, f := range fields {
			parts = append(parts, strings.Join(f.Path, "."), fmt.Sprint(f.Value))
		}

		return []change{{
			Proposal: plan.Proposal{Kind: talosv1alpha1.ProposalRecord, To: "record", Branch: branchName(p.prefix, "record-"+short(parts...))},
			fields:   fields,
		}}, nil
	}

	var patches, forTalos, forKubernetes []change

	if p.written.Spec.Versions == nil {
		return nil, stopped(talosv1alpha1.ConditionReady, talosv1alpha1.ReasonPreconditionUnmet, "the repository names no versions")
	}

	forgetReached(p.tp, p.written.Spec.Versions)

	for _, kind := range []talosv1alpha1.ProposalKind{talosv1alpha1.ProposalTalos, talosv1alpha1.ProposalKubernetes} {
		c, err := p.version(ctx, kind)
		if err != nil {
			return nil, err
		}

		if c == nil {
			continue
		}

		seen := remember(p.tp, p.now(), kind, c.To)

		setting := p.tp.Spec.Propose.Talos
		if kind == talosv1alpha1.ProposalKubernetes {
			setting = p.tp.Spec.Propose.Kubernetes
		}

		// A patch may fix a vulnerability, and its pull request changes nothing before it is merged.
		if setting.MinimumAge != nil && !c.Patch {
			c.After = seen.Add(setting.MinimumAge.Duration)
		}

		switch {
		case c.Patch:
			patches = append(patches, p.hold(*c))
		case c.Kind == talosv1alpha1.ProposalTalos:
			forTalos = p.asked(*c, p.readiness(c.Kind), "v"+minorOf(c.To))
		default:
			forKubernetes = p.asked(*c, p.readiness(c.Kind), minorOf(c.To))
		}
	}

	return slices.Concat(patches, p.after(), forTalos, forKubernetes), nil
}

func (p *pass) readiness(kind talosv1alpha1.ProposalKind) *talosv1alpha1.ReleaseReadiness {
	switch {
	case p.tc.Status.Readiness == nil:
		return nil
	case kind == talosv1alpha1.ProposalTalos:
		return p.tc.Status.Readiness.Talos
	}

	return p.tc.Status.Readiness.Kubernetes
}

// version is the next version of a product, if there is one to propose.
func (p *pass) version(ctx context.Context, kind talosv1alpha1.ProposalKind) (*change, error) {
	setting := p.tp.Spec.Propose.Talos
	if kind == talosv1alpha1.ProposalKubernetes {
		setting = p.tp.Spec.Propose.Kubernetes
	}

	if setting.UpTo == talosv1alpha1.ProposeNone {
		return nil, nil //nolint:nilnil // none is wanted
	}

	isTalos := kind == talosv1alpha1.ProposalTalos

	for _, choice := range bump.Next(ctx, bump.Options{
		Source: p.Source, Talos: isTalos, Kubernetes: !isTalos, PatchOnly: setting.UpTo == talosv1alpha1.ProposePatch,
	}, p.written) {
		switch {
		case choice.Problem != "":
			return nil, errors.New(choice.Problem)
		case choice.Held != "":
			p.held = append(p.held, choice.Held)
		case choice.Step.To != "":
			out := &change{step: choice.Step, Proposal: plan.Proposal{
				Kind: kind, To: choice.Step.To, Patch: minorOf(choice.Step.From) == minorOf(choice.Step.To),
				Branch: branchName(p.prefix, strings.ToLower(string(kind))+"-"+choice.Step.To),
			}}

			if !p.tc.Spec.Management.MayUpgrade() {
				out.Blocked = "management.upgrades is not Enabled, so nothing would upgrade the cluster"
			}

			if why := p.unfit(kind, out.To); why != "" {
				out.Blocked = why
			}

			return out, nil
		}
	}

	return nil, nil //nolint:nilnil // there is none
}

// unfit says why the cluster, by the versions its nodes run now, cannot be taken to a version, or
// returns "". The version was chosen by what the repository says, and the cluster may run something
// else: a node that no TalosMachine names is upgraded by nobody, and holds back what the others
// could run.
func (p *pass) unfit(kind talosv1alpha1.ProposalKind, to string) string {
	running := p.tc.Status.Versions
	if running == nil || running.Talos == "" || running.Kubernetes == "" {
		return "the versions the cluster runs were not all read"
	}

	if kind == talosv1alpha1.ProposalTalos {
		return talos.UpgradeProblem(running.Talos, to, running.Kubernetes)
	}

	if why := talos.RunsKubernetes(running.Talos, to); why != "" {
		return "a node of the cluster runs Talos " + running.Talos + ": " + why
	}

	return ""
}

// asked is the upgrade to a minor with the changes that have to come before it, by what the
// operator says stands before that minor.
func (p *pass) asked(upgrade change, readiness *talosv1alpha1.ReleaseReadiness, minor string) []change {
	switch {
	case upgrade.Blocked != "":
		return []change{upgrade}
	case readiness == nil || readiness.Minor != minor || readiness.State == "":
		upgrade.Blocked = "what " + minor + " asks for is not known yet"

		return []change{upgrade}
	}

	var (
		out             []change
		byHand, blocked []string
	)

	for _, item := range readiness.Findings {
		blocked = append(blocked, item.ID)

		layer, ok := releases.Repair(item.ID)
		if !ok || !on(p.tp.Spec.Propose.Migrations) {
			do := releases.Do(item.ID)
			if do == "" {
				do = item.Message
			}

			byHand = append(byHand, item.ID+" ("+do+")")

			continue
		}

		out = append(out, change{layer: layer, Proposal: plan.Proposal{
			Kind: talosv1alpha1.ProposalBeforeUpgrade, To: item.ID, Branch: branchName(p.prefix, "before-"+item.ID),
		}})
	}

	switch {
	case len(byHand) > 0:
		upgrade.Manual = true
		upgrade.Blocked = "this has to be changed by hand first, see status.readiness of the TalosCluster: " + strings.Join(byHand, "; ")
	case len(blocked) > 0:
		upgrade.Blocked = "this is to be changed first: " + strings.Join(blocked, ", ")
	case len(readiness.Unread) > 0:
		upgrade.Blocked = "the operator could not tell whether the cluster is ready for it, see status.readiness of the TalosCluster"
	}

	for _, item := range readiness.Acknowledge {
		upgrade.notes = append(upgrade.notes, manifests.Note{Item: item.ID, Why: releases.Do(item.ID)})
	}

	for _, item := range readiness.Notes {
		upgrade.said = append(upgrade.said, manifests.Note{Item: item.ID, Why: releases.Do(item.ID)})
	}

	return append(out, p.hold(upgrade))
}

// hold has an upgrade wait for what would refuse it, whichever version it is to. What comes before
// or after an upgrade does not wait for it, and a pull request that is open stays open.
func (p *pass) hold(upgrade change) change {
	if upgrade.Blocked == "" {
		upgrade.Blocked, upgrade.Manual = plan.UpgradeWait(p.tc, upgrade.Kind)
	}

	return upgrade
}

// after is what the last upgrade asks for. The operator says that it is outstanding and when it
// may be made; what it is comes from the record.
func (p *pass) after() []change {
	if !on(p.tp.Spec.Propose.Migrations) || p.tc.Status.Readiness == nil {
		return nil
	}

	var out []change

	for _, m := range p.tc.Status.Readiness.Migrations {
		for _, item := range releases.After(p.tc.Status.Readiness.TalosMinor+".0", adopt.VersionContract(&p.written.Spec)) {
			if item.ID != m.ID {
				continue
			}

			c := change{item: item, Proposal: plan.Proposal{
				Kind: talosv1alpha1.ProposalAfterUpgrade, To: m.ID, Branch: branchName(p.prefix, "after-"+m.ID),
			}}

			if m.NotBefore != nil {
				c.After = m.NotBefore.Time
			}

			out = append(out, c)
		}
	}

	return out
}

// recorded are the fields adoption fills in that nothing can be proposed without.
var recorded = []string{
	"versions.talos", "versions.kubernetes", "versions.channel", "configGeneration.versionContract",
	"configGeneration.installer.factoryURL", "configGeneration.installer.platform",
	"configGeneration.installer.schematicID", "configGeneration.installer.secureBoot",
}

// unrecorded are those of them that the cluster has and the repository does not.
func (p *pass) unrecorded() []bump.Field {
	live, err := specOf(p.tc)
	if err != nil {
		return nil
	}

	var out []bump.Field

	for _, field := range recorded {
		path := strings.Split(field, ".")
		value, ok, _ := unstructured.NestedFieldNoCopy(live, path...) //nolint:errcheck // not there then
		// Stable is what a file says that names no channel.
		if !ok || field == "versions.channel" && value != string(talosv1alpha1.ChannelCandidate) {
			continue
		}

		if !there(p.cluster.Object, append([]string{"spec"}, path...)...) {
			out = append(out, bump.Field{Path: path, Value: value})
		}
	}

	return out
}

func there(object map[string]any, path ...string) bool {
	_, ok, err := unstructured.NestedFieldNoCopy(object, path...)

	return ok && err == nil
}

// about is what an open pull request is for, by its branch, and by its labels once that is no
// longer among what is wanted.
func (p *pass) about(branch string, changes []change, labels []string) (talosv1alpha1.ProposalKind, string, bool) {
	for _, c := range changes {
		if c.Branch == branch {
			return c.Kind, c.To, c.Patch
		}
	}

	name := strings.TrimPrefix(branch, p.prefix)
	patch := slices.Contains(labels, labelPatch)

	for prefix, kind := range map[string]talosv1alpha1.ProposalKind{
		"talos-": talosv1alpha1.ProposalTalos, "kubernetes-": talosv1alpha1.ProposalKubernetes, "record-": talosv1alpha1.ProposalRecord,
		"before-": talosv1alpha1.ProposalBeforeUpgrade, "after-": talosv1alpha1.ProposalAfterUpgrade,
	} {
		if to, ok := strings.CutPrefix(name, prefix); ok {
			return kind, to, patch
		}
	}

	return talosv1alpha1.ProposalRecord, name, patch
}

func minorOf(v string) string {
	parts := strings.SplitN(strings.TrimPrefix(v, "v"), ".", 3)

	return strings.Join(parts[:min(2, len(parts))], ".")
}

// short is a few letters that stand for parts.
func short(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))

	return hex.EncodeToString(sum[:])[:8]
}

// mark is the hash a commit of the proposer's carries, or "" for one that is not.
func mark(message string) string {
	lines := strings.Split(strings.TrimSpace(message), "\n")
	hash, ok := strings.CutPrefix(lines[len(lines)-1], trailer)

	if !ok {
		return ""
	}

	return hash
}
