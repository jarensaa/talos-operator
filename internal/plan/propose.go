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

package plan

import (
	"fmt"
	"slices"
	"strings"
	"time"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
)

// What the proposer does next (docs/scope.md §16.1). It is planned like an operation is, although
// it only changes files in a repository: what is asked of a human has to be one thing at a time,
// and at a moment when the cluster can take it.

// Proposal is a change to a cluster's files that could be proposed.
type Proposal struct {
	Kind talosv1alpha1.ProposalKind
	// To is the version, or the entry of a release record.
	To string
	// Patch is set for a version within the minor the cluster is on.
	Patch bool
	// After is when it may be proposed at the earliest; zero for any time.
	After time.Time
	// Blocked says what stands before it and will not go away by waiting for a time.
	Blocked string
	// Manual is set when what stands before it is a change that a human has to make.
	Manual bool
	// Branch names the pull request. Another change has another branch, so what somebody said of
	// one says nothing of the next.
	Branch string
}

func (p Proposal) version() bool {
	return p.Kind == talosv1alpha1.ProposalTalos || p.Kind == talosv1alpha1.ProposalKubernetes
}

// OpenProposal is a pull request that is open, by its branch.
type OpenProposal struct {
	Branch string
	Kind   talosv1alpha1.ProposalKind
	Patch  bool
	// Theirs is set when somebody else pushed to it.
	Theirs bool
}

// ProposalState is what the next change is decided from.
type ProposalState struct {
	Now time.Time
	// Wait says why nothing may be opened or changed now: the cluster is not at rest, or Flux has
	// not caught up. Empty when nothing does.
	Wait string
	// Wanted is every change there is to make, the most pressing first.
	Wanted []Proposal
	Open   []OpenProposal
	// Declined holds the branches of pull requests that were closed. One that was merged and is
	// wanted still was taken back, which is a no as well.
	Declined map[string]bool
}

// ProposalPlan is what to do.
type ProposalPlan struct {
	// Write is the change to open a pull request for, or to bring one that is open up to date.
	// Several pull requests are open at a time only as MayStandBeside allows.
	Write *Proposal
	// Close lists the branches of the pull requests that are overtaken.
	Close []string
	// Next is the first change that is wanted and not declined, and Waiting why it is not written.
	Next    *Proposal
	Waiting string
	// Declined is what is passed over because of a no.
	Declined []string
}

// PlanProposal decides the one thing to do. While the cluster cannot take a change, nothing is
// opened, changed or closed.
func PlanProposal(in ProposalState) ProposalPlan {
	var (
		out    ProposalPlan
		wanted []Proposal
	)

	for _, p := range in.Wanted {
		if in.Declined[p.Branch] && !isOpen(in.Open, p.Branch) {
			out.Declined = append(out.Declined, p.To)

			// The record is what everything else is written on top of.
			if p.Kind == talosv1alpha1.ProposalRecord {
				out.Next, out.Waiting = &p, "its pull request was closed, and nothing else can be proposed before it: reopen it, or write it yourself"

				return out
			}

			continue
		}

		wanted = append(wanted, p)
	}

	// What follows a record rests on it, and what was open before it was written without it.
	if i := slices.IndexFunc(wanted, func(p Proposal) bool { return p.Kind == talosv1alpha1.ProposalRecord }); i >= 0 {
		wanted = wanted[i : i+1]
	}

	if len(wanted) > 0 {
		out.Next = &wanted[0]
	}

	if in.Wait != "" {
		out.Waiting = in.Wait

		return out
	}

	// What is open and no longer wanted was done some other way, or something newer took its place.
	left := make([]OpenProposal, 0, len(in.Open))

	for _, open := range in.Open {
		stale := !slices.ContainsFunc(wanted, func(p Proposal) bool { return p.Branch == open.Branch })
		if stale && !open.Theirs {
			out.Close = append(out.Close, open.Branch)

			continue
		}

		left = append(left, open)
	}

	for i, p := range wanted {
		if why := notYet(p, in.Now); why != "" {
			if out.Waiting == "" && i == 0 {
				out.Waiting = why
			}

			continue
		}

		at := slices.IndexFunc(left, func(o OpenProposal) bool { return o.Branch == p.Branch })
		if at >= 0 {
			if left[at].Theirs {
				// Theirs to finish. It is still the one that is open.
				if out.Waiting == "" {
					out.Waiting = "somebody pushed to its pull request, which is theirs now"
				}

				return out
			}

			out.Write, out.Next, out.Waiting = &p, &p, ""

			return out
		}

		beside, overtaken := makeRoom(p, left)
		if !beside {
			if out.Waiting == "" {
				out.Waiting = "another pull request is open"
			}

			continue
		}

		out.Close = append(out.Close, overtaken...)
		out.Write, out.Next, out.Waiting = &p, &p, ""

		return out
	}

	return out
}

func isOpen(open []OpenProposal, branch string) bool {
	return slices.ContainsFunc(open, func(o OpenProposal) bool { return o.Branch == branch })
}

func notYet(p Proposal, now time.Time) string {
	if p.Blocked != "" {
		return p.Blocked
	}

	if p.After.After(now) {
		return "not before " + p.After.UTC().Format(time.RFC3339)
	}

	return ""
}

// makeRoom reports whether a pull request may be opened beside those that are open, and which of
// them it takes the place of. A patch release is not held up by anything but another patch: it
// takes the place of the next minor of the same product, which comes back after it.
func makeRoom(p Proposal, open []OpenProposal) (bool, []string) {
	var overtaken []string

	for _, o := range open {
		switch {
		case !p.version() || !p.Patch || o.Patch:
			return false, nil
		case o.Kind == p.Kind:
			if o.Theirs {
				return false, nil
			}

			overtaken = append(overtaken, o.Branch)
		}
	}

	return true, overtaken
}

// ClusterWait says why a cluster cannot take a change now, or returns "": it is adopted, healthy
// and at rest, and runs what its spec asks for.
func ClusterWait(tc *talosv1alpha1.TalosCluster) string {
	condition := func(name string) (string, string) {
		for _, c := range tc.Status.Conditions {
			if c.Type == name {
				if c.ObservedGeneration != 0 && c.ObservedGeneration < tc.Generation {
					return "Unknown", "not observed yet"
				}

				return string(c.Status), c.Reason
			}
		}

		return "Unknown", "not reported"
	}

	switch {
	case !tc.DeletionTimestamp.IsZero():
		return "the cluster is being deleted"
	case tc.Status.Adoption == nil || tc.Status.Adoption.AdoptedAt == nil:
		return "the cluster is not adopted yet"
	case !tc.Spec.Management.ManagesConfig():
		return "management.config is not Manage"
	case tc.Spec.Paused:
		return "the cluster is paused"
	case tc.Status.ObservedGeneration < tc.Generation:
		return "the operator has not looked at the cluster since its spec changed"
	case tc.Status.Operation != nil:
		if tc.Status.Operation.Failure != nil {
			return fmt.Sprintf("the operation in the cluster (%s) is halted", tc.Status.Operation.Type)
		}

		return fmt.Sprintf("an operation is in flight in the cluster (%s)", tc.Status.Operation.Type)
	case tc.Status.Approval != nil:
		return "a change in the cluster waits for approval"
	}

	for _, name := range []string{
		talosv1alpha1.ConditionHealthy, talosv1alpha1.ConditionVersionsReachable, talosv1alpha1.ConditionTalosUpToDate,
		talosv1alpha1.ConditionKubernetesUpToDate, talosv1alpha1.ConditionConfigInSync,
	} {
		if status, reason := condition(name); status != "True" {
			return fmt.Sprintf("the cluster's condition %s is %s (%s)", name, strings.ToLower(status), reason)
		}
	}

	return ""
}
