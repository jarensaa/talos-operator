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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
)

var proposalNow = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

func proposal(kind talosv1alpha1.ProposalKind, to string, patch bool) Proposal {
	return Proposal{Kind: kind, To: to, Patch: patch, Branch: string(kind) + "-" + to}
}

func opened(p Proposal, theirs bool) OpenProposal {
	return OpenProposal{Branch: p.Branch, Kind: p.Kind, Patch: p.Patch, Theirs: theirs}
}

var (
	record     = proposal(talosv1alpha1.ProposalRecord, "record", false)
	before     = proposal(talosv1alpha1.ProposalBeforeUpgrade, "talos-1.15/x", false)
	patch      = proposal(talosv1alpha1.ProposalTalos, "v1.14.9", true)
	minor      = proposal(talosv1alpha1.ProposalTalos, "v1.15.0", false)
	kubePatch  = proposal(talosv1alpha1.ProposalKubernetes, "1.37.2", true)
	kubeMinor  = proposal(talosv1alpha1.ProposalKubernetes, "1.38.0", false)
	afterwards = proposal(talosv1alpha1.ProposalAfterUpgrade, "talos-1.15/version-contract", false)
)

func TestPlanProposal(t *testing.T) {
	blocked := func(p Proposal, why string) Proposal { p.Blocked = why; return p }
	later := func(p Proposal) Proposal { p.After = proposalNow.Add(time.Hour); return p }

	for name, tc := range map[string]struct {
		in       ProposalState
		write    string
		close    []string
		next     string
		waiting  string
		declined []string
	}{
		"nothing to do": {},
		"the first is opened": {
			in: ProposalState{Wanted: []Proposal{minor, kubeMinor}}, write: minor.Branch, next: "v1.15.0",
		},
		"what is open is kept up to date": {
			in: ProposalState{Wanted: []Proposal{minor}, Open: []OpenProposal{opened(minor, false)}}, write: minor.Branch, next: "v1.15.0",
		},
		"one at a time": {
			in:   ProposalState{Wanted: []Proposal{kubeMinor}, Open: []OpenProposal{opened(minor, true)}},
			next: "1.38.0", waiting: "another pull request is open",
		},
		"nothing while the cluster is busy, not even closing": {
			in:   ProposalState{Wait: "busy", Wanted: []Proposal{patch}, Open: []OpenProposal{opened(minor, false)}},
			next: "v1.14.9", waiting: "busy",
		},
		"a patch takes the place of the next minor": {
			in:    ProposalState{Wanted: []Proposal{patch}, Open: []OpenProposal{opened(minor, false)}},
			write: patch.Branch, close: []string{minor.Branch}, next: "v1.14.9",
		},
		"a patch is opened beside another kind": {
			in:    ProposalState{Wanted: []Proposal{patch, afterwards}, Open: []OpenProposal{opened(afterwards, false)}},
			write: patch.Branch, next: "v1.14.9",
		},
		"but not beside another patch": {
			in:    ProposalState{Wanted: []Proposal{patch, kubePatch}, Open: []OpenProposal{opened(kubePatch, false)}},
			write: kubePatch.Branch, next: "1.37.2",
		},
		"nor in the place of one a human pushed to": {
			in:   ProposalState{Wanted: []Proposal{patch}, Open: []OpenProposal{opened(minor, true)}},
			next: "v1.14.9", waiting: "another pull request is open",
		},
		"one that a human pushed to is left alone": {
			in:   ProposalState{Wanted: []Proposal{minor, kubeMinor}, Open: []OpenProposal{opened(minor, true)}},
			next: "v1.15.0", waiting: "somebody pushed to its pull request, which is theirs now",
		},
		"closing one is a no": {
			in:    ProposalState{Wanted: []Proposal{minor, kubeMinor}, Declined: map[string]bool{minor.Branch: true}},
			write: kubeMinor.Branch, next: "1.38.0", declined: []string{"v1.15.0"},
		},
		"reopening it takes that back": {
			in: ProposalState{
				Wanted: []Proposal{minor}, Open: []OpenProposal{opened(minor, false)}, Declined: map[string]bool{minor.Branch: true},
			},
			write: minor.Branch, next: "v1.15.0",
		},
		"without the record there is nothing": {
			in:   ProposalState{Wanted: []Proposal{record}, Declined: map[string]bool{record.Branch: true}},
			next: "record", waiting: "its pull request was closed, and nothing else can be proposed before it: reopen it, or write it yourself",
			declined: []string{"record"},
		},
		"what is blocked lets others by": {
			in: ProposalState{Wanted: []Proposal{blocked(minor, "not ready"), kubeMinor}}, write: kubeMinor.Branch, next: "1.38.0",
		},
		"a release that is too new waits": {
			in: ProposalState{Wanted: []Proposal{later(minor)}}, next: "v1.15.0", waiting: "not before 2026-12-22T13:00:00Z",
		},
		"what is no longer wanted is closed": {
			in: ProposalState{Open: []OpenProposal{opened(minor, false)}}, close: []string{minor.Branch},
		},
	} {
		t.Run(name, func(t *testing.T) {
			tc.in.Now = proposalNow
			got := PlanProposal(tc.in)

			write, next := "", ""
			if got.Write != nil {
				write = got.Write.Branch
			}

			if got.Next != nil {
				next = got.Next.To
			}

			if write != tc.write || next != tc.next || got.Waiting != tc.waiting || !slices.Equal(got.Close, tc.close) ||
				!slices.Equal(got.Declined, tc.declined) {
				t.Errorf("got write %q close %v next %q waiting %q declined %v", write, got.Close, next, got.Waiting, got.Declined)
			}
		})
	}
}

// TestProposalsNeverPileUp goes through every combination of what is wanted, open, blocked and
// declined, and holds the plan to what has to be true of each.
func TestProposalsNeverPileUp(t *testing.T) {
	all := []Proposal{record, before, patch, minor, kubePatch, kubeMinor, afterwards}

	for wanted := range 1 << len(all) {
		for open := range 1 << len(all) {
			// Two bits of state for all is enough to have every kind of it beside every other.
			for state := range 8 {
				in := ProposalState{Now: proposalNow, Declined: map[string]bool{}}
				if state&4 != 0 {
					in.Wait = "busy"
				}

				for i, p := range all {
					if wanted&(1<<i) != 0 {
						if state&1 != 0 && i%2 == 0 {
							p.Blocked = "blocked"
						}

						in.Wanted = append(in.Wanted, p)
					}

					if open&(1<<i) != 0 {
						in.Open = append(in.Open, opened(p, state&2 != 0 && i%3 == 0))
					} else if state&2 != 0 && i%3 == 1 {
						in.Declined[p.Branch] = true
					}
				}

				if why := wrong(in, PlanProposal(in)); why != "" {
					t.Fatalf("%s\nin: %+v", why, in)
				}
			}
		}
	}
}

func wrong(in ProposalState, got ProposalPlan) string {
	theirs := map[string]bool{}
	left := map[string]OpenProposal{}

	for _, o := range in.Open {
		theirs[o.Branch], left[o.Branch] = o.Theirs, o
	}

	if in.Wait != "" && (got.Write != nil || len(got.Close) > 0) {
		return "something is done while the cluster is busy"
	}

	for _, branch := range got.Close {
		if theirs[branch] {
			return "one that is somebody else's is closed: " + branch
		}

		delete(left, branch)
	}

	if got.Write == nil {
		return ""
	}

	w := *got.Write
	_, was := left[w.Branch]

	switch {
	case theirs[w.Branch]:
		return "one that is somebody else's is written to"
	case w.Blocked != "":
		return "one that is blocked is written"
	case in.Declined[w.Branch]:
		return "one that was declined is opened"
	case slices.ContainsFunc(in.Wanted, func(p Proposal) bool { return p.Kind == talosv1alpha1.ProposalRecord }) &&
		w.Kind != talosv1alpha1.ProposalRecord && !in.Declined[record.Branch]:
		return "something is written before the record"
	case was:
		return ""
	}

	for _, o := range left {
		if o.Kind == w.Kind && w.version() || !w.Patch || o.Patch {
			return fmt.Sprintf("%s is opened beside %s", w.Branch, o.Branch)
		}
	}

	return ""
}

func TestClusterWait(t *testing.T) {
	now := metav1.Now()

	ready := func() *talosv1alpha1.TalosCluster {
		tc := &talosv1alpha1.TalosCluster{}
		tc.Generation, tc.Status.ObservedGeneration = 3, 3
		tc.Spec.Management.Config = talosv1alpha1.ConfigManagementManage
		tc.Status.Adoption = &talosv1alpha1.AdoptionStatus{AdoptedAt: &now}

		for _, name := range []string{
			talosv1alpha1.ConditionHealthy, talosv1alpha1.ConditionVersionsReachable, talosv1alpha1.ConditionTalosUpToDate,
			talosv1alpha1.ConditionKubernetesUpToDate, talosv1alpha1.ConditionConfigInSync,
		} {
			tc.Status.Conditions = append(tc.Status.Conditions, metav1.Condition{Type: name, Status: metav1.ConditionTrue, ObservedGeneration: 3})
		}

		return tc
	}

	if why := ClusterWait(ready()); why != "" {
		t.Fatalf("a cluster at rest waits: %s", why)
	}

	for name, change := range map[string]func(tc *talosv1alpha1.TalosCluster){
		"not adopted": func(tc *talosv1alpha1.TalosCluster) { tc.Status.Adoption = nil },
		"observed only": func(tc *talosv1alpha1.TalosCluster) {
			tc.Spec.Management.Config = talosv1alpha1.ConfigManagementObserve
		},
		"paused":       func(tc *talosv1alpha1.TalosCluster) { tc.Spec.Paused = true },
		"a new spec":   func(tc *talosv1alpha1.TalosCluster) { tc.Generation = 4 },
		"an operation": func(tc *talosv1alpha1.TalosCluster) { tc.Status.Operation = &talosv1alpha1.Operation{} },
		"a halt": func(tc *talosv1alpha1.TalosCluster) {
			tc.Status.Operation = &talosv1alpha1.Operation{Failure: &talosv1alpha1.OperationFailure{}}
		},
		"an approval":      func(tc *talosv1alpha1.TalosCluster) { tc.Status.Approval = &talosv1alpha1.PendingApproval{} },
		"unhealthy":        func(tc *talosv1alpha1.TalosCluster) { tc.Status.Conditions[0].Status = metav1.ConditionFalse },
		"an old answer":    func(tc *talosv1alpha1.TalosCluster) { tc.Status.Conditions[4].ObservedGeneration = 2 },
		"no answer":        func(tc *talosv1alpha1.TalosCluster) { tc.Status.Conditions = tc.Status.Conditions[1:] },
		"is being deleted": func(tc *talosv1alpha1.TalosCluster) { tc.DeletionTimestamp = &now },
	} {
		tc := ready()
		change(tc)

		if ClusterWait(tc) == "" {
			t.Errorf("%s: the cluster can take a change", name)
		}
	}
}

func TestUpgradeWait(t *testing.T) {
	const (
		bootable = talosv1alpha1.ConditionInstallerBootable
		recent   = talosv1alpha1.ConditionBackupRecent
		ok       = metav1.ConditionTrue
		no       = metav1.ConditionFalse

		forTalos      = talosv1alpha1.ProposalTalos
		forKubernetes = talosv1alpha1.ProposalKubernetes
	)

	beforeTalos := []talosv1alpha1.BackedUpOperation{"TalosUpgrade"}
	beforeKubernetes := []talosv1alpha1.BackedUpOperation{"KubernetesUpgrade"}

	type said map[string]metav1.ConditionStatus

	for name, tc := range map[string]struct {
		kind          talosv1alpha1.ProposalKind
		before        []talosv1alpha1.BackedUpOperation
		said          said
		old           bool
		waits, byHand bool
	}{
		"nothing in the way":              {forTalos, nil, said{bootable: ok}, false, false, false},
		"the wrong installer":             {forTalos, nil, said{bootable: no}, false, true, true},
		"not known whether it boots":      {forTalos, nil, said{bootable: metav1.ConditionUnknown}, false, true, false},
		"nothing said":                    {forTalos, nil, nil, false, true, false},
		"said of an older spec":           {forTalos, nil, said{bootable: ok}, true, true, false},
		"Kubernetes installs no system":   {forKubernetes, nil, said{bootable: no}, false, false, false},
		"a backup that is not asked for":  {forTalos, nil, said{bootable: ok, recent: no}, false, false, false},
		"one for the other kind":          {forKubernetes, beforeTalos, said{recent: no}, false, false, false},
		"a backup that is old":            {forTalos, beforeTalos, said{bootable: ok, recent: no}, false, true, false},
		"one that is old, for Kubernetes": {forKubernetes, beforeKubernetes, said{recent: no}, false, true, false},
		"one nothing is said of":          {forKubernetes, beforeKubernetes, nil, false, true, false},
		"one that is recent":              {forKubernetes, beforeKubernetes, said{recent: ok}, false, false, false},
	} {
		cluster := &talosv1alpha1.TalosCluster{}
		cluster.Generation = 3

		if tc.before != nil {
			cluster.Spec.Backup = &talosv1alpha1.Backup{RequiredBefore: tc.before}
		}

		for condition, status := range tc.said {
			c := metav1.Condition{Type: condition, Status: status, ObservedGeneration: 3}
			if tc.old {
				c.ObservedGeneration = 2
			}

			cluster.Status.Conditions = append(cluster.Status.Conditions, c)
		}

		if why, byHand := UpgradeWait(cluster, tc.kind); (why != "") != tc.waits || byHand != tc.byHand {
			t.Errorf("%s: got %q, by hand %v", name, why, byHand)
		}
	}
}
