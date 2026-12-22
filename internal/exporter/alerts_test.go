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

package exporter

import (
	"flag"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
)

// The chart's alerts are rules over the series this package exports, and a rule that names a
// series or a label wrongly is silent for good. So they are tested on what the collector really
// exports: each scenario here is a state of the resources and the alerts it has to raise, and
// from them this test writes a test of the rules for promtool, with the collector's own output
// as its input. `make alerts-test` runs it; `make alerts` writes it again.
const (
	rulesFile = "../../charts/talos-operator/files/alerts.yaml"
	testFile  = "../../hack/chart/alerts_test.yaml"

	// A scenario lasts two hours, sampled every minute: longer than any rule waits.
	samples  = 120
	evalTime = "2h"
)

var update = flag.Bool("update", false, "write hack/chart/alerts_test.yaml instead of comparing with it")

// haltedNext is how the alert on a halt ends.
const haltedNext = "The operator tries again by itself after a failure that changed nothing on the machine: " +
	"status.operation.failure of the TalosCluster says what happened, what to do, and in retryAt when that is."

// fired is an alert a scenario has to raise.
type fired struct {
	alert, severity      string
	summary, description string
	// labels are the alert's own, in pairs, besides its severity and, unless bare, the cluster.
	labels []string
	bare   bool
}

type scenario struct {
	name string
	// change makes the scenario out of a healthy cluster.
	change func(f *fixture)
	// noOperator: nothing is scraped. cannotRead: the operator's reads fail. notObserving: the
	// last observation stays where it was, where otherwise the operator keeps observing.
	noOperator, cannotRead, notObserving bool
	// was is the state the scenario was in until ago minutes before the end, if it was in another.
	was func(f *fixture)
	ago int
	// replicas is how many replicas are scraped; one if not set. The first is the leader, which
	// observes; the others export the same state, and of the last observation what status says,
	// which stays where it was while the cluster is at rest.
	replicas int
	fires    []fired
}

// proposing gives the cluster a proposer with these conditions.
func proposing(conditions ...metav1.Condition) func(f *fixture) {
	return func(f *fixture) {
		f.proposer = &talosv1alpha1.TalosProposer{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "my-proposer"},
			Spec:       talosv1alpha1.TalosProposerSpec{ClusterRef: talosv1alpha1.LocalReference{Name: cluster}},
			Status: talosv1alpha1.TalosProposerStatus{
				Conditions: conditions, Next: &talosv1alpha1.NextProposal{Kind: talosv1alpha1.ProposalTalos, To: "v1.15.0"},
			},
		}
	}
}

func scenarios() []scenario {
	halted := func(f *fixture) {
		f.cluster.Status.Operation = &talosv1alpha1.Operation{
			ID: "op-1", Type: talosv1alpha1.OperationConfigRollout, StartedAt: epoch,
			Plan: []string{"node-d", "node-a", "node-b", "node-c"}, Completed: []string{"node-d"},
			Failure: &talosv1alpha1.OperationFailure{Machine: "node-a", Step: "Verifying", Reason: "RolledBack", At: &epoch},
		}
		f.is(talosv1alpha1.ConditionRolloutBlocked, metav1.ConditionTrue, talosv1alpha1.ReasonOperationFailed)
		f.is(talosv1alpha1.ConditionConfigInSync, metav1.ConditionFalse, talosv1alpha1.ReasonOperationFailed)
	}

	haltedAlert := fired{
		alert: "TalosOperationHalted", severity: "critical",
		labels:  []string{"type", "ConfigRollout", "machine", "node-a", "step", "Verifying", "reason", "RolledBack"},
		summary: "A ConfigRollout of my-cluster has failed and is halted.",
		description: "The ConfigRollout of my-cluster is halted at Verifying on node-a (RolledBack). It holds the cluster until " +
			"someone retries it, skips the machine or aborts it. " +
			haltedNext,
	}

	blocked := func(reason string) func(f *fixture) {
		return func(f *fixture) {
			f.is(talosv1alpha1.ConditionRolloutBlocked, metav1.ConditionTrue, reason)
			f.is(talosv1alpha1.ConditionConfigInSync, metav1.ConditionFalse, reason)
		}
	}

	blockedAlert := func(reason string) fired {
		return fired{
			alert: "TalosRolloutBlocked", severity: "warning", labels: []string{"reason", reason},
			summary: "A change to my-cluster is not being rolled out.",
			description: "A change to my-cluster has been waiting for 30 minutes without being paused or outside its " +
				"maintenance window: " + reason + ". The RolloutBlocked condition of the TalosCluster says what it waits " +
				"for, a person's approval included.",
		}
	}

	notObserved := func(machine string) fired {
		return fired{
			alert: "TalosMachineNotObserved", severity: "warning", labels: []string{"machine", machine},
			summary: "talos-operator cannot read " + machine + ".",
			description: "The operator has not been able to read the node of " + machine + " in my-cluster for 10 minutes. " +
				"What is not read is not known: no other node is touched while it lasts.",
		}
	}

	inProgress := func(kind string) fired {
		return fired{
			alert: "TalosOperationInProgress", severity: "none", labels: []string{"type", kind},
			summary: "A " + kind + " of my-cluster is in progress.",
			description: "The " + kind + " of my-cluster is changing its nodes. This alert is there to inhibit the alerts the " +
				"operation is expected to raise; it does not fire while the operation is paused or outside its maintenance " +
				"window between nodes, or halted.",
		}
	}

	// node-b's Kubernetes Node is called otherwise, as a machine's may be.
	renamed := func(f *fixture) { f.machine("node-b").Status.Identity.KubernetesNodeName = "host-b" }

	rebooting := func(f *fixture) {
		renamed(f)
		f.cluster.Status.Operation = &talosv1alpha1.Operation{
			ID: "op-5", Type: talosv1alpha1.OperationTalosUpgrade, Target: "v1.14.3", StartedAt: epoch, Announced: true,
			Plan: []string{"node-d", "node-b", "node-c", "node-a"}, Completed: []string{"node-d"}, Prepared: "node-b",
			Current: &talosv1alpha1.OperationStep{Machine: "node-b", Step: "Rebooting"},
		}
	}

	inOperation := fired{
		alert: "TalosMachineInOperation", severity: "none",
		labels:  []string{"type", "TalosUpgrade", "machine", "node-b", "node", "host-b"},
		summary: "node-b is being changed by a TalosUpgrade.",
		description: "The TalosUpgrade of my-cluster is changing node-b, the node host-b: from its preNode hooks to its " +
			"postNode hooks. This alert is there to inhibit the alerts about that node the operation is expected to raise; it " +
			"does not fire while the operation is halted.",
	}

	unobserved := func(tm *talosv1alpha1.TalosMachine) {
		set(&tm.Status.Conditions, condition(talosv1alpha1.ConditionNodeObserved, metav1.ConditionFalse, talosv1alpha1.ReasonUnreachable))
		set(&tm.Status.Conditions, condition(talosv1alpha1.ConditionConfigMatchesLive, metav1.ConditionUnknown, talosv1alpha1.ReasonUnreachable))
		tm.Status.Talos.Ready = false
	}

	return []scenario{
		{name: "a cluster that is managed, in sync and healthy"},
		{
			name: "no operator is scraped", noOperator: true,
			fires: []fired{{
				alert: "TalosOperatorDown", severity: "critical", bare: true,
				summary: "No talos-operator is being scraped.",
				description: "No replica of talos-operator has exported metrics for 10 minutes. Nothing is rolled out or upgraded, " +
					"and none of the other alerts about the cluster can fire while this lasts.",
			}},
		},
		{
			name: "an operator that cannot read its resources", cannotRead: true,
			fires: []fired{{
				alert: "TalosOperatorCannotReadState", severity: "warning", bare: true,
				summary: "talos-operator cannot read its own resources.",
				description: "The operator fails to read its TalosClusters and TalosMachines when it is scraped, and exports " +
					"nothing about them. None of the other alerts about the cluster can fire while this lasts.",
			}},
		},
		{
			name: "an operator that has stopped observing", notObserving: true,
			fires: []fired{{
				alert: "TalosClusterNotObserved", severity: "warning",
				summary: "talos-operator has stopped observing my-cluster.",
				description: "The last observation of my-cluster that the operator finished is 2h 0m 0s old. Its status, and " +
					"every metric and alert that comes from it, is that old.",
			}},
		},
		{
			// The leader finishes an observation every minute and writes nothing: status keeps
			// the time of the last change, which a standby exports. That is no alert.
			name: "a cluster at rest, seen through a leader and a standby", replicas: 2,
		},
		{
			name: "an operator that has stopped observing, seen through two replicas", notObserving: true, replicas: 2,
			fires: []fired{{
				alert: "TalosClusterNotObserved", severity: "warning",
				summary: "talos-operator has stopped observing my-cluster.",
				description: "The last observation of my-cluster that the operator finished is 2h 0m 0s old. Its status, and " +
					"every metric and alert that comes from it, is that old.",
			}},
		},
		{name: "a config rollout halted at a node that rolled back", change: halted, fires: []fired{haltedAlert}},
		{
			// Every replica exports the same state, and it is one alert all the same. Only the
			// leader observes, and the standby's older observation raises nothing.
			name: "a halted rollout, seen through two replicas", change: halted, replicas: 2, fires: []fired{haltedAlert},
		},
		{
			name: "a Talos upgrade halted by a hook before its first node",
			change: func(f *fixture) {
				f.cluster.Status.Operation = &talosv1alpha1.Operation{
					ID: "op-2", Type: talosv1alpha1.OperationTalosUpgrade, Target: "v1.14.2", StartedAt: epoch,
					Plan: []string{"node-d", "node-a", "node-b", "node-c"},
					Failure: &talosv1alpha1.OperationFailure{
						Step: "preRollout/announce", Reason: "HookFailed", Hook: talosv1alpha1.HookPreRollout, At: &epoch,
					},
				}
				f.is(talosv1alpha1.ConditionRolloutBlocked, metav1.ConditionTrue, talosv1alpha1.ReasonOperationFailed)
			},
			fires: []fired{{
				alert: "TalosOperationHalted", severity: "critical",
				labels:  []string{"type", "TalosUpgrade", "step", "preRollout/announce", "reason", "HookFailed", "hook", "preRollout"},
				summary: "A TalosUpgrade of my-cluster has failed and is halted.",
				description: "The TalosUpgrade of my-cluster is halted at preRollout/announce in a preRollout hook (HookFailed). " +
					"It holds the cluster until someone retries it, skips the machine or aborts it. " +
					haltedNext,
			}},
		},
		{
			// Running is not a reason to wake anybody: it only mutes what it is expected to raise.
			name: "an upgrade that is running",
			change: func(f *fixture) {
				f.cluster.Status.Operation = &talosv1alpha1.Operation{
					ID: "op-3", Type: talosv1alpha1.OperationKubernetesUpgrade, Target: "1.37.1", StartedAt: epoch,
					Plan: []string{"kube-apiserver/node-a", "kubelet/node-a"}, Completed: []string{"kube-apiserver/node-a"},
				}
			},
			fires: []fired{inProgress("KubernetesUpgrade")},
		},
		{name: "a Talos upgrade that reboots a node", change: rebooting, fires: []fired{inProgress("TalosUpgrade"), inOperation}},
		{
			// The node that is being changed is finished, and its turn mutes what it raises.
			name: "a Talos upgrade that is paused while it reboots a node",
			change: func(f *fixture) {
				rebooting(f)
				f.is(talosv1alpha1.ConditionRolloutBlocked, metav1.ConditionTrue, talosv1alpha1.ReasonPaused)
			},
			fires: []fired{inProgress("TalosUpgrade"), inOperation},
		},
		{
			// Between nodes, nothing is being changed: nothing is muted.
			name: "a Talos upgrade that waits for its maintenance window between nodes",
			change: func(f *fixture) {
				rebooting(f)
				op := f.cluster.Status.Operation
				op.Current, op.Prepared, op.Completed = nil, "", append(op.Completed, "node-b")
				f.is(talosv1alpha1.ConditionRolloutBlocked, metav1.ConditionTrue, talosv1alpha1.ReasonOutsideWindow)
			},
		},
		{
			// What it muted takes a few evaluations to be resolved.
			name: "a Talos upgrade that ended three minutes ago", was: rebooting, ago: 3, change: renamed,
			fires: []fired{inProgress("TalosUpgrade"), inOperation},
		},
		{name: "a Talos upgrade that ended ten minutes ago", was: rebooting, ago: 10, change: renamed},
		{
			// A halt is everybody's to see at once.
			name: "a Talos upgrade that halted three minutes ago at the node it rebooted", was: rebooting, ago: 3,
			change: func(f *fixture) {
				rebooting(f)
				f.cluster.Status.Operation.Failure = &talosv1alpha1.OperationFailure{
					Machine: "node-b", Step: "Booting", Reason: "NodeUnreachable", At: &epoch,
				}
				f.is(talosv1alpha1.ConditionRolloutBlocked, metav1.ConditionTrue, talosv1alpha1.ReasonOperationFailed)
			},
			fires: []fired{{
				alert: "TalosOperationHalted", severity: "critical",
				labels:  []string{"type", "TalosUpgrade", "machine", "node-b", "step", "Booting", "reason", "NodeUnreachable"},
				summary: "A TalosUpgrade of my-cluster has failed and is halted.",
				description: "The TalosUpgrade of my-cluster is halted at Booting on node-b (NodeUnreachable). It holds the cluster " +
					"until someone retries it, skips the machine or aborts it. " +
					haltedNext,
			}},
		},
		// Waiting as it was told to is not a reason either.
		{name: "a rollout that waits for its maintenance window", change: blocked(talosv1alpha1.ReasonOutsideWindow)},
		{name: "a rollout that is paused", change: blocked(talosv1alpha1.ReasonPaused)},
		{
			name: "a rollout held by a gate", change: blocked(talosv1alpha1.ReasonGateClosed),
			fires: []fired{blockedAlert(talosv1alpha1.ReasonGateClosed)},
		},
		{
			name: "a change that waits for approval",
			change: func(f *fixture) {
				blocked(talosv1alpha1.ReasonAwaitingApproval)(f)
				f.cluster.Status.Approval = &talosv1alpha1.PendingApproval{Hash: "abc", Machines: []string{"node-a"}}
			},
			fires: []fired{blockedAlert(talosv1alpha1.ReasonAwaitingApproval)},
		},
		{
			name: "drift that the policy leaves as it is",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionConfigInSync, metav1.ConditionFalse, talosv1alpha1.ReasonDrift)
				set(&f.machine("node-d").Status.Conditions,
					condition(talosv1alpha1.ConditionConfigMatchesLive, metav1.ConditionFalse, talosv1alpha1.ReasonMismatch))
			},
			fires: []fired{{
				alert: "TalosConfigDrift", severity: "warning",
				summary: "Nodes of my-cluster no longer run the config the operator applied.",
				description: "The config of at least one node of my-cluster was changed behind the operator's back, and the drift " +
					"policy leaves it as it is. status.config.diff of each TalosMachine shows the difference.",
			}},
		},
		{
			name: "a node that no TalosMachine describes",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionConfigInSync, metav1.ConditionFalse, talosv1alpha1.ReasonMismatch)
			},
			fires: []fired{{
				alert: "TalosNodeWithoutMachine", severity: "warning",
				summary: "my-cluster has a node that no TalosMachine describes.",
				description: "A member of my-cluster has no TalosMachine, so the operator does not manage its config. The " +
					"ConfigInSync condition of the TalosCluster names it.",
			}},
		},
		{
			name: "a spec that asks for versions there is no way to",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionVersionsReachable, metav1.ConditionFalse, talosv1alpha1.ReasonIncompatible)
			},
			fires: []fired{{
				alert: "TalosVersionsUnreachable", severity: "warning",
				summary: "my-cluster is asked for versions it cannot be taken to.",
				description: "There is no sequence of upgrades from the versions my-cluster runs to the ones its spec asks for. " +
					"The VersionsReachable condition of the TalosCluster says why; nothing is upgraded until the spec changes.",
			}},
		},
		{
			name: "a firmware with Secure Boot on and the unsigned installer",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionInstallerBootable, metav1.ConditionFalse, talosv1alpha1.ReasonIncompatible)
			},
			fires: []fired{{
				alert: "TalosInstallerNotBootable", severity: "warning",
				summary: "A machine of my-cluster would not boot the installer its spec names.",
				description: "The firmware of a machine of my-cluster has Secure Boot on, and its spec names the installer whose " +
					"boot image is not signed. No upgrade of it can start until the spec names the signed one. " +
					"The InstallerBootable condition of the TalosCluster names the machines.",
			}},
		},
		{
			name: "a Talos API that cannot be reached",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionTalosAPIReachable, metav1.ConditionFalse, talosv1alpha1.ReasonUnreachable)
				f.is(talosv1alpha1.ConditionHealthy, metav1.ConditionUnknown, talosv1alpha1.ReasonUnreachable)

				for _, tm := range f.machines {
					unobserved(tm)
				}
			},
			fires: []fired{
				{
					alert: "TalosAPIUnreachable", severity: "critical", labels: []string{"reason", "Unreachable"},
					summary: "talos-operator cannot talk to the Talos API of my-cluster.",
					description: "The operator has had no working connection to the Talos API of my-cluster for 10 minutes: " +
						"Unreachable. It observes nothing and rolls out nothing until it has one.",
				},
				notObserved("node-a"), notObserved("node-b"), notObserved("node-c"), notObserved("node-d"),
			},
		},
		{
			name: "credentials that Talos does not issue",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionCredentialsValid, metav1.ConditionFalse, talosv1alpha1.ReasonAwaitingCredentials)
				f.is(talosv1alpha1.ConditionTalosAPIReachable, metav1.ConditionUnknown, talosv1alpha1.ReasonPreconditionUnmet)
			},
			fires: []fired{{
				alert: "TalosAPIUnreachable", severity: "critical", labels: []string{"reason", "AwaitingCredentials"},
				summary: "talos-operator cannot talk to the Talos API of my-cluster.",
				description: "The operator has had no working connection to the Talos API of my-cluster for 10 minutes: " +
					"AwaitingCredentials. It observes nothing and rolls out nothing until it has one.",
			}},
		},
		{
			name: "a health check of Talos that fails",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionHealthy, metav1.ConditionFalse, talosv1alpha1.ReasonFailed)
			},
			fires: []fired{{
				alert: "TalosClusterUnhealthy", severity: "warning",
				summary: "Talos's health check of my-cluster fails.",
				description: "Talos's own cluster health check of my-cluster has been failing for 15 minutes. The Healthy " +
					"condition of the TalosCluster says which check; no node is touched while it lasts.",
			}},
		},
		{
			// It is not also reported as not ready: what cannot be read is not known to be anything.
			name:   "a node that cannot be read",
			change: func(f *fixture) { unobserved(f.machine("node-d")) },
			fires:  []fired{notObserved("node-d")},
		},
		{
			name:   "a node that answers and is not ready",
			change: func(f *fixture) { f.machine("node-b").Status.Talos.Ready = false },
			fires: []fired{{
				alert: "TalosMachineNotReady", severity: "warning", labels: []string{"machine", "node-b"},
				summary:     "node-b is not ready.",
				description: "The node of node-b in my-cluster answers and has reported itself not ready for 15 minutes.",
			}},
		},
		{
			// A machine that is declared and has not joined is not a node that cannot be read, and
			// not a control plane that is missing from etcd. Neither is one that has left.
			name: "a control plane that waits to be added, and a worker that has left",
			change: func(f *fixture) {
				notAMember := func(tm *talosv1alpha1.TalosMachine) {
					set(&tm.Status.Conditions, condition(talosv1alpha1.ConditionNodeObserved, metav1.ConditionFalse, talosv1alpha1.ReasonNotAMember))
					set(&tm.Status.Conditions,
						condition(talosv1alpha1.ConditionConfigMatchesLive, metav1.ConditionUnknown, talosv1alpha1.ReasonNotAMember))
					set(&tm.Status.Conditions, condition(talosv1alpha1.ConditionMatched, metav1.ConditionFalse, talosv1alpha1.ReasonNotAMember))
					tm.Status.Talos.Ready = false
				}

				waiting := f.machine("node-c")
				notAMember(waiting)
				waiting.Status.JoinedAt, waiting.Status.Etcd = nil, nil
				set(&waiting.Status.Conditions, condition(talosv1alpha1.ConditionProvisionable, metav1.ConditionTrue, talosv1alpha1.ReasonSucceeded))

				left := f.machine("node-d")
				notAMember(left)
				left.Status.RemovedAt = &epoch
				left.Spec.DesiredState = talosv1alpha1.DesiredStateRemoved

				f.cluster.Status.Observed.EtcdMembers = f.cluster.Status.Observed.EtcdMembers[:2]
				f.is(talosv1alpha1.ConditionMembershipCurrent, metav1.ConditionFalse, talosv1alpha1.ReasonAwaitingMachine)
			},
		},
		{
			name: "a Talos service that fails its health check",
			change: func(f *fixture) {
				f.machine("node-b").Status.Health.Services[1].Healthy = false
			},
			fires: []fired{{
				alert: "TalosServiceUnhealthy", severity: "warning", labels: []string{"machine", "node-b", "service", "kubelet"},
				summary: "The Talos service kubelet of node-b is not healthy.",
				description: "kubelet on the node of node-b in my-cluster has not been running, or has failed its health check, " +
					"for 15 minutes. status.health.services of the TalosMachine says which; the service's log is on the node.",
			}},
		},
		{
			name: "a node Talos has a warning about",
			change: func(f *fixture) {
				f.machine("node-d").Status.Health.Diagnostics = []talosv1alpha1.Diagnostic{{ID: "address-overlap", Message: "not exported"}}
			},
			fires: []fired{{
				alert: "TalosNodeDiagnostic", severity: "warning", labels: []string{"machine", "node-d", "id", "address-overlap"},
				summary: "Talos warns about node-d: address-overlap.",
				description: "Talos has raised the warning address-overlap about the configuration of the node of node-d in " +
					"my-cluster for 15 minutes. status.health.diagnostics of the TalosMachine has what Talos says about it.",
			}},
		},
		{
			name:   "a node whose clock is off",
			change: func(f *fixture) { f.machine("node-a").Status.Health.TimeSynced = new(false) },
			fires: []fired{{
				alert: "TalosNodeClockNotSynced", severity: "warning", labels: []string{"machine", "node-a"},
				summary: "The clock of node-a is not synchronised.",
				description: "The node of node-a in my-cluster has not had its clock synchronised for 10 minutes. A clock that " +
					"drifts breaks etcd and every certificate check: look at the node's time servers.",
			}},
		},
		{
			name: "a node that lost one link of its bond",
			change: func(f *fixture) {
				f.machine("node-c").Status.Health.Links = []talosv1alpha1.LinkHealth{
					{Name: "eth0", Up: true, SpeedMbps: 10000, Bond: "bond0"}, {Name: "eth1", Bond: "bond0"},
				}
			},
			fires: []fired{{
				alert: "TalosBondMemberDown", severity: "warning", labels: []string{"machine", "node-c", "link", "eth1", "bond", "bond0"},
				summary: "The link eth1 of node-c is down.",
				description: "eth1, a member of the bond bond0 on the node of node-c in my-cluster, has been down for 5 minutes. " +
					"The node is still reached through the rest of the bond, and has no link to spare.",
			}},
		},
		{
			// A port nothing is plugged into is down, and is nobody's problem.
			name: "a node with a link that is down and in no bond",
			change: func(f *fixture) {
				f.machine("node-c").Status.Health.Links = append(f.machine("node-c").Status.Health.Links, talosv1alpha1.LinkHealth{Name: "eth1"})
			},
		},
		{
			name: "a volume of Talos that is not ready",
			change: func(f *fixture) {
				f.machine("node-d").Status.Health.Volumes[0] = talosv1alpha1.VolumeHealth{Name: "EPHEMERAL", Phase: "failed", Error: "not exported"}
			},
			fires: []fired{{
				alert: "TalosVolumeNotReady", severity: "warning", labels: []string{"machine", "node-d", "volume", "EPHEMERAL", "phase", "failed"},
				summary: "The volume EPHEMERAL of node-d is not ready.",
				description: "Talos has reported the volume EPHEMERAL on the node of node-d in my-cluster as failed for 15 minutes. " +
					"status.health.volumes of the TalosMachine has what Talos says went wrong.",
			}},
		},
		{
			// What Talos says about a node is gone from the metrics with the node: nothing of it
			// alerts, and the node that cannot be read does.
			name: "a node with an unhealthy service that can no longer be read",
			change: func(f *fixture) {
				f.machine("node-d").Status.Health = nil
				unobserved(f.machine("node-d"))
			},
			fires: []fired{notObserved("node-d")},
		},
		{
			name: "an etcd database close to its quota",
			change: func(f *fixture) {
				f.machine("node-a").Status.Etcd.DBSize, f.machine("node-a").Status.Etcd.DBSizeInUse = 1843<<20, 1700<<20
			},
			fires: []fired{{
				alert: "TalosEtcdDatabaseLarge", severity: "critical", labels: []string{"machine", "node-a"},
				summary: "The etcd database of node-a is close to etcd's quota.",
				description: "The etcd database of node-a in my-cluster is 1.8GiB, more than four fifths of the 2 GiB etcd allows " +
					"a database unless told otherwise. At the quota etcd refuses every write, and with it the Kubernetes API. " +
					"Defragment it if most of it is free space, and find out what fills it if not.",
			}},
		},
		{
			name: "a fragmented etcd that the operator may not defragment",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionEtcdMaintained, metav1.ConditionFalse, talosv1alpha1.ReasonMaintenanceDisabled)
			},
			fires: []fired{{
				alert: "TalosEtcdFragmented", severity: "warning", labels: []string{"reason", "MaintenanceDisabled"},
				summary: "The etcd database of my-cluster is fragmented and is not being defragmented.",
				description: "Much of the etcd database of my-cluster is free space, and for an hour the operator has not " +
					"defragmented it without being paused, outside its maintenance window or waiting for its interval: " +
					"MaintenanceDisabled. The EtcdMaintained condition of the TalosCluster says what it waits for.",
			}},
		},
		{
			name: "an etcd whose backups fail",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionBackupCurrent, metav1.ConditionFalse, talosv1alpha1.ReasonFailed)
			},
			fires: []fired{{
				alert: "TalosEtcdBackupOverdue", severity: "warning", labels: []string{"reason", "Failed"},
				summary: "etcd of my-cluster is not being backed up.",
				description: "The operator is to back up etcd of my-cluster, and there is no backup as recent as there should " +
					"be: Failed. The BackupCurrent condition of the TalosCluster says why. Upgrades that need a recent backup " +
					"do not start meanwhile.",
			}},
		},
		{
			name: "an etcd that is backed up",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionBackupCurrent, metav1.ConditionTrue, talosv1alpha1.ReasonSucceeded)
				f.cluster.Status.Backup = &talosv1alpha1.BackupStatus{TakenAt: &epoch, Object: "etcd.db.age", Size: 4096}
			},
		},
		{
			// It was defragmented within the interval, and is again when the interval has passed.
			name: "a fragmented etcd that waits for its interval",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionEtcdMaintained, metav1.ConditionFalse, talosv1alpha1.ReasonTooSoon)
				f.cluster.Status.Maintenance = &talosv1alpha1.MaintenanceStatus{EtcdDefragmentedAt: &epoch}
			},
		},
		{
			name: "an etcd that is being defragmented",
			change: func(f *fixture) {
				f.is(talosv1alpha1.ConditionEtcdMaintained, metav1.ConditionFalse, talosv1alpha1.ReasonDefragmenting)
				f.cluster.Status.Maintenance = &talosv1alpha1.MaintenanceStatus{EtcdDefragmentedAt: &epoch}
				f.cluster.Status.Operation = &talosv1alpha1.Operation{
					ID: "op-4", Type: talosv1alpha1.OperationEtcdDefragment, StartedAt: epoch,
					Plan: []string{"node-b", "node-c", "node-a"}, Completed: []string{"node-b"},
				}
			},
			fires: []fired{inProgress("EtcdDefragment")},
		},
		{
			name: "a certificate authority in the last tenth of its ten years",
			change: func(f *fixture) {
				f.cluster.Status.Certificates[0] = talosv1alpha1.Certificate{
					Name: "etcd", IssuedAt: after(-10*year + 30*24*time.Hour), ExpiresAt: after(30 * 24 * time.Hour),
				}
			},
			fires: []fired{{
				alert: "TalosCertificateExpiring", severity: "warning", labels: []string{"certificate", "etcd"},
				summary: "The etcd certificate of my-cluster is close to its end.",
				description: "Less than a tenth of the validity of the etcd certificate of my-cluster is left. The operator's own " +
					"certificate is renewed by Talos, or replaced by whoever supplied it; an authority that ends takes the cluster " +
					"with it, and replacing one is a rotation of the cluster's PKI.",
			}},
		},
		{
			// Talos renews it an hour before its end. One that is past it was not renewed.
			name: "an operator certificate that was not renewed",
			change: func(f *fixture) {
				f.cluster.Status.Certificates[2] = talosv1alpha1.Certificate{
					Name: "operator", IssuedAt: after(-5 * time.Hour), ExpiresAt: after(time.Hour),
				}
			},
			fires: []fired{
				{
					alert: "TalosCertificateExpiring", severity: "warning", labels: []string{"certificate", "operator"},
					summary: "The operator certificate of my-cluster is close to its end.",
					description: "Less than a tenth of the validity of the operator certificate of my-cluster is left. The " +
						"operator's own certificate is renewed by Talos, or replaced by whoever supplied it; an authority that ends " +
						"takes the cluster with it, and replacing one is a rotation of the cluster's PKI.",
				},
				{
					alert: "TalosCertificateExpired", severity: "critical", labels: []string{"certificate", "operator"},
					summary: "The operator certificate of my-cluster is no longer valid.",
					description: "The operator certificate of my-cluster has reached the end of its validity. Without its own " +
						"certificate the operator reaches no node; without an authority nothing in the cluster trusts anything.",
				},
			},
		},
		{
			name: "a control plane that stays a learner",
			change: func(f *fixture) {
				f.machine("node-c").Status.Etcd.IsLearner = true
				f.cluster.Status.Observed.EtcdMembers[2].IsLearner = true
			},
			fires: []fired{{
				alert: "TalosControlPlaneNotEtcdVoter", severity: "warning", labels: []string{"machine", "node-c"},
				summary: "node-c is a control plane and not a voting member of etcd.",
				description: "The control plane node-c of my-cluster has not been a voting member of etcd for 15 minutes: it is no " +
					"member, or still a learner. The cluster tolerates one control plane fewer than it should.",
			}},
		},
		{
			name: "a proposer that waits for a time",
			change: proposing(condition(talosv1alpha1.ConditionReady, metav1.ConditionTrue, talosv1alpha1.ReasonAwaitingStatus),
				condition(talosv1alpha1.ConditionActionRequired, metav1.ConditionFalse, talosv1alpha1.ReasonNothingToDo)),
		},
		{
			name:   "a proposer that is suspended",
			change: proposing(condition(talosv1alpha1.ConditionReady, metav1.ConditionFalse, talosv1alpha1.ReasonSuspended)),
		},
		{
			name:   "a proposer that may not write",
			change: proposing(condition(talosv1alpha1.ConditionReady, metav1.ConditionFalse, talosv1alpha1.ReasonNotWritable)),
			fires: []fired{{
				alert: "TalosProposerNotReady", severity: "warning",
				labels:  []string{"talosproposer", "my-proposer", "reason", "NotWritable"},
				summary: "No pull requests are opened for my-cluster.",
				description: "The TalosProposer my-proposer has not been able to work for an hour (NotWritable); its condition " +
					"Ready says why. The cluster itself is not affected.",
			}},
		},
		{
			name:   "an upgrade that needs a change by hand",
			change: proposing(condition(talosv1alpha1.ConditionActionRequired, metav1.ConditionTrue, talosv1alpha1.ReasonPreconditionUnmet)),
			fires: []fired{{
				alert: "TalosProposerActionRequired", severity: "warning", labels: []string{"talosproposer", "my-proposer"},
				summary: "The next upgrade of my-cluster needs a change by hand.",
				description: "Something has to be changed in the repository of my-cluster before its next upgrade, and the proposer " +
					"cannot write it. The condition ActionRequired of the TalosProposer my-proposer says what. Nothing is broken, " +
					"and the upgrade is not proposed until it is done.",
			}},
		},
	}
}

// What promtool reads.
type (
	ruleTests struct {
		RuleFiles          []string    `json:"rule_files"`
		EvaluationInterval string      `json:"evaluation_interval"`
		Tests              []testGroup `json:"tests"`
	}
	testGroup struct {
		Name          string        `json:"name"`
		Interval      string        `json:"interval"`
		InputSeries   []inputSeries `json:"input_series"`
		AlertRuleTest []alertTest   `json:"alert_rule_test"`
	}
	inputSeries struct {
		Series string `json:"series"`
		Values string `json:"values"`
	}
	alertTest struct {
		EvalTime  string     `json:"eval_time"`
		Alertname string     `json:"alertname"`
		ExpAlerts []expAlert `json:"exp_alerts"`
	}
	expAlert struct {
		ExpLabels      map[string]string `json:"exp_labels"`
		ExpAnnotations map[string]string `json:"exp_annotations"`
	}
)

// alertNames lists the alerts of the chart, in the order of the file.
func alertNames(t *testing.T) []string {
	t.Helper()

	raw, err := os.ReadFile(rulesFile)
	if err != nil {
		t.Fatal(err)
	}

	var rules struct {
		Groups []struct {
			Rules []struct {
				Alert string `json:"alert"`
			} `json:"rules"`
		} `json:"groups"`
	}

	if err := yaml.Unmarshal(raw, &rules); err != nil {
		t.Fatal(err)
	}

	var names []string

	for _, group := range rules.Groups {
		for _, rule := range group.Rules {
			names = append(names, rule.Alert)
		}
	}

	return names
}

// series is what a Prometheus would have of the scenario after two hours: of the state it was in
// until ago minutes before, if it was in another, and of the one it is in since.
func (s scenario) series(t *testing.T) []inputSeries {
	t.Helper()

	if s.noOperator {
		return []inputSeries{}
	}

	// A sample every minute, both ends included.
	total := samples + 1
	parts := []part{{change: s.change, n: total}}

	if s.was != nil {
		parts = []part{{change: s.was, n: total - s.ago}, {change: s.change, from: total - s.ago, n: s.ago}}
	}

	values := map[string][]string{}

	for i, p := range parts {
		for _, got := range s.scrape(t, p.change) {
			for replica := range max(s.replicas, 1) {
				labels := maps.Clone(got.labels)
				if s.replicas > 1 {
					labels["pod"] = fmt.Sprintf("talos-operator-%d", replica)
				}

				key := sample{name: got.name, labels: labels}.String()
				if values[key] == nil {
					values[key] = make([]string, len(parts))
				}

				values[key][i] = s.values(got, replica == 0, p.from, p.n)
			}
		}
	}

	out := make([]inputSeries, 0, len(values))

	for key, list := range values {
		// A series that is not there yet is missing; one that went away is marked stale, as a
		// Prometheus marks what a scrape no longer has.
		for i := range list {
			switch {
			case list[i] != "":
			case i > 0 && list[i-1] != "" && !strings.HasPrefix(list[i-1], "_"):
				list[i] = strings.TrimSpace("stale " + missing(parts[i].n-1))
			default:
				list[i] = missing(parts[i].n)
			}
		}

		out = append(out, inputSeries{Series: key, Values: strings.Join(list, " ")})
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Series < out[j].Series })

	return out
}

// part is a state of the cluster for n samples, from the sample from.
type part struct {
	change  func(f *fixture)
	from, n int
}

// scrape is what the collector exports of a healthy cluster that change made into the scenario.
func (s scenario) scrape(t *testing.T, change func(f *fixture)) []sample {
	t.Helper()

	f := healthy()
	if change != nil {
		change(f)
	}

	var reader client.Reader = fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(f.objects()...).Build()
	if s.cannotRead {
		reader = failing{Reader: reader, kind: "*v1alpha1.TalosClusterList"}
	}

	out := scrape(t, New(reader, nil))
	if f.proposer != nil {
		out = append(out, scrape(t, NewProposers(reader))...)
	}

	for i := range out {
		// The build is the test binary's.
		if out[i].name == "talos_operator_info" {
			out[i].labels = map[string]string{"version": "v0.0.0", "revision": "000000000000"}
		}
	}

	return out
}

// values is what a replica exports of a sample for n samples, from the sample from.
func (s scenario) values(got sample, leader bool, from, n int) string {
	switch got.name {
	case "talos_operator_cluster_observed_timestamp_seconds":
		// The cluster is at rest, so status keeps its time; the leader finishes an observation
		// every minute.
		if leader && !s.notObserving {
			return fmt.Sprintf("%g+60x%d", got.value+float64(60*from), n-1)
		}
	case "talos_operator_state_read_errors_total":
		if s.cannotRead {
			return fmt.Sprintf("%d+1x%d", from, n-1)
		}
	}

	return fmt.Sprintf("%gx%d", got.value, n-1)
}

// missing is n samples that a scrape did not have.
func missing(n int) string {
	if n <= 0 {
		return ""
	}

	return fmt.Sprintf("_x%d", n)
}

func TestAlertScenarios(t *testing.T) {
	names := alertNames(t)
	if len(names) == 0 {
		t.Fatal("the chart has no alerts")
	}

	file := ruleTests{RuleFiles: []string{"../../charts/talos-operator/files/alerts.yaml"}, EvaluationInterval: "1m"}
	raised := map[string]bool{}

	for _, s := range scenarios() {
		group := testGroup{Name: s.name, Interval: "1m", InputSeries: s.series(t)}

		// Every alert is asked about in every scenario: the ones that must stay quiet as well.
		for _, name := range names {
			test := alertTest{EvalTime: evalTime, Alertname: name, ExpAlerts: []expAlert{}}

			for _, f := range s.fires {
				if f.alert != name {
					continue
				}

				raised[name] = true

				labels := map[string]string{"severity": f.severity}
				if !f.bare {
					labels["namespace"], labels["taloscluster"] = namespace, cluster
				}

				for i := 0; i+1 < len(f.labels); i += 2 {
					labels[f.labels[i]] = f.labels[i+1]
				}

				test.ExpAlerts = append(test.ExpAlerts, expAlert{
					ExpLabels:      labels,
					ExpAnnotations: map[string]string{"summary": f.summary, "description": f.description},
				})
			}

			group.AlertRuleTest = append(group.AlertRuleTest, test)
		}

		for _, f := range s.fires {
			if !strings.Contains(strings.Join(names, " "), f.alert) {
				t.Errorf("%s expects %s, which the chart does not have", s.name, f.alert)
			}
		}

		file.Tests = append(file.Tests, group)
	}

	// An alert that no scenario raises is one nobody has seen fire.
	for _, name := range names {
		if !raised[name] {
			t.Errorf("no scenario raises %s", name)
		}
	}

	body, err := yaml.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}

	want := "# Written by internal/exporter (TestAlertScenarios); `make alerts` writes it again. Do not edit.\n" +
		"# A test of the chart's alert rules for promtool, on what the exporter exports: `make alerts-test`.\n" + string(body)

	if *update {
		if err := os.WriteFile(testFile, []byte(want), 0o644); err != nil { //nolint:gosec // a file of the repository
			t.Fatal(err)
		}

		return
	}

	got, err := os.ReadFile(testFile)
	if err != nil {
		t.Fatalf("%v: run `make alerts`", err)
	}

	if string(got) != want {
		t.Errorf("%s is not what the scenarios and the exporter produce: run `make alerts` and look at the diff", testFile)
	}
}
