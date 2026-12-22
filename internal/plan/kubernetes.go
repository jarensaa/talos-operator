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
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/version"
)

// Kubernetes upgrades (docs/scope.md §7.4). The components are the ones Talos runs from a node's
// machine config. An upgrade changes the image each names, one component on one node at a time,
// every API server first: no other component may be newer than an API server it talks to.

// Kubernetes components, in the order an upgrade takes them.
const (
	ComponentAPIServer         = "kube-apiserver"
	ComponentControllerManager = "kube-controller-manager"
	ComponentScheduler         = "kube-scheduler"
	// ComponentProxy is kube-proxy. Talos does not run it; a control plane's config names its
	// image, and the kubelet's turn on that control plane brings it in line with the rest. Nothing
	// runs from it to be seen, so it has no turn of its own.
	ComponentProxy   = "kube-proxy"
	ComponentKubelet = "kubelet"
)

// KubernetesComponents lists the components a config names an image for, in upgrade order.
var KubernetesComponents = []string{
	ComponentAPIServer, ComponentControllerManager, ComponentScheduler, ComponentProxy, ComponentKubelet,
}

// KubernetesTurns lists the components that have turns, in upgrade order: the ones Talos runs.
var KubernetesTurns = []string{ComponentAPIServer, ComponentControllerManager, ComponentScheduler, ComponentKubelet}

// Changes lists the components whose image a component's turn changes, its own first: the
// kubelet's also brings the kube-proxy image of a control plane's config along.
func Changes(component string) []string {
	if component == ComponentKubelet {
		return []string{ComponentKubelet, ComponentProxy}
	}

	return []string{component}
}

// TurnImages is the image a turn brings each component it changes to, by component, from an
// operation's targets.
func TurnImages(targets map[string]string, key string) map[string]string {
	component, machine := SplitTurn(key)
	images := map[string]string{}

	for _, c := range Changes(component) {
		if image, ok := targets[TurnKey(c, machine)]; ok {
			images[c] = image
		}
	}

	return images
}

// TurnKey names one turn of a Kubernetes upgrade: one component on one machine.
func TurnKey(component, machine string) string { return component + "/" + machine }

// SplitTurn is the inverse of TurnKey. A key without a component is a machine.
func SplitTurn(key string) (component, machine string) {
	if component, machine, found := strings.Cut(key, "/"); found {
		return component, machine
	}

	return "", key
}

// KubernetesImage is what a node's config and its rendered config say about one component.
type KubernetesImage struct {
	// Live is the image the node's config names, Desired the one its rendered config names.
	Live, Desired string
}

// KubernetesMachine is what the Kubernetes planner needs to know about one machine.
type KubernetesMachine struct {
	Name string
	// Node is the hostname of the live node the machine is matched to; empty if there is none.
	Node         string
	ControlPlane bool
	// Hold excludes the machine from upgrades.
	Hold bool
	// Current is true when the node's config was just read and its spec renders. Stale
	// information is never acted on.
	Current bool
	// Images are the components the machine's config names an image for: every one on a control
	// plane, the kubelet on a worker.
	Images map[string]KubernetesImage
}

// KubernetesHop is one step of a Kubernetes upgrade: at most one minor version further.
type KubernetesHop struct {
	// From is the lowest version any component runs, To the highest version the spec asks for,
	// and Version what this hop brings every component to: To, or a release of the minor after
	// From when To is further away than that.
	From, To, Version string
	// Problem says why the versions cannot be told, or why there is no way from From to To.
	Problem string
}

// Due reports whether the hop changes anything.
func (h KubernetesHop) Due() bool { return h.Problem == "" && h.Version != "" }

// ImageVersion is the version an image's tag names, such as 1.37.1 for
// registry.k8s.io/kube-apiserver:v1.37.1. It is false for an image without a tag, or with one
// that is no version: such an image cannot be compared with another.
func ImageVersion(image string) (*version.Version, bool) {
	tag := imageTag(image)
	if tag == "" {
		return nil, false
	}

	v, err := version.ParseGeneric(tag)
	if err != nil || len(v.Components()) < 3 {
		return nil, false
	}

	return v, true
}

// VersionOf is the version an image's tag names, as "major.minor.patch".
func VersionOf(image string) (string, bool) {
	v, ok := ImageVersion(image)
	if !ok {
		return "", false
	}

	return core(v), true
}

// imageTag is the tag of an image reference; empty if it has none.
func imageTag(image string) string {
	name, _, _ := strings.Cut(image, "@")
	at := strings.LastIndex(name, ":")
	// A colon before the last slash is the port of a registry.
	if at < 0 || at < strings.LastIndex(name, "/") {
		return ""
	}

	return name[at+1:]
}

// core is the version without anything a tag carries after it.
func core(v *version.Version) string { return fmt.Sprintf("%d.%d.%d", v.Major(), v.Minor(), v.Patch()) }

// withVersion is image with the version its tag names replaced by v, keeping what else the tag
// says (the "v", a suffix).
func withVersion(image, v string) string {
	current, ok := ImageVersion(image)
	if !ok {
		return image
	}

	tag := imageTag(image)
	at := strings.LastIndex(image, tag)

	return image[:at] + strings.Replace(tag, core(current), v, 1)
}

// HopOf works out the next hop from what the machines' configs name. Machines that are not
// current are left out: the caller blocks on them. releases chooses the release of a minor on
// the way; a hop that some component has begun is finished at the release it was begun with.
func HopOf(machines []KubernetesMachine, releases Releases) KubernetesHop {
	var (
		from, to *version.Version
		lives    []*version.Version
		hop      KubernetesHop
		due      bool
	)

	for _, m := range machines {
		if !m.Current {
			continue
		}

		for _, component := range KubernetesComponents {
			image, has := m.Images[component]
			if !has {
				continue
			}

			live, ok := ImageVersion(image.Live)
			if !ok {
				hop.Problem = fmt.Sprintf("%s: the %s image %q of the node's config names no version", m.Name, component, image.Live)
				return hop
			}

			desired, ok := ImageVersion(image.Desired)
			if !ok {
				hop.Problem = fmt.Sprintf("%s: the %s image %q of the rendered config names no version", m.Name, component, image.Desired)
				return hop
			}

			lives = append(lives, live)

			if from == nil || live.LessThan(from) {
				from = live
			}

			if to == nil || to.LessThan(desired) {
				to = desired
			}

			due = due || image.Live != image.Desired
		}
	}

	if from == nil || !due {
		return hop
	}

	hop.From, hop.To = core(from), core(to)

	switch {
	case to.Major() != from.Major():
		hop.Problem = noWayAcrossMajors(from, to)
	case to.Minor() > from.Minor()+1:
		hop.Version = releases.intermediate(from.Major(), from.Minor()+1)

		// A component that is in the next minor already was put there by this hop, begun earlier
		// and perhaps with another release than is the newest now. The rest follows it.
		for _, live := range lives {
			if live.Major() == from.Major() && live.Minor() == from.Minor()+1 {
				hop.Version = core(live)
			}
		}
	default:
		hop.Version = hop.To
	}

	return hop
}

// target is the image a component is brought to by a hop: the one its rendered config names, or
// that image at the hop's version while the rendered one is further away.
func (h KubernetesHop) target(image KubernetesImage) string {
	desired, ok := ImageVersion(image.Desired)
	hop, err := version.ParseGeneric(h.Version)

	if !ok || err != nil || !hop.LessThan(desired) {
		return image.Desired
	}

	return withVersion(image.Desired, h.Version)
}

// KubernetesSettings are the cluster-level inputs of a Kubernetes upgrade decision.
type KubernetesSettings struct {
	// Aborted is the version whose upgrade a human aborted. It is not started again.
	Aborted string
	// Problems are what the checks of the hop found: a Talos version that does not support it, a
	// flag it removed, objects of an API it no longer serves. Unchecked says why they could not
	// be run; an upgrade that was not checked does not start.
	Problems  []string
	Unchecked string
	// NoBackup says why there is no recent backup of etcd although spec.backup asks for one.
	NoBackup string
	// Release is what the release the hop leads to asks of the cluster.
	Release Release
	// Policy is the user's rollout policy as it stands now (docs/scope.md §6.4).
	Policy Policy
	// Releases chooses the release of a minor on the way to the version asked for (§7.5).
	Releases Releases
}

// KubernetesUpgrade is the planner's answer to "is a Kubernetes upgrade due, and may it start?".
// Its turns are one component on one machine each: the API server on every control plane, then
// the controller manager, the scheduler, and the kubelet on control planes and then on workers,
// which brings the kube-proxy image of a control plane's config along. Its targets are the images
// the components are to name, by TurnKey, kube-proxy's included. Held lists the workers that need
// the upgrade and are on hold.
type KubernetesUpgrade struct {
	Due
	Hop KubernetesHop
	// Behind lists the machines with a component that does not name what its spec renders.
	Behind []string
}

// PlanKubernetes decides whether a Kubernetes upgrade is due and whether it may start. p is this
// pass over the cluster: unlike a rollout that may be there to repair a node, an upgrade starts
// only when every node is healthy.
func PlanKubernetes(machines []KubernetesMachine, s KubernetesSettings, p Pass) KubernetesUpgrade {
	out := KubernetesUpgrade{Hop: HopOf(machines, s.Releases), Due: Due{Targets: map[string]string{}}}

	var stale, heldControlPlanes, downgrades, lines []string

	ordered := slices.Clone(machines)
	slices.SortFunc(ordered, func(a, b KubernetesMachine) int {
		return cmp.Or(-cmp.Compare(rank(a.ControlPlane), rank(b.ControlPlane)), strings.Compare(a.Name, b.Name))
	})

	for _, m := range ordered {
		if !m.Current {
			stale = append(stale, m.Name)
			continue
		}

		if slices.ContainsFunc(KubernetesComponents, func(c string) bool {
			image, has := m.Images[c]
			return has && image.Live != image.Desired
		}) {
			out.Behind = append(out.Behind, m.Name)
		}
	}

	if !out.Hop.Due() {
		if out.Hop.Problem != "" && len(out.Behind) > 0 {
			out.Pending = slices.Clone(out.Behind)
			out.BlockReason, out.BlockMessage = BlockIncompatible, out.Hop.Problem
		}

		return out
	}

	for _, component := range KubernetesTurns {
		for _, m := range ordered {
			if _, has := m.Images[component]; !m.Current || !has {
				continue
			}

			// What the turn brings each image it changes to, and which of them are not there yet.
			targets, changes, downgrade := map[string]string{}, []string(nil), false

			for _, c := range Changes(component) {
				image, has := m.Images[c]
				if !has {
					continue
				}

				target := out.Hop.target(image)
				targets[c] = target

				if image.Live == target {
					continue
				}

				if live, _ := ImageVersion(image.Live); version.MustParseGeneric(out.Hop.Version).LessThan(live) {
					downgrades = append(downgrades, fmt.Sprintf("%s runs %s %s", m.Name, c, core(live)))
					downgrade = true

					continue
				}

				changes = append(changes, TurnKey(c, m.Name)+" "+image.Live+" "+target)
			}

			if downgrade || len(changes) == 0 {
				continue
			}

			if m.Hold {
				if m.ControlPlane {
					heldControlPlanes = append(heldControlPlanes, m.Name)
				} else if !slices.Contains(out.Held, m.Name) {
					out.Held = append(out.Held, m.Name)
				}

				continue
			}

			out.Pending = append(out.Pending, TurnKey(component, m.Name))
			for c, target := range targets {
				out.Targets[TurnKey(c, m.Name)] = target
			}

			lines = append(lines, changes...)
		}
	}

	out.Change = fingerprint(lines)
	out.AbortStands = s.Aborted != "" && s.Aborted == out.Hop.To

	if len(out.Pending) == 0 && len(downgrades)+len(heldControlPlanes) > 0 {
		// Nothing can be done, and that has to be said about something.
		out.Pending = slices.Clone(out.Behind)
	}

	if len(out.Pending) == 0 {
		return out
	}

	var downgrade, held, unchecked block

	if len(downgrades) > 0 {
		downgrade = block{BlockIncompatible, fmt.Sprintf("Kubernetes is not downgraded, and the spec asks for %s while %s",
			out.Hop.To, strings.Join(downgrades, ", "))}
	}

	if len(heldControlPlanes) > 0 {
		held = block{BlockIncompatible, "a Kubernetes upgrade cannot leave a control plane out, and these are on hold: " +
			strings.Join(slices.Compact(heldControlPlanes), ", ")}
	}

	if s.Unchecked != "" {
		unchecked = block{BlockNotCurrent, "the upgrade could not be checked: " + s.Unchecked}
	}

	refused, unread, unacknowledged := s.Release.blocks()

	out.BlockReason, out.BlockMessage = firstBlock(
		downgrade,
		held,
		incompatibleBlock(s.Problems),
		refused,
		unacknowledged,
		s.Policy.block(),
		staleBlock(stale),
		unchecked,
		unread,
		abortedBlock(out.AbortStands, "the upgrade to this version"),
		backupBlock(s.NoBackup),
		gateBlock(VerifyGate(p).And(s.Policy.Gates())),
	)

	return out
}

// KubernetesTryTimeout is how long Talos keeps the tried config of a component's turn before it
// reverts it.
//
// For most components that is the try window of any config change. The API server is different:
// its restart takes the Kubernetes API away from everything on its node, and on a cluster with one
// control plane from everything. The controller manager and the scheduler lose their leases and
// restart, the operator loses its own, and none of it can be seen until the API answers again. A
// cluster in that state is not unhealthy, it is settling, and it is given what a node gets to come
// back after a reboot: stepTimeout to be healthy, then the soak and the margin to confirm in.
func KubernetesTryTimeout(component string, t Timing) time.Duration {
	if component != ComponentAPIServer {
		return t.TryTimeout
	}

	return max(t.TryTimeout, t.StepTimeout+t.Soak+ConfirmMargin)
}

// NextKubernetesStep decides what to do for the turn in flight: one component on one node. Once
// the image is on the node the turn is a config change like any other (NextStep), with one
// more check: the component runs the new version.
//
// The pull comes first so that the component is only down for its restart, and so that an image
// that cannot be pulled is found while nothing changed.
func NextKubernetesStep(step Step, node Node, pre, checks Gate, t Timing, now time.Time) Action {
	if step.Name != StepPulling {
		return NextStep(step, node, pre, checks, t, now)
	}

	// Nothing was sent yet, and nothing is recorded about the node's config: the config change
	// that follows the pull is worked out from what the node runs then.
	return step.do(Pull, "pulled", node.Reachable, notReachable, pre, t, now)
}
