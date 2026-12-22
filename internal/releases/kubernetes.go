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
package releases

const schedulerPlugins = "For who writes plugins for the scheduler."

// kubernetesRecords are the records of the Kubernetes minors this operator upgrades to: of their
// notes, what Kubernetes itself calls urgent. Removed flags, feature gates and APIs are
// go-kubernetes's to know (docs/scope.md §7.4), and are only here where its list lacks one.
var kubernetesRecords = []Record{
	{Product: Kubernetes, Minor: 32},
	{Product: Kubernetes, Minor: 33, Entries: []Entry{
		{Section: "#130711", Verdict: NotAffected, Why: "A feature gate that is off."},
		{Section: "#129370", Verdict: NotAffected, Why: "For who writes storage drivers."},
		{Section: "#130401", Verdict: NotAffected, Why: "Talos's kernel has what the check looks for."},
		{Section: "#129023", Verdict: NotAffected, Why: schedulerPlugins},
	}},
	{Product: Kubernetes, Minor: 34, Entries: []Entry{
		{
			Section: "#131845", Verdict: Acknowledge, ID: "kubernetes-1.34/metric-labels",
			Why: "Dashboards and alerts are not looked at.",
			Do: "metrics of the API server and of etcd have other labels (resource_prefix, type and kind became group and resource): change " +
				"dashboards and alerts that use them",
		},
		{Section: "#130161", Verdict: Handled, Why: "go-kubernetes looks for the flag.", Test: "TestTheRemovedFlagsAreKnown"},
		{
			Section: "#131837", Verdict: Check, ID: "kubernetes-1.34/static-pods", Why: "The kubelet refuses such a pod.",
			Do: "a static pod can no longer refer to objects of the API: give it what it needs in another way", Applies: staticPodReferences,
		},
		{Section: "#130720", Verdict: NotAffected, Why: schedulerPlugins},
	}},
	{Product: Kubernetes, Minor: 35, Entries: []Entry{
		{Section: "#133779", Verdict: Handled, Why: "go-kubernetes looks for the flag.", Test: "TestTheRemovedFlagsAreKnown"},
		{Section: "#134744", Verdict: NotAffected, Why: "Talos uses cgroups v2."},
	}},
	{Product: Kubernetes, Minor: 36, Entries: []Entry{
		{
			Section: "#136399", Verdict: Acknowledge, ID: "kubernetes-1.36/volume-metric", Why: "Dashboards and alerts are not looked at.",
			Do: "the metric volume_operation_total_errors is now volume_operation_errors_total: change dashboards and alerts that use it",
		},
		{Section: "#135393", Verdict: NotAffected, Why: schedulerPlugins},
	}},
	{Product: Kubernetes, Minor: 37, Entries: []Entry{
		{
			Section: "#139956", Verdict: Acknowledge, ID: "kubernetes-1.37/selinux-mount",
			Why: "Matters where the kubelet labels volumes, which on Talos takes selinuxCategories.",
			Do: "a volume is mounted with the SELinux label of its pod: make sure that no two pods with different labels share a volume " +
				"(https://kubernetes.io/blog/2026/04/22/breaking-changes-in-selinux-volume-labeling/)",
			Applies: selinuxCategories,
		},
		{Section: "#138572", Verdict: Handled, Why: "go-kubernetes looks for objects of the API.", Test: "TestTheRemovedFlagsAreKnown"},
		{
			Section: "#117119", Verdict: Acknowledge, ID: "kubernetes-1.37/event-rate", Why: "Whether no limit is meant is the owner's to say.",
			Do:      "eventRecordQPS: 0 now means no limit, and meant the default before: set 50 to keep that",
			Applies: unlimitedEvents,
		},
		{Section: "#139837", Verdict: NotAffected, Why: "A reminder: who may read a node's logs could see most of it before."},
	}},
	{Product: Kubernetes, Minor: 38, Entries: []Entry{
		{Section: "#142955", Verdict: NotAffected, Why: schedulerPlugins},
		{Section: "#143796", Verdict: NotAffected, Why: schedulerPlugins},
		{
			Section: "#143221", Verdict: Acknowledge, ID: "kubernetes-1.38/env-files", Why: "What the files of workloads hold is not looked at.",
			Do: "a container that takes variables from a file (fileKeyRef) does not start when a line has a # right behind a closing single " +
				"quote: make sure that none has",
		},
		{Section: "#142118", Verdict: NotAffected, Why: schedulerPlugins},
		{Section: "#144030", Verdict: NotAffected, Why: "Windows."},
		{
			Section: "#141345", Verdict: Acknowledge, ID: "kubernetes-1.38/user-namespaces",
			Why: "Talos has no /etc/subuid, so only the second half matters. Pods are not looked at.",
			Do: "a kubelet does not start while its node has a pod with hostUsers: false that is stuck in ContainerCreating: make sure that " +
				"there is none",
		},
		{
			Section: "#140256", Verdict: Check, ID: "kubernetes-1.38/dra-taints", Why: "A gate that is locked refuses to be turned off, and the component does not start.",
			Do: "the gate can no longer be turned off: remove it", Applies: setsGate(setOff, "DRADeviceTaints", "DRADeviceTaintRules"),
		},
		{
			Section: "#142768", Verdict: Acknowledge, ID: "kubernetes-1.38/dra-node-allocatable", Why: "Off unless the gate was turned on.",
			Do:      "pods that use devices with nodeAllocatableResources have to be created again after the upgrade",
			Applies: setsGate(setOn, "DRANodeAllocatableResources"),
		},
		{Section: "#141741", Verdict: Handled, Why: "go-kubernetes looks for the gate.", Test: "TestTheRemovedFlagsAreKnown"},
		{Section: "#141789", Verdict: Handled, Why: "go-kubernetes looks for the gate.", Test: "TestTheRemovedFlagsAreKnown"},
		{Section: "#143180", Verdict: NotAffected, Why: "Metrics that are alpha."},
		{Section: "#143439", Verdict: NotAffected, Why: "For who builds against these libraries. Expressions keep their meaning."},
		{
			Section: "#143657", Verdict: Acknowledge, ID: "kubernetes-1.38/oidc-key-size", Why: "The issuer's keys are not asked for.",
			Do: "tokens signed with an RSA key larger than 4096 bits are no longer accepted: make sure that your issuer's is not", Applies: oidc,
		},
		{Section: "#143357", Verdict: NotAffected, Why: "The metrics it replaces are deprecated and still there."},
		{
			Section: Unlisted, Verdict: Check, ID: "kubernetes-1.38/removed-gates",
			Why:     "go-kubernetes v0.2.46 made its list for 1.38 from a beta, and the release removed one gate more.",
			Do:      "the release removed it, and the component does not start with it: remove it",
			Applies: setsGate(func(string) bool { return true }, "RelaxedEnvironmentVariableValidation"),
		},
	}},
}
