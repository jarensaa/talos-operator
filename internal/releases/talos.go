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

// talosRecords are the records of the Talos minors this operator upgrades to. The oldest it runs
// with (talos.MinSupportedTalos) has none: nothing is upgraded to it from what is supported.
var talosRecords = []Record{
	{Product: Talos, Minor: 14, Entries: []Entry{
		{Section: "Component Updates", Verdict: NotAffected, Why: "What matters of them has a section of its own."},
		{Section: "XFS scrub", Verdict: NotAffected, Why: "Off until a document asks for it."},
		{Section: "XFS Allocation Group Geometry", Verdict: NotAffected, Why: "Only file systems that are created from now on."},
		{Section: "EtcFileConfig", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "Containerd NRI", Verdict: NotAffected, Why: "An interface that only a plugin on the host uses. The note has the document that turns it off."},
		{
			Section: "FlexVolume Host Path Removed", Verdict: Acknowledge, ID: "talos-1.14/flexvolume",
			Why: "Which workloads mount the path is not in a machine config.",
			Do: "Talos no longer has /usr/libexec/kubernetes: make sure that no storage driver is a FlexVolume, and that no pod mounts " +
				"that path from the host",
		},
		{Section: "CRI Customization Configuration", Verdict: Handled, Why: "A change restarts the container runtime, and is classified as that.",
			Test: "TestClassify"},
		{Section: "CRI Base Runtime Specification Configuration", Verdict: Handled, Why: "As above.", Test: "TestClassify"},
		{
			Section: "NTS for Time Synchronization", Verdict: Acknowledge, ID: "talos-1.14/nts",
			Why: "Whether the network lets it through cannot be told. A node that does not get the time does not finish booting.",
			Do: "the default time server is asked over NTS, which needs TCP 4460 out of the network besides UDP 123: make sure it is open, " +
				"or name time servers of your own",
			Applies: defaultTimeServers,
		},
		{
			Section: "TLS 1.3 Minimum Version", Verdict: Acknowledge, ID: "talos-1.14/tls-1.3",
			Why: "What connects to the API server from outside is not known here.",
			Do:  "the Kubernetes API server and etcd accept TLS 1.3 only: make sure that everything that connects to them speaks it",
		},
		{Section: "Default Installer Image", Verdict: Handled, Why: "The operator installs from Image Factory only.",
			Test: "TestBuildRefusesNonFactoryInstallers"},
		{Section: "Host DNS Configuration", Verdict: Migrate, Why: "Comes with the version contract."},
		{Section: "HTTP Probe Support", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "Cluster Discovery", Verdict: Migrate, Why: "Comes with the version contract, which moves the identity without changing it."},
		{Section: "Kubernetes Multi-document Configuration", Verdict: Migrate, Why: "Comes with the version contract."},
		{
			Section: "DHCP", Verdict: Acknowledge, ID: "talos-1.14/dhcp-search-domains",
			Why: "What the DHCP server hands out is not known here, and pods get the search domains of their node.",
			Do: "the search domains a DHCP server hands out are now used by the node and its pods: make sure they are wanted, or set " +
				"searchDomains in a ResolverConfig",
			Applies: dhcpv4,
		},
		{Section: "Dedicated System Volumes", Verdict: NotAffected,
			Why: "Chosen when a node is installed. A control plane with a volume of its own for etcd keeps etcd's data when it is removed (docs/scope.md §7.7)."},
		{Section: "DNS over TLS (DoT) and DNS over HTTPS (DoH) Support", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "Image Cache Configuration", Verdict: Migrate, Why: "Comes with the version contract."},
		{Section: "Flannel CNI", Verdict: NotAffected, Why: "Talos applies Flannel's manifest when a cluster is bootstrapped, and not on an upgrade."},
		{
			Section: "etcd", Verdict: Acknowledge, ID: "talos-1.14/etcd-metrics-port",
			Why: "Who reads etcd's metrics, and what a firewall outside the cluster blocks, is not known here.",
			Do: "etcd serves its metrics and its HTTP health on port 2383 and no longer on 2379: change what scrapes them, and block 2383 " +
				"wherever 2379 is blocked",
		},
		{Section: "Btrfs Support", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "ICMP send_redirects Disabled by Default", Verdict: NotAffected,
			Why: "Kubernetes does not use them. A node that routes for others still does, without telling them of a shorter way."},
		{Section: "LVM Status", Verdict: NotAffected, Why: "Resources the operator does not read."},
		{Section: "Support Bundle Encryption", Verdict: NotAffected, Why: "talosctl. The operator keeps what a failed node said in a Secret of its own."},
		{Section: "Native BGP", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "Virtual Ethernet Pairs", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "LVM Wipe", Verdict: NotAffected, Why: "A call the operator has no use for."},
		{Section: "LVM Volume Group Creation", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "LVM Logical Volume Creation", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "RAID Array Creation", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "Booting from a RAID Array", Verdict: NotAffected, Why: "Chosen when a node is installed."},
		{Section: "Kernel Module Status", Verdict: NotAffected, Why: "The operator does not read the resource it replaces."},
		{Section: "Kernel Multi-document Configuration", Verdict: Migrate, Why: "Comes with the version contract."},
		{Section: "Udev Rules Multi-document Configuration", Verdict: Migrate, Why: "Comes with the version contract."},
		{Section: "Apply Configuration Modes", Verdict: NotAffected, Why: "An option of talosctl. The operator tries a config and confirms it."},
		{Section: "Encryption Discards", Verdict: NotAffected, Why: "Off until a document asks for it."},
		{Section: "Filesystem Trim", Verdict: Migrate, Why: "On by default in a config of the new contract."},
		{Section: "Unattended Install Configuration", Verdict: Migrate, Why: "Comes with the version contract."},
		{Section: "Workload Isolation (sandboxd)", Verdict: Migrate,
			Why:   "On in a config of the new contract, and an upgrade alone does not turn it on. It takes a reboot, so migrating leaves it out.",
			Layer: "apiVersion: v1alpha1\nkind: SecurityProfileConfig\n$patch: delete\n"},
		{Section: "In-tree Volume Plugins Deprecated", Verdict: NotAffected, Why: "Only with workload isolation, which an upgrade does not turn on."},
		{
			Section: "Secure Boot images no longer have lockdown=confidentiality enabled by default", Verdict: Acknowledge,
			ID: "talos-1.14/lockdown", Why: "Whether the stricter setting is wanted is the owner's to say.",
			Do: "a machine with Secure Boot starts with lockdown=integrity in place of confidentiality: add lockdown=confidentiality to the " +
				"schematic's kernel arguments if you need it",
			Applies: secureBoot,
		},
		{Section: "Extension Service Configuration", Verdict: NotAffected, Why: "Says what was never supported. Nothing changes."},
		{
			Section: "Multipath Configuration", Verdict: Acknowledge, ID: "talos-1.14/multipath",
			Why: "An older Talos does not know EtcFileConfig, so the change cannot be made before this upgrade.",
			Do: "multipathd waits after the upgrade until an EtcFileConfig multipath.conf replaces its ExtensionServiceConfig: have that " +
				"change ready, and expect volumes behind multipath to be missing until it is rolled out",
			Applies: multipathInService,
		},
		{Section: "Unified --namespace Flag", Verdict: NotAffected, Why: "talosctl."},
	}},

	{Product: Talos, Minor: 15, Entries: []Entry{
		{Section: "Component Updates", Verdict: NotAffected, Why: "What matters of them has a section of its own."},
		{
			Section: "CRI Waits for the TPM Lock", Verdict: Check, ID: "talos-1.15/tpm-volumes",
			Why: "Such a volume was only warned of, and now keeps the kubelet from starting: the node does not come back from the upgrade. " +
				"STATE and EPHEMERAL are waited for as well, and are there on a node that runs.",
			Do: "Talos 1.15 does not start the kubelet before every volume with a key in the TPM is ready: fix the volume, such as a disk " +
				"selector that matches no disk, or remove its document",
			Applies: pendingTPMVolumes,
		},
		{Section: "PKI Key Types", Verdict: NotAffected, Why: "For new certificate authorities. A cluster keeps the ones it has."},
		{Section: "talosctl", Verdict: NotAffected, Why: "The operator does not use it."},
		{Section: "System Disk Detection", Verdict: NotAffected,
			Why: "Talos tells its own disk from another with a Talos layout, and falls back to what it did. The operator names no disk when it upgrades or removes."},
		{
			Section: "containerd", Verdict: Check, ID: "talos-1.15/containerd-v4",
			Why: "What moved is ignored without an error. A setting may be written in both places, and each version reads its own, so it can be added first.",
			Do: "Talos 1.15 reads containerd's configuration as version 4 and ignores these settings where they are: set them in the plugin " +
				"section version 4 has for them as well, beside the old ones",
			Applies: containerdV3,
		},
		{
			Section: "Extension Services", Verdict: Check, ID: "talos-1.15/config-refused",
			Why: "A node whose saved config the new version refuses does not load it at boot. Mount paths of ExtensionServiceConfig are why it is " +
				"here, and it finds whatever else the new version no longer accepts.",
			Do: "change what is refused before the upgrade", Applies: refusedConfig,
		},
		{
			Section: "Extension Services", Verdict: Check, ID: "talos-1.15/extension-config-size", Why: "The files share a file system of 1 MiB.",
			Do: "make them smaller", Applies: serviceConfigSize,
		},
		{
			Section: "Extension Services", Verdict: Check, ID: "talos-1.15/multipath", Why: "From 1.14 on the change can be made first.",
			Do:      "move the configuration of multipathd into an EtcFileConfig multipath.conf, and delete the ExtensionServiceConfig",
			Applies: multipathInService,
		},
		{
			Section: "Kernel", Verdict: Check, ID: "talos-1.15/ipvs-kube-proxy",
			Why: "IPVS is a module now, and nothing loads it by itself. Naming a module that an older kernel has built in does nothing there.",
			Do:  "add a KernelModuleConfig for ip_vs and one for its scheduler, such as ip_vs_rr, or change the mode", Applies: proxyWithoutIPVS,
			// The scheduler is kube-proxy's default, and the other two are what it looks for as well.
			Layer: module("ip_vs") + "---\n" + module("ip_vs_rr") + "---\n" + module("ip_vs_wrr") + "---\n" + module("ip_vs_sh"),
		},
		{
			Section: "Kernel", Verdict: Check, ID: IPVSInUse,
			Why: "A load balancer or a CNI may use IPVS, and so may a kube-proxy the operator does not see the config of. The kernel lists the " +
				"services on a node's own network (/proc/net/ip_vs).",
			Do: "the kernel no longer has IPVS built in: add a KernelModuleConfig for each of these modules, or stop using IPVS", Applies: ipvsInUse,
		},
		{
			Section: "Kernel", Verdict: Acknowledge, ID: IPVS,
			Why: "A pod with a network of its own may use IPVS there, and no node lists it. Only a pod that is privileged or has NET_ADMIN can.",
			Do: "the kernel no longer has IPVS built in: make sure that no workload uses it in a network of its own, as keepalived may, " +
				"or load ip_vs and its schedulers with KernelModuleConfig documents",
			Applies: ipvsUnseen,
		},
		{
			Section: "Kernel", Verdict: Handled, Test: "TestLockdownIsAskedOnce",
			Why: "What it says of lockdown=confidentiality became so with 1.14 (T/pkg/machinery/imager/quirks/quirks.go, " +
				"ForcesLockdownConfidentiality), which every machine runs or passes on the way. The record of 1.14 asks.",
		},
		{
			Section: "Kubernetes", Verdict: Handled, Test: "TestWhatATalosUpgradeFinds",
			Why: "Webhook settings of the API server that are now rejected are found by talos-1.15/config-refused. The rest of the section is new, or mends itself.",
		},
		{
			Section: "Kubernetes", Verdict: Note, ID: "talos-1.15/image-gc",
			Why: "An image that is needed again is pulled again, and the thresholds can be set before or after.",
			Do: "the kubelet removes unused images once a disk is 75% full, and no longer at 85%: set the thresholds in the kubelet's " +
				"configuration if a node depends on an image it cannot pull again",
			Applies: defaultImageGC,
		},
		{
			Section: "Security", Verdict: Acknowledge, ID: EtcKubernetes,
			Why: "Which workloads mount the path can be seen, and not whether they read it, which many that mount all of / do not.",
			Do:  "pods can no longer read /etc/kubernetes of a node that enforces SELinux: make sure that none needs to", Applies: etcKubernetes,
		},
		{
			Section: "Talos API Access", Verdict: Acknowledge, ID: "talos-1.15/api-access",
			Why: "The operator reads as os:admin and is not concerned. What else reads the Talos API from inside the cluster is not known here.",
			Do: "reading some resources of the Talos API, and TimeCheck, now takes the role os:admin: make sure that the workloads that use the " +
				"API with another role are of a version that expects it",
			Applies: readsTalosAPI,
		},
		{Section: "Talos Containers", Verdict: NotAffected, Why: "Used by whoever declares them."},
		{Section: "Virtual Machines", Verdict: Handled, Why: "New documents, which have a class.", Test: "TestEveryDocumentKindOfMachineryHasAClass"},
		{
			Section: "Workload Resource Management", Verdict: Acknowledge, ID: "talos-1.15/system-reserved",
			Why: "The rest is new, or what a node does without being told.",
			Do: "the kubelet's systemReserved sets no memory, and Talos now adds 512Mi on a control plane and 384Mi on a worker: make sure that " +
				"what runs there fits, or set it",
			Applies: reservedWithoutMemory,
		},
		{Section: "Workload Resource Management", Verdict: Migrate, Why: "A config of the new contract says the default, which changes nothing."},
		{Section: "etcd", Verdict: Migrate, Why: "Comes with the version contract, which moves the authority without changing it."},
		{Section: "etcd", Verdict: Handled, Test: "TestEveryDocumentKindOfMachineryHasAClass",
			Why: "Talos restarts etcd for a changed argument and leaves the order to whoever changes it. A rollout changes one node at a time."},
		{Section: "Storage", Verdict: Migrate, Why: "SMART is read from the disks in a config of the new contract. The rest is new."},
		{Section: "Configuration without Kubernetes", Verdict: NotAffected, Why: "The operator runs in Kubernetes."},
		{Section: "Control Plane Endpoints", Verdict: Migrate,
			Why: "KubePrism asks an API server whether it is ready in a config of the new contract. That needs /readyz without credentials: where the API " +
				"server does not allow it, the try fails and Talos takes the config back."},
		{Section: "Network Links", Verdict: Handled, Why: "New documents, which have a class.", Test: "TestEveryDocumentKindOfMachineryHasAClass"},
		{Section: "Networking", Verdict: NotAffected, Why: "New, or how Talos does by itself what it did before."},
		{Section: "BGP", Verdict: NotAffected, Why: "Used by whoever declares it."},
		{Section: "CPU Scaling Configuration", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "Kernel Log Extra Tags", Verdict: NotAffected, Why: "New, and used by whoever declares it."},
		{Section: "Boot and Install", Verdict: NotAffected, Why: "Talos waits longer for its own disk, and refuses to install to one in other use."},
		{Section: "Kubernetes Root CA Bundle", Verdict: NotAffected, Why: "Differs only while a CA is rotated, which the operator does not do."},
		{Section: "Extra Manifest URL Credentials", Verdict: NotAffected,
			Why: "Talos's own resource gets another name. What it applied is tracked by object and not by that name, and the operator reads no manifest."},
		{Section: "Flannel", Verdict: NotAffected, Why: "Off in a config of this contract. A config of the next one turns the probes on."},
	}},
}

// module is the document that has a kernel module loaded.
func module(name string) string {
	return "apiVersion: v1alpha1\nkind: KernelModuleConfig\nname: " + name + "\n"
}
