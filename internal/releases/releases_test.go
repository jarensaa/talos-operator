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
package releases_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/config/machine"

	"github.com/jarensaa/talos-operator/internal/releases"
	"github.com/jarensaa/talos-operator/internal/talos/talostest"
)

const (
	oldTalos, newTalos = "v1.14.2", "v1.15.0"
	doc                = "apiVersion: v1alpha1\nkind: "
)

func ptr(b bool) *bool { return &b }

// controlPlane is a control plane whose config has the given documents, and of which all is known.
func controlPlane(t *testing.T, patches ...string) releases.Machine {
	t.Helper()

	return releases.Machine{
		Name: "cp-1", ControlPlane: true, Config: talostest.Generate(t, talostest.Input(t, patches...)),
		SecureBoot: ptr(false), SELinuxEnforcing: ptr(false), IPVS: []releases.IPVSUse{},
	}
}

func worker(t *testing.T, patches ...string) releases.Machine {
	t.Helper()

	in := talostest.Input(t, patches...)
	in.Role = machine.TypeWorker

	return releases.Machine{
		Name: "w-1", Config: talostest.Generate(t, in),
		SecureBoot: ptr(false), SELinuxEnforcing: ptr(false), IPVS: []releases.IPVSUse{},
	}
}

func ids(items []releases.Item) []string {
	out := make([]string, 0, len(items))
	for _, i := range items {
		out = append(out, i.ID)
	}

	return out
}

const (
	multipathd = doc + "ExtensionServiceConfig\nname: multipathd\nconfigFiles:\n  - content: a\n    mountPath: /etc/multipath.conf\n"
	criMetrics = doc + "CRICustomizationConfig\nname: metrics\ncontent: |\n  [metrics]\n    address = \"0.0.0.0:11234\"\n"
	ipvs       = doc + "KubeProxyConfig\nmode: ipvs\n"
	tpmVolumes = "talos-1.15/tpm-volumes"
	tpmKey     = "provisioning:\n  diskSelector: {match: disk.transport == \"nvme\"}\n  minSize: 1GiB\n  maxSize: 2GiB\n" +
		"encryption:\n  provider: luks2\n  keys: [{slot: 0, tpm: {}}]\n"
	tpmUser    = doc + "UserVolumeConfig\nname: data\n" + tpmKey
	tpmRaw     = doc + "RawVolumeConfig\nname: data\n" + tpmKey
	tpmSwap    = doc + "SwapVolumeConfig\nname: data\n" + tpmKey
	ipvsModule = doc + "KernelModuleConfig\nname: ip_vs\n"
)

func TestWhatATalosUpgradeFinds(t *testing.T) {
	refused := controlPlane(t)
	refused.Refused = "parse failed"

	large := doc + "ExtensionServiceConfig\nname: big\nconfigFiles:\n  - mountPath: /etc/big\n    content: " +
		strings.Repeat("a", 1<<20) + "\n"

	volumes := func(patch string, phases map[string]string) releases.Machine {
		m := worker(t, patch)
		m.Volumes = phases

		return m
	}

	for _, tt := range []struct {
		name    string
		machine releases.Machine
		want    string
	}{
		{"nothing", controlPlane(t), ""},
		{"a config the release refuses", refused, "talos-1.15/config-refused"},
		{"too many files", controlPlane(t, large), "talos-1.15/extension-config-size"},
		{"multipath where it was", controlPlane(t, multipathd), "talos-1.15/multipath"},
		{"multipath in its new place", controlPlane(t, multipathd,
			doc+"EtcFileConfig\nname: multipath.conf\ncontents: a\n"), ""},
		{"containerd's metrics", worker(t, criMetrics), "talos-1.15/containerd-v4"},
		{"containerd's metrics in both places", worker(t, strings.TrimSuffix(criMetrics, "\n")+
			"\n  [plugins.\"io.containerd.server.v1.metrics\"]\n    address = \"0.0.0.0:11234\"\n"), ""},
		{"IPVS without its module", controlPlane(t, ipvs), "talos-1.15/ipvs-kube-proxy"},
		{"IPVS with its module", controlPlane(t, ipvs, ipvsModule), ""},
		{"a user volume with a TPM key that waits", volumes(tpmUser, map[string]string{"u-data": "waiting"}), tpmVolumes},
		{"one that failed", volumes(tpmUser, map[string]string{"u-data": "failed"}), tpmVolumes},
		{"one Talos says nothing of", volumes(tpmUser, map[string]string{"EPHEMERAL": "ready"}), tpmVolumes},
		{"one that is ready", volumes(tpmUser, map[string]string{"u-data": "ready"}), ""},
		{"a raw volume with a TPM key that waits", volumes(tpmRaw, map[string]string{"r-data": "waiting"}), tpmVolumes},
		{"a swap volume with a TPM key that waits", volumes(tpmSwap, map[string]string{"s-data": "waiting"}), tpmVolumes},
		{"a volume with another key that waits", volumes(strings.Replace(tpmUser, "tpm: {}", "nodeID: {}", 1),
			map[string]string{"u-data": "waiting"}), ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := releases.Before(releases.Talos, oldTalos, newTalos, nil, []releases.Machine{tt.machine})
			if strings.Join(ids(got.Findings), ",") != tt.want || len(got.Unknown) != 0 {
				t.Fatalf("got %v, not known %v, want %q", got.Findings, got.Unknown, tt.want)
			}

			if tt.want != "" && !slices.Equal(got.Findings[0].Machines, []string{tt.machine.Name}) {
				t.Fatalf("the finding names %v", got.Findings[0].Machines)
			}
		})
	}
}

// IPVS that is in use on any node is needed on all of them, with the schedulers its services have.
func TestIPVSInUse(t *testing.T) {
	const id = "talos-1.15/ipvs-in-use"

	used := []releases.IPVSUse{{Machine: "cp-1", Schedulers: []string{"rr", "wlc"}}, {Machine: "cp-2", Schedulers: []string{"rr"}}}
	module := func(name string) string { return doc + "KernelModuleConfig\nname: " + name + "\n" }

	for _, tt := range []struct {
		name          string
		use           []releases.IPVSUse
		patches       []string
		found, unread bool
		says          string
	}{
		{"nothing uses it", []releases.IPVSUse{}, nil, false, false, ""},
		{"not every node was read", nil, nil, false, true, "not read"},
		{"it is used", used, nil, true, false, "configured on cp-1, cp-2, and its config does not load ip_vs, ip_vs_rr, ip_vs_wlc."},
		{"a scheduler is missing", used, []string{ipvsModule, module("ip_vs_rr")}, true, false, "does not load ip_vs_wlc."},
		{"every module is loaded", used, []string{ipvsModule, module("ip_vs_rr"), module("ip_vs_wlc")}, false, false, ""},
		{"the entry about kube-proxy says it", used, []string{ipvs}, false, false, ""},
	} {
		m := controlPlane(t, tt.patches...)
		m.IPVS = tt.use

		got := releases.Before(releases.Talos, oldTalos, newTalos, nil, []releases.Machine{m})
		if slices.Contains(ids(got.Findings), id) != tt.found || slices.Contains(ids(got.Unknown), id) != tt.unread {
			t.Errorf("%s: got %+v", tt.name, got)
		}

		for _, i := range slices.Concat(got.Findings, got.Unknown) {
			if i.ID == id && !strings.Contains(i.Message, tt.says) {
				t.Errorf("%s: got %q", tt.name, i.Message)
			}
		}
	}

	// A config that was not read does not answer it, unless nothing uses IPVS.
	for _, use := range [][]releases.IPVSUse{{}, used} {
		got := releases.Before(releases.Talos, oldTalos, newTalos, nil, []releases.Machine{{Name: "w-1", Unread: "no answer", IPVS: use}})
		if slices.Contains(ids(got.Unknown), id) != (len(use) > 0) {
			t.Errorf("%v: got %v", use, got.Unknown)
		}
	}
}

// A human is asked about IPVS only for workloads that could use it where no node shows it.
func TestWhoMayUseIPVSUnseen(t *testing.T) {
	for _, tt := range []struct {
		name    string
		who     []string
		patches []string
		asked   bool
		says    string
	}{
		{"nobody", []string{}, nil, false, ""},
		{"not read", nil, nil, true, ""},
		{"a workload", []string{"b/vpn", "a/balancer", "b/vpn"}, nil, true, "to themselves: a/balancer, b/vpn. "},
		{"the module is loaded", []string{"a/balancer"}, []string{ipvsModule}, false, ""},
		{"not read, and the module is loaded", nil, []string{ipvsModule}, false, ""},
	} {
		m := worker(t, tt.patches...)
		m.NetAdmins = tt.who

		got := releases.Before(releases.Talos, oldTalos, newTalos, nil, []releases.Machine{m}).Acknowledge

		at := slices.IndexFunc(got, func(i releases.Item) bool { return i.ID == "talos-1.15/ipvs" })
		if at >= 0 != tt.asked || tt.asked && !strings.Contains(got[at].Message, tt.says) {
			t.Errorf("%s: got %v", tt.name, got)
		}
	}
}

// Whether a volume with a key in the TPM is ready is asked only of a machine that has one.
func TestVolumesThatWereNotRead(t *testing.T) {
	got := releases.Before(releases.Talos, oldTalos, newTalos, nil, []releases.Machine{controlPlane(t), worker(t, tpmUser)})
	if len(got.Findings) != 0 || !slices.Equal(ids(got.Unknown), []string{tpmVolumes}) ||
		!slices.Equal(got.Unknown[0].Machines, []string{"w-1"}) {
		t.Fatalf("got %+v", got)
	}
}

// What is asked depends on what the machines are configured with.
func TestWhatAHumanIsAsked(t *testing.T) {
	const always15 = "talos-1.15/ipvs"

	secure := controlPlane(t)
	secure.SecureBoot = ptr(true)
	enforcing := controlPlane(t)
	enforcing.SELinuxEnforcing = ptr(true)
	enforcing.HostPaths = []releases.HostPath{{Workload: "a/agent", Path: "/etc/kubernetes/"}}

	kubelet := func(config string) string { return doc + "KubeletConfig\nconfig:\n  " + config + "\n" }

	for _, tt := range []struct {
		name          string
		product       string
		from, to      string
		machine       releases.Machine
		want, wantNot []string
	}{
		{"every cluster, to 1.15", releases.Talos, oldTalos, newTalos, controlPlane(t), []string{always15},
			[]string{"talos-1.15/lockdown", "talos-1.15/image-gc", "talos-1.15/etc-kubernetes",
				"talos-1.15/api-access", "talos-1.15/system-reserved"}},
		{"Secure Boot, to 1.14", releases.Talos, "v1.13.4", oldTalos, secure, []string{"talos-1.14/lockdown"}, nil},
		{"SELinux", releases.Talos, oldTalos, newTalos, enforcing, []string{"talos-1.15/etc-kubernetes"}, nil},
		{"a reservation without memory", releases.Talos, oldTalos, newTalos,
			controlPlane(t, kubelet("systemReserved: {cpu: 100m}")), []string{"talos-1.15/system-reserved"}, nil},
		{"a reservation with memory", releases.Talos, oldTalos, newTalos,
			controlPlane(t, kubelet("systemReserved: {memory: 1Gi}")), nil, []string{"talos-1.15/system-reserved"}},
		{"every cluster, to 1.14", releases.Talos, "v1.13.4", oldTalos, controlPlane(t),
			[]string{"talos-1.14/flexvolume", "talos-1.14/tls-1.3", "talos-1.14/etcd-metrics-port", "talos-1.14/nts",
				"talos-1.14/dhcp-search-domains"},
			[]string{"talos-1.14/lockdown", "talos-1.14/multipath"}},
		{"time servers of its own", releases.Talos, "v1.13.4", oldTalos,
			controlPlane(t, doc+"TimeSyncConfig\nntp:\n  servers: [time.example.com]\n"), nil, []string{"talos-1.14/nts"}},
		{"search domains of its own", releases.Talos, "v1.13.4", oldTalos,
			controlPlane(t, doc+"ResolverConfig\nsearchDomains:\n  domains: [example.com]\n"), nil, []string{"talos-1.14/dhcp-search-domains"}},
		{"every cluster, to Kubernetes 1.38", releases.Kubernetes, "1.37.1", "1.38.0", controlPlane(t),
			[]string{"kubernetes-1.38/env-files", "kubernetes-1.38/user-namespaces"},
			[]string{"kubernetes-1.38/oidc-key-size", "kubernetes-1.38/dra-node-allocatable"}},
		{"an issuer of tokens", releases.Kubernetes, "1.37.1", "1.38.0",
			controlPlane(t, doc+"KubeAuthenticationConfig\nconfiguration:\n"+
				"  apiVersion: apiserver.config.k8s.io/v1beta1\n  kind: AuthenticationConfiguration\n"+
				"  jwt:\n    - issuer: {url: https://id.example.com, audiences: [a]}\n      claimMappings: {username: {claim: sub, prefix: \"\"}}\n"),
			[]string{"kubernetes-1.38/oidc-key-size"}, nil},
		{"a gate that is on", releases.Kubernetes, "1.37.1", "1.38.0",
			controlPlane(t, doc+"KubeSchedulerConfig\nextraArgs:\n  feature-gates: DRANodeAllocatableResources=true\n"),
			[]string{"kubernetes-1.38/dra-node-allocatable"}, nil},
		{"no events", releases.Kubernetes, "1.36.2", "1.37.1", controlPlane(t, kubelet("eventRecordQPS: 0")),
			[]string{"kubernetes-1.37/event-rate"}, []string{"kubernetes-1.37/selinux-mount"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			machines := []releases.Machine{tt.machine}

			got := releases.Before(tt.product, tt.from, tt.to, nil, machines)
			if len(got.Findings)+len(got.Unknown) != 0 || got.Problem != "" {
				t.Fatalf("got %+v", got)
			}

			asked := ids(got.Acknowledge)
			for _, id := range tt.want {
				if !slices.Contains(asked, id) {
					t.Errorf("%s is not asked: %v", id, asked)
				}
			}

			for _, id := range tt.wantNot {
				if slices.Contains(asked, id) {
					t.Errorf("%s is asked", id)
				}
			}

			// What was acknowledged is not asked again, and what is left is.
			if got := releases.Before(tt.product, tt.from, tt.to, asked[1:], machines); !slices.Equal(ids(got.Acknowledge), asked[:1]) {
				t.Errorf("after the rest was acknowledged: %v", ids(got.Acknowledge))
			}

			if got := releases.Before(tt.product, tt.from, tt.to, asked, machines); !got.Clear() {
				t.Errorf("after everything was acknowledged: %+v", got)
			}
		})
	}
}

// Secure Boot images lost lockdown=confidentiality with 1.14, and the notes of 1.15 say it again.
func TestLockdownIsAskedOnce(t *testing.T) {
	secure := controlPlane(t)
	secure.SecureBoot = ptr(true)

	for from, want := range map[string]string{oldTalos: "", "v1.13.4": "talos-1.14/lockdown"} {
		var got []string

		for _, id := range ids(releases.Before(releases.Talos, from, newTalos, nil, []releases.Machine{secure}).Acknowledge) {
			if strings.HasSuffix(id, "/lockdown") {
				got = append(got, id)
			}
		}

		if strings.Join(got, ",") != want {
			t.Errorf("from %s: got %v, want %q", from, got, want)
		}
	}
}

// What mends itself is said, and holds nothing up.
func TestANoteStandsInTheWayOfNothing(t *testing.T) {
	const imageGC = "talos-1.15/image-gc"

	own := controlPlane(t, doc+"KubeletConfig\nconfig:\n  imageGCHighThresholdPercent: 85\n")

	for _, tt := range []struct {
		name         string
		machine      releases.Machine
		acknowledged []string
		want         string
	}{
		{"by default", controlPlane(t), []string{"talos-1.15/ipvs"}, imageGC},
		{"thresholds of its own", own, []string{"talos-1.15/ipvs"}, ""},
		{"acknowledged when it was asked", controlPlane(t), []string{"talos-1.15/ipvs", imageGC}, ""},
	} {
		got := releases.Before(releases.Talos, oldTalos, newTalos, tt.acknowledged, []releases.Machine{tt.machine})
		if strings.Join(ids(got.Notes), ",") != tt.want || !got.Clear() {
			t.Errorf("%s: got %+v", tt.name, got)
		}
	}
}

func TestWhoMountsEtcKubernetes(t *testing.T) {
	mounts := func(paths ...string) []releases.HostPath {
		out := make([]releases.HostPath, 0, len(paths))
		for _, p := range paths {
			out = append(out, releases.HostPath{Workload: "a/" + strings.Trim(p, "/"), Path: p})
		}

		return out
	}

	for _, tt := range []struct {
		name      string
		enforcing *bool
		paths     []releases.HostPath
		asked     bool
		names     string
	}{
		{"nothing mounts it", ptr(true), mounts("/var/lib", "/etc/kubernetes-other", "/etc/cni"), false, ""},
		{"no workload mounts anything", ptr(true), mounts(), false, ""},
		{"it is mounted", ptr(true), mounts("/var/lib", "/etc/kubernetes"), true, "a/etc/kubernetes (/etc/kubernetes)"},
		{"something in it is", ptr(true), mounts("/etc/kubernetes/kubelet.conf"), true, "kubelet.conf"},
		{"the directory it is in is", ptr(true), mounts("/etc/"), true, "a/etc (/etc)"},
		{"all of the node is", ptr(true), mounts("/"), true, "a/ (/)"},
		{"many do", ptr(true), mounts("/etc/kubernetes/1", "/etc/kubernetes/2", "/etc/kubernetes/3", "/etc/kubernetes/4",
			"/etc/kubernetes/5", "/etc/kubernetes/6", "/etc/kubernetes/7"), true, ", 2 more. "},
		{"SELinux does not enforce", ptr(false), mounts("/etc/kubernetes"), false, ""},
		{"SELinux does not enforce, and the workloads were not read", ptr(false), nil, false, ""},
		{"the workloads were not read", ptr(true), nil, true, ""},
		{"SELinux was not read, and it is mounted", nil, mounts("/etc/kubernetes"), true, ""},
		{"SELinux was not read, and nothing mounts it", nil, mounts("/var"), false, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := controlPlane(t)
			m.SELinuxEnforcing, m.HostPaths = tt.enforcing, tt.paths

			got := releases.Before(releases.Talos, oldTalos, newTalos, nil, []releases.Machine{m}).Acknowledge

			at := slices.IndexFunc(got, func(i releases.Item) bool { return i.ID == releases.EtcKubernetes })
			if (at >= 0) != tt.asked {
				t.Fatalf("got %v", got)
			}

			if at >= 0 && !strings.Contains(got[at].Message, tt.names) {
				t.Fatalf("got %q, want it to name %q", got[at].Message, tt.names)
			}
		})
	}
}

func TestWhatAKubernetesUpgradeFinds(t *testing.T) {
	pod := doc + "KubeStaticPodConfig\nname: a\npod:\n  apiVersion: v1\n  kind: Pod\n  metadata: {name: a, annotations: {secret: b}}\n" +
		"  spec:\n    containers:\n      - name: a\n        image: b\n        %s\n"

	for _, tt := range []struct {
		name, from, to, patch, want string
	}{
		{"a gate that was removed", "1.37.1", "1.38.0",
			doc + "KubeletConfig\nextraArgs:\n  feature-gates: A=true,RelaxedEnvironmentVariableValidation=true\n", "kubernetes-1.38/removed-gates"},
		{"a gate that was locked", "1.37.1", "1.38.0",
			doc + "KubeAPIServerConfig\nextraArgs:\n  feature-gates: [\"kube:DRADeviceTaints=false\"]\n", "kubernetes-1.38/dra-taints"},
		{"a gate that was locked, set as it is", "1.37.1", "1.38.0",
			doc + "KubeletConfig\nconfig:\n  featureGates: {DRADeviceTaints: true}\n", ""},
		{"a gate in the kubelet's config", "1.37.1", "1.38.0",
			doc + "KubeletConfig\nconfig:\n  featureGates: {DRADeviceTaints: false}\n", "kubernetes-1.38/dra-taints"},
		{"a static pod with a secret", "1.33.1", "1.34.0",
			strings.ReplaceAll(pod, "%s", "envFrom: [{secretRef: {name: c}}]"), "kubernetes-1.34/static-pods"},
		{"a static pod without", "1.33.1", "1.34.0", strings.ReplaceAll(pod, "%s", "env: [{name: c, value: secretRef}]"), ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := releases.Before(releases.Kubernetes, tt.from, tt.to, nil, []releases.Machine{controlPlane(t, tt.patch)})
			if strings.Join(ids(got.Findings), ",") != tt.want {
				t.Fatalf("got %v, want %q", got.Findings, tt.want)
			}
		})
	}
}

// What was not read is neither yes nor no: a check says that it is not known, and a human is
// asked where they would be if it applied.
func TestWhatWasNotReadIsNotFine(t *testing.T) {
	unread := releases.Machine{Name: "w-1", Unread: "the node did not answer"}

	got := releases.Before(releases.Talos, oldTalos, newTalos, nil, []releases.Machine{controlPlane(t), unread})
	if len(got.Findings) != 0 || !slices.Contains(ids(got.Unknown), "talos-1.15/ipvs-kube-proxy") || got.Clear() {
		t.Fatalf("got %+v", got)
	}

	for _, id := range []string{"talos-1.15/etc-kubernetes", "talos-1.15/api-access"} {
		if !slices.Contains(ids(got.Acknowledge), id) {
			t.Errorf("%s is not asked", id)
		}
	}
}

func TestTheWayToAVersion(t *testing.T) {
	machines := []releases.Machine{controlPlane(t)}

	if got := releases.Before(releases.Talos, "v1.14.1", oldTalos, nil, machines); !got.Clear() {
		t.Errorf("a patch release asks for something: %+v", got)
	}

	// A pre-release is on the way to its minor, and is asked about like it.
	if got := releases.Before(releases.Talos, oldTalos, "v1.15.0-rc.0", nil, machines); len(got.Acknowledge) == 0 {
		t.Error("a pre-release asks for nothing")
	}

	// Two minors ask for what both ask for.
	both := ids(releases.Before(releases.Talos, "v1.13.4", newTalos, nil, machines).Acknowledge)
	if !slices.Contains(both, "talos-1.14/flexvolume") || !slices.Contains(both, "talos-1.15/ipvs") {
		t.Errorf("got %v", both)
	}

	for _, to := range []string{"v1.99.0", "latest"} {
		if got := releases.Before(releases.Talos, oldTalos, to, nil, machines); got.Problem == "" || got.Clear() {
			t.Errorf("%s has no record, and nothing stands in the way", to)
		}
	}
}

func TestTheContractIsWhatIsMigrated(t *testing.T) {
	for _, tt := range []struct{ talos, contract, want string }{
		{"v1.15.0", "v1.14", "talos-1.15/version-contract"},
		{"v1.15.0", "v1.13", "talos-1.15/version-contract"},
		{"v1.14.2", "v1.13", "talos-1.14/version-contract"},
		{"v1.14.2", "v1.14", ""},
		{"v1.14.2", "v1.15", ""},
		{"v1.14.2", "", ""},
		{"", "v1.14", ""},
	} {
		if got := releases.After(tt.talos, tt.contract); strings.Join(ids(got), ",") != tt.want {
			t.Errorf("Talos %s with the contract %q: got %v, want %q", tt.talos, tt.contract, got, tt.want)
		}
	}
}

// Findings are written to status and into pull requests.
func TestFindingsQuoteNoValue(t *testing.T) {
	const secret = "hunter2"

	m := controlPlane(t, strings.ReplaceAll(criMetrics, "0.0.0.0:11234", secret),
		strings.ReplaceAll(multipathd, "content: a", "content: "+secret))

	got := releases.Before(releases.Talos, "v1.13.4", newTalos, nil, []releases.Machine{m})
	if len(got.Findings) != 2 {
		t.Fatalf("got %v", got.Findings)
	}

	for _, item := range slices.Concat(got.Findings, got.Acknowledge) {
		if strings.Contains(item.String(), secret) {
			t.Errorf("%s quotes a value", item.ID)
		}
	}
}
