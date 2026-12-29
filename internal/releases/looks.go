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

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/siderolabs/talos/pkg/machinery/config/config"
	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/siderolabs/talos/pkg/machinery/resources/block"
)

// What the entries ask of a machine. Each answers from what it was handed, says that it cannot
// tell where something was not read, and never quotes a value of the config.

func yes(format string, args ...any) Answer {
	return Answer{Applies: true, Detail: fmt.Sprintf(format, args...)}
}

// inConfig asks a machine's config. A config that was not read leaves the question open.
func inConfig(look func(cfg config.Config, m Machine) Answer) func(Machine) Answer {
	return func(m Machine) Answer {
		if m.Config == nil {
			return Answer{Unknown: true, Detail: "its config was not read: " + m.Unread}
		}

		if m.Partial != "" {
			return Answer{Unknown: true, Detail: m.Partial}
		}

		return look(m.Config, m)
	}
}

// onControlPlanes asks control planes only.
func onControlPlanes(look func(Machine) Answer) func(Machine) Answer {
	return func(m Machine) Answer {
		if !m.ControlPlane {
			return Answer{}
		}

		return look(m)
	}
}

// refusedConfig: the new release does not load the machine's config, and a node that cannot load
// its config at boot does not come up.
func refusedConfig(m Machine) Answer {
	if m.Refused != "" {
		return yes("the release refuses its config (%s)", m.Refused)
	}

	return Answer{}
}

func secureBoot(m Machine) Answer {
	if m.SecureBoot == nil {
		return Answer{Unknown: true, Detail: "whether its firmware has Secure Boot on was not read"}
	}

	return Answer{Applies: *m.SecureBoot}
}

// The entries that ask what is not read in every pass: EtcKubernetes what the workloads of the
// cluster mount (Machine.HostPaths), IPVSInUse what the nodes balance with IPVS (Machine.IPVS), and
// IPVS which workloads may do so where no node shows it (Machine.NetAdmins).
const (
	EtcKubernetes = "talos-1.15/etc-kubernetes"
	IPVSInUse     = "talos-1.15/ipvs-in-use"
	IPVS          = "talos-1.15/ipvs"
)

// maxNamed bounds how many workloads an answer names.
const maxNamed = 5

// etcKubernetes: the machine enforces SELinux, and a workload mounts /etc/kubernetes, something in
// it, or a directory it is in.
func etcKubernetes(m Machine) Answer {
	if m.SELinuxEnforcing != nil && !*m.SELinuxEnforcing {
		return Answer{}
	}

	if m.HostPaths == nil {
		return Answer{Unknown: true, Detail: "what the workloads mount of a node was not read"}
	}

	var who []string

	for _, p := range m.HostPaths {
		if at := path.Clean("/" + p.Path); within(at, "/etc/kubernetes") || within("/etc/kubernetes", at) {
			who = append(who, p.Workload+" ("+at+")")
		}
	}

	switch {
	case len(who) == 0:
		return Answer{}
	case m.SELinuxEnforcing == nil:
		return Answer{Unknown: true, Detail: "whether it enforces SELinux was not read"}
	}

	return yes("these mount it, or a directory it is in: %s", named(who))
}

// named lists workloads, each once, and only so many.
func named(who []string) string {
	who = slices.Clone(who)
	slices.Sort(who)
	who = slices.Compact(who)

	if more := len(who) - maxNamed; more > 0 {
		who = append(who[:maxNamed], fmt.Sprintf("%d more", more))
	}

	return strings.Join(who, ", ")
}

// within reports whether a clean, absolute path is a directory or in it.
func within(p, dir string) bool {
	return p == dir || strings.HasPrefix(p, strings.TrimSuffix(dir, "/")+"/")
}

// defaultTimeServers: the node keeps its time by Talos's default server.
var defaultTimeServers = inConfig(func(cfg config.Config, _ Machine) Answer {
	sync := cfg.NetworkTimeSyncConfig()

	return Answer{Applies: sync == nil || !sync.Disabled() && len(sync.Servers()) == 0}
})

// dhcpv4: an interface of the node gets its address by DHCP, or Talos asks for one on every link
// because the config configures none.
var dhcpv4 = inConfig(func(cfg config.Config, _ Machine) Answer {
	if resolver := cfg.NetworkResolverConfig(); resolver != nil && resolver.SearchDomains().IsPresent() {
		return Answer{}
	}

	return Answer{Applies: cfg.RunDefaultDHCPOperators() || len(cfg.NetworkDHCPv4Configs()) > 0 || legacyDHCP(cfg)}
})

func legacyDHCP(cfg config.Config) bool {
	if cfg.Machine() == nil {
		return false
	}

	return slices.ContainsFunc(cfg.Machine().Network().Devices(), func(d config.Device) bool {
		return !d.Ignore() && d.DHCP()
	})
}

const (
	multipathService = "multipathd"
	multipathFile    = "multipath.conf"
)

// multipathInService: the config of multipathd is where its extension no longer reads it.
var multipathInService = inConfig(func(cfg config.Config, _ Machine) Answer {
	has := slices.ContainsFunc(cfg.ExtensionServiceConfigs(), func(c config.ExtensionServiceConfig) bool {
		return c.Name() == multipathService
	})
	moved := slices.ContainsFunc(cfg.EtcFileConfigs(), func(c config.EtcFileConfig) bool { return c.Name() == multipathFile })

	if !has || moved {
		return Answer{}
	}

	return yes("it has an ExtensionServiceConfig %s and no EtcFileConfig %s", multipathService, multipathFile)
})

// serviceConfigSize: the config files of extension services share a file system of 1 MiB.
var serviceConfigSize = inConfig(func(cfg config.Config, _ Machine) Answer {
	const limit = 1 << 20

	size := 0

	for _, c := range cfg.ExtensionServiceConfigs() {
		for _, f := range c.ConfigFiles() {
			size += len(f.Content())
		}
	}

	if size < limit {
		return Answer{}
	}

	return yes("the files of its ExtensionServiceConfigs are larger than 1 MiB together")
})

// pendingTPMVolumes: a volume with a key in the TPM is still to be provisioned. Before 1.15 Talos
// only warns of it, and from then on starts neither the container runtime nor the kubelet until it
// is there (T/internal/app/machined/pkg/controllers/hardware/pcr_status.go, pendingTPMVolumes, and
// .../system/services/cri.go in v1.15.0). STATE and EPHEMERAL are left out: a node runs with them.
var pendingTPMVolumes = inConfig(func(cfg config.Config, m Machine) Answer {
	volumes := tpmVolumes(cfg)
	if len(volumes) == 0 {
		return Answer{}
	}

	if m.Volumes == nil {
		return Answer{Unknown: true, Detail: "it has volumes with a key in the TPM, and whether they are ready was not read"}
	}

	pending := slices.DeleteFunc(volumes, func(id string) bool {
		return slices.Contains([]string{block.VolumePhaseReady.String(), block.VolumePhaseMissing.String(),
			block.VolumePhaseClosed.String()}, m.Volumes[id])
	})
	if len(pending) == 0 {
		return Answer{}
	}

	slices.Sort(pending)

	return yes("these volumes have a key in the TPM and are not ready: %s", strings.Join(pending, ", "))
})

// tpmVolumes are the IDs of the volumes a config gives a key in the TPM, but for STATE and EPHEMERAL.
func tpmVolumes(cfg config.Config) []string {
	var ids []string

	add := func(id string, encryption config.EncryptionConfig) {
		if encryption != nil && slices.ContainsFunc(encryption.Keys(), func(k config.EncryptionKey) bool { return k.TPM() != nil }) {
			ids = append(ids, id)
		}
	}

	for _, v := range cfg.UserVolumeConfigs() {
		add(constants.UserVolumePrefix+v.Name(), v.Encryption())
	}

	for _, v := range cfg.RawVolumeConfigs() {
		add(constants.RawVolumePrefix+v.Name(), v.Encryption())
	}

	for _, v := range cfg.SwapVolumeConfigs() {
		add(constants.SwapVolumePrefix+v.Name(), v.Encryption())
	}

	for _, name := range config.PromotableSystemVolumeNames {
		if v, ok := cfg.Volumes().ByName(name); ok {
			add(name, v.Encryption())
		}
	}

	return ids
}

// criFile is the legacy form of a customization of containerd's config.
const criFile = "20-customization.part"

// movedServerKeys are the settings of containerd's config version 3 that version 4 has elsewhere,
// by section. Those of [debug] that are not listed stay where they are.
var movedServerKeys = map[string]struct{ keys, to string }{
	"metrics": {`address|grpc_histogram`, `io.containerd.server.v1.metrics`},
	"grpc":    {`\w+`, `io.containerd.server.v1.grpc`},
	"ttrpc":   {`\w+`, `io.containerd.server.v1.ttrpc`},
	"debug":   {`address|uid|gid`, `io.containerd.server.v1.debug`},
}

var (
	tomlHeader = regexp.MustCompile(`^\s*\[+\s*([^\]]+?)\s*\]+`)
	tomlKey    = regexp.MustCompile(`^\s*([\w"'.-]+)\s*=`)
)

// movedSections lists the sections of a containerd config fragment whose settings version 4
// ignores, unless the fragment sets them where version 4 has them too. It reads the lines of TOML
// a person writes, tables and dotted keys, which is all that can name such a section.
func movedSections(fragment string) []string {
	var found []string

	section := ""

	for line := range strings.SplitSeq(fragment, "\n") {
		if header := tomlHeader.FindStringSubmatch(line); header != nil {
			section = header[1]

			continue
		}

		key := tomlKey.FindStringSubmatch(line)
		if key == nil {
			continue
		}

		at, name := section, key[1]
		if section == "" {
			at, name, _ = strings.Cut(name, ".")
		}

		moved, known := movedServerKeys[at]
		// An inline table, "metrics = {...}", has the keys behind it.
		if !known || name != "" && !regexp.MustCompile("^(?:"+moved.keys+")$").MatchString(name) {
			continue
		}

		if !strings.Contains(fragment, moved.to) && !slices.Contains(found, at) {
			found = append(found, at)
		}
	}

	return found
}

// containerdV3: a customization of containerd sets something where the new version ignores it.
var containerdV3 = inConfig(func(cfg config.Config, _ Machine) Answer {
	var where []string

	for _, c := range cfg.CRICustomizationConfigs() {
		for _, section := range movedSections(c.Content()) {
			where = append(where, fmt.Sprintf("[%s] in CRICustomizationConfig %s", section, c.Name()))
		}
	}

	if cfg.Machine() != nil {
		files, err := cfg.Machine().Files()
		if err != nil {
			return Answer{Unknown: true, Detail: "its machine.files could not be read"}
		}

		for _, f := range files {
			if strings.HasSuffix(f.Path(), criFile) {
				for _, section := range movedSections(f.Content()) {
					where = append(where, fmt.Sprintf("[%s] in machine.files %s", section, criFile))
				}
			}
		}
	}

	if len(where) == 0 {
		return Answer{}
	}

	slices.Sort(where)

	return yes("it sets %s", strings.Join(slices.Compact(where), ", "))
})

// proxyWithoutIPVS: kube-proxy is told to use IPVS, and no config loads its module.
var proxyWithoutIPVS = inConfig(func(cfg config.Config, _ Machine) Answer {
	proxy := cfg.K8sProxyConfig()
	if proxy == nil || !proxy.Enabled() {
		return Answer{}
	}

	mode, _ := proxy.Config()["mode"].(string)
	if proxy.Mode() != "ipvs" && mode != "ipvs" && !slices.Contains(proxy.ExtraArgs()["proxy-mode"], "ipvs") {
		return Answer{}
	}

	if loads(cfg, ipvsModule) {
		return Answer{}
	}

	return yes("its config has kube-proxy in IPVS mode, and none loads the kernel module ip_vs")
})

const ipvsModule = "ip_vs"

// loads reports whether a config loads a kernel module.
func loads(cfg config.Config, module string) bool {
	return slices.ContainsFunc(cfg.KernelModuleConfigs(), func(c config.KernelModuleConfig) bool { return c.Name() == module })
}

// ipvsInUse: a node of the cluster has IPVS services, and the machine's config does not load the
// modules they need. Every machine needs them: what configures a service may move to it.
func ipvsInUse(m Machine) Answer {
	// Then the entry about kube-proxy says so.
	if proxyWithoutIPVS(m).Applies {
		return Answer{}
	}

	if m.IPVS == nil {
		return Answer{Unknown: true, Detail: "whether the nodes have IPVS services was not read from all of them"}
	}

	var on, modules []string

	for _, use := range m.IPVS {
		on = append(on, use.Machine)
		for _, scheduler := range use.Schedulers {
			modules = append(modules, ipvsModule+"_"+scheduler)
		}
	}

	if len(modules) == 0 {
		return Answer{}
	}

	slices.Sort(modules)
	modules = append([]string{ipvsModule}, slices.Compact(modules)...)

	return inConfig(func(cfg config.Config, _ Machine) Answer {
		missing := slices.DeleteFunc(modules, func(module string) bool { return loads(cfg, module) })
		if len(missing) == 0 {
			return Answer{}
		}

		return yes("IPVS services are configured on %s, and its config does not load %s", named(on), strings.Join(missing, ", "))
	})(m)
}

// ipvsUnseen: a workload may use IPVS where no node shows it, and the machine's config does not
// load it. Whoever loads the module has seen to it.
func ipvsUnseen(m Machine) Answer {
	switch {
	case m.NetAdmins != nil && len(m.NetAdmins) == 0:
		return Answer{}
	case m.Config != nil && m.Partial == "" && loads(m.Config, ipvsModule):
		return Answer{}
	case m.NetAdmins == nil:
		return Answer{Unknown: true, Detail: "which workloads may configure a network of their own was not read"}
	}

	return yes("these may configure the network they have to themselves: %s", named(m.NetAdmins))
}

// defaultImageGC: neither threshold of the kubelet's image garbage collection is set.
var defaultImageGC = inConfig(func(cfg config.Config, _ Machine) Answer {
	extra := kubeletConfig(cfg)
	_, high := extra["imageGCHighThresholdPercent"]
	_, low := extra["imageGCLowThresholdPercent"]

	return Answer{Applies: !high && !low}
})

// reservedWithoutMemory: the kubelet's systemReserved says something, and nothing of memory.
var reservedWithoutMemory = inConfig(func(cfg config.Config, _ Machine) Answer {
	reserved, ok := kubeletConfig(cfg)["systemReserved"].(map[string]any)
	_, memory := reserved["memory"]

	return Answer{Applies: ok && !memory}
})

func kubeletConfig(cfg config.Config) map[string]any {
	if kubelet := cfg.K8sKubeletConfig(); kubelet != nil {
		return kubelet.ExtraConfig()
	}

	return nil
}

// readsTalosAPI: workloads may read the Talos API with a role that is not os:admin.
var readsTalosAPI = inConfig(func(cfg config.Config, _ Machine) Answer {
	access := cfg.K8sTalosAPIAccessConfig()

	return Answer{Applies: access != nil && slices.ContainsFunc(access.AllowedRoles(), func(role string) bool { return role != "os:admin" })}
})

// staticPodReferences: a static pod of the config refers to an object of the API.
var staticPodReferences = inConfig(func(cfg config.Config, _ Machine) Answer {
	for _, pod := range cfg.K8sStaticPodConfigs() {
		if field := apiReference(pod.Pod()); field != "" {
			return yes("static pod %s refers to an object of the Kubernetes API (%s)", pod.Name(), field)
		}
	}

	return Answer{}
})

// apiReference is the first field of a pod that refers to an object of the API: what makes the
// kubelet refuse a static pod.
func apiReference(value any) string {
	fields := []string{
		"serviceAccountName", "serviceAccount", "secret", "configMap", "secretRef", "configMapRef", "secretKeyRef",
		"configMapKeyRef", "persistentVolumeClaim", "resourceClaims", "csi",
	}

	switch v := value.(type) {
	case map[string]any:
		keys := make([]string, 0, len(v))
		for key := range v {
			keys = append(keys, key)
		}

		slices.Sort(keys)

		for _, key := range keys {
			if slices.Contains(fields, key) && v[key] != nil && v[key] != "" {
				return key
			}

			// What a pod calls itself, or carries as an annotation, refers to nothing.
			if key == "metadata" || key == "status" {
				continue
			}

			if found := apiReference(v[key]); found != "" {
				return found
			}
		}
	case []any:
		for _, item := range v {
			if found := apiReference(item); found != "" {
				return found
			}
		}
	}

	return ""
}

// featureGates is what the components of a machine's config set of the given gates, as "<gate> of
// <component>". A gate counts when wanted accepts the value it is given.
func featureGates(cfg config.Config, controlPlane bool, wanted func(value string) bool, gates ...string) []string {
	args := map[string]map[string][]string{}

	if kubelet := cfg.K8sKubeletConfig(); kubelet != nil {
		args["kubelet"] = kubelet.ExtraArgs()
	}

	if controlPlane {
		if c := cfg.K8sAPIServerConfig(); c != nil {
			args["kube-apiserver"] = c.ExtraArgs()
		}

		if c := cfg.K8sControllerManagerConfig(); c != nil {
			args["kube-controller-manager"] = c.ExtraArgs()
		}

		if c := cfg.K8sSchedulerConfig(); c != nil {
			args["kube-scheduler"] = c.ExtraArgs()
		}
	}

	var found []string

	for component, flags := range args {
		for _, value := range flags["feature-gates"] {
			for pair := range strings.SplitSeq(value, ",") {
				// A gate may name its component's emulated version: "kube:Gate=true".
				gate, set, _ := strings.Cut(strings.TrimSpace(pair), "=")
				gate = gate[strings.LastIndex(gate, ":")+1:]

				if slices.Contains(gates, gate) && wanted(strings.ToLower(set)) {
					found = append(found, gate+" of "+component)
				}
			}
		}
	}

	if set, ok := kubeletConfig(cfg)["featureGates"].(map[string]any); ok {
		for _, gate := range gates {
			if value, has := set[gate]; has && wanted(fmt.Sprint(value)) {
				found = append(found, gate+" of kubelet")
			}
		}
	}

	slices.Sort(found)

	return slices.Compact(found)
}

// setsGate: a component of the machine is started with one of the gates at a value that is wanted.
func setsGate(wanted func(string) bool, gates ...string) func(Machine) Answer {
	return inConfig(func(cfg config.Config, m Machine) Answer {
		if found := featureGates(cfg, m.ControlPlane, wanted, gates...); len(found) > 0 {
			return yes("it sets the feature gate %s", strings.Join(found, ", "))
		}

		return Answer{}
	})
}

func setOff(value string) bool { return value == "false" }
func setOn(value string) bool  { return value == "true" }
func isZero(value any) bool    { return fmt.Sprint(value) == "0" }

// unlimitedEvents: the kubelet's rate of events is set to 0, which means something else now.
var unlimitedEvents = inConfig(func(cfg config.Config, _ Machine) Answer {
	value, set := kubeletConfig(cfg)["eventRecordQPS"]

	return Answer{Applies: set && isZero(value)}
})

// selinuxCategories: workloads get SELinux labels of their own.
var selinuxCategories = inConfig(func(cfg config.Config, _ Machine) Answer {
	profile := cfg.SecurityProfileConfig()

	return Answer{Applies: profile != nil && profile.SELinuxCategories()}
})

// oidc: the API server trusts tokens of an issuer outside the cluster.
var oidc = onControlPlanes(inConfig(func(cfg config.Config, _ Machine) Answer {
	if auth := cfg.K8sAuthenticationConfig(); auth != nil {
		if issuers, ok := auth.Configuration()["jwt"].([]any); ok && len(issuers) > 0 {
			return Answer{Applies: true}
		}
	}

	if c := cfg.K8sAPIServerConfig(); c != nil {
		for arg := range c.ExtraArgs() {
			if strings.HasPrefix(arg, "oidc-") {
				return Answer{Applies: true}
			}
		}
	}

	return Answer{}
}))
