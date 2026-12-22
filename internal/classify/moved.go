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

package classify

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math"
	"net/netip"
	"reflect"
	"slices"
	"strings"

	"github.com/siderolabs/crypto/x509"
	"github.com/siderolabs/talos/pkg/machinery/config"
	configdocs "github.com/siderolabs/talos/pkg/machinery/config/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/constants"
	yaml "go.yaml.in/yaml/v4"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/jarensaa/talos-operator/internal/render"
)

// A newer version contract writes the same settings in another place: what the legacy v1alpha1
// document held in fields moves to documents of its own. Compared by where things are written,
// that changes the cluster's identity; compared by what they say, it changes nothing. This file
// decides which of the two it is, for each value on its own (docs/scope.md §15.4).
//
// A value has moved only if one of the two configs has the document that holds it and the other
// does not, and both configs answer the same when asked for it through machinery's interface,
// which reads either form. Anything else, and anything that cannot be read, is classified as if
// this file did not exist.

// movable is a value that has a document of its own and a place in the legacy document.
type movable struct {
	// kind is the document. Of the two configs, exactly one has it.
	kind string
	// fields are the paths of the legacy document that hold the same.
	fields []string
	// value reads it from a config, whichever form it is written in, as something that is equal
	// exactly when the setting is. It reports false when the config does not say.
	value func(config.Provider) (any, bool)
}

// movables are the values whose move is recognised. A protected document that is not here is
// protected however it is written.
var movables = []movable{
	{"KubeClusterConfig", []string{"cluster.clusterName", "cluster.controlPlane.endpoint"}, clusterValue},
	{"KubeNetworkConfig", []string{"cluster.network.podSubnets", "cluster.network.serviceSubnets", "cluster.network.dnsDomain"}, networkValue},
	{"KubeAPIServerCAConfig", []string{"cluster.ca", "cluster.acceptedCAs"}, apiServerCAValue},
	{"KubeAggregatorCAConfig", []string{"cluster.aggregatorCA"}, aggregatorCAValue},
	{"KubeServiceAccountConfig", []string{"cluster.serviceAccount"}, serviceAccountValue},
	{etcdEncryptionKind, []string{"cluster.secretboxEncryptionSecret", "cluster.aescbcEncryptionSecret"}, etcdEncryptionValue},
	{"DiscoveryIdentityConfig", []string{"cluster.id", "cluster.secret"}, discoveryIdentityValue},
	{"EtcdCAConfig", []string{"cluster.etcd.ca"}, etcdCAValue},

	// The images are the Kubernetes upgrade's to change. The documents that name them are
	// classified as their kind is: only the field that is gone would call it another version.
	{kubeletKind, []string{"machine.kubelet.image"}, imageValue(configdocs.Config.K8sKubeletConfig)},
	{apiServerKind, []string{"cluster.apiServer.image"}, imageValue(configdocs.Config.K8sAPIServerConfig)},
	{controllerManagerKind, []string{"cluster.controllerManager.image"}, imageValue(configdocs.Config.K8sControllerManagerConfig)},
	{schedulerKind, []string{"cluster.scheduler.image"}, imageValue(configdocs.Config.K8sSchedulerConfig)},
	{proxyKind, []string{"cluster.proxy.image"}, imageValue(configdocs.Config.K8sProxyConfig)},
}

const (
	etcdEncryptionKind = "KubeEtcdEncryptionConfig"
	installFields      = "machine.install"
)

// moves answers what of a difference is a value that only moved.
type moves struct {
	live, desired *render.Config
	// from and to are the parsed configs, nil when they could not be parsed: then nothing moved.
	from, to config.Provider
	parsed   bool
	same     map[string]bool
}

// parse reads both configs, once and only when a difference may be a move. The error is dropped
// on purpose: it can quote the config, and a config that does not parse has nothing that moved.
func (m *moves) parse() bool {
	if !m.parsed {
		m.parsed = true

		from, fromErr := configloader.NewFromBytes(m.live.Bytes)
		to, toErr := configloader.NewFromBytes(m.desired.Bytes)

		if fromErr == nil && toErr == nil {
			m.from, m.to = from, to
		}
	}

	return m.from != nil && m.to != nil
}

// changedForm reports whether exactly one of the configs has a document of the kind.
func (m *moves) changedForm(kind string) bool {
	has := func(c *render.Config) bool {
		return slices.ContainsFunc(c.Keys, func(k render.DocKey) bool { return k.Kind() == kind })
	}

	return has(m.live) != has(m.desired)
}

// only reports whether the value of a movable is written elsewhere and is the same.
func (m *moves) only(v movable) bool {
	if same, asked := m.same[v.kind]; asked {
		return same
	}

	same := false

	if m.changedForm(v.kind) && m.parse() {
		from, known := v.value(m.from)
		to, alsoKnown := v.value(m.to)
		same = known && alsoKnown && reflect.DeepEqual(from, to)
	}

	if m.same == nil {
		m.same = map[string]bool{}
	}

	m.same[v.kind] = same

	return same
}

// document returns the class of a document only one of the configs has, given the class of its
// kind, and what to say about it.
func (m *moves) document(key render.DocKey, class Class) (Class, string) {
	if class != Protected {
		return class, string(key)
	}

	at := slices.IndexFunc(movables, func(v movable) bool { return v.kind == key.Kind() })
	if at < 0 || !m.only(movables[at]) {
		return class, string(key)
	}

	if key.Kind() == etcdEncryptionKind && readsUnencrypted(m.from) && !readsUnencrypted(m.to) {
		return Unknown, string(key) + ": the keys are the same, and the API server would no longer read Secrets " +
			"that are stored unencrypted"
	}

	return LiveSafe, string(key) + " (moved)"
}

// field returns the class of a field of the legacy document, given the class of its path.
func (m *moves) field(path string, class Class) Class {
	if class != Protected && class != Kubernetes {
		return class
	}

	for _, v := range movables {
		if slices.ContainsFunc(v.fields, func(f string) bool { return underPath(path, f) }) && m.only(v) {
			return LiveSafe
		}
	}

	return class
}

// whole returns the class of a document only one of the configs has: that of its kind, but for
// two kinds of which one form asks for less. desired is the document where the desired config is
// the one that has it.
func (m *moves) whole(key render.DocKey, desired []byte, class Class) Class {
	switch {
	case key.Kind() == workloadResourceKind && m.defaultReservation():
		return LiveSafe
	case key.Kind() == kernelModuleKind && onlyNames(desired):
		// Talos loads the module at once, and a revert leaves it loaded: that is all that is left of
		// it. A module whose parameters change, or that is no longer listed, stays as it is until a
		// reboot.
		return Unknown
	default:
		return class
	}
}

// onlyNames reports whether a document says nothing but its name.
func onlyNames(doc []byte) bool {
	var fields map[string]any
	if len(doc) == 0 || yaml.Unmarshal(doc, &fields) != nil {
		return false
	}

	for field := range fields {
		if field != "apiVersion" && field != "kind" && field != "name" {
			return false
		}
	}

	return true
}

// defaultReservation reports whether all that one config says of the workloads' resources and the
// other does not is what Talos 1.15 reserves for the host without being told: the document its
// contract generates then changes nothing.
func (m *moves) defaultReservation() bool {
	if !m.parse() {
		return false
	}

	said := m.to
	if said.WorkloadResourceConfig() == nil {
		said = m.from
	}

	doc := said.WorkloadResourceConfig()
	if doc == nil || said.Machine() == nil || !doc.KubepodsMemoryLimit().IsZero() || !doc.TalosContainersMemoryLimit().IsZero() ||
		!doc.VirtualMachinesMemoryLimit().IsZero() {
		return false
	}

	usual := constants.KubeletSystemReservedMemoryWorker
	if said.Machine().Type().IsControlPlane() {
		usual = constants.KubeletSystemReservedMemoryControlPlane
	}

	reserved, given := doc.MemoryReserved().Get()
	want := resource.MustParse(usual)

	return given && want.CmpInt64(int64(min(reserved, math.MaxInt64))) == 0 //nolint:gosec // bounded
}

// finding is one thing a difference does, with its class.
type finding struct {
	class  Class
	reason string
}

// install says what it means that the install section became the install document, or the
// reverse. It reports false when neither happened; then its parts are classified as always.
//
// Talos installs nothing on a node that is installed, whatever the config says
// (controllers/runtime/unattended_install.go in Talos v1.14). What the section still decides is
// the next upgrade: its installer takes the kernel arguments and the boot loader's settings from
// it (cmd/installer/cmd/installer/install.go:76-104), and the document has no place for them.
func (m *moves) install() ([]finding, bool) {
	if !m.changedForm(unattendedInstallKind) || !m.parse() {
		return nil, false
	}

	legacy, document := m.from, m.to
	if legacy.UnattendedInstallConfig() != nil {
		legacy, document = document, legacy
	}

	raw, doc := legacy.RawV1Alpha1(), document.UnattendedInstallConfig()
	if doc == nil || raw == nil || raw.MachineConfig == nil {
		return nil, false
	}

	fields := raw.MachineConfig.MachineInstall //nolint:staticcheck // legacy configuration
	if fields == nil {
		return nil, false
	}

	var (
		section = legacy.Machine().Install()
		out     = []finding{{LiveSafe, installFields + " (moved)"}}
		differs = func(class Class, field, why string) {
			out = append(out, finding{class, string(render.RootKey) + ": " + installFields + "." + field + why})
		}
	)

	if section.Image() != doc.InstallerImage() {
		differs(Installer, "image", "")
	}

	if !sameDisk(section, doc) {
		differs(BootTime, "disk", " is not the disk the new form selects")
	}

	if section.Zero() != doc.VolumeWipe() || doc.RebootAfterInstall() != nil {
		differs(BootTime, "wipe", "")
	}

	if len(section.ExtraKernelArgs()) > 0 {
		differs(BootTime, "extraKernelArgs", " has no place in the new form: put them in the schematic")
	}

	if len(fields.InstallExtensions) > 0 { //nolint:staticcheck // legacy configuration
		differs(BootTime, "extensions", " has no place in the new form: put them in the schematic")
	}

	if section.LegacyBIOSSupport() {
		differs(BootTime, "legacyBIOSSupport", " has no place in the new form")
	}

	if !section.GrubUseUKICmdline() {
		differs(Unknown, "grubUseUKICmdline", " is not set and becomes true: a node that boots with GRUB takes its "+
			"kernel arguments from the image from its next upgrade on")
	}

	return out, true
}

// sameDisk reports whether the install document selects the disk the section names.
func sameDisk(section configdocs.Install, doc configdocs.UnattendedInstallConfig) bool {
	want := fmt.Sprintf("disk.dev_path == %q", section.Disk())

	selector, err := section.DiskMatchExpression()
	if err != nil {
		return false
	}

	if selector != nil {
		want = selector.String()
	}

	expression := doc.VolumeSelector()

	return expression.String() == want
}

func clusterValue(cfg config.Provider) (any, bool) {
	c := cfg.K8sClusterConfig()
	if c == nil || c.ClusterEndpoint() == nil {
		return nil, false
	}

	return [2]string{c.ClusterName(), c.ClusterEndpoint().String()}, true
}

func networkValue(cfg config.Provider) (any, bool) {
	c := cfg.K8sNetworkConfig()
	if c == nil {
		return nil, false
	}

	return struct {
		pods, services []netip.Prefix
		domain         string
		mask4, mask6   int
	}{c.PodCIDRs(), c.ServiceCIDRs(), c.DNSDomain(), c.NodeCIDRMaskSizeIPv4(), c.NodeCIDRMaskSizeIPv6()}, true
}

func discoveryIdentityValue(cfg config.Provider) (any, bool) {
	c := cfg.DiscoveryIdentityConfig()
	if c == nil {
		return nil, false
	}

	return [2]string{c.ClusterID(), c.ClusterSecret()}, true
}

// authority is a certificate authority as a node has it: what it issues with, if anything, and
// what it accepts.
type authority struct {
	crt, key string
	accepted []string
}

func authorityValue(issuing *x509.PEMEncodedCertificateAndKey, accepted []*x509.PEMEncodedCertificate) (any, bool) {
	var (
		out authority
		ok  = true
	)

	read := func(raw []byte) string {
		s, isPEM := decoded(raw)
		ok = ok && isPEM

		return s
	}

	if issuing != nil {
		out.crt, out.key = read(issuing.Crt), read(issuing.Key)
	}

	for _, ca := range accepted {
		out.accepted = append(out.accepted, read(ca.Crt))
	}

	out.accepted = set(out.accepted)

	return out, ok && (out.crt != "" || len(out.accepted) > 0)
}

func apiServerCAValue(cfg config.Provider) (any, bool) {
	c := cfg.K8sAPIServerCAConfig()
	if c == nil {
		return nil, false
	}

	return authorityValue(c.IssuingCA(), c.AcceptedCAs())
}

func etcdCAValue(cfg config.Provider) (any, bool) {
	c := cfg.EtcdCAConfig()
	if c == nil {
		return nil, false
	}

	return authorityValue(c.IssuingCA(), c.AcceptedCAs())
}

func aggregatorCAValue(cfg config.Provider) (any, bool) {
	c := cfg.K8sAggregatorCAConfig()
	if c == nil {
		return nil, false
	}

	return authorityValue(c.IssuingCA(), c.AcceptedCAs())
}

func serviceAccountValue(cfg config.Provider) (any, bool) {
	c := cfg.K8sServiceAccountConfig()
	if c == nil || c.IssuingKey() == nil {
		return nil, false
	}

	// AcceptedKeys of the document panics on a key that is none.
	if _, err := c.IssuingKey().GetKey(); err != nil {
		return nil, false
	}

	issuing, ok := decoded(c.IssuingKey().Key)

	var accepted []string

	for _, key := range c.AcceptedKeys() {
		s, isPEM := decoded(key.Key)
		ok = ok && isPEM
		accepted = append(accepted, s)
	}

	return struct {
		issuing, issuer              string
		accepted, issuers, audiences []string
	}{issuing, c.IssuerURL(), set(accepted), set(c.AcceptedIssuers()), set(c.APIAudiences())}, ok
}

// imageValue reads the image a config names for a Kubernetes component.
func imageValue[T interface {
	comparable
	Image() string
}](component func(configdocs.Config) T) func(config.Provider) (any, bool) {
	return func(cfg config.Provider) (any, bool) {
		var none T

		c := component(cfg)
		if c == none {
			return nil, false
		}

		return c.Image(), c.Image() != ""
	}
}

// etcdEncryption is how the API server encrypts what it stores: the configuration, without the
// provider that reads what is not encrypted.
type etcdEncryption struct {
	Resources []struct {
		Resources []string         `json:"resources"`
		Providers []map[string]any `json:"providers"`
	} `json:"resources"`
}

// readEncryption returns a config's encryption, and whether it ends in the identity provider,
// with which the API server reads what is stored unencrypted.
//
// Machinery's interface does not answer for the legacy form, so it is written out here as Talos
// does (controllers/k8s/internal/k8stemplates/apiserver.go:41-85 in v1.14). The name of a key is
// part of what is stored, so it has to be the same as well.
func readEncryption(cfg config.Provider) (out etcdEncryption, identity, ok bool) {
	var document map[string]any

	if c := cfg.K8sEtcdEncryptionConfig(); c != nil {
		document = c.EtcdEncryptionConfig()
	} else if cfg.Cluster() != nil {
		var providers []any

		add := func(provider, name, secret string) {
			if secret != "" {
				providers = append(providers, map[string]any{provider: map[string]any{
					"keys": []any{map[string]any{"name": name, "secret": secret}},
				}})
			}
		}

		add("secretbox", "key2", cfg.Cluster().SecretboxEncryptionSecret())
		add("aescbc", "key1", cfg.Cluster().AESCBCEncryptionSecret())

		if len(providers) > 0 {
			document = map[string]any{"resources": []any{map[string]any{
				"resources": []any{"secrets"}, "providers": append(providers, map[string]any{"identity": map[string]any{}}),
			}}}
		}
	}

	raw, err := json.Marshal(document)
	if err != nil {
		return out, false, false
	}

	// A field this does not know could mean anything, so it is no answer.
	fields := json.NewDecoder(bytes.NewReader(raw))
	fields.DisallowUnknownFields()

	if err := fields.Decode(&out); err != nil || len(out.Resources) == 0 {
		return out, false, false
	}

	identity = true

	for i := range out.Resources {
		providers := out.Resources[i].Providers

		last := len(providers) - 1
		if last < 1 {
			identity = false

			continue
		}

		if _, is := providers[last]["identity"]; !is {
			identity = false

			continue
		}

		out.Resources[i].Providers = providers[:last]
	}

	return out, identity, true
}

func etcdEncryptionValue(cfg config.Provider) (any, bool) {
	out, _, ok := readEncryption(cfg)

	return out, ok
}

func readsUnencrypted(cfg config.Provider) bool {
	_, identity, ok := readEncryption(cfg)

	return ok && identity
}

// decoded is PEM without what does not matter of it: the whitespace around and within it.
func decoded(raw []byte) (string, bool) {
	var out strings.Builder

	for rest := bytes.TrimSpace(raw); len(rest) > 0; rest = bytes.TrimSpace(rest) {
		block, after := pem.Decode(rest)
		if block == nil {
			return "", false
		}

		out.WriteString(block.Type + "\x00" + string(block.Bytes) + "\x00")
		rest = after
	}

	return out.String(), out.Len() > 0
}

// set is a list whose order and repetitions mean nothing.
func set(list []string) []string {
	out := slices.Clone(list)
	slices.Sort(out)

	return slices.Compact(out)
}
