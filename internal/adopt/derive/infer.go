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

// Package derive reconstructs a cluster's declared inputs from its live configs: the generation
// inputs (Infer) and the patch layers that turn the regenerated base into each node's live
// config (Patches). Together with the recovered secrets bundle they are the adoption proposal
// (docs/scope.md §7.1 stage 1).
package derive

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/siderolabs/talos/pkg/machinery/config"
	configdocs "github.com/siderolabs/talos/pkg/machinery/config/config"
	"k8s.io/apimachinery/pkg/util/version"

	"github.com/jarensaa/talos-operator/internal/render"
)

// Inputs are the generation inputs of a cluster, as they would appear in the TalosCluster spec.
type Inputs struct {
	ClusterName       string
	Endpoint          string
	KubernetesVersion string
	// TalosVersion is the minor the contract is pinned to, e.g. v1.14.
	TalosVersion string
	Contract     *config.VersionContract
	InstallImage string
	DNSDomain    string
}

// Infer derives the generation inputs from a live control-plane config and the Talos version the
// node runs. The contract is the one the config is written for, which may be older than the node's
// Talos. Only inputs that generation spreads across several documents are inferred; every
// other difference from the generated base is left to patch derivation rather than guessed.
func Infer(live config.Provider, talosTag string) (Inputs, error) {
	tv, err := version.ParseGeneric(talosTag)
	if err != nil {
		return Inputs{}, fmt.Errorf("talos version %q: %w", talosTag, err)
	}

	minor := writtenFor(live, tv.Minor())

	contract, err := config.ParseContractFromVersion(minor)
	if err != nil {
		return Inputs{}, fmt.Errorf("version contract for %s: %w", minor, err)
	}

	cluster := live.K8sClusterConfig()
	if cluster == nil || cluster.ClusterEndpoint() == nil {
		return Inputs{}, errors.New("live config has no cluster name and endpoint")
	}

	kubelet := live.K8sKubeletConfig()
	if kubelet == nil {
		return Inputs{}, errors.New("live config has no kubelet config")
	}

	k8s, err := imageVersion(kubelet.Image())
	if err != nil {
		return Inputs{}, fmt.Errorf("kubernetes version from kubelet image: %w", err)
	}

	in := Inputs{
		ClusterName:       cluster.ClusterName(),
		Endpoint:          cluster.ClusterEndpoint().String(),
		KubernetesVersion: k8s,
		TalosVersion:      minor,
		Contract:          contract,
		DNSDomain:         render.DefaultDNSDomain,
	}

	if install := live.UnattendedInstallConfig(); install != nil {
		in.InstallImage = install.InstallerImage()
	} else if raw := live.RawV1Alpha1(); raw != nil && raw.MachineConfig != nil {
		if section := raw.MachineConfig.MachineInstall; section != nil { //nolint:staticcheck // legacy configuration
			in.InstallImage = section.InstallImage //nolint:staticcheck // legacy configuration
		}
	}

	if network := live.K8sNetworkConfig(); network != nil && network.DNSDomain() != "" {
		in.DNSDomain = network.DNSDomain()
	}

	return in, nil
}

// forms are the version contracts that write a control plane's authorities differently, newest
// first, each with a document every control plane generated for it has and none before.
var forms = []struct {
	minor uint
	kind  string
}{
	{15, "EtcdCAConfig"},
	{14, "KubeAPIServerCAConfig"},
}

// writtenFor is the contract a control plane's config is written in the form of. Upgrading Talos
// leaves the config as it is, so a node that runs one minor may well have the config of an older
// one, and a proposal in another form than the node's does not reproduce it (docs/scope.md §15.4).
// It is never newer than the Talos the node runs.
func writtenFor(live config.Provider, running uint) string {
	has := func(kind string) bool {
		return slices.ContainsFunc(live.Documents(), func(d configdocs.Document) bool { return d.Kind() == kind })
	}

	minor := min(running, forms[len(forms)-1].minor-1)

	for _, form := range forms {
		if form.minor <= running && has(form.kind) {
			// A minor after the newest form writes what that one does.
			minor = form.minor
			if form.minor == forms[0].minor {
				minor = running
			}

			break
		}
	}

	return fmt.Sprintf("v1.%d", minor)
}

// imageVersion returns the version of an image reference's tag without the leading "v".
func imageVersion(ref string) (string, error) {
	i := strings.LastIndex(ref, ":")
	if i < 0 || strings.Contains(ref[i:], "/") {
		return "", fmt.Errorf("image %q has no tag", ref)
	}

	v, err := version.ParseSemantic(ref[i+1:])
	if err != nil {
		return "", fmt.Errorf("image %q: %w", ref, err)
	}

	return v.String(), nil
}

// RenderInput turns inferred inputs into a render input for one role, without patches.
func (in Inputs) RenderInput(base render.Input) render.Input {
	base.ClusterName = in.ClusterName
	base.Endpoint = in.Endpoint
	base.KubernetesVersion = in.KubernetesVersion
	base.Contract = in.Contract
	base.InstallImage = in.InstallImage
	base.DNSDomain = in.DNSDomain

	return base
}
