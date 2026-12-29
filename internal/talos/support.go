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

package talos

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/compatibility"
	"github.com/siderolabs/talos/pkg/machinery/gendata"
	"k8s.io/apimachinery/pkg/util/version"
)

// Supported Talos range (docs/scope.md §4.3). The upper bound is the minor of the machinery
// module this operator is built with: newer nodes may use config documents it cannot parse.
// TestMaxSupportedMinorMatchesMachinery keeps it in step with go.mod.
const (
	MinSupportedTalos      = "1.13.0"
	MaxSupportedTalosMinor = 15
)

// SupportsTalos reports whether a node running tag (e.g. v1.14.2) is in the supported range.
func SupportsTalos(tag string) (bool, string) {
	v, err := version.ParseGeneric(tag)
	if err != nil {
		return false, fmt.Sprintf("unparsable version %q", tag)
	}

	if v.LessThan(version.MustParseGeneric(MinSupportedTalos)) {
		return false, fmt.Sprintf("%s is older than the minimum v%s", tag, MinSupportedTalos)
	}

	if v.Major() != 1 || v.Minor() > MaxSupportedTalosMinor {
		return false, fmt.Sprintf("%s is newer than this operator's Talos machinery (v1.%d)", tag, MaxSupportedTalosMinor)
	}

	return true, ""
}

// ReviewedTalos reports whether tag is a release this operator may upgrade to, and not only one a
// node may run. What a release changed is reviewed up to the machinery the operator is built with:
// one built with a release candidate knows neither the final release of that minor nor a later
// candidate of it, whose notes and libraries may say something else (docs/scope.md §15.8).
func ReviewedTalos(tag string) (bool, string) {
	if ok, why := SupportsTalos(tag); !ok {
		return false, why
	}

	if why := aheadOfCandidate(tag, strings.TrimSpace(gendata.VersionTag)); why != "" {
		return false, why
	}

	return true, ""
}

// aheadOfCandidate says why tag is newer than the machinery an operator is built with allows, or
// returns "". The patch releases after a final release change nothing that is reviewed.
func aheadOfCandidate(tag, machinery string) string {
	built, err := version.ParseSemantic(machinery)
	if err != nil {
		return fmt.Sprintf("the version of this operator's Talos machinery cannot be told (%q)", machinery)
	}

	if built.PreRelease() == "" || !older(machinery, tag) {
		return ""
	}

	return fmt.Sprintf("%s is newer than the pre-release this operator is built with and was reviewed for (%s): "+
		"it needs a release of the operator that is built with it", tag, machinery)
}

// UpgradeProblem says why a node running Talos from cannot be upgraded to target while the
// cluster runs Kubernetes kubernetesVersion, or returns "". It refuses up front what cannot work
// (docs/scope.md §7.3): a target outside this operator's range, a downgrade, a jump Talos itself
// does not allow, and a Kubernetes version the target does not support.
//
// Downgrades are refused outright. Talos allows some, but a downgraded node may not understand
// the config it has, and nothing here can prove that it does.
//
// Without a Kubernetes version nothing is said about Kubernetes: who asks about a running cluster
// has to refuse for itself when that was not read.
func UpgradeProblem(from, target, kubernetesVersion string) string {
	if ok, why := ReviewedTalos(target); !ok {
		return why
	}

	if _, err := version.ParseGeneric(from); err != nil {
		return fmt.Sprintf("unparsable version %q", from)
	}

	if older(target, from) {
		return fmt.Sprintf("%s is older than %s, and downgrades are not supported", target, from)
	}

	to, err := talosRelease(target)
	if err != nil {
		return fmt.Sprintf("unparsable version %q", target)
	}

	host, err := talosRelease(from)
	if err != nil {
		return fmt.Sprintf("unparsable version %q", from)
	}

	if err := to.UpgradeableFrom(host); err != nil {
		return fmt.Sprintf("Talos does not upgrade from %s to %s: %v", from, target, err)
	}

	if kubernetesVersion == "" {
		return ""
	}

	switch why, problem := runsKubernetes(target, kubernetesVersion); {
	case problem != "":
		return problem
	case why != "":
		return fmt.Sprintf("Talos %s does not support Kubernetes %s, which the cluster runs: %s", target, kubernetesVersion, why)
	}

	return ""
}

// older reports whether a release comes before another. A release candidate comes before its
// release.
func older(a, b string) bool {
	va, errA := version.ParseSemantic(a)
	vb, errB := version.ParseSemantic(b)

	if errA != nil || errB != nil {
		return version.MustParseGeneric(a).LessThan(version.MustParseGeneric(b))
	}

	return va.LessThan(vb)
}

// ContractProblem says which of the nodes, by the Talos versions they run (node name to tag), is
// older than a version contract, or returns "". Talos knows no config document that a later
// release added, so a config is never generated for a newer Talos than the one it is handed to
// (docs/scope.md §15.4). An older contract is no problem: Talos goes on reading it.
func ContractProblem(contract string, talosVersions map[string]string) string {
	want, err := version.ParseGeneric(contract)
	if err != nil {
		return fmt.Sprintf("unparsable version contract %q", contract)
	}

	for _, node := range slices.Sorted(maps.Keys(talosVersions)) {
		runs, err := version.ParseGeneric(talosVersions[node])
		if err != nil {
			return fmt.Sprintf("%s runs Talos %q, which is no version", node, talosVersions[node])
		}

		if version.MajorMinor(runs.Major(), runs.Minor()).LessThan(version.MajorMinor(want.Major(), want.Minor())) {
			return fmt.Sprintf("the version contract %s is newer than Talos %s, which %s runs", contract, talosVersions[node], node)
		}
	}

	return ""
}

// RunsKubernetes says why a Talos release does not run a Kubernetes version, or returns "".
func RunsKubernetes(talosVersion, kubernetesVersion string) string {
	switch why, problem := runsKubernetes(talosVersion, kubernetesVersion); {
	case problem != "":
		return problem
	case why != "":
		return fmt.Sprintf("Talos %s does not run Kubernetes %s: %s", talosVersion, strings.TrimPrefix(kubernetesVersion, "v"), why)
	}

	return ""
}

// talosRelease reads the tag of a Talos release for machinery's compatibility rules.
func talosRelease(tag string) (*compatibility.TalosVersion, error) {
	return compatibility.ParseTalosVersion(&machineapi.VersionInfo{Tag: tag})
}

// kubernetesRelease reads a Kubernetes version, with or without its v, for machinery's
// compatibility rules. The problem is that of a version that is none.
func kubernetesRelease(kubernetesVersion string) (*compatibility.KubernetesVersion, string) {
	parsed, err := compatibility.ParseKubernetesVersion(strings.TrimPrefix(kubernetesVersion, "v"))
	if err != nil {
		return nil, fmt.Sprintf("unparsable Kubernetes version %q", kubernetesVersion)
	}

	return parsed, ""
}

// runsKubernetes is the one place that asks machinery's compatibility rules whether a Talos
// release runs a Kubernetes version. why is their reason when it does not, and empty when it
// does. A version that is none is a problem instead, which says which of the two it is: the Talos
// release is read first.
func runsKubernetes(talosTag, kubernetesVersion string) (why, problem string) {
	host, err := talosRelease(talosTag)
	if err != nil {
		return "", fmt.Sprintf("unparsable Talos version %q", talosTag)
	}

	kubernetes, problem := kubernetesRelease(kubernetesVersion)
	if problem != "" {
		return "", problem
	}

	if err := kubernetes.SupportedWith(host); err != nil {
		return err.Error(), ""
	}

	return "", ""
}
