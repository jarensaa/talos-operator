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

package classify_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/siderolabs/talos/pkg/machinery/config/machine"

	"github.com/jarensaa/talos-operator/internal/classify"
	"github.com/jarensaa/talos-operator/internal/render"
	"github.com/jarensaa/talos-operator/internal/talos/talostest"
)

// The defaults that come with the 1.14 contract and that a node cannot be given while it runs:
// an owner who raises the contract leaves them out.
const noWorkloadIsolation = "apiVersion: v1alpha1\nkind: SecurityProfileConfig\n$patch: delete\n"

// contracted renders a machine at a version contract.
func contracted(t *testing.T, contract *config.VersionContract, role machine.Type, change func(*render.Input), patches ...string,
) *render.Config {
	t.Helper()

	in := talostest.Input(t, patches...)
	in.Role, in.Contract = role, contract

	if change != nil {
		change(&in)
	}

	cfg, err := render.Render(in)
	if err != nil {
		t.Fatal(err)
	}

	return cfg
}

func classified(t *testing.T, live, desired *render.Config, opts ...classify.Option) (classify.Class, string) {
	t.Helper()

	got, err := classify.Classify(live, desired, opts...)
	if err != nil {
		t.Fatal(err)
	}

	return got.Class, strings.Join(got.Reasons, "\n")
}

var roles = []machine.Type{machine.TypeControlPlane, machine.TypeWorker}

// Raising the contract writes the cluster's identity in other places and changes none of it. What
// is left of the change is what the new contract brings along, for a human to look at.
func TestRaisingTheContractIsNotAChangeOfIdentity(t *testing.T) {
	bundle := talostest.Bundle(t)
	with := func(in *render.Input) { in.Bundle = bundle }

	for _, role := range roles {
		t.Run(role.String(), func(t *testing.T) {
			live := contracted(t, config.TalosVersion1_13, role, with)

			class, reasons := classified(t, live, contracted(t, config.TalosVersion1_14, role, with))
			if class != classify.BootTime || reasons != "v1alpha1/SecurityProfileConfig" {
				t.Fatalf("a default only a reboot brings about: got %q (%s)", class, reasons)
			}

			raised := contracted(t, config.TalosVersion1_14, role, with, noWorkloadIsolation)

			want, reason := classify.Storage, "v1alpha1/VolumeConfig/EPHEMERAL"
			if role == machine.TypeControlPlane {
				want, reason = classify.Unknown, "v1alpha1/KubeEtcdEncryptionConfig: the keys are the same"
			}

			class, reasons = classified(t, live, raised)
			if class != want || !strings.HasPrefix(reasons, reason) || strings.Contains(reasons, "\n") {
				t.Fatalf("raised: got %q (%s), want %q (%s)", class, reasons, want, reason)
			}

			// And back: a contract that was raised can be taken back.
			if class, reasons = classified(t, raised, live); class != classify.Storage {
				t.Fatalf("lowered: got %q (%s)", class, reasons)
			}
		})
	}
}

// From 1.14 to 1.15 only etcd's configuration moves, and what the new contract brings along
// besides is either what Talos does without being told, or safe on a running node.
func TestRaisingTheContractTo115(t *testing.T) {
	bundle, other := talostest.Bundle(t), newBundle(t)
	with := func(in *render.Input) { in.Bundle = bundle }

	for _, role := range roles {
		t.Run(role.String(), func(t *testing.T) {
			live := contracted(t, config.TalosVersion1_14, role, with)
			raised := contracted(t, config.TalosVersion1_15, role, with)

			want := classify.Connectivity // KubePrism asks an API server whether it is ready
			if class, reasons := classified(t, live, raised); class != want {
				t.Fatalf("raised: got %q (%s), want %q", class, reasons, want)
			}

			if class, reasons := classified(t, raised, live); class != want {
				t.Fatalf("lowered: got %q (%s), want %q", class, reasons, want)
			}

			more := contracted(t, config.TalosVersion1_15, role, with,
				"apiVersion: v1alpha1\nkind: WorkloadResourceConfig\nreserved:\n  memory: 2GiB\n")
			if class, reasons := classified(t, live, more); class != classify.Unknown || !strings.Contains(reasons, "WorkloadResourceConfig") {
				t.Fatalf("another reservation: got %q (%s)", class, reasons)
			}

			limited := contracted(t, config.TalosVersion1_15, role, with,
				"apiVersion: v1alpha1\nkind: WorkloadResourceConfig\nkubepods:\n  memory:\n    limit: 50%\n")
			if class, reasons := classified(t, live, limited); class != classify.Unknown || !strings.Contains(reasons, "WorkloadResourceConfig") {
				t.Fatalf("a limit: got %q (%s)", class, reasons)
			}
		})
	}

	live := contracted(t, config.TalosVersion1_14, machine.TypeControlPlane, with)
	accepted := "apiVersion: v1alpha1\nkind: EtcdCAConfig\nacceptedCAs:\n  - |\n    " +
		strings.ReplaceAll(strings.TrimSpace(string(other.Certs.Etcd.Crt)), "\n", "\n    ") + "\n"

	for name, desired := range map[string]*render.Config{
		"another etcd CA": contracted(t, config.TalosVersion1_15, machine.TypeControlPlane, func(in *render.Input) {
			mixed, certs := *bundle, *bundle.Certs
			certs.Etcd, mixed.Certs = other.Certs.Etcd, &certs
			in.Bundle = &mixed
		}),
		"another accepted etcd CA": contracted(t, config.TalosVersion1_15, machine.TypeControlPlane, with, accepted),
	} {
		if class, reasons := classified(t, live, desired); class != classify.Protected || !strings.Contains(reasons, "EtcdCAConfig") {
			t.Fatalf("%s: got %q (%s)", name, class, reasons)
		}
	}
}

// One value that is not the same is a change of identity, however it is written.
func TestAValueThatChangesWhileItMovesIsProtected(t *testing.T) {
	bundle, other := talostest.Bundle(t), newBundle(t)

	secret := func(change func(*secrets.Bundle)) func(*render.Input) {
		return func(in *render.Input) {
			certs, cluster, keys := *bundle.Certs, *bundle.Cluster, *bundle.Secrets
			mixed := *bundle
			mixed.Certs, mixed.Cluster, mixed.Secrets = &certs, &cluster, &keys
			change(&mixed)
			in.Bundle = &mixed
		}
	}

	tests := []struct {
		name   string
		change func(*render.Input)
		reason string
		// worker: a worker's config holds the value too.
		worker bool
	}{
		{"cluster name", func(in *render.Input) { in.ClusterName = "another" }, "KubeClusterConfig", true},
		{"endpoint", func(in *render.Input) { in.Endpoint = "https://other.example.com:6443" }, "KubeClusterConfig", true},
		{"DNS domain", func(in *render.Input) { in.DNSDomain = "other.local" }, "KubeNetworkConfig", true},
		{"cluster ID", secret(func(b *secrets.Bundle) { b.Cluster.ID = other.Cluster.ID }), "DiscoveryIdentityConfig", true},
		{"cluster secret", secret(func(b *secrets.Bundle) { b.Cluster.Secret = other.Cluster.Secret }), "DiscoveryIdentityConfig", true},
		{"Kubernetes CA", secret(func(b *secrets.Bundle) { b.Certs.K8s = other.Certs.K8s }), "KubeAPIServerCAConfig", true},
		{"aggregator CA", secret(func(b *secrets.Bundle) { b.Certs.K8sAggregator = other.Certs.K8sAggregator }), "KubeAggregatorCAConfig", false},
		{"service account key", secret(func(b *secrets.Bundle) { b.Certs.K8sServiceAccount = other.Certs.K8sServiceAccount }),
			"KubeServiceAccountConfig", false},
		{"encryption secret", secret(func(b *secrets.Bundle) { b.Secrets.SecretboxEncryptionSecret = other.Secrets.SecretboxEncryptionSecret }),
			"KubeEtcdEncryptionConfig", false},
		// These do not move, and are protected as always.
		{"etcd CA", secret(func(b *secrets.Bundle) { b.Certs.Etcd = other.Certs.Etcd }), "cluster.etcd.ca", false},
		{"Talos CA", secret(func(b *secrets.Bundle) { b.Certs.OS = other.Certs.OS }), "machine.ca", true},
		{"bootstrap token", secret(func(b *secrets.Bundle) { b.Secrets.BootstrapToken = other.Secrets.BootstrapToken }), "cluster.token", true},
	}

	for _, tt := range tests {
		for _, role := range roles {
			if role == machine.TypeWorker && !tt.worker {
				continue
			}

			t.Run(tt.name+" on a "+role.String(), func(t *testing.T) {
				live := contracted(t, config.TalosVersion1_13, role, func(in *render.Input) { in.Bundle = bundle })
				desired := contracted(t, config.TalosVersion1_14, role, func(in *render.Input) {
					in.Bundle = bundle
					tt.change(in)
				}, noWorkloadIsolation)

				for _, pair := range [][2]*render.Config{{live, desired}, {desired, live}} {
					if class, reasons := classified(t, pair[0], pair[1]); class != classify.Protected || !strings.Contains(reasons, tt.reason) {
						t.Fatalf("got %q (%s), want it protected for %s", class, reasons, tt.reason)
					}
				}
			})
		}
	}
}

// What the authorities accept and what a service account token is checked against are part of the
// identity too, and only the new form can say more about them than the old one does.
func TestAMovedDocumentThatSaysMoreIsProtected(t *testing.T) {
	bundle, other := talostest.Bundle(t), newBundle(t)
	with := func(in *render.Input) { in.Bundle = bundle }

	accepted := "apiVersion: v1alpha1\nkind: KubeAPIServerCAConfig\nacceptedCAs:\n  - |\n    " +
		strings.ReplaceAll(strings.TrimSpace(string(other.Certs.K8s.Crt)), "\n", "\n    ") + "\n"

	for name, tt := range map[string]struct{ patch, reason string }{
		"another accepted CA": {accepted, "KubeAPIServerCAConfig"},
		"another audience": {"apiVersion: v1alpha1\nkind: KubeServiceAccountConfig\naccepted:\n  audiences: [other]\n",
			"KubeServiceAccountConfig"},
		"another node mask": {"apiVersion: v1alpha1\nkind: KubeNetworkConfig\nnodeCIDRMaskSizeIPv4: 25\n", "KubeNetworkConfig"},
	} {
		t.Run(name, func(t *testing.T) {
			live := contracted(t, config.TalosVersion1_13, machine.TypeControlPlane, with)
			desired := contracted(t, config.TalosVersion1_14, machine.TypeControlPlane, with, noWorkloadIsolation, tt.patch)

			if class, reasons := classified(t, live, desired); class != classify.Protected || !strings.Contains(reasons, tt.reason) {
				t.Fatalf("got %q (%s), want it protected for %s", class, reasons, tt.reason)
			}
		})
	}
}

// The install section says nothing to a node that is installed, but the next upgrade reads the
// boot loader's settings from it. What the document cannot hold is not dropped in silence.
func TestTheInstallSectionMoves(t *testing.T) {
	bundle := talostest.Bundle(t)
	with := func(in *render.Input) { in.Bundle = bundle }
	raised := contracted(t, config.TalosVersion1_14, machine.TypeWorker, with, noWorkloadIsolation)
	other := func(in *render.Input) {
		in.Bundle, in.InstallImage = bundle, talostest.InstallerOf("v1.14.1")
	}

	tests := []struct {
		name   string
		live   *render.Config
		want   classify.Class
		reason string
	}{
		{"another disk", contracted(t, config.TalosVersion1_13, machine.TypeWorker, with, "machine:\n  install:\n    disk: /dev/vda\n"),
			classify.BootTime, "machine.install.disk"},
		{"a wipe", contracted(t, config.TalosVersion1_13, machine.TypeWorker, with, "machine:\n  install:\n    wipe: true\n"),
			classify.BootTime, "machine.install.wipe"},
		{"kernel arguments", contracted(t, config.TalosVersion1_13, machine.TypeWorker, with,
			"machine:\n  install:\n    extraKernelArgs: [console=ttyS0]\n    grubUseUKICmdline: false\n"),
			classify.BootTime, "machine.install.extraKernelArgs"},
		{"GRUB's own kernel arguments", contracted(t, config.TalosVersion1_13, machine.TypeWorker, with,
			"machine:\n  install:\n    grubUseUKICmdline: false\n"), classify.Unknown, "machine.install.grubUseUKICmdline"},
		{"another installer", contracted(t, config.TalosVersion1_13, machine.TypeWorker, other), classify.Installer, "machine.install.image"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if class, reasons := classified(t, tt.live, raised); class != tt.want || !strings.Contains(reasons, tt.reason) {
				t.Fatalf("got %q (%s), want %q for %s", class, reasons, tt.want, tt.reason)
			}
		})
	}

	live := contracted(t, config.TalosVersion1_13, machine.TypeWorker, other)
	if class, reasons := classified(t, live, raised, classify.Installed()); class != classify.Storage {
		t.Fatalf("once the node runs what the installer installs: got %q (%s)", class, reasons)
	}
}

// Another version of Kubernetes is an upgrade, also when its images are named elsewhere.
func TestAnotherKubernetesVersionDoesNotMove(t *testing.T) {
	bundle := talostest.Bundle(t)

	for _, role := range roles {
		live := contracted(t, config.TalosVersion1_13, role, func(in *render.Input) {
			in.Bundle, in.KubernetesVersion = bundle, "1.36.1"
		})
		raised := contracted(t, config.TalosVersion1_14, role, func(in *render.Input) { in.Bundle = bundle }, noWorkloadIsolation)

		class, reasons := classified(t, live, raised)
		if class != classify.Kubernetes || !strings.Contains(reasons, "machine.kubelet.image") {
			t.Fatalf("%s: got %q (%s)", role, class, reasons)
		}
	}
}

// What a config is classified for goes into status and Events, so no reason holds a value.
func TestReasonsOfAMoveHoldNoSecret(t *testing.T) {
	bundle, other := talostest.Bundle(t), newBundle(t)
	live := contracted(t, config.TalosVersion1_13, machine.TypeControlPlane, func(in *render.Input) { in.Bundle = bundle })

	for _, b := range []*secrets.Bundle{bundle, other} {
		_, reasons := classified(t, live, contracted(t, config.TalosVersion1_14, machine.TypeControlPlane,
			func(in *render.Input) { in.Bundle = b }))

		for _, secret := range slices.Concat(talostest.SecretValues(bundle), talostest.SecretValues(other)) {
			if strings.Contains(reasons, secret) {
				t.Fatal("a reason holds a secret")
			}
		}
	}
}

func newBundle(t *testing.T) *secrets.Bundle {
	t.Helper()

	b, err := secrets.NewBundle(secrets.NewClock(), config.TalosVersion1_14)
	if err != nil {
		t.Fatal(err)
	}

	return b
}
