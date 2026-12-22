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

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/jarensaa/talos-operator/internal/catalog"
	"github.com/jarensaa/talos-operator/internal/exporter"
	"github.com/jarensaa/talos-operator/internal/proposer"
)

// proposeOptions are the flags of `manager propose`.
type proposeOptions struct {
	options
	keyFile  string
	interval time.Duration
}

// proposeCommand runs the proposer (docs/scope.md §16.2): a process of its own, that never talks to
// Talos and writes nothing to the cluster but the status of its TalosProposers.
func proposeCommand(args []string) {
	o := &proposeOptions{options: options{secureMetrics: true}}

	flags := flag.NewFlagSet("propose", flag.ExitOnError)
	flags.StringVar(&o.metricsAddr, "metrics-bind-address", "0", "The address metrics are served on over HTTPS, or 0 for none.")
	flags.StringVar(&o.probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flags.StringVar(&o.watchNamespace, "watch-namespace", "", "The namespace of the TalosProposers and their TalosClusters. Required.")
	flags.StringVar(&o.keyFile, "github-key-file", "", "The file with the private key of the GitHub App. Required.")
	flags.StringVar(&o.kubernetesReleases, "kubernetes-releases", catalog.DefaultKubernetesReleases,
		"Where Kubernetes publishes its releases.")
	flags.DurationVar(&o.interval, "interval", proposer.DefaultInterval,
		"How often a repository is looked at when nothing else brings a pass.")
	o.zap.BindFlags(flags)

	_ = flags.Parse(args) //nolint:errcheck // it exits

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&o.zap)))

	if err := propose(o); err != nil {
		setupLog.Error(err, "the proposer stopped")
		os.Exit(1)
	}
}

func propose(o *proposeOptions) error {
	if o.watchNamespace == "" || o.keyFile == "" {
		return errors.New("--watch-namespace and --github-key-file are required")
	}

	metricsServerOptions, _, err := metricsOptions(&o.options)
	if err != nil {
		return err
	}

	// One replica, and no leader election: two that overlap for a moment decide the same, on a
	// branch that is named for what it changes.
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{o.watchNamespace: {}}},
		Metrics:                metricsServerOptions,
		HealthProbeBindAddress: o.probeAddr,
	})
	if err != nil {
		return fmt.Errorf("create the manager: %w", err)
	}

	if err := (&proposer.Reconciler{
		Client: mgr.GetClient(),
		// Uncached, so that reading the two Flux objects needs no permission to list others.
		APIReader: mgr.GetAPIReader(),
		Source:    &catalog.Cached{Source: &catalog.HTTP{KubernetesReleases: o.kubernetesReleases}},
		Key:       func() ([]byte, error) { return os.ReadFile(o.keyFile) },
		Interval:  o.interval,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("TalosProposer controller: %w", err)
	}

	metrics.Registry.MustRegister(exporter.NewProposers(mgr.GetClient()))

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("set up the health check: %w", err)
	}

	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return fmt.Errorf("set up the ready check: %w", err)
	}

	setupLog.Info("starting the proposer")

	return mgr.Start(ctrl.SetupSignalHandler())
}
