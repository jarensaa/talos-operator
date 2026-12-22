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

package exporter

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
)

// The proposer is a process of its own, and so are its metrics: the operator knows nothing of it
// (docs/scope.md §16.2).

var proposerLabels = labels{clusterLabels[0], "talosproposer", clusterLabels[1]}

var proposerDescs []*prometheus.Desc

func proposerDesc(name, help string, more ...string) *prometheus.Desc {
	d := prometheus.NewDesc("talos_operator_proposer_"+name, help, proposerLabels.with(more...), nil)
	proposerDescs = append(proposerDescs, d)

	return d
}

var (
	proposerConditionDesc = proposerDesc("condition",
		"A condition of a TalosProposer, with the status and reason it has now. Always 1.", "condition", "status", "reason")
	proposerNextDesc = proposerDesc("next_info",
		"The change to the repository that comes next. Always 1, and there only while there is one.", "kind", "to")
	proposerOpenDesc = proposerDesc("open_pull_requests", "Pull requests that are open.")
)

// Proposers exports the state of every TalosProposer a reader has.
type Proposers struct {
	reader     client.Reader
	readErrors prometheus.Counter
}

var _ prometheus.Collector = (*Proposers)(nil)

// NewProposers returns a collector that reads from reader at every scrape.
func NewProposers(reader client.Reader) *Proposers {
	return &Proposers{reader: reader, readErrors: prometheus.NewCounter(prometheus.CounterOpts{
		Name: "talos_operator_proposer_state_read_errors_total",
		Help: "Scrapes at which the proposer could not read its resources, and so exported nothing about them.",
	})}
}

// Describe implements prometheus.Collector.
func (c *Proposers) Describe(ch chan<- *prometheus.Desc) {
	c.readErrors.Describe(ch)

	for _, d := range proposerDescs {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *Proposers) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), readTimeout)
	defer cancel()

	list := &talosv1alpha1.TalosProposerList{}
	if err := c.reader.List(ctx, list); err != nil {
		c.readErrors.Inc()

		list.Items = nil
	}

	c.readErrors.Collect(ch)

	for i := range list.Items {
		tp := &list.Items[i]
		of := labels{tp.Namespace, tp.Name, tp.Spec.ClusterRef.Name}

		for _, cond := range tp.Status.Conditions {
			ch <- gauge(proposerConditionDesc, 1, of.with(cond.Type, string(cond.Status), cond.Reason)...)
		}

		if next := tp.Status.Next; next != nil {
			ch <- gauge(proposerNextDesc, 1, of.with(string(next.Kind), next.To)...)
		}

		ch <- gauge(proposerOpenDesc, float64(len(tp.Status.Open)), of...)
	}
}
