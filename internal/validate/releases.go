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
package validate

import (
	"fmt"
	"slices"
	"strings"

	"github.com/jarensaa/talos-operator/internal/adopt"
	"github.com/jarensaa/talos-operator/internal/plan"
	"github.com/jarensaa/talos-operator/internal/releases"
	"github.com/jarensaa/talos-operator/internal/render"
	"github.com/jarensaa/talos-operator/internal/talos"
)

// releases checks what the releases on the way from the base ask of the cluster (docs/scope.md
// §15.3): a problem for what the operator would refuse the upgrade for, and for every entry that
// is to be acknowledged and is not. The configs asked about are the ones the base renders, because
// those are what the nodes have when the upgrade starts: a change that repairs something has to be
// rolled out before the version changes, and so in a change of its own.
func (c *check) releases(acknowledged []string) {
	if len(c.way) == 0 {
		return
	}

	machines := c.releaseMachines()

	var unsure []string

	for _, step := range c.way {
		product := releases.Talos
		if step.Kind == plan.StepKubernetes {
			product = releases.Kubernetes
		}

		found := releases.Before(product, step.From, step.To, acknowledged, machines)
		if found.Problem != "" {
			c.problem("%s: %s", step, found.Problem)
		}

		for _, i := range found.Findings {
			c.problem("%s is refused until this is changed, in a change of its own that comes first: %s", step, i)
		}

		for _, i := range found.Acknowledge {
			if i.Unsure {
				unsure = append(unsure, i.ID)

				continue
			}

			i.Machines = nil
			c.findings = append(c.findings, Finding{Object: c.object, Acknowledge: i.ID, Message: fmt.Sprintf(
				"%s waits until spec.versions.acknowledged lists %s, once somebody made sure of this: %s", step, i.ID, i.Message)})
		}

		for _, i := range found.Notes {
			if !i.Unsure {
				c.findings = append(c.findings, Finding{Object: c.object, Note: true, Message: fmt.Sprintf(
					"%s changes this, and waits for nothing: %s: %s", step, i.ID, i.Message)})
			}
		}

		for _, i := range found.Unknown {
			unsure = append(unsure, i.ID)
		}
	}

	if len(unsure) > 0 {
		slices.Sort(unsure)
		c.skipped("whether these apply cannot be told from the files; the operator says it in status.readiness: " +
			strings.Join(slices.Compact(unsure), ", "))
	}
}

// releaseMachines is what the base's files say of the machines. What only a node knows is left
// open. Where the files hold no machine, or none that renders, it is one of which nothing is known.
func (c *check) releaseMachines() []releases.Machine {
	unknown := []releases.Machine{{Name: c.tc.Name, ControlPlane: true, Unread: "the files hold no machine that renders"}}

	if c.before == nil || adopt.VersionContract(&c.before.Spec) == "" {
		return unknown
	}

	reader, problem := reads(c.base, c.before)
	if problem != "" {
		return unknown
	}

	var out []releases.Machine

	for _, m := range machinesOf(c.ctx, reader, c.base, c.before) {
		if m.raw == nil {
			continue
		}

		cfg, err := talos.ParseMachineConfig(m.raw)
		if err != nil {
			continue
		}

		one := releases.Machine{Name: m.name, ControlPlane: m.controlPlane, Config: cfg, Refused: render.Refused(cfg)}
		if m.fromSecrets > 0 {
			one.Partial = "a part of its config comes from a Secret"
		}

		out = append(out, one)
	}

	if len(out) == 0 {
		return unknown
	}

	return out
}
