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

package plan

import (
	"testing"
	"time"
)

func TestRetryAfter(t *testing.T) {
	const a, b = "a", "b"

	tests := []struct {
		name    string
		step    Step
		reason  string
		attempt int
		want    time.Duration
	}{
		{"a pull", Step{Name: StepPulling}, FailImagePull, 1, 30 * time.Second},
		{"a pull, again", Step{Name: StepPulling}, FailImagePull, 3, 2 * time.Minute},
		{"a pull, for days", Step{Name: StepPulling}, FailImagePull, 1000, time.Hour},
		{"an install", Step{Name: StepInstalling}, FailInstall, 1, 30 * time.Second},
		{"a gate that stayed closed", Step{Name: StepPulling}, FailTimeout, 1, 2 * time.Minute},
		{"a try that was never sent", Step{Name: StepTrying, PreviousHash: a, DesiredHash: b}, FailTimeout, 0, 2 * time.Minute},
		{"a config only looked at", Step{Name: StepVerifying, PreviousHash: b, DesiredHash: b}, FailTimeout, 1, 2 * time.Minute},
		{"a drain that never cordoned", Step{Name: StepDraining}, FailDrainTimeout, 1, 2 * time.Minute},

		{"a cordoned node", Step{Name: StepDraining, Cordoned: true}, FailDrainTimeout, 1, 0},
		{"a cordoned node whose turn was begun again", Step{Name: StepPulling, Cordoned: true}, FailImagePull, 2, 0},
		{"a node that did not come back", Step{Name: StepBooting}, FailTimeout, 1, 0},
		{"an upgraded node that is not healthy", Step{Name: StepVerifying}, FailTimeout, 1, 0},
		{"a node that fell back", Step{Name: StepBooting}, FailFellBack, 1, 0},
		{"a try that was reverted", Step{Name: StepRollingBack, PreviousHash: a, DesiredHash: b}, FailRolledBack, 1, 0},
		{"a config that was refused", Step{Name: StepTrying, PreviousHash: a, DesiredHash: b}, FailRejected, 1, 0},
		{"a reset", Step{Name: StepResetting}, FailTimeout, 1, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := tt.step.RetryAfter(tt.reason, tt.attempt)
			if got != tt.want || ok != (tt.want > 0) {
				t.Errorf("got %s, %t; want %s", got, ok, tt.want)
			}
		})
	}
}

func TestCameThrough(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	open, closed := Gate{Open: true}, Gate{Reason: "not healthy"}
	timing := Timing{TryTimeout: DefaultTryTimeout, Soak: DefaultSoak, StepTimeout: DefaultStepTimeout, DrainTimeout: DefaultDrainTimeout}

	back := UpgradeNode{
		Reachable: true, BootID: "after", Running: true, InstallKnown: true, Installed: true,
		KubernetesKnown: true, Unschedulable: true, NodeReady: true, PodsLeft: -1,
	}
	but := func(change func(*UpgradeNode)) UpgradeNode {
		n := back
		change(&n)

		return n
	}

	tests := []struct {
		name   string
		step   string
		node   UpgradeNode
		checks Gate
		want   bool
	}{
		{"back late", StepBooting, back, closed, true},
		{"still away", StepBooting, UpgradeNode{}, closed, false},
		{"back on the old system", StepBooting, but(func(n *UpgradeNode) { n.Installed = false }), closed, false},
		{"not finished booting", StepBooting, but(func(n *UpgradeNode) { n.Running = false }), closed, false},
		{"rebooted without an answer", StepRebooting, back, closed, true},
		{"not rebooted: never asked again from here", StepRebooting, but(func(n *UpgradeNode) { n.BootID = "before" }), open, false},
		{"Ready late", StepUncordoning, back, closed, true},
		{"not Ready", StepUncordoning, but(func(n *UpgradeNode) { n.NodeReady = false }), open, false},
		{"healthy late", StepVerifying, back, open, true},
		{"not healthy", StepVerifying, back, closed, false},
		{"drained late", StepDraining, but(func(n *UpgradeNode) { n.PodsLeft = 0 }), open, false},
		{"nothing was rebooted yet", StepPulling, back, open, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			step := Step{Name: tt.step, Since: now.Add(-time.Hour), HealthySince: now.Add(-time.Hour), BootID: "before", Cordoned: true}
			if got := CameThrough(step, tt.node, tt.checks, timing, now); got != tt.want {
				t.Errorf("got %t, want %t", got, tt.want)
			}
		})
	}
}
