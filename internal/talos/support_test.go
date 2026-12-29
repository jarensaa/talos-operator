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
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/gendata"
	"k8s.io/apimachinery/pkg/util/version"
)

// TestMaxSupportedMinorMatchesMachinery fails when the machinery requirement in go.mod moves to
// another minor without MaxSupportedTalosMinor following it. (Test binaries carry no dependency
// build info, so go.mod is read directly.)
func TestMaxSupportedMinorMatchesMachinery(t *testing.T) {
	gomod, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}

	m := regexp.MustCompile(`(?m)^\s*github\.com/siderolabs/talos/pkg/machinery (v\S+)`).FindSubmatch(gomod)
	if m == nil {
		t.Fatal("machinery requirement not found in go.mod")
	}

	v, err := version.ParseSemantic(string(m[1]))
	if err != nil {
		t.Fatal(err)
	}

	if int(v.Minor()) != MaxSupportedTalosMinor {
		t.Fatalf("go.mod requires machinery %s but MaxSupportedTalosMinor is %d; update it with the dependency", m[1], MaxSupportedTalosMinor)
	}
}

func TestSupportsTalos(t *testing.T) {
	for tag, want := range map[string]bool{
		apiVersion: true, "v1.14.0": true, "v1.13.5": true,
		"v1.12.4": false, "v1.15.0": true, "v1.16.0": false, "v2.0.0": false, garbage: false,
	} {
		if got, why := SupportsTalos(tag); got != want {
			t.Errorf("%s: got %v (%s), want %v", tag, got, why, want)
		}
	}
}

// An operator built with a release candidate offers and starts no upgrade to what came after it.
func TestAheadOfCandidate(t *testing.T) {
	const candidate, final = "v1.15.0-rc.0", "v1.15.0"

	for _, tt := range []struct {
		tag, machinery string
		refused        bool
	}{
		{final, candidate, true},
		{"v1.15.1", candidate, true},
		{"v1.15.0-rc.1", candidate, true},
		{candidate, candidate, false},
		{"v1.14.9", candidate, false},
		{final, final, false},
		{"v1.15.1", final, false},
		{candidate, final, false},
		{final, garbage, true},
	} {
		if why := aheadOfCandidate(tt.tag, tt.machinery); (why != "") != tt.refused {
			t.Errorf("%s with machinery %s: got %q, want refused %v", tt.tag, tt.machinery, why, tt.refused)
		}
	}
}

// What the machinery says of itself is what go.mod requires.
func TestReviewedTalosAsksTheMachinery(t *testing.T) {
	gomod, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}

	if tag := strings.TrimSpace(gendata.VersionTag); !strings.Contains(string(gomod), "talos/pkg/machinery "+tag+"\n") {
		t.Errorf("machinery says it is %q, and go.mod requires another", tag)
	}

	if ok, why := ReviewedTalos("v1.16.0"); ok || why == "" {
		t.Error("a minor that is not supported is reviewed")
	}
}

func TestContractProblem(t *testing.T) {
	const a, b = "node-a", "node-b"

	tests := []struct {
		name, contract string
		versions       map[string]string
		want           string
	}{
		{"every node runs it", "v1.14", map[string]string{a: "v1.14.0", b: "v1.14.2"}, ""},
		{"older than the nodes", "v1.13", map[string]string{a: "v1.14.0"}, ""},
		{"one node is behind", "v1.14", map[string]string{a: "v1.14.0", b: "v1.13.9"}, "newer than Talos v1.13.9, which node-b runs"},
		{"a contract no release has", "v1.99", map[string]string{a: apiVersion}, "v1.99 is newer"},
		// A release candidate of a minor knows the documents of that minor.
		{"a release candidate", "v1.14", map[string]string{a: "v1.14.0-rc.0"}, ""},
		{"no version", "v1.14", map[string]string{a: garbage}, "node-a runs Talos"},
		{"no contract", garbage, nil, "unparsable version contract"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ContractProblem(tt.contract, tt.versions); (got == "") != (tt.want == "") || !strings.Contains(got, tt.want) {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}
