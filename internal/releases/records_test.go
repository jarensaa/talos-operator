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
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/version"

	"github.com/jarensaa/talos-operator/internal/talos"
)

// outline is what hack/notes wrote about the notes of a release.
type outline struct {
	Product, Minor, Source string
	Sections               []struct{ Section, Title, SHA256, Reviewed string }
}

func outlines(t *testing.T) map[string]outline {
	t.Helper()

	files, err := filepath.Glob("outlines/*.json")
	if err != nil {
		t.Fatal(err)
	}

	out := map[string]outline{}

	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}

		var o outline
		if err := json.Unmarshal(raw, &o); err != nil {
			t.Fatalf("%s: %v", file, err)
		}

		out[o.Product+" "+o.Minor] = o
	}

	return out
}

// Every section of the notes is decided, as its text is now, and nothing else is.
func TestEverySectionOfTheNotesIsDecided(t *testing.T) {
	known := outlines(t)

	for _, r := range Records() {
		key := fmt.Sprintf("%s 1.%d", r.Product, r.Minor)

		o, ok := known[key]
		if !ok {
			t.Errorf("%s has a record and no outline: run hack/notes/notes.py", key)

			continue
		}

		delete(known, key)

		for _, s := range o.Sections {
			if s.Reviewed != s.SHA256 {
				t.Errorf("%s: %q says something else than what was reviewed, or was not reviewed", key, s.Section)
			}

			if !slices.ContainsFunc(r.Entries, func(e Entry) bool { return e.Section == s.Section }) {
				t.Errorf("%s: %q is not decided", key, s.Section)
			}
		}

		for _, e := range r.Entries {
			if e.Section != Unlisted && !slices.ContainsFunc(o.Sections, func(s struct{ Section, Title, SHA256, Reviewed string }) bool {
				return s.Section == e.Section
			}) {
				t.Errorf("%s: an entry decides %q, which the notes do not have", key, e.Section)
			}
		}
	}

	for key := range known {
		t.Errorf("%s has an outline and no record", key)
	}
}

// The operator upgrades to no minor without a record: not to a Talos its machinery knows, nor to a
// Kubernetes one of those runs.
func TestEverySupportedMinorHasARecord(t *testing.T) {
	oldest := version.MustParseGeneric(talos.MinSupportedTalos).Minor()

	for minor := oldest + 1; minor <= talos.MaxSupportedTalosMinor; minor++ {
		if _, ok := Find(Talos, minor); !ok {
			t.Errorf("Talos 1.%d has no record", minor)
		}
	}

	runs := func(kubernetes uint) bool {
		for minor := oldest; minor <= talos.MaxSupportedTalosMinor; minor++ {
			if talos.RunsKubernetes(fmt.Sprintf("v1.%d.0", minor), fmt.Sprintf("1.%d.0", kubernetes)) == "" {
				return true
			}
		}

		return false
	}

	for minor := uint(1); minor < 100; minor++ {
		if !runs(minor) || !runs(minor-1) {
			continue
		}

		if _, ok := Find(Kubernetes, minor); !ok {
			t.Errorf("Kubernetes 1.%d has no record", minor)
		}
	}
}

func TestEntriesAreComplete(t *testing.T) {
	id := regexp.MustCompile(`^(talos|kubernetes)-1\.\d+/[a-z0-9][a-z0-9.-]*$`)
	seen := map[string]bool{}

	// The tests that entries name, as they are declared.
	declared, err := exec.Command("git", "-C", "../..", "grep", "-hoE", "^func Test[A-Za-z0-9]+").Output()
	if err != nil {
		t.Fatal(err)
	}

	for _, r := range Records() {
		for _, e := range r.Entries {
			at := r.Name() + " " + e.Section
			asked := e.Verdict == Check || e.Verdict == Acknowledge || e.Verdict == Note

			if e.Why == "" {
				t.Errorf("%s: no reason", at)
			}

			switch {
			case asked != (e.ID != "") || asked != (e.Do != ""):
				t.Errorf("%s: a cluster is asked about exactly the entries that have an ID and say what to do", at)
			case (e.Verdict == Check || e.Verdict == Note) && e.Applies == nil:
				t.Errorf("%s: a check or a note that looks at nothing", at)
			case asked && (!id.MatchString(e.ID) || !strings.HasPrefix(e.ID, fmt.Sprintf("%s-1.%d/", r.Product, r.Minor))):
				t.Errorf("%s: the ID %q is not one of this record", at, e.ID)
			case asked && seen[e.ID]:
				t.Errorf("%s: the ID %q is used twice", at, e.ID)
			case e.Verdict == Handled && !strings.Contains(string(declared)+"\n", "func "+e.Test+"\n"):
				t.Errorf("%s: no test %q shows that it is handled", at, e.Test)
			}

			seen[e.ID] = true
		}
	}
}
