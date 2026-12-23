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
	"strings"
	"testing"
	"time"
)

func TestBackupProblem(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		age  time.Duration
		want string
	}{
		{"just taken", 0, ""},
		{"as old as it may be", 6 * time.Hour, ""},
		{"too old", 6*time.Hour + time.Second, "2026-01-02T05:59:59Z"},
		{"by a clock that is a little ahead", -time.Minute, ""},
		{"in the future", -time.Hour, "in the future"},
		{"never", now.Sub(time.Time{}), "longer ago"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := BackupProblem(now.Add(-tt.age), 6*time.Hour, now)
			if (got == "") != (tt.want == "") || !strings.Contains(got, tt.want) {
				t.Errorf("got %q, want %q", got, tt.want)
			}

			// A condition holds it, so it must not change with every pass.
			if again := BackupProblem(now.Add(-tt.age), 6*time.Hour, now.Add(time.Second)); got != "" && again != got {
				t.Errorf("it changed to %q", again)
			}
		})
	}
}
