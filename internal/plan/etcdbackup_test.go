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

func TestNextBackup(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }

	for name, tt := range map[string]struct {
		record BackupRecord
		want   time.Duration
	}{
		"the first":                          {BackupRecord{}, 0},
		"one was just taken":                 {BackupRecord{Taken: now}, 6 * time.Hour},
		"one was taken a while ago":          {BackupRecord{Taken: ago(4 * time.Hour)}, 2 * time.Hour},
		"an interval has passed":             {BackupRecord{Taken: ago(6 * time.Hour)}, 0},
		"taken in the future":                {BackupRecord{Taken: ago(-time.Hour)}, 0},
		"the first just failed":              {BackupRecord{Failed: now, Attempts: 1}, 5 * time.Minute},
		"it failed three times":              {BackupRecord{Failed: now, Attempts: 3}, 20 * time.Minute},
		"it failed for days":                 {BackupRecord{Failed: now, Attempts: 1000}, time.Hour},
		"it failed long enough ago":          {BackupRecord{Taken: ago(9 * time.Hour), Failed: ago(time.Hour), Attempts: 2}, 0},
		"it failed after one was taken":      {BackupRecord{Taken: ago(7 * time.Hour), Failed: ago(time.Minute), Attempts: 1}, 4 * time.Minute},
		"it failed in the future":            {BackupRecord{Failed: ago(-time.Hour), Attempts: 1}, 0},
		"the interval was made longer since": {BackupRecord{Taken: ago(time.Hour), Failed: ago(time.Hour), Attempts: 1}, 5 * time.Hour},
	} {
		if got := NextBackup(tt.record, 6*time.Hour, now); got != tt.want {
			t.Errorf("%s: got %s, want %s", name, got, tt.want)
		}
	}
}

func TestBackupFrom(t *testing.T) {
	members := []BackupMember{
		{Name: "a", Ready: true, Leader: true}, {Name: "c", Ready: true}, {Name: "b", Ready: true}, {Name: "d"},
	}

	for attempts, want := range []string{"b", "c", "a", "b"} {
		if got, ok := BackupFrom(members, int32(attempts)); !ok || got != want { //nolint:gosec // four of them
			t.Errorf("after %d failures: got %q, want %q", attempts, got, want)
		}
	}

	if got, ok := BackupFrom(members[:1], 0); !ok || got != "a" {
		t.Errorf("a leader is asked where there is nobody else, got %q", got)
	}

	if _, ok := BackupFrom(members[3:], 0); ok {
		t.Error("a member that is not ready is not asked")
	}
}
