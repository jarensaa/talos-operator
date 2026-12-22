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
	"cmp"
	"slices"
	"strings"
	"time"
)

// Taking backups of etcd (docs/scope.md §8.5.4). It is no operation: a snapshot changes nothing,
// takes no node away and needs no lock.

// A backup that failed is tried again after backupRetry, then ever later, up to backupRetryMost.
const (
	backupRetry     = 5 * time.Minute
	backupRetryMost = time.Hour
)

// BackupRecord is what is known about the backups that were taken.
type BackupRecord struct {
	// Taken is when the newest one was, zero if there is none.
	Taken time.Time
	// Failed is when one last failed since, and Attempts how many did.
	Failed   time.Time
	Attempts int32
}

// NextBackup is how long to wait before the next backup is taken; nothing when it is due.
func NextBackup(b BackupRecord, interval time.Duration, now time.Time) time.Duration {
	var due time.Time

	// One that is said to have been taken in the future says nothing about when the next is due.
	if !b.Taken.IsZero() && !b.Taken.After(now.Add(maxClockSkew)) {
		due = b.Taken.Add(interval)
	}

	if b.Attempts > 0 && !b.Failed.After(now) {
		retry := backupRetry << min(b.Attempts-1, 10)
		if again := b.Failed.Add(min(retry, backupRetryMost)); again.After(due) {
			due = again
		}
	}

	return max(0, due.Sub(now))
}

// BackupOverdue reports whether the newest backup is older than two intervals: one was missed.
func BackupOverdue(taken time.Time, interval time.Duration, now time.Time) bool {
	return now.Sub(taken) > 2*interval
}

// BackupMember is a control plane whose etcd member a snapshot could be taken of.
type BackupMember struct {
	Name          string
	Ready, Leader bool
}

// BackupFrom chooses the member a snapshot is taken of: one that is in order, and not the leader
// where there is another, since a snapshot reads the whole database from its disk. After a failure
// another member is chosen, so that one that cannot be read does not stand in the way.
func BackupFrom(members []BackupMember, attempts int32) (string, bool) {
	ready := slices.DeleteFunc(slices.Clone(members), func(m BackupMember) bool { return !m.Ready })
	if len(ready) == 0 {
		return "", false
	}

	slices.SortFunc(ready, func(a, b BackupMember) int {
		return cmp.Or(cmp.Compare(rank(a.Leader), rank(b.Leader)), strings.Compare(a.Name, b.Name))
	})

	return ready[int(max(0, attempts))%len(ready)].Name, true
}
