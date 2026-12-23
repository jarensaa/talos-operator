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
	"context"
	"fmt"
	"io"
	"net/netip"

	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/client"
)

// Snapshotter is the Talos access of spec.backup.etcd: it streams a snapshot of etcd, and can do
// and read nothing else (docs/scope.md §8.5.4).
type Snapshotter interface {
	// EtcdSnapshot streams a snapshot of the etcd member of node, which goes on serving meanwhile.
	// It ends with the SHA-256 of what precedes it, and that has to be checked: a stream that was
	// cut short ends like any other. ctx bounds the whole stream, and the caller closes it.
	EtcdSnapshot(ctx context.Context, node netip.Addr) (io.ReadCloser, error)
}

// checkSnapshot is the allowlist of a Snapshotter connection.
func checkSnapshot(method string, _ any) string {
	if method == machineapi.MachineService_EtcdSnapshot_FullMethodName {
		return ""
	}

	return notAllowed(method)
}

// machinerySnapshotter implements Snapshotter on a connection opened with accessSnapshot.
type machinerySnapshotter struct{ client *client.Client }

var _ Snapshotter = (*machinerySnapshotter)(nil)

// EtcdSnapshot implements Snapshotter.
func (s *machinerySnapshotter) EtcdSnapshot(ctx context.Context, node netip.Addr) (io.ReadCloser, error) {
	stream, err := s.client.EtcdSnapshot(client.WithNode(ctx, node.String()), &machineapi.EtcdSnapshotRequest{})
	if err != nil {
		return nil, fmt.Errorf("snapshot of etcd on %s: %w", node, err)
	}

	return stream, nil
}
