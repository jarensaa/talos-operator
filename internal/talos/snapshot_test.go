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
	"io"
	"slices"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/api/common"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (a *testAPI) EtcdSnapshot(_ *machineapi.EtcdSnapshotRequest, stream grpc.ServerStreamingServer[common.Data]) error {
	for _, chunk := range a.logs["etcd-snapshot"] {
		if err := stream.Send(&common.Data{Bytes: []byte(chunk)}); err != nil {
			return err
		}
	}

	return nil
}

func TestSnapshotterStreamsTheMemberItIsAskedFor(t *testing.T) {
	api, c := serve(t, dial(accessSnapshot)...)
	api.logs = map[string][]string{"etcd-snapshot": {"the data", "base"}}

	ctx := context.Background()

	stream, err := (&machinerySnapshotter{c}).EtcdSnapshot(ctx, apiNode)
	if err != nil {
		t.Fatal(err)
	}

	defer stream.Close() //nolint:errcheck // a test

	if got, err := io.ReadAll(stream); err != nil || string(got) != "the database" {
		t.Fatalf("got %q, %v", got, err)
	}

	if got := api.nodes[machineapi.MachineService_EtcdSnapshot_FullMethodName]; !slices.Equal(got, []string{apiNode.String()}) {
		t.Fatalf("the snapshot was asked of %v", got)
	}

	if _, err := c.Version(client.WithNode(ctx, apiNode.String())); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("the snapshot connection must refuse even to read, got %v", err)
	}
}

func TestReaderCannotTakeASnapshot(t *testing.T) {
	_, c := serve(t, dial(accessReadOnly)...)

	stream, err := c.EtcdSnapshot(client.WithNode(context.Background(), apiNode.String()), &machineapi.EtcdSnapshotRequest{})
	if err == nil {
		_, err = io.ReadAll(stream)
	}

	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("a read-only connection must refuse a snapshot, which holds every Secret, got %v", err)
	}
}
