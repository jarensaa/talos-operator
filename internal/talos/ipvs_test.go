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
	"net/netip"
	"slices"
	"strings"
	"testing"

	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
)

const ipvsHeader = "IP Virtual Server version 1.2.1 (size=4096)\n" +
	"Prot LocalAddress:Port Scheduler Flags\n" +
	"  -> RemoteAddress:Port Forward Weight ActiveConn InActConn\n"

const ipvsServices = ipvsHeader +
	"TCP  0A600001:01BB wrr \n" +
	"  -> 0A00000B:192B      Masq    1      0          0         \n" +
	"UDP  [2001:0db8:0000:0000:0000:0000:0000:0001]:0035 rr persistent 10800\n" +
	"  -> [2001:0db8:0000:0000:0000:0000:0000:0002]:0035      Masq    1      0          0\n" +
	"FWM  00000001 rr ops\n"

func TestParseIPVSSchedulers(t *testing.T) {
	for _, tt := range []struct {
		name, list string
		want       []string
		fails      bool
	}{
		{"no service", ipvsHeader, []string{}, false},
		{"services", ipvsServices, []string{"rr", "wrr"}, false},
		{"an empty file", "", nil, true},
		{"something else", "root:x:0:0\n", nil, true},
		{"a service without a scheduler", ipvsHeader + "TCP  0A600001:01BB\n", nil, true},
		{"a line nobody knows", ipvsHeader + "QUIC 0A600001:01BB rr\n", nil, true},
		{"more than is read", ipvsHeader + strings.Repeat("  -> 0A00000B:192B Masq 1 0 0\n", maxIPVS/28), nil, true},
	} {
		got, err := ParseIPVSSchedulers(strings.NewReader(tt.list))
		if (err != nil) != tt.fails || !slices.Equal(got, tt.want) || !tt.fails && got == nil {
			t.Errorf("%s: got %v, %v", tt.name, got, err)
		}
	}
}

func TestMachineryReadsIPVS(t *testing.T) {
	ctx := context.Background()
	api, c := serve(t, dial(accessReadOnly)...)
	api.files = map[string][]byte{IPVSPath: []byte(ipvsServices)}

	if got, err := reader(c).IPVSSchedulers(ctx, apiNode); err != nil || !slices.Equal(got, []string{"rr", "wrr"}) {
		t.Fatalf("got %v, %v", got, err)
	}

	if to := api.addressedTo(machineapi.MachineService_Read_FullMethodName); !slices.Equal(to, []string{apiNode.String()}) {
		t.Fatalf("the read must be addressed to the node, got %v", to)
	}

	// A kernel without the module has no list, which is an answer.
	api, c = serve(t, dial(accessReadOnly)...)
	if got, err := reader(c).IPVSSchedulers(ctx, apiNode); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("got %v, %v", got, err)
	}

	// A list that is not understood, and a node that does not answer, are none.
	api.files = map[string][]byte{IPVSPath: []byte("something else")}
	if got, err := reader(c).IPVSSchedulers(ctx, apiNode); err == nil {
		t.Fatalf("got %v", got)
	}

	gone, cancel := context.WithCancel(ctx)
	cancel()

	if got, err := reader(c).IPVSSchedulers(gone, netip.MustParseAddr("10.0.0.11")); err == nil {
		t.Fatalf("got %v", got)
	}
}
