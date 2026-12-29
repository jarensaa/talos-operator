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
	"bufio"
	"context"
	"fmt"
	"io"
	"net/netip"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IPVSPath is where Linux lists the services of its IPVS load balancer. Talos reads it in the
// network namespace of the host, so it holds what kube-proxy and pods on the host's network
// configured, and nothing a pod has in a network namespace of its own. The operator reads two files
// of a node, and this is one: it holds addresses, ports and weights, and nothing secret.
const IPVSPath = "/proc/net/ip_vs"

// maxIPVS bounds the list: every backend of every service is a line of it.
const maxIPVS = 32 << 20

var ipvsScheduler = regexp.MustCompile(`^[a-z0-9_]{1,16}$`)

// ParseIPVSSchedulers returns the schedulers of the services in the kernel's list, sorted, each
// once. Of a list without services it is empty. Anything that does not read like the list is an
// error: what is not understood says nothing.
func ParseIPVSSchedulers(r io.Reader) ([]string, error) {
	limited := &io.LimitedReader{R: r, N: maxIPVS + 1}
	lines := bufio.NewScanner(limited)

	if !lines.Scan() || !strings.HasPrefix(lines.Text(), "IP Virtual Server version ") {
		if err := lines.Err(); err != nil {
			return nil, err
		}

		return nil, fmt.Errorf("it does not start like the kernel's list")
	}

	schedulers := []string{}

	for lines.Scan() {
		fields := strings.Fields(lines.Text())
		if len(fields) == 0 {
			continue
		}

		switch fields[0] {
		case "Prot", "->": // the header, and a backend
			continue
		case "TCP", "UDP", "SCTP", "FWM":
			if len(fields) < 3 || !ipvsScheduler.MatchString(fields[2]) {
				return nil, fmt.Errorf("a service without a scheduler")
			}

			if !slices.Contains(schedulers, fields[2]) {
				schedulers = append(schedulers, fields[2])
			}
		default:
			return nil, fmt.Errorf("a line that is neither a service nor a backend")
		}
	}

	if err := lines.Err(); err != nil {
		return nil, err
	}

	if limited.N <= 0 {
		return nil, fmt.Errorf("larger than %d bytes", maxIPVS)
	}

	slices.Sort(schedulers)

	return schedulers, nil
}

// IPVSSchedulers implements Reader. A kernel that does not have the list has no IPVS loaded, and so
// no service: from Talos 1.15 on it is a module.
func (r *machineryReader) IPVSSchedulers(ctx context.Context, node netip.Addr) ([]string, error) {
	ctx, cancel := r.callContext(ctx, node)
	defer cancel()

	stream, err := r.client.Read(ctx, IPVSPath)
	if err == nil {
		defer stream.Close() //nolint:errcheck // a stream that was read to its end, or is abandoned

		var schedulers []string
		if schedulers, err = ParseIPVSSchedulers(stream); err == nil {
			return schedulers, nil
		}
	}

	if status.Code(err) == codes.NotFound {
		return []string{}, nil
	}

	return nil, fmt.Errorf("the IPVS services of %s: %w", node, err)
}
