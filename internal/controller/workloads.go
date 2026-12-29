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

package controller

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/jarensaa/talos-operator/internal/releases"
	"github.com/jarensaa/talos-operator/internal/talos"
)

// What the workloads of the cluster have of the nodes, and what the nodes balance with IPVS, for the
// entries of the release records that depend on it (docs/scope.md §15.3).
// +kubebuilder:rbac:groups=batch,resources=cronjobs,verbs=list

const (
	// workloadsInterval is how long what the workloads have is taken to be so. Listing every pod is
	// too much for every pass of a cluster at rest.
	workloadsInterval = 10 * time.Minute
	// podPage is how many pods are read at a time.
	podPage = 500
)

type workloadCache struct {
	mu   sync.Mutex
	at   time.Time
	have *workloadAccess
}

// workloadAccess is what the workloads have of the nodes. Neither list is nil.
type workloadAccess struct {
	// paths is what they mount.
	paths []releases.HostPath
	// netAdmins are those that may configure a network of their own.
	netAdmins []string
}

func (a *workloadAccess) add(workload string, pod *corev1.PodSpec) {
	for _, v := range pod.Volumes {
		if v.HostPath != nil {
			a.paths = append(a.paths, releases.HostPath{Workload: workload, Path: v.HostPath.Path})
		}
	}

	if !pod.HostNetwork && configuresNetwork(pod) {
		a.netAdmins = append(a.netAdmins, workload)
	}
}

// configuresNetwork reports whether a container of a pod may configure the pod's network.
func configuresNetwork(pod *corev1.PodSpec) bool {
	may := func(s *corev1.SecurityContext) bool {
		if s == nil {
			return false
		}

		return s.Privileged != nil && *s.Privileged || s.Capabilities != nil &&
			slices.ContainsFunc(s.Capabilities.Add, func(c corev1.Capability) bool {
				name := strings.TrimPrefix(strings.ToUpper(string(c)), "CAP_")

				return name == "NET_ADMIN" || name == "ALL"
			})
	}
	container := func(c corev1.Container) bool { return may(c.SecurityContext) }

	return slices.ContainsFunc(pod.Containers, container) || slices.ContainsFunc(pod.InitContainers, container) ||
		slices.ContainsFunc(pod.EphemeralContainers, func(c corev1.EphemeralContainer) bool { return may(c.SecurityContext) })
}

// beforeTalos is what stands before a Talos upgrade. What is not read in every pass is only read
// when the answer depends on it: the nodes' IPVS services while a release on the way asks about them,
// the workloads while an entry about them would be asked and nobody acknowledged it. What was not
// read stays unknown: then the upgrade waits, or a human is asked as if it applied.
func (r *TalosClusterReconciler) beforeTalos(ctx context.Context, reader talos.Reader, f *fleet, from, to string, acknowledged []string,
	machines []releases.Machine,
) releases.Preflight {
	found := releases.Before(releases.Talos, from, to, acknowledged, machines)
	asks := func(items []releases.Item, ids ...string) bool {
		return slices.ContainsFunc(items, func(i releases.Item) bool { return slices.Contains(ids, i.ID) })
	}

	readNodes, readWorkloads := asks(found.Unknown, releases.IPVSInUse), asks(found.Acknowledge, releases.EtcKubernetes, releases.IPVS)
	if !readNodes && !readWorkloads {
		return found
	}

	if readNodes {
		use := f.ipvs(ctx, reader)
		for i := range machines {
			machines[i].IPVS = use
		}
	}

	if readWorkloads {
		if have, err := r.workloadAccess(ctx); err != nil {
			logf.FromContext(ctx).Error(err, "What the workloads have of the nodes was not read")
		} else {
			for i := range machines {
				machines[i].HostPaths, machines[i].NetAdmins = have.paths, have.netAdmins
			}
		}
	}

	return releases.Before(releases.Talos, from, to, acknowledged, machines)
}

// ipvs is which members have IPVS services, or nil when one of them was not read. Members are asked
// once in a pass, and one that did not answer before is not asked.
func (f *fleet) ipvs(ctx context.Context, reader talos.Reader) []releases.IPVSUse {
	if f.ipvsAsked {
		return f.ipvsUse
	}

	f.ipvsAsked = true
	use := []releases.IPVSUse{}

	for i := range f.members {
		tm := &f.members[i]

		node := f.of(tm).node
		if reader == nil || node == nil || len(node.activeConfig) == 0 {
			return nil
		}

		var schedulers []string

		if !newNodeReads(ctx, node.address).read("IPVS services", func(ctx context.Context) (err error) {
			schedulers, err = reader.IPVSSchedulers(ctx, node.address)

			return err
		}) {
			return nil
		}

		if len(schedulers) > 0 {
			use = append(use, releases.IPVSUse{Machine: tm.Name, Schedulers: schedulers})
		}
	}

	f.ipvsUse = use

	return use
}

// workloadAccess lists the pods and CronJobs of the cluster, now and then.
func (r *TalosClusterReconciler) workloadAccess(ctx context.Context) (*workloadAccess, error) {
	r.workloads.mu.Lock()
	defer r.workloads.mu.Unlock()

	if r.workloads.have != nil && r.now().Sub(r.workloads.at) < workloadsInterval {
		return r.workloads.have, nil
	}

	out := &workloadAccess{paths: []releases.HostPath{}, netAdmins: []string{}}

	// Uncached: the manager only watches its own namespace, and workloads live in all of them.
	for next := ""; ; {
		var pods corev1.PodList
		if err := r.apiReader().List(ctx, &pods, client.Limit(podPage), client.Continue(next)); err != nil {
			return nil, fmt.Errorf("list pods: %w", err)
		}

		for i := range pods.Items {
			if pod := &pods.Items[i]; pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
				out.add(workloadOf(pod), &pod.Spec)
			}
		}

		if next = pods.Continue; next == "" {
			break
		}
	}

	// A CronJob has no pod most of the time.
	var jobs batchv1.CronJobList
	if err := r.apiReader().List(ctx, &jobs); err != nil {
		return nil, fmt.Errorf("list CronJobs: %w", err)
	}

	for i := range jobs.Items {
		out.add(jobs.Items[i].Namespace+"/"+jobs.Items[i].Name, &jobs.Items[i].Spec.JobTemplate.Spec.Template.Spec)
	}

	r.workloads.at, r.workloads.have = r.now(), out

	return out, nil
}

// cronRun is what a CronJob appends to its name for each Job: the time, in minutes.
var cronRun = regexp.MustCompile(`-\d{8,}$`)

// workloadOf names what a pod belongs to, by the name it keeps when the pod is replaced: status
// says it, and a cluster at rest is not written to.
func workloadOf(pod *corev1.Pod) string {
	name := pod.Name

	if owner := metav1.GetControllerOf(pod); owner != nil {
		name = owner.Name

		switch owner.Kind {
		case "ReplicaSet":
			name = strings.TrimSuffix(name, "-"+pod.Labels[appsv1.DefaultDeploymentUniqueLabelKey])
		case "Job":
			name = cronRun.ReplaceAllString(name, "")
		}
	}

	return pod.Namespace + "/" + name
}
