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
)

// What the workloads of the cluster mount of a node's file system, for the one entry of the
// release records that depends on it (docs/scope.md §15.3).
// +kubebuilder:rbac:groups=batch,resources=cronjobs,verbs=list

const (
	// mountsInterval is how long what the workloads mount is taken to be so. Listing every pod is
	// too much for every pass of a cluster at rest.
	mountsInterval = 10 * time.Minute
	// podPage is how many pods are read at a time.
	podPage = 500
)

type mountCache struct {
	mu    sync.Mutex
	at    time.Time
	paths []releases.HostPath
}

// beforeTalos is what stands before a Talos upgrade. The workloads are only listed when the answer
// depends on them: while a machine enforces SELinux, and nobody acknowledged the entry.
func (r *TalosClusterReconciler) beforeTalos(ctx context.Context, from, to string, acknowledged []string,
	machines []releases.Machine,
) releases.Preflight {
	found := releases.Before(releases.Talos, from, to, acknowledged, machines)
	if !slices.ContainsFunc(found.Acknowledge, func(i releases.Item) bool { return i.ID == releases.EtcKubernetes }) {
		return found
	}

	paths, err := r.hostPaths(ctx)
	if err != nil {
		// Then a human is asked, as if something did mount it.
		logf.FromContext(ctx).Error(err, "What the workloads mount of the nodes was not read")

		return found
	}

	for i := range machines {
		machines[i].HostPaths = paths
	}

	return releases.Before(releases.Talos, from, to, acknowledged, machines)
}

// hostPaths is what the workloads mount of a node. It is never nil without an error.
func (r *TalosClusterReconciler) hostPaths(ctx context.Context) ([]releases.HostPath, error) {
	r.mounts.mu.Lock()
	defer r.mounts.mu.Unlock()

	if r.mounts.paths != nil && r.now().Sub(r.mounts.at) < mountsInterval {
		return r.mounts.paths, nil
	}

	out := []releases.HostPath{}
	add := func(workload string, volumes []corev1.Volume) {
		for _, v := range volumes {
			if v.HostPath != nil {
				out = append(out, releases.HostPath{Workload: workload, Path: v.HostPath.Path})
			}
		}
	}

	// Uncached: the manager only watches its own namespace, and workloads live in all of them.
	for next := ""; ; {
		var pods corev1.PodList
		if err := r.apiReader().List(ctx, &pods, client.Limit(podPage), client.Continue(next)); err != nil {
			return nil, fmt.Errorf("list pods: %w", err)
		}

		for i := range pods.Items {
			if pod := &pods.Items[i]; pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
				add(workloadOf(pod), pod.Spec.Volumes)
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
		add(jobs.Items[i].Namespace+"/"+jobs.Items[i].Name, jobs.Items[i].Spec.JobTemplate.Spec.Template.Spec.Volumes)
	}

	r.mounts.at, r.mounts.paths = r.now(), out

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
