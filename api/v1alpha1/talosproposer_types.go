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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Condition types reported on TalosProposer (docs/scope.md §16.5).
const (
	// ConditionReady: the proposer does its work. It is true while a change waits to be proposed.
	ConditionReady = "Ready"
	// ConditionRepositoryWritable: the credential may open pull requests, and the branch Flux reads
	// is protected.
	ConditionRepositoryWritable = "RepositoryWritable"
	// ConditionRepositoryMatchesCluster: Flux has caught up, and the cluster has what the
	// repository says.
	ConditionRepositoryMatchesCluster = "RepositoryMatchesCluster"
	// ConditionActionRequired: the next change is one that only a human can make.
	ConditionActionRequired = "ActionRequired"
)

// Condition reasons of a TalosProposer.
const (
	ReasonSuspended         = "Suspended"
	ReasonBranchUnprotected = "BranchUnprotected"
	ReasonFluxNotCaughtUp   = "FluxNotCaughtUp"
	ReasonNotBuildable      = "NotBuildable"
	ReasonNotWritable       = "NotWritable"
	ReasonNothingToDo       = "NothingToDo"
)

// ProposalKind is what a pull request is about (docs/scope.md §16.1).
// +kubebuilder:validation:Enum=Record;BeforeUpgrade;Talos;Kubernetes;AfterUpgrade
type ProposalKind string

const (
	// ProposalRecord writes what adoption filled in and the repository does not have.
	ProposalRecord ProposalKind = "Record"
	// ProposalBeforeUpgrade makes a change that the next minor asks for first.
	ProposalBeforeUpgrade ProposalKind = "BeforeUpgrade"
	// ProposalTalos and ProposalKubernetes raise a version by one step.
	ProposalTalos      ProposalKind = "Talos"
	ProposalKubernetes ProposalKind = "Kubernetes"
	// ProposalAfterUpgrade makes a change that the Talos the cluster runs asks for.
	ProposalAfterUpgrade ProposalKind = "AfterUpgrade"
)

// ProposeUpTo is how far versions are proposed.
// +kubebuilder:validation:Enum=None;Patch;Minor
type ProposeUpTo string

const (
	ProposeNone  ProposeUpTo = "None"
	ProposePatch ProposeUpTo = "Patch"
	ProposeMinor ProposeUpTo = "Minor"
)

// ProposeVersions says which versions of a product are proposed.
type ProposeVersions struct {
	// UpTo is how far: None, Patch for releases of the minor the cluster is on, or Minor for the
	// next minor as well.
	// +kubebuilder:default=Minor
	// +optional
	UpTo ProposeUpTo `json:"upTo,omitempty"`
	// MinimumAge is how long the release of a next minor has to have been known before it is
	// proposed. It counts from when the proposer first saw it. A patch release never waits: it may
	// fix a vulnerability, and nothing here can tell.
	// +kubebuilder:default="24h"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must not be negative"
	// +optional
	MinimumAge *metav1.Duration `json:"minimumAge,omitempty"`
}

// Propose says what pull requests are opened for.
type Propose struct {
	// Record has the versions, the contract and the installer that adoption filled in written into
	// the repository. Nothing else is proposed before they are there.
	// +kubebuilder:default=true
	// +optional
	Record *bool `json:"record,omitempty"`
	// Migrations has the changes proposed that a release asks for, before an upgrade and after it.
	// +kubebuilder:default=true
	// +optional
	Migrations *bool `json:"migrations,omitempty"`
	// +kubebuilder:default={}
	// +optional
	Talos ProposeVersions `json:"talos,omitempty"`
	// +kubebuilder:default={}
	// +optional
	Kubernetes ProposeVersions `json:"kubernetes,omitempty"`
}

// LocalReference names an object in the same namespace.
type LocalReference struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// NamespacedReference names an object in a namespace.
type NamespacedReference struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// Namespace is that of the TalosProposer unless set.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// ProposerFlux is how the cluster's resources get into it.
type ProposerFlux struct {
	// KustomizationRef is the Flux Kustomization that applies the TalosCluster. The repository, its
	// branch and the path come from it.
	KustomizationRef NamespacedReference `json:"kustomizationRef"`
}

// GitHubApp is a GitHub App and where it is installed. Its private key is mounted into the
// proposer, by the chart.
type GitHubApp struct {
	// +kubebuilder:validation:Minimum=1
	AppID int64 `json:"appID"`
	// +kubebuilder:validation:Minimum=1
	InstallationID int64 `json:"installationID"`
}

// ProposerGitHub is the GitHub that has the repository.
type ProposerGitHub struct {
	// APIURL is the base of its REST API: https://api.github.com, or https://<host>/api/v3 of a
	// GitHub Enterprise Server. The credential is sent there and nowhere else.
	// +kubebuilder:default="https://api.github.com"
	// +kubebuilder:validation:Pattern=`^https://[^/@?#]+(/[^@?#]*)?$`
	// +optional
	APIURL string `json:"apiURL,omitempty"`
	// App is who opens the pull requests.
	App GitHubApp `json:"app"`
}

// TalosProposerSpec says how changes to a cluster's files reach a human.
type TalosProposerSpec struct {
	// ClusterRef is the TalosCluster.
	ClusterRef LocalReference `json:"clusterRef"`
	Flux       ProposerFlux   `json:"flux"`
	GitHub     ProposerGitHub `json:"github"`
	// +kubebuilder:default={}
	// +optional
	Propose Propose `json:"propose,omitempty"`
	// Suspend has nothing opened, changed or closed.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
}

// NextProposal is the change that comes next.
type NextProposal struct {
	Kind ProposalKind `json:"kind"`
	// To is the version, or the entry of a release record, that it is about.
	// +optional
	To string `json:"to,omitempty"`
	// WaitingFor says why it is not proposed yet; empty once it is.
	// +optional
	WaitingFor string `json:"waitingFor,omitempty"`
}

// PullRequest is one that is open.
type PullRequest struct {
	Kind ProposalKind `json:"kind"`
	// +optional
	To  string `json:"to,omitempty"`
	URL string `json:"url"`
	// Theirs is set once somebody else pushed to its branch. It is not changed or closed any more.
	// +optional
	Theirs bool `json:"theirs,omitempty"`
}

// SeenRelease is when a release was first seen.
type SeenRelease struct {
	// Kind is Talos or Kubernetes.
	Kind    ProposalKind `json:"kind"`
	Version string       `json:"version"`
	At      metav1.Time  `json:"at"`
}

// TalosProposerStatus is where the proposer is. Nothing hangs on it: which pull requests there are
// is asked of the Git host.
type TalosProposerStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Next is the change that comes next. Empty when there is none.
	// +optional
	Next *NextProposal `json:"next,omitempty"`
	// Open lists the pull requests that are open.
	// +optional
	Open []PullRequest `json:"open,omitempty"`
	// Declined lists what somebody closed without merging, and is not opened again: the versions
	// and entries of the changes that would be next without that.
	// +optional
	Declined []string `json:"declined,omitempty"`
	// FirstSeen says when the releases that may come next were first seen. Losing it costs
	// another minimumAge.
	// +optional
	FirstSeen []SeenRelease `json:"firstSeen,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=tpr
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterRef.name`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Next",type=string,JSONPath=`.status.next.to`
// +kubebuilder:printcolumn:name="Pull request",type=string,JSONPath=`.status.open[0].url`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TalosProposer opens pull requests for the changes a cluster needs to its files in the repository
// that Flux applies them from (docs/scope.md §16). It changes nothing in the cluster. The kind is
// there only where the chart installs the proposer (flux.enabled).
type TalosProposer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TalosProposerSpec   `json:"spec"`
	Status TalosProposerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TalosProposerList contains a list of TalosProposer.
type TalosProposerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TalosProposer `json:"items"`
}
