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
// Package releases is what each Talos and Kubernetes minor asks of a cluster before and after an
// upgrade to it, as far as Talos's own rules and go-kubernetes do not say it (docs/scope.md §15.2).
//
// There is a record for every minor this operator upgrades to. It decides every section of the
// upstream release notes; which sections there are is in outlines/, written by hack/notes, and a
// test holds the two together. The package is pure: it is handed what was read of the machines.
package releases

import (
	"fmt"
	"slices"
	"strings"

	"github.com/siderolabs/talos/pkg/machinery/config/config"
	"k8s.io/apimachinery/pkg/util/version"
)

// The products that have records.
const (
	Talos      = "talos"
	Kubernetes = "kubernetes"
)

// Verdict is what was decided about a section of the release notes.
type Verdict string

const (
	// NotAffected: nothing the operator does or a cluster declares depends on it.
	NotAffected Verdict = "NotAffected"
	// Handled: the operator had to change, and did. Entry.Test names what shows it.
	Handled Verdict = "Handled"
	// Check: a cluster may have to change something first, and the operator can tell. An upgrade
	// is refused while a machine has it, and while it cannot be told whether one does.
	Check Verdict = "Check"
	// Acknowledge: a cluster may have to change something first, and the operator cannot tell. An
	// upgrade waits until spec.versions.acknowledged lists the entry.
	Acknowledge Verdict = "Acknowledge"
	// Note: something is different after the upgrade that an owner may want to know of, and that
	// breaks nothing which does not mend itself or can be changed then. It is said, and holds
	// nothing up.
	Note Verdict = "Note"
	// Migrate: something is to change after the upgrade.
	Migrate Verdict = "Migrate"
)

// Unlisted is the section of an entry about something the upstream notes do not say where the
// outline looks.
const Unlisted = "(not in the outline)"

// Entry decides one section of a release's notes. A section may have several.
type Entry struct {
	// Section is the section as the outline names it.
	Section string
	Verdict Verdict
	// Why is the reason for the verdict, for whoever reviews it.
	Why string
	// Test is the test that shows what is Handled.
	Test string

	// ID names what a cluster is asked about, such as "talos-1.15/ipvs". Only an entry that is
	// asked about has one.
	ID string
	// Do says what is to be done, or to be made sure of, and Applies whether a machine has it. An
	// Acknowledge without Applies is asked of every cluster.
	Do      string
	Applies func(Machine) Answer

	// Layer is config documents that do it when they are added to the cluster's config layers, and
	// that are the same for every cluster: what may be written without anybody working it out.
	Layer string
}

// Record is the decisions about one minor of a product.
type Record struct {
	Product string
	Minor   uint
	Entries []Entry
}

// Name is the record's release as it is written: "Talos 1.15".
func (r Record) Name() string {
	if r.Product == Talos {
		return fmt.Sprintf("Talos 1.%d", r.Minor)
	}

	return fmt.Sprintf("Kubernetes 1.%d", r.Minor)
}

// Machine is what is known of one machine of the cluster.
type Machine struct {
	Name         string
	ControlPlane bool
	// Config is the config the machine will start the new release with; nil when it is not known,
	// and Unread then says why.
	Config config.Config
	Unread string
	// Partial says what Config leaves out; empty when it is whole. Nothing is certain of a machine
	// of which something is left out.
	Partial string
	// Refused says why the target release's machinery refuses the machine's config; empty when it
	// does not. The operator is built with that machinery.
	Refused string
	// SecureBoot and SELinuxEnforcing are nil when they were not read.
	SecureBoot, SELinuxEnforcing *bool
	// Volumes is the phase of each of Talos's volumes on the machine by its ID, such as "u-data", as
	// Talos names it; nil when they were not read.
	Volumes map[string]string
	// HostPaths is what the workloads of the cluster mount of a node's file system; nil when it was
	// not read. A workload may come to any node, so it is the same for every machine.
	HostPaths []HostPath
	// IPVS is which nodes of the cluster have IPVS services on their own network; empty when none
	// has, nil when not all of them were read. A service may move to any node, so it is the same for
	// every machine.
	IPVS []IPVSUse
	// NetAdmins are the workloads that may use IPVS in a network of their own, where the nodes do not
	// show it: namespace and name, nil when they were not read. The same for every machine too.
	NetAdmins []string
}

// IPVSUse is a machine with IPVS services on its own network, and their schedulers.
type IPVSUse struct {
	Machine    string
	Schedulers []string
}

// HostPath is a directory or file of a node that a workload mounts.
type HostPath struct {
	// Workload is its namespace and name.
	Workload, Path string
}

// Answer is whether an entry applies to a machine. The zero value is no.
type Answer struct {
	Applies, Unknown bool
	// Detail says what was found, or why it is not known. It is written to status and into pull
	// requests: it names documents and fields, never a value.
	Detail string
}

// Item is one entry that a cluster is asked about.
type Item struct {
	ID string
	// Message is what was found and what to do about it.
	Message string
	// Machines are the machines it is about; empty when it is about the cluster.
	Machines []string
	// Unsure is set when it could not be told of any machine whether it applies.
	Unsure bool
	// Layers are the config documents that do what is asked for, where a record has them.
	Layers []string
}

func (i Item) String() string {
	if len(i.Machines) == 0 {
		return i.ID + ": " + i.Message
	}

	return i.ID + " (" + strings.Join(i.Machines, ", ") + "): " + i.Message
}

// Preflight is what stands before an upgrade.
type Preflight struct {
	// Findings has to be changed before the upgrade.
	Findings []Item
	// Unknown could not be told.
	Unknown []Item
	// Acknowledge is what a human has to say they looked at, and has not.
	Acknowledge []Item
	// Notes is what is only said. It stands in the way of nothing.
	Notes []Item
	// Problem says that the way there has no record. Nothing was reviewed then.
	Problem string
}

// Clear reports whether nothing stands before the upgrade.
func (p Preflight) Clear() bool {
	return p.Problem == "" && len(p.Findings)+len(p.Unknown)+len(p.Acknowledge) == 0
}

// Find is the record of a minor.
func Find(product string, minor uint) (Record, bool) {
	for _, r := range Records() {
		if r.Product == product && r.Minor == minor {
			return r, true
		}
	}

	return Record{}, false
}

// Records are all there are.
func Records() []Record { return slices.Concat(talosRecords, kubernetesRecords) }

// Before says what stands before an upgrade of a product from one version to another: the entries
// of every minor on the way. An upgrade within a minor has none.
func Before(product, from, to string, acknowledged []string, machines []Machine) Preflight {
	a, err := version.ParseGeneric(from)
	if err != nil {
		return Preflight{Problem: fmt.Sprintf("%q is no version", from)}
	}

	b, err := version.ParseGeneric(to)
	if err != nil {
		return Preflight{Problem: fmt.Sprintf("%q is no version", to)}
	}

	var records []Record

	for minor := a.Minor() + 1; minor <= b.Minor(); minor++ {
		r, ok := Find(product, minor)
		if !ok {
			return Preflight{Problem: fmt.Sprintf("this operator has no record of what %s asks for",
				Record{Product: product, Minor: minor}.Name())}
		}

		records = append(records, r)
	}

	return before(records, acknowledged, machines)
}

func before(records []Record, acknowledged []string, machines []Machine) Preflight {
	var out Preflight

	for _, r := range records {
		for _, e := range r.Entries {
			if e.ID == "" {
				continue
			}

			applies, unknown := ask(e, machines)

			switch {
			case e.Verdict == Check:
				if e.Layer != "" {
					for i := range applies {
						applies[i].Layers = []string{e.Layer}
					}
				}

				out.Findings = append(out.Findings, applies...)
				out.Unknown = append(out.Unknown, unknown...)
			case slices.Contains(acknowledged, e.ID):
			case e.Verdict == Note:
				if len(applies)+len(unknown) > 0 {
					out.Notes = append(out.Notes, merge(e, applies, unknown))
				}
			case len(applies) > 0 || len(unknown) > 0:
				// Whether it applies is not known: then a human says so, as if it did.
				out.Acknowledge = append(out.Acknowledge, merge(e, applies, unknown))
			}
		}
	}

	return out
}

// merge is the one item an entry is acknowledged by, whatever its machines have of it. It says what
// was found where that is the same of all of them.
func merge(e Entry, applies, unknown []Item) Item {
	out := Item{ID: e.ID, Message: e.Do}
	if len(applies) == 1 && len(unknown) == 0 {
		out.Message = applies[0].Message
	}

	for _, item := range slices.Concat(applies, unknown) {
		out.Machines = append(out.Machines, item.Machines...)
	}

	slices.Sort(out.Machines)

	out.Unsure = len(applies) == 0

	return out
}

// ask puts an entry to every machine. Machines that answer the same are named together.
func ask(e Entry, machines []Machine) (applies, unknown []Item) {
	if e.Applies == nil {
		return []Item{{ID: e.ID, Message: e.Do}}, nil
	}

	for _, m := range machines {
		answer := e.Applies(m)

		switch {
		case answer.Unknown:
			unknown = join(unknown, e.ID, "not known: "+answer.Detail, m.Name)
		case answer.Applies:
			message := e.Do
			if answer.Detail != "" {
				message = answer.Detail + ". " + e.Do
			}

			applies = join(applies, e.ID, message, m.Name)
		}
	}

	return applies, unknown
}

func join(items []Item, id, message, machine string) []Item {
	at := slices.IndexFunc(items, func(i Item) bool { return i.Message == message })
	if at < 0 {
		return append(items, Item{ID: id, Message: message, Machines: []string{machine}})
	}

	items[at].Machines = append(items[at].Machines, machine)

	return items
}

// Repair is the config documents that do what an entry asks for before an upgrade, by its ID; false
// where a human has to work it out.
func Repair(id string) (string, bool) {
	for _, r := range Records() {
		for _, e := range r.Entries {
			if e.ID == id && e.Verdict == Check && e.Layer != "" {
				return e.Layer, true
			}
		}
	}

	return "", false
}

// Do is what an entry asks for, by its ID: the text of the record, which says nothing of any
// cluster. It is empty where no record has the entry.
func Do(id string) string {
	for _, r := range Records() {
		for _, e := range r.Entries {
			if e.ID == id {
				return e.Do
			}
		}
	}

	return ""
}

// ContractID names the migration to the version contract of a Talos minor.
func ContractID(minor uint) string { return fmt.Sprintf("%s-1.%d/version-contract", Talos, minor) }

// After is what is to change once every node of the cluster runs a Talos version: the version
// contract, while it is older than that. The documents every minor on the way introduced come with
// it, which is why one migration stands for all of them (docs/scope.md §15.4).
func After(talos, contract string) []Item {
	runs, err := version.ParseGeneric(talos)
	if err != nil {
		return nil
	}

	pinned, err := version.ParseGeneric(contract)
	if err != nil || pinned.Major() != runs.Major() || pinned.Minor() >= runs.Minor() {
		return nil
	}

	var deprecated, layers []string

	for minor := pinned.Minor() + 1; minor <= runs.Minor(); minor++ {
		r, ok := Find(Talos, minor)
		if !ok || !slices.ContainsFunc(r.Entries, func(e Entry) bool { return e.Verdict == Migrate }) {
			continue
		}

		deprecated = append(deprecated, r.Name())

		for _, e := range r.Entries {
			if e.Verdict == Migrate && e.Layer != "" {
				layers = append(layers, e.Layer)
			}
		}
	}

	if len(deprecated) == 0 {
		return nil
	}

	return []Item{{
		ID: ContractID(runs.Minor()), Layers: layers,
		Message: fmt.Sprintf("raise configGeneration.versionContract from %s to v1.%d: the config is written in a form that %s deprecated",
			contract, runs.Minor(), strings.Join(deprecated, " and ")),
	}}
}
