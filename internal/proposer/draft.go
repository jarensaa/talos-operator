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

package proposer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	talosv1alpha1 "github.com/jarensaa/talos-operator/api/v1alpha1"
	"github.com/jarensaa/talos-operator/internal/bump"
	"github.com/jarensaa/talos-operator/internal/githost"
	"github.com/jarensaa/talos-operator/internal/manifests"
	"github.com/jarensaa/talos-operator/internal/releases"
)

// draft is a change as it would be published.
type draft struct {
	change
	githost.Draft
	files map[string][]byte
}

// offered introduces the comment that lists what somebody has to look at.
const offered = "Look at each of these, then uncomment it. The operator does not start the upgrade before."

// draft makes a change to the files and words its pull request. Why it cannot be made is for
// status alone: it may name a machine.
func (p *pass) draft(ctx context.Context, c change) (*draft, string, error) {
	applied, err := p.applied(ctx)
	if err != nil {
		return nil, "", err
	}

	w := &bump.Writer{Source: p.Source, Now: p.Now, Applied: applied}

	var written *bump.Written

	switch c.Kind {
	case talosv1alpha1.ProposalRecord:
		written, err = w.Record(ctx, p.repo, p.cluster, c.fields)
	case talosv1alpha1.ProposalBeforeUpgrade:
		written, err = w.Repair(ctx, p.repo, p.cluster, c.layer)
	case talosv1alpha1.ProposalAfterUpgrade:
		written, err = w.Migration(ctx, p.repo, p.cluster, c.item)
	default:
		written, err = w.Version(ctx, p.repo, p.cluster, c.step)
	}

	if err != nil {
		return nil, "", err
	}

	if len(written.Problems) > 0 {
		return nil, strings.Join(written.Problems, "; "), nil
	}

	tree, inFile := written.Repository.Tree, false

	if len(c.notes) > 0 {
		if content, ok := manifests.Offer(tree[written.File], written.Line, "acknowledged", offered, c.notes); ok {
			// A comment changes nothing that is built, or it is not one.
			if after, err := manifests.Open(ctx, tree.With(written.File, content), p.source.flux); err == nil && after.Same(written.Repository) {
				tree, inFile = after.Tree, true
			}
		}
	}

	out := &draft{change: c, files: map[string][]byte{}}

	for _, name := range tree.Files() {
		if bytes.Equal(tree[name], p.repo.Tree[name]) {
			continue
		}

		if why := githost.Own(name); why != nil {
			return nil, why.Error(), nil //nolint:nilerr // it is the answer
		}

		out.files[name] = tree[name]
	}

	out.Draft = p.word(c, out.files, inFile)

	return out, "", nil
}

// hash stands for all of a draft: what is published is only changed when this is another.
func (d *draft) hash() string {
	parts := append(make([]string, 0, 2+2*len(d.files)), d.Title, d.Body)
	for _, name := range manifests.Tree(d.files).Files() {
		parts = append(parts, name, string(d.files[name]))
	}

	return short(parts...)
}

// publish opens the pull request, or brings the one that is open up to date.
func (p *pass) publish(ctx context.Context, d *draft, pulls map[string]githost.PullRequest, heads map[string]githost.Head) error {
	log := logf.FromContext(ctx)
	hash := d.hash()
	pr, open := pulls[d.Branch]

	labelled := !slices.ContainsFunc(d.Labels, func(l string) bool { return !slices.Contains(pr.Labels, l) })
	if open && labelled && mark(heads[d.Branch].Message) == hash {
		return nil
	}

	if !open {
		// A branch without a pull request is what an earlier pass left behind, unless its newest
		// commit is somebody else's.
		head, err := p.host.Head(ctx, d.Branch)
		if err != nil && !errors.Is(err, githost.ErrNotFound) {
			return err
		}

		if err == nil && mark(head.Message) == "" {
			return stopped(talosv1alpha1.ConditionReady, talosv1alpha1.ReasonConflict,
				"the branch %s exists and somebody else pushed to it: open a pull request from it, or delete it", d.Branch)
		}
	}

	if err := p.host.Commit(ctx, githost.Change{
		Branch: d.Branch, Parent: p.base, Files: d.files, Message: d.Title + "\n\n" + trailer + hash,
	}); err != nil {
		return fmt.Errorf("committing to %s: %w", d.Branch, err)
	}

	if open {
		log.Info("a pull request was changed", "url", pr.URL, "change", d.To)

		return p.host.Update(ctx, pr.Number, d.Draft)
	}

	pr, err := p.host.Create(ctx, d.Draft)
	if err != nil {
		return fmt.Errorf("opening a pull request from %s: %w", d.Branch, err)
	}

	log.Info("a pull request was opened", "url", pr.URL, "change", d.To)

	p.tp.Status.Open = append(p.tp.Status.Open, talosv1alpha1.PullRequest{Kind: d.Kind, To: d.To, URL: pr.URL})

	return nil
}

// word writes the text of a pull request. It may be public and stays in its history, so it names
// versions, entries of the release records with their text, and files, and nothing that was read
// from the cluster.
func (p *pass) word(c change, files map[string][]byte, inFile bool) githost.Draft {
	out := githost.Draft{Branch: c.Branch, Into: p.source.branch}

	var b strings.Builder

	say := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n\n", args...) }

	switch c.Kind {
	case talosv1alpha1.ProposalRecord:
		out.Title, out.Labels = "Record the versions the cluster was adopted with", []string{labelRecord}

		say("The operator filled these in when it adopted the cluster, and the repository does not have them. " +
			"Merging this changes nothing in the cluster. Versions can be proposed once they are here.")
	case talosv1alpha1.ProposalBeforeUpgrade:
		out.Title, out.Labels = "Prepare for the next release: "+c.To, []string{labelMigration}

		say("The next minor release needs this first (`%s`): %s.", c.To, releases.Do(c.To))
		say("The operator rolls it out like any config change, one node at a time. If it asks for approval, " +
			"`status.approval` of the TalosCluster says for what. The upgrade is proposed after that.")
	case talosv1alpha1.ProposalAfterUpgrade:
		out.Title, out.Labels = "Raise the version contract after the upgrade", []string{labelMigration}

		say("Every node runs the new Talos, so the config can be written in its form (`%s`). ", c.To)
		say("A node cannot go back to the Talos before once it has this config. The operator rolls it out one node at a time, and " +
			"refuses it if a part of the cluster's identity would change. If it asks for approval, `status.approval` of the " +
			"TalosCluster says for what.")
	default:
		out.Title, out.Labels = fmt.Sprintf("Upgrade %s to %s", c.Kind, c.To), []string{labelMinor}
		if c.Patch {
			out.Labels = []string{labelPatch}
		}

		say("%s %s to %s. Release notes: %s", c.Kind, c.step.From, c.To, notesURL(c))

		if len(c.notes) > 0 {
			b.WriteString("**Look at these first.** The operator cannot tell whether they concern the cluster:\n\n")

			for _, n := range c.notes {
				fmt.Fprintf(&b, "- `%s`: %s\n", n.Item, n.Why)
			}

			b.WriteString("\n")

			if inFile {
				say("They are in the file as comments. Uncomment each line, and the one above them, once you have looked. " +
					"The upgrade does not start before all are listed.")
			} else {
				say("List each in `spec.versions.acknowledged` once you have looked. The upgrade does not start before all are.")
			}
		}

		if len(c.said) > 0 {
			b.WriteString("**Good to know.** Nothing waits for these:\n\n")

			for _, n := range c.said {
				fmt.Fprintf(&b, "- `%s`: %s\n", n.Item, n.Why)
			}

			b.WriteString("\n")
		}

		say("The operator starts the upgrade when this arrives in the cluster, within its maintenance windows and behind its gates.")
	}

	b.WriteString("Changes:\n\n")

	for _, name := range manifests.Tree(files).Files() {
		fmt.Fprintf(&b, "- `%s`\n", name)
	}

	b.WriteString("\n")
	say("Merging is the go-ahead. Closing this is a no: it is not opened again. " +
		"A branch that you push to is yours, and is not changed any more.")

	out.Body = strings.TrimSpace(b.String()) + "\n"

	return out
}

// notesURL is where upstream publishes the notes of a version.
func notesURL(c change) string {
	if c.Kind == talosv1alpha1.ProposalTalos {
		return "https://github.com/siderolabs/talos/releases/tag/" + c.To
	}

	return fmt.Sprintf("https://github.com/kubernetes/kubernetes/blob/master/CHANGELOG/CHANGELOG-%s.md", minorOf(c.To))
}
