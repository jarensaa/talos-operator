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

// Package githost is what the proposer needs of a Git host, and no more (docs/scope.md §16.5):
// read a repository's files at a commit, commit to a branch of its own, and open, change, find and
// close pull requests. Nothing here merges one or reads what anybody wrote in one.
package githost

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jarensaa/talos-operator/internal/manifests"
)

// ErrNotFound means the host has no such thing, or does not show it to this credential.
var ErrNotFound = errors.New("not found")

// Branch is a branch of the repository.
type Branch struct {
	// Commit is its newest commit.
	Commit string
	// Protected is whether the host has any protection for it, or a rule that asks for pull
	// requests. Who may get around it is not shown.
	Protected bool
}

// Head is the newest commit of a branch the proposer made.
type Head struct {
	Commit, Message string
}

// Change is a commit to be made.
type Change struct {
	// Branch is the branch to put it on. It is created, or moved there: a branch of the
	// proposer's always has one commit more than what it is from.
	Branch string
	// Parent is the commit it is made on.
	Parent string
	// Message is the commit message.
	Message string
	// Files holds the new content of the files that change, by their name.
	Files map[string][]byte
}

// PullRequest is what is read of one. Its text is not.
type PullRequest struct {
	Number int
	Branch string
	URL    string
	Open   bool
	Merged bool
	Labels []string
}

// Draft is the text of a pull request and where it goes.
type Draft struct {
	// Branch is what is to be merged, and Into where.
	Branch, Into string
	Title, Body  string
	Labels       []string
}

// Host is one repository on a Git host.
type Host interface {
	// Access returns an error unless the credential may do what the rest of this needs.
	Access(ctx context.Context) error
	Branch(ctx context.Context, name string) (Branch, error)
	// Tree reads the files of a commit.
	Tree(ctx context.Context, commit string) (manifests.Tree, error)
	// Head is the newest commit of a branch; ErrNotFound when there is no such branch.
	Head(ctx context.Context, branch string) (Head, error)
	Commit(ctx context.Context, change Change) error
	// Open lists the open pull requests from branches of this repository that begin with a prefix.
	Open(ctx context.Context, prefix string) ([]PullRequest, error)
	// Closed lists the closed ones from one branch.
	Closed(ctx context.Context, branch string) ([]PullRequest, error)
	Create(ctx context.Context, draft Draft) (PullRequest, error)
	Update(ctx context.Context, number int, draft Draft) error
	// Close closes one, under a label that says it was not a human who did, and removes its branch.
	Close(ctx context.Context, pr PullRequest, label string) error
}

// Repository names one on a host.
type Repository struct{ Host, Owner, Name string }

func (r Repository) String() string { return r.Host + "/" + r.Owner + "/" + r.Name }

// ParseURL reads the URL Flux clones a repository from: over HTTPS or SSH.
func ParseURL(url string) (Repository, error) {
	rest := url

	for _, scheme := range []string{"https://", "http://", "ssh://"} {
		if after, ok := strings.CutPrefix(url, scheme); ok {
			rest = after
		}
	}

	host, path, ok := strings.Cut(rest, "/")
	if at := strings.LastIndex(host, "@"); at >= 0 {
		host = host[at+1:]
	}

	parts := strings.Split(strings.TrimSuffix(strings.Trim(path, "/"), ".git"), "/")
	if !ok || rest == url || host == "" || len(parts) != 2 || !plainName(parts[0]) || !plainName(parts[1]) {
		// The URL is not repeated: one may have a password in it.
		return Repository{}, errors.New("the URL of the source is not that of a repository on GitHub (https://github.com/owner/name)")
	}

	return Repository{Host: host, Owner: parts[0], Name: parts[1]}, nil
}

func plainName(s string) bool {
	return s != "" && s != "." && s != ".." && strings.IndexFunc(s, func(r rune) bool {
		letter := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9'

		return !letter && r != '-' && r != '_' && r != '.'
	}) < 0
}

// Own reports whether a file is one the proposer may change: never what tells the host itself what
// to do, such as its workflows.
func Own(file string) error {
	first, _, _ := strings.Cut(file, "/")
	if strings.HasPrefix(first, ".git") || strings.Contains(file, "..") || strings.HasPrefix(file, "/") {
		return fmt.Errorf("%s is no file for the proposer to change", file)
	}

	return nil
}
