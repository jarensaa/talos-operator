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

package githost_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/jarensaa/talos-operator/internal/githost"
	"github.com/jarensaa/talos-operator/internal/githost/githosttest"
)

func TestParseURL(t *testing.T) {
	for url, want := range map[string]string{
		"https://github.com/example/infrastructure.git":       "github.com/example/infrastructure",
		"https://github.com/example/infrastructure":           "github.com/example/infrastructure",
		"ssh://git@github.com/example/infrastructure.git":     "github.com/example/infrastructure",
		"https://someone:hunter2@git.example.com/a/b":         "git.example.com/a/b",
		"https://git.example.com/a/b/c":                       "",
		"https://git.example.com/a":                           "",
		"https://git.example.com/a/..":                        "",
		"https://git.example.com/a/b?x=1":                     "",
		"oci://ghcr.io/example/infrastructure":                "",
		"https://someone:hunter2@git.example.com/a/b/c/d/e.f": "",
	} {
		got, err := githost.ParseURL(url)
		if (err != nil) != (want == "") || err == nil && got.String() != want {
			t.Errorf("%s: %v, %v", url, got, err)
		}
	}
}

func TestOwn(t *testing.T) {
	for file, own := range map[string]bool{
		"clusters/home/cluster.yaml": true, "cluster.yaml": true, ".github/workflows/x.yml": false, ".gitattributes": false,
		"../x": false, "/etc/passwd": false, ".gitlab-ci.yml": false,
	} {
		if (githost.Own(file) == nil) != own {
			t.Errorf("%s: %v", file, githost.Own(file))
		}
	}
}

func TestProtection(t *testing.T) {
	for name, tc := range map[string]struct {
		set  func(*githosttest.Server)
		want bool
	}{
		"protected": {func(s *githosttest.Server) { s.Set(true, false, false) }, true},
		"not":       {func(s *githosttest.Server) { s.Set(false, false, false) }, false},
		"a ruleset": {func(s *githosttest.Server) { s.Rule() }, true},
	} {
		t.Run(name, func(t *testing.T) {
			host, err := githosttest.New(t.TempDir(), map[string]string{"a.yaml": "a: 1\n"})
			if err != nil {
				t.Fatal(err)
			}

			server := httptest.NewTLSServer(host)
			defer server.Close()

			tc.set(host)

			branch, err := newHub(host, server).Branch(context.Background(), githosttest.Main)
			if err != nil || branch.Protected != tc.want {
				t.Errorf("%+v, %v", branch, err)
			}
		})
	}
}

func newHub(host *githosttest.Server, server *httptest.Server) *githost.GitHub {
	return &githost.GitHub{
		API: server.URL + "/api", Repository: githost.Repository{Owner: githosttest.Owner, Name: githosttest.Name},
		AppID: githosttest.AppID, InstallationID: githosttest.InstallationID,
		Key: func() ([]byte, error) { return host.Key, nil }, Client: server.Client(),
	}
}

func TestGitHub(t *testing.T) {
	ctx := context.Background()

	host, err := githosttest.New(t.TempDir(), map[string]string{"a.yaml": "a: 1\n", "dir/b.yaml": "b: 1\n"})
	if err != nil {
		t.Fatal(err)
	}

	server := httptest.NewTLSServer(host)
	defer server.Close()

	hub := newHub(host, server)

	must := func(err error) {
		t.Helper()

		if err != nil {
			t.Fatal(err)
		}
	}

	must(hub.Access(ctx))

	branch, err := hub.Branch(ctx, githosttest.Main)
	must(err)

	if !branch.Protected {
		t.Error("the branch is protected")
	}

	// Flux reads it as Git does.
	clone := exec.CommandContext(ctx, "git", "-c", "http.sslVerify=false", "ls-remote", //nolint:gosec // a test's own
		server.URL+"/"+githosttest.Owner+"/"+githosttest.Name+".git", "refs/heads/"+githosttest.Main)
	clone.Env = append(os.Environ(), "NO_PROXY=*", "no_proxy=*")

	if out, err := clone.CombinedOutput(); err != nil || !strings.HasPrefix(string(out), branch.Commit) {
		t.Fatalf("git ls-remote: %v\n%s", err, out)
	}

	tree, err := hub.Tree(ctx, branch.Commit)
	must(err)

	if !slices.Equal(tree.Files(), []string{"a.yaml", "dir/b.yaml"}) || string(tree["dir/b.yaml"]) != "b: 1\n" {
		t.Fatalf("tree %v", tree)
	}

	if _, err := hub.Head(ctx, "x/one"); !errors.Is(err, githost.ErrNotFound) {
		t.Fatalf("a branch that is not there: %v", err)
	}

	// The second commit replaces the first: a branch is main and one commit.
	for _, content := range []string{"b: 2\n", "b: 3\n"} {
		must(hub.Commit(ctx, githost.Change{
			Branch: "x/one", Parent: branch.Commit, Message: "Change b", Files: map[string][]byte{"dir/b.yaml": []byte(content)},
		}))
	}

	if got, err := host.Read("x/one", "dir/b.yaml"); err != nil || got != "b: 3\n" {
		t.Fatalf("%q, %v", got, err)
	}

	if head, err := hub.Head(ctx, "x/one"); err != nil || head.Message != "Change b" {
		t.Fatalf("%+v, %v", head, err)
	}

	if hub.Commit(ctx, githost.Change{Branch: "x/two", Parent: branch.Commit, Files: map[string][]byte{".github/x": nil}}) == nil {
		t.Error("a workflow was written")
	}

	if hub.Commit(ctx, githost.Change{Branch: githosttest.Main, Parent: branch.Commit, Files: map[string][]byte{"a.yaml": nil}}) == nil {
		t.Error("the protected branch was written to")
	}

	pr, err := hub.Create(ctx, githost.Draft{Branch: "x/one", Into: githosttest.Main, Title: "One", Body: "why", Labels: []string{"kind"}})
	must(err)
	must(hub.Update(ctx, pr.Number, githost.Draft{Title: "One again", Labels: []string{"kind"}}))

	if open, err := hub.Open(ctx, "x/"); err != nil || len(open) != 1 || !slices.Equal(open[0].Labels, []string{"kind"}) {
		t.Fatalf("%+v, %v", open, err)
	}

	if open, err := hub.Open(ctx, "y/"); err != nil || len(open) != 0 {
		t.Fatalf("%+v, %v", open, err)
	}

	must(hub.Close(ctx, pr, "over"))

	closed, err := hub.Closed(ctx, "x/one")
	must(err)

	if len(closed) != 1 || closed[0].Open || closed[0].Merged || !slices.Contains(closed[0].Labels, "over") {
		t.Fatalf("%+v", closed)
	}

	if _, err := hub.Head(ctx, "x/one"); !errors.Is(err, githost.ErrNotFound) {
		t.Fatalf("the branch is still there: %v", err)
	}
}

// The credential goes to the API and nowhere else: GitHub redirects to another host for archives.
func TestTheTokenStaysWithTheAPI(t *testing.T) {
	var sent []string

	other := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		sent = append(sent, r.Header.Get("Authorization"))
	}))
	defer other.Close()

	host, err := githosttest.New(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}

	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.Redirect(w, r, other.URL+"/archive", http.StatusFound)

			return
		}

		host.ServeHTTP(w, r)
	}))
	defer api.Close()

	client := api.Client()
	hub := &githost.GitHub{
		API: api.URL + "/api", Repository: githost.Repository{Owner: githosttest.Owner, Name: githosttest.Name},
		AppID: githosttest.AppID, InstallationID: githosttest.InstallationID,
		Key: func() ([]byte, error) { return host.Key, nil }, Client: client,
	}

	if _, err := hub.Tree(context.Background(), "0000000"); err == nil {
		t.Fatal("nothing is no archive")
	}

	if len(sent) != 1 {
		t.Fatalf("the redirect was not followed: %v", sent)
	}

	for _, header := range sent {
		if header != "" {
			t.Errorf("another host was sent %q", header)
		}
	}
}
