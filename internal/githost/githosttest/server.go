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

// Package githosttest is a Git host for tests: a repository on disk, served as Git serves one and
// through the part of GitHub's API that package githost uses. It runs the git command, so what is
// committed through it is what Git makes of it.
package githosttest

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The repository, and the App that is installed on it.
const (
	Owner, Name           = "example", "infrastructure"
	AppID, InstallationID = 7, 42
	// Main is the branch Flux reads.
	Main = "main"
)

// Pull is a pull request, with its text.
type Pull struct {
	Number      int
	Branch      string
	Title, Body string
	Labels      []string
	State       string
	MergedAt    *time.Time
}

// Server is the host. It is an http.Handler: the API is under /api, and the
// repository, for Git to clone, at /<Owner>/<Name>.git.
type Server struct {
	// Key is the App's private key, as PEM.
	Key []byte
	// Now is the clock the App's assertions are held to.
	Now func() time.Time

	dir     string
	key     *rsa.PrivateKey
	backend http.Handler

	mu        sync.Mutex
	pulls     []*Pull
	protected bool
	ruled     bool
	readOnly  bool
	down      bool
	tokens    int
	writes    []string
}

// New makes a host with a repository of these files, in a directory.
func New(dir string, files map[string]string) (*Server, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}

	s := &Server{
		Key: pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}),
		Now: time.Now, dir: filepath.Join(dir, "git", Owner, Name+".git"), key: key, protected: true,
	}

	if err := os.MkdirAll(s.dir, 0o750); err != nil {
		return nil, err
	}

	if _, err := s.git(nil, "init", "--quiet", "--bare", "--initial-branch="+Main); err != nil {
		return nil, err
	}

	if _, err := s.git(nil, "config", "http.receivepack", "false"); err != nil {
		return nil, err
	}

	empty, err := s.git([]byte{}, "mktree")
	if err != nil {
		return nil, err
	}

	if err := s.commit(Main, "", empty, "Begin", files); err != nil {
		return nil, err
	}

	path, err := s.git(nil, "--exec-path")
	if err != nil {
		return nil, err
	}

	s.backend = &cgi.Handler{
		Path: filepath.Join(path, "git-http-backend"), Root: "/",
		Env: []string{"GIT_PROJECT_ROOT=" + filepath.Join(dir, "git"), "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=safe.directory", "GIT_CONFIG_VALUE_0=*"},
	}

	return s, nil
}

// git runs a command in the repository. Who commits is made up.
func (s *Server) git(input []byte, args ...string) (string, error) {
	return s.gitIn(input, nil, args...)
}

func (s *Server) gitIn(input []byte, env []string, args ...string) (string, error) {
	cmd := exec.Command("git", args...) //nolint:gosec,noctx // a test's own arguments
	cmd.Dir = s.dir
	cmd.Stdin = bytes.NewReader(input)
	cmd.Env = append(os.Environ(), append(env,
		"GIT_AUTHOR_NAME=someone", "GIT_AUTHOR_EMAIL=someone@example.com",
		"GIT_COMMITTER_NAME=someone", "GIT_COMMITTER_EMAIL=someone@example.com")...)

	var stderr bytes.Buffer

	cmd.Stderr = &stderr

	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("git %s: %w: %s", args[0], err, stderr.String())
	}

	return strings.TrimSuffix(string(out), "\n"), nil
}

// tree writes a tree: a base with some files changed. An empty content is an empty file.
func (s *Server) tree(base string, files map[string]string) (string, error) {
	index, err := os.CreateTemp("", "index-")
	if err != nil {
		return "", err
	}

	_ = index.Close()             //nolint:errcheck // only its name is wanted
	_ = os.Remove(index.Name())   //nolint:errcheck // git makes it
	defer os.Remove(index.Name()) //nolint:errcheck // a temporary file

	env := []string{"GIT_INDEX_FILE=" + index.Name()}

	if _, err := s.gitIn(nil, env, "read-tree", base); err != nil {
		return "", err
	}

	for name, content := range files {
		blob, err := s.git([]byte(content), "hash-object", "-w", "--stdin")
		if err != nil {
			return "", err
		}

		if _, err := s.gitIn(nil, env, "update-index", "--add", "--cacheinfo", "100644,"+blob+","+name); err != nil {
			return "", err
		}
	}

	return s.gitIn(nil, env, "write-tree")
}

func (s *Server) commit(branch, parent, base, message string, files map[string]string) error {
	tree, err := s.tree(base, files)
	if err != nil {
		return err
	}

	args := []string{"commit-tree", tree, "-m", message}
	if parent != "" {
		args = append(args, "-p", parent)
	}

	commit, err := s.git(nil, args...)
	if err != nil {
		return err
	}

	_, err = s.git(nil, "update-ref", "refs/heads/"+branch, commit)

	return err
}

// Push commits files to a branch, as a human would.
func (s *Server) Push(branch, message string, files map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	head, err := s.git(nil, "rev-parse", "--verify", "refs/heads/"+branch)
	if err != nil {
		return err
	}

	return s.commit(branch, head, head, message, files)
}

// Read is a file of a branch.
func (s *Server) Read(branch, name string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	content, err := s.git(nil, "cat-file", "blob", "refs/heads/"+branch+":"+name)

	return content + "\n", err
}

// Commit is the newest commit of a branch.
func (s *Server) Commit(branch string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.git(nil, "rev-parse", "--verify", "refs/heads/"+branch)
}

// Changed lists the files a branch changes, against main.
func (s *Server) Changed(branch string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	out, err := s.git(nil, "diff", "--name-only", Main+"..."+branch)

	return strings.Fields(out), err
}

// Messages is every commit message there is.
func (s *Server) Messages() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.git(nil, "log", "--all", "--format=%B")
}

// Pulls are the pull requests, oldest first.
func (s *Server) Pulls() []Pull {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Pull, 0, len(s.pulls))
	for _, p := range s.pulls {
		one := *p
		one.Labels = slices.Clone(p.Labels)
		out = append(out, one)
	}

	return out
}

// OpenPulls are those that are open.
func (s *Server) OpenPulls() []Pull {
	return slices.DeleteFunc(s.Pulls(), func(p Pull) bool { return p.State != stateOpen })
}

// Writes are the calls that changed something, and forgets them.
func (s *Server) Writes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := s.writes
	s.writes = nil

	return out
}

// Merge merges a pull request as a human would, and deletes its branch.
func (s *Server) Merge(number int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.pull(number)
	if p == nil || p.State != stateOpen {
		return fmt.Errorf("there is no open pull request %d", number)
	}

	tree, err := s.git(nil, "merge-tree", "--write-tree", Main, p.Branch)
	if err != nil {
		return err
	}

	commit, err := s.git(nil, "commit-tree", tree, "-p", Main, "-p", p.Branch, "-m", "Merge: "+p.Title)
	if err != nil {
		return err
	}

	if _, err := s.git(nil, "update-ref", "refs/heads/"+Main, commit); err != nil {
		return err
	}

	now := time.Now()
	p.State, p.MergedAt = "closed", &now

	_, err = s.git(nil, "update-ref", "-d", "refs/heads/"+p.Branch)

	return err
}

// CloseUnmerged says no to a pull request.
func (s *Server) CloseUnmerged(number int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if p := s.pull(number); p != nil {
		p.State = "closed"
	}
}

// Rule protects main by a ruleset, and not the older way.
func (s *Server) Rule() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.protected, s.ruled = false, true
}

// Set changes how the host behaves: whether main is protected, whether the App may only read, and
// whether it answers at all.
func (s *Server) Set(protected, readOnly, down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.protected, s.readOnly, s.down = protected, readOnly, down
	s.tokens++
}

func (s *Server) pull(number int) *Pull {
	for _, p := range s.pulls {
		if p.Number == number {
			return p
		}
	}

	return nil
}

const (
	stateOpen = "open"
	keySHA    = "sha"
)

// said is an answer that is only a message.
func said(message string) map[string]any { return map[string]any{"message": message} }

var errNoSuch = errors.New("not found")

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/api/") {
		s.backend.ServeHTTP(w, r)

		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	path := strings.TrimPrefix(r.URL.Path, "/api")
	repo := "/repos/" + Owner + "/" + Name

	switch {
	case s.down:
		reply(w, http.StatusBadGateway, said("down"))

		return
	case strings.HasPrefix(path, "/archive/"):
		s.archive(w, strings.TrimPrefix(path, "/archive/"))

		return
	case path == fmt.Sprintf("/app/installations/%d/access_tokens", InstallationID) && r.Method == http.MethodPost:
		s.accessToken(w, r)

		return
	case r.Header.Get("Authorization") != "Bearer "+s.token():
		reply(w, http.StatusUnauthorized, said("Bad credentials"))

		return
	case !strings.HasPrefix(path, repo+"/"):
		reply(w, http.StatusNotFound, said("Not Found"))

		return
	}

	if r.Method != http.MethodGet {
		if s.readOnly {
			reply(w, http.StatusForbidden, said("Resource not accessible by integration"))

			return
		}

		s.writes = append(s.writes, r.Method+" "+strings.TrimPrefix(path, repo))
	}

	answer, status, err := s.api(r, strings.TrimPrefix(path, repo+"/"))

	switch {
	case errors.Is(err, errNoSuch):
		reply(w, http.StatusNotFound, said(err.Error()))
	case err != nil:
		reply(w, http.StatusUnprocessableEntity, said(err.Error()))
	case status == http.StatusFound:
		w.Header().Set("Location", answer.(string)) //nolint:forcetypeassert // set below
		w.WriteHeader(status)
	default:
		reply(w, status, answer)
	}
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if body != nil {
		_ = json.NewEncoder(w).Encode(body) //nolint:errcheck // to a test
	}
}

func (s *Server) token() string { return "token-" + strconv.Itoa(s.tokens) }

// accessToken checks the App's assertion as GitHub does, and gives a token.
func (s *Server) accessToken(w http.ResponseWriter, r *http.Request) {
	refuse := func(why string) { reply(w, http.StatusUnauthorized, said(why)) }

	parts := strings.Split(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), ".")
	if len(parts) != 3 {
		refuse("no assertion")

		return
	}

	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))

	if err != nil || rsa.VerifyPKCS1v15(&s.key.PublicKey, crypto.SHA256, digest[:], signature) != nil {
		refuse("the assertion is not signed by the App")

		return
	}

	var claims struct {
		Iat, Exp int64
		Iss      string
	}

	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || json.Unmarshal(raw, &claims) != nil || claims.Iss != strconv.Itoa(AppID) || claims.Exp-claims.Iat > 600 ||
		claims.Iat > s.Now().Unix() || claims.Exp < s.Now().Unix() {
		refuse("the assertion says something else")

		return
	}

	var asked struct {
		Repositories []string          `json:"repositories"`
		Permissions  map[string]string `json:"permissions"`
	}

	if err := json.NewDecoder(r.Body).Decode(&asked); err != nil || !slices.Equal(asked.Repositories, []string{Name}) {
		refuse("the token is not for the one repository")

		return
	}

	if s.readOnly {
		for name := range asked.Permissions {
			asked.Permissions[name] = "read"
		}
	}

	reply(w, http.StatusCreated, map[string]any{
		"token": s.token(), "expires_at": s.Now().Add(time.Hour).UTC(), "permissions": asked.Permissions,
	})
}

func (s *Server) archive(w http.ResponseWriter, commit string) {
	raw, err := exec.Command("git", "-C", s.dir, "archive", "--format=tar.gz", //nolint:gosec,noctx // a test's own arguments
		"--prefix="+Owner+"-"+Name+"/", commit).Output()
	if err != nil {
		reply(w, http.StatusNotFound, nil)

		return
	}

	_, _ = w.Write(raw) //nolint:errcheck // to a test
}

// api answers a call under the repository.
func (s *Server) api(r *http.Request, path string) (any, int, error) {
	var body map[string]any

	if r.Method == http.MethodPost || r.Method == http.MethodPatch {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			return nil, 0, err
		}
	}

	text := func(key string) string {
		value, _ := body[key].(string) //nolint:errcheck // "" then

		return value
	}

	resolve := func(ref string) (string, error) {
		commit, err := s.git(nil, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
		if err != nil {
			return "", errNoSuch
		}

		return commit, nil
	}

	call := r.Method + " " + path

	switch {
	case strings.HasPrefix(call, "GET branches/"):
		commit, err := resolve("refs/heads/" + strings.TrimPrefix(path, "branches/"))

		return map[string]any{"commit": map[string]any{keySHA: commit}, "protected": s.protected}, http.StatusOK, err
	case call == "GET rules/branches/"+Main:
		rules := []any{map[string]any{"type": "deletion"}}
		if s.ruled {
			rules = append(rules, map[string]any{"type": "pull_request"})
		}

		return rules, http.StatusOK, nil
	case strings.HasPrefix(call, "GET tarball/"):
		return "/api/archive/" + strings.TrimPrefix(path, "tarball/"), http.StatusFound, nil
	case strings.HasPrefix(call, "GET git/ref/heads/"):
		commit, err := resolve("refs/heads/" + strings.TrimPrefix(path, "git/ref/heads/"))

		return map[string]any{"object": map[string]any{keySHA: commit}}, http.StatusOK, err
	case strings.HasPrefix(call, "GET git/commits/"):
		commit, err := resolve(strings.TrimPrefix(path, "git/commits/"))
		if err != nil {
			return nil, 0, err
		}

		return s.commitAnswer(commit)
	case call == "POST git/trees":
		files := map[string]string{}

		entries, _ := body["tree"].([]any) //nolint:errcheck // none then
		for _, e := range entries {
			entry, _ := e.(map[string]any)             //nolint:errcheck // none then
			name, _ := entry["path"].(string)          //nolint:errcheck // "" then
			files[name], _ = entry["content"].(string) //nolint:errcheck // "" then
		}

		tree, err := s.tree(text("base_tree"), files)

		// A tree's own "tree" is the list of what is in it, where a commit's is an object.
		return map[string]any{keySHA: tree, "tree": entries}, http.StatusCreated, err
	case call == "POST git/commits":
		if body["author"] != nil || body["committer"] != nil {
			return nil, 0, errors.New("GitHub signs no commit that names its author")
		}

		args := []string{"commit-tree", text("tree"), "-m", text("message")}

		parents, _ := body["parents"].([]any) //nolint:errcheck // none then
		for _, p := range parents {
			args = append(args, "-p", fmt.Sprint(p))
		}

		commit, err := s.git(nil, args...)
		if err != nil {
			return nil, 0, err
		}

		return s.commitAnswer(commit)
	case call == "POST git/refs", strings.HasPrefix(call, "PATCH git/refs/heads/"), strings.HasPrefix(call, "DELETE git/refs/heads/"):
		return s.ref(r.Method, strings.TrimPrefix(strings.TrimPrefix(path+text("ref"), "git/refs"), "/"), text(keySHA))
	case strings.HasPrefix(call, "GET pulls"):
		return s.list(r), http.StatusOK, nil
	case call == "POST pulls":
		return s.open(text("head"), text("base"), text("title"), text("body"))
	}

	return s.change(call, body)
}

func (s *Server) commitAnswer(commit string) (any, int, error) {
	message, err := s.git(nil, "log", "-1", "--format=%B", commit)
	if err != nil {
		return nil, 0, err
	}

	tree, err := s.git(nil, "rev-parse", commit+"^{tree}")

	return map[string]any{keySHA: commit, "message": strings.TrimSpace(message), "tree": map[string]any{keySHA: tree}}, http.StatusOK, err
}

// ref makes, moves or deletes a branch: never the one that is protected.
func (s *Server) ref(method, name, sha string) (any, int, error) {
	name = "refs/" + strings.TrimPrefix(name, "refs/")
	if name == "refs/heads/"+Main && s.protected {
		return nil, 0, errors.New("the branch is protected")
	}

	_, err := s.git(nil, "rev-parse", "--verify", "--quiet", name)
	exists := err == nil

	switch {
	case method == http.MethodPost && exists:
		return nil, 0, errors.New("reference already exists")
	case method != http.MethodPost && !exists:
		return nil, 0, errNoSuch
	case method == http.MethodDelete:
		_, err = s.git(nil, "update-ref", "-d", name)

		return nil, http.StatusNoContent, err
	}

	_, err = s.git(nil, "update-ref", name, sha)

	return map[string]any{"ref": name}, http.StatusOK, err
}

func (s *Server) list(r *http.Request) []any {
	out := []any{}
	state, head := r.URL.Query().Get("state"), r.URL.Query().Get("head")

	for _, p := range s.pulls {
		if (state == "all" || p.State == state) && (head == "" || head == Owner+":"+p.Branch) {
			out = append(out, answer(r, p))
		}
	}

	if r.URL.Query().Get("page") != "1" {
		return []any{}
	}

	return out
}

func answer(r *http.Request, p *Pull) any {
	labels := make([]any, 0, len(p.Labels))
	for _, l := range p.Labels {
		labels = append(labels, map[string]any{"name": l})
	}

	return map[string]any{
		"number": p.Number, "state": p.State, "merged_at": p.MergedAt, "labels": labels,
		"html_url": fmt.Sprintf("https://%s/%s/%s/pull/%d", r.Host, Owner, Name, p.Number),
		"head":     map[string]any{"ref": p.Branch, "repo": map[string]any{"full_name": Owner + "/" + Name}},
	}
}

func (s *Server) open(head, base, title, body string) (any, int, error) {
	if base != Main || slices.ContainsFunc(s.pulls, func(p *Pull) bool { return p.State == stateOpen && p.Branch == head }) {
		return nil, 0, errors.New("validation failed")
	}

	if _, err := s.git(nil, "rev-parse", "--verify", "--quiet", "refs/heads/"+head); err != nil {
		return nil, 0, errors.New("validation failed: head")
	}

	p := &Pull{Number: len(s.pulls) + 1, Branch: head, Title: title, Body: body, State: stateOpen}
	s.pulls = append(s.pulls, p)

	return answer(&http.Request{Host: "git.example.com"}, p), http.StatusCreated, nil
}

// change changes a pull request or its labels.
func (s *Server) change(call string, body map[string]any) (any, int, error) {
	var number int

	if _, err := fmt.Sscanf(call, "PATCH pulls/%d", &number); err == nil {
		p := s.pull(number)
		if p == nil {
			return nil, 0, errNoSuch
		}

		for key, value := range body {
			text, _ := value.(string) //nolint:errcheck // "" then

			switch key {
			case "title":
				p.Title = text
			case "body":
				p.Body = text
			case "state":
				p.State = text
			}
		}

		return map[string]any{}, http.StatusOK, nil
	}

	if _, err := fmt.Sscanf(call, "POST issues/%d/labels", &number); err == nil {
		p := s.pull(number)
		if p == nil {
			return nil, 0, errNoSuch
		}

		labels, _ := body["labels"].([]any) //nolint:errcheck // none then
		for _, l := range labels {
			if name := fmt.Sprint(l); !slices.Contains(p.Labels, name) {
				p.Labels = append(p.Labels, name)
			}
		}

		return []any{}, http.StatusOK, nil
	}

	return nil, 0, errNoSuch
}
