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

package githost

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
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
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jarensaa/talos-operator/internal/manifests"
)

// GitHub is a repository on GitHub, as a GitHub App that is installed on it. Commits are made
// through the API and name no author, which is what GitHub signs as the App's.
type GitHub struct {
	// API is the base URL of the REST API.
	API                   string
	Repository            Repository
	AppID, InstallationID int64
	// Key returns the App's private key, as PEM. It is read whenever a token is made, so that a
	// key that was replaced is picked up.
	Key func() ([]byte, error)
	// Client is the HTTP client; nil means one with a timeout.
	Client *http.Client
	// Now is the clock; nil means time.Now.
	Now func() time.Time

	mu      sync.Mutex
	token   string
	expires time.Time
	granted map[string]string
}

var _ Host = (*GitHub)(nil)

const (
	requestTimeout = 60 * time.Second
	maxAnswer      = 16 << 20
	maxArchive     = 256 << 20
	perPage        = 100
	keyState       = "state"
	maxPages       = 10
)

// needs is what a token is asked for: this and nothing else the App may have been given.
var needs = map[string]string{"contents": "write", "pull_requests": "write"}

func (g *GitHub) client() *http.Client {
	out := http.Client{Timeout: requestTimeout}
	if g.Client != nil {
		out = *g.Client
	}

	// GitHub redirects to where its archives are, with what that takes in the URL.
	out.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if req.URL.Scheme != "https" || len(via) > 3 {
			return http.ErrUseLastResponse
		}

		if req.URL.Host != via[0].URL.Host {
			req.Header.Del("Authorization")
		}

		return nil
	}

	return &out
}

func (g *GitHub) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}

	return time.Now()
}

func (g *GitHub) repo() string { return "/repos/" + g.Repository.Owner + "/" + g.Repository.Name }

// assertion signs who the App is, for a few minutes.
func (g *GitHub) assertion() (string, error) {
	raw, err := g.Key()
	if err != nil {
		return "", fmt.Errorf("the App's private key could not be read: %w", err)
	}

	block, _ := pem.Decode(raw)
	if block == nil {
		return "", errors.New("the App's private key is no PEM")
	}

	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return "", errors.New("the App's private key is no RSA key")
		}

		var ok bool
		if key, ok = parsed.(*rsa.PrivateKey); !ok {
			return "", errors.New("the App's private key is no RSA key")
		}
	}

	now := g.now()

	claims, err := json.Marshal(map[string]any{
		// A clock that is a little ahead of GitHub's is no reason to be refused.
		"iat": now.Add(-time.Minute).Unix(), "exp": now.Add(8 * time.Minute).Unix(), "iss": strconv.FormatInt(g.AppID, 10),
	})
	if err != nil {
		return "", err
	}

	encode := base64.RawURLEncoding.EncodeToString
	unsigned := encode([]byte(`{"alg":"RS256","typ":"JWT"}`)) + "." + encode(claims)
	digest := sha256.Sum256([]byte(unsigned))

	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", errors.New("signing with the App's private key failed")
	}

	return unsigned + "." + encode(signature), nil
}

// authorize returns a token for the one repository, a new one when the last is about to end.
func (g *GitHub) authorize(ctx context.Context) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.token != "" && g.now().Add(5*time.Minute).Before(g.expires) {
		return g.token, nil
	}

	assertion, err := g.assertion()
	if err != nil {
		return "", err
	}

	var answer struct {
		Token       string            `json:"token"`
		ExpiresAt   time.Time         `json:"expires_at"`
		Permissions map[string]string `json:"permissions"`
	}

	if err := g.send(ctx, assertion, http.MethodPost, fmt.Sprintf("/app/installations/%d/access_tokens", g.InstallationID),
		map[string]any{"repositories": []string{g.Repository.Name}, "permissions": needs}, &answer); err != nil {
		return "", fmt.Errorf("GitHub gave the App no token for the repository: %w", err)
	}

	g.token, g.expires, g.granted = answer.Token, answer.ExpiresAt, answer.Permissions

	return g.token, nil
}

// failure is an answer that is not what was asked for.
type failure struct {
	status  int
	message string
}

func (f *failure) Error() string { return fmt.Sprintf("GitHub answered %d (%s)", f.status, f.message) }

// Unavailable reports whether an error is that the host did not answer, or not now, which another
// try may change by itself.
func Unavailable(err error) bool {
	var (
		answered *failure
		lost     *url.Error
	)

	if errors.As(err, &answered) {
		return answered.status >= http.StatusInternalServerError || answered.status == http.StatusTooManyRequests
	}

	return errors.As(err, &lost)
}

func (f *failure) Is(target error) bool {
	return target == ErrNotFound && f.status == http.StatusNotFound
}

func (g *GitHub) request(ctx context.Context, bearer, method, at string, body any) (*http.Response, error) {
	var content io.Reader

	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}

		content = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(g.API, "/")+at, content)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("User-Agent", "talos-operator")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")

	return g.client().Do(req)
}

// send makes a request and reads the answer into a value.
func (g *GitHub) send(ctx context.Context, bearer, method, at string, body, into any) error {
	resp, err := g.request(ctx, bearer, method, at, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close() //nolint:errcheck // it was read

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return err
	}

	if resp.StatusCode >= http.StatusMultipleChoices {
		var said struct {
			Message string `json:"message"`
		}

		_ = json.Unmarshal(raw, &said) //nolint:errcheck // the status says enough

		return &failure{resp.StatusCode, said.Message}
	}

	if into == nil || len(raw) == 0 {
		return nil
	}

	return json.Unmarshal(raw, into)
}

func (g *GitHub) call(ctx context.Context, method, at string, body, into any) error {
	token, err := g.authorize(ctx)
	if err != nil {
		return err
	}

	return g.send(ctx, token, method, at, body, into)
}

// Access implements Host.
func (g *GitHub) Access(ctx context.Context) error {
	if _, err := g.authorize(ctx); err != nil {
		return err
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	for name, want := range needs {
		if g.granted[name] != want {
			return fmt.Errorf("the App may not %s %s of the repository", want, strings.ReplaceAll(name, "_", " "))
		}
	}

	return nil
}

// escape puts a branch into a path. Its slashes stay.
func escape(branch string) string {
	parts := strings.Split(branch, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}

	return strings.Join(parts, "/")
}

// Branch implements Host.
func (g *GitHub) Branch(ctx context.Context, name string) (Branch, error) {
	var answer struct {
		Protected bool `json:"protected"`
		Commit    struct {
			SHA string `json:"sha"`
		} `json:"commit"`
	}

	if err := g.call(ctx, http.MethodGet, g.repo()+"/branches/"+escape(name), nil, &answer); err != nil {
		return Branch{}, err
	}

	out := Branch{Commit: answer.Commit.SHA, Protected: answer.Protected}
	if out.Protected {
		return out, nil
	}

	// A ruleset protects a branch as well, and is asked for on its own.
	var rules []struct {
		Type string `json:"type"`
	}

	err := g.call(ctx, http.MethodGet, g.repo()+"/rules/branches/"+escape(name), nil, &rules)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Branch{}, err
	}

	for _, rule := range rules {
		out.Protected = out.Protected || rule.Type == "pull_request"
	}

	return out, nil
}

// Tree implements Host. The archive of a commit is one request, whatever the repository holds.
func (g *GitHub) Tree(ctx context.Context, commit string) (manifests.Tree, error) {
	token, err := g.authorize(ctx)
	if err != nil {
		return nil, err
	}

	resp, err := g.request(ctx, token, http.MethodGet, g.repo()+"/tarball/"+url.PathEscape(commit), nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close() //nolint:errcheck // it was read

	if resp.StatusCode != http.StatusOK {
		return nil, &failure{resp.StatusCode, "the archive of the repository"}
	}

	return untar(resp.Body)
}

// untar reads the files of an archive, which has one directory at its top. Links and what no
// build reads are left out.
func untar(archive io.Reader) (manifests.Tree, error) {
	unzipped, err := gzip.NewReader(archive)
	if err != nil {
		return nil, fmt.Errorf("the archive of the repository: %w", err)
	}

	out, size := manifests.Tree{}, int64(0)
	reader := tar.NewReader(io.LimitReader(unzipped, maxArchive))

	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}

		if err != nil {
			return nil, fmt.Errorf("the archive of the repository: %w", err)
		}

		_, name, ok := strings.Cut(header.Name, "/")
		if header.Typeflag != tar.TypeReg || !ok || name == "" || header.Size > manifests.MaxFile {
			continue
		}

		if path.Clean(name) != name || strings.HasPrefix(name, "../") {
			return nil, errors.New("the archive of the repository has a file outside it")
		}

		if size += header.Size; size > manifests.MaxTree || len(out) >= manifests.MaxFiles {
			return nil, errors.New("the repository holds more than one of manifests does")
		}

		content, err := io.ReadAll(reader)
		if err != nil {
			return nil, fmt.Errorf("the archive of the repository: %w", err)
		}

		out[name] = content
	}
}

type commitAnswer struct {
	SHA     string `json:"sha"`
	Message string `json:"message"`
	Tree    struct {
		SHA string `json:"sha"`
	} `json:"tree"`
}

// Head implements Host.
func (g *GitHub) Head(ctx context.Context, branch string) (Head, error) {
	var ref struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}

	if err := g.call(ctx, http.MethodGet, g.repo()+"/git/ref/heads/"+escape(branch), nil, &ref); err != nil {
		return Head{}, err
	}

	var commit commitAnswer

	err := g.call(ctx, http.MethodGet, g.repo()+"/git/commits/"+ref.Object.SHA, nil, &commit)

	return Head{Commit: commit.SHA, Message: commit.Message}, err
}

// Commit implements Host.
func (g *GitHub) Commit(ctx context.Context, change Change) error {
	var parent commitAnswer
	if err := g.call(ctx, http.MethodGet, g.repo()+"/git/commits/"+change.Parent, nil, &parent); err != nil {
		return err
	}

	type entry struct {
		Path    string `json:"path"`
		Mode    string `json:"mode"`
		Type    string `json:"type"`
		Content string `json:"content"`
	}

	entries := make([]entry, 0, len(change.Files))

	for name, content := range change.Files {
		if err := Own(name); err != nil {
			return err
		}

		entries = append(entries, entry{Path: name, Mode: "100644", Type: "blob", Content: string(content)})
	}

	slices.SortFunc(entries, func(a, b entry) int { return strings.Compare(a.Path, b.Path) })

	// Not a commitAnswer: a tree's "tree" is a list.
	var tree struct {
		SHA string `json:"sha"`
	}

	var commit commitAnswer

	if err := g.call(ctx, http.MethodPost, g.repo()+"/git/trees",
		map[string]any{"base_tree": parent.Tree.SHA, "tree": entries}, &tree); err != nil {
		return err
	}

	if err := g.call(ctx, http.MethodPost, g.repo()+"/git/commits",
		map[string]any{"message": change.Message, "tree": tree.SHA, "parents": []string{change.Parent}}, &commit); err != nil {
		return err
	}

	_, err := g.Head(ctx, change.Branch)
	if errors.Is(err, ErrNotFound) {
		return g.call(ctx, http.MethodPost, g.repo()+"/git/refs",
			map[string]any{"ref": "refs/heads/" + change.Branch, "sha": commit.SHA}, nil)
	}

	if err != nil {
		return err
	}

	return g.call(ctx, http.MethodPatch, g.repo()+"/git/refs/heads/"+escape(change.Branch),
		map[string]any{"sha": commit.SHA, "force": true}, nil)
}

type pullAnswer struct {
	Number   int        `json:"number"`
	HTMLURL  string     `json:"html_url"`
	State    string     `json:"state"`
	MergedAt *time.Time `json:"merged_at"`
	Labels   []struct {
		Name string `json:"name"`
	} `json:"labels"`
	Head struct {
		Ref  string `json:"ref"`
		Repo *struct {
			FullName string `json:"full_name"`
		} `json:"repo"`
	} `json:"head"`
}

func (p pullAnswer) pull() PullRequest {
	out := PullRequest{Number: p.Number, Branch: p.Head.Ref, URL: p.HTMLURL, Open: p.State == "open", Merged: p.MergedAt != nil}
	for _, l := range p.Labels {
		out.Labels = append(out.Labels, l.Name)
	}

	return out
}

// pulls lists pull requests from branches of this repository. One from a fork is somebody
// else's, whatever its branch is called; one without a repository is from a fork that is gone.
func (g *GitHub) pulls(ctx context.Context, query url.Values, keep func(branch string) bool) ([]PullRequest, error) {
	var out []PullRequest

	query.Set("per_page", strconv.Itoa(perPage))

	for page := 1; page <= maxPages; page++ {
		query.Set("page", strconv.Itoa(page))

		var answer []pullAnswer
		if err := g.call(ctx, http.MethodGet, g.repo()+"/pulls?"+query.Encode(), nil, &answer); err != nil {
			return nil, err
		}

		for _, p := range answer {
			own := p.Head.Repo != nil && strings.EqualFold(p.Head.Repo.FullName, g.Repository.Owner+"/"+g.Repository.Name)
			if own && keep(p.Head.Ref) {
				out = append(out, p.pull())
			}
		}

		if len(answer) < perPage {
			return out, nil
		}
	}

	return nil, fmt.Errorf("the repository has more than %d pull requests open", maxPages*perPage)
}

// Open implements Host.
func (g *GitHub) Open(ctx context.Context, prefix string) ([]PullRequest, error) {
	return g.pulls(ctx, url.Values{keyState: {"open"}}, func(branch string) bool { return strings.HasPrefix(branch, prefix) })
}

// Closed implements Host.
func (g *GitHub) Closed(ctx context.Context, branch string) ([]PullRequest, error) {
	return g.pulls(ctx, url.Values{keyState: {"closed"}, "head": {g.Repository.Owner + ":" + branch}},
		func(name string) bool { return name == branch })
}

// Create implements Host.
func (g *GitHub) Create(ctx context.Context, draft Draft) (PullRequest, error) {
	var answer pullAnswer
	if err := g.call(ctx, http.MethodPost, g.repo()+"/pulls",
		map[string]any{"title": draft.Title, "body": draft.Body, "head": draft.Branch, "base": draft.Into}, &answer); err != nil {
		return PullRequest{}, err
	}

	return answer.pull(), g.label(ctx, answer.Number, draft.Labels)
}

func (g *GitHub) label(ctx context.Context, number int, labels []string) error {
	if len(labels) == 0 {
		return nil
	}

	return g.call(ctx, http.MethodPost, fmt.Sprintf("%s/issues/%d/labels", g.repo(), number), map[string]any{"labels": labels}, nil)
}

// Update implements Host.
func (g *GitHub) Update(ctx context.Context, number int, draft Draft) error {
	if err := g.call(ctx, http.MethodPatch, fmt.Sprintf("%s/pulls/%d", g.repo(), number),
		map[string]any{"title": draft.Title, "body": draft.Body}, nil); err != nil {
		return err
	}

	return g.label(ctx, number, draft.Labels)
}

// Close implements Host. The label comes first: a pull request that is closed without it is one
// that somebody said no to.
func (g *GitHub) Close(ctx context.Context, pr PullRequest, label string) error {
	if err := g.label(ctx, pr.Number, []string{label}); err != nil {
		return err
	}

	if err := g.call(ctx, http.MethodPatch, fmt.Sprintf("%s/pulls/%d", g.repo(), pr.Number),
		map[string]any{keyState: "closed"}, nil); err != nil {
		return err
	}

	err := g.call(ctx, http.MethodDelete, g.repo()+"/git/refs/heads/"+escape(pr.Branch), nil, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}

	return err
}
