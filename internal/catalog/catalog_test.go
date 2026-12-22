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

package catalog

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jarensaa/talos-operator/internal/talos/talostest"
)

const (
	schematic = "376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba"
	// extended is a schematic that names an extension Talos v1.14.2 has and v1.14.0 does not.
	extended = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	missing  = "0000000000000000000000000000000000000000000000000000000000000000"
	// private is a repository the registry hands no anonymous token for.
	private = "/v2/private/kubelet/manifests/v1.37.1"
	// extendedSchematic is what Image Factory answers for extended.
	extendedSchematic = "customization:\n  systemExtensions:\n    officialExtensions:\n      - siderolabs/intel-hd-audio\n"
)

// upstream is Image Factory and the Kubernetes release site in one server, answering as the
// real ones do: 200 for what exists, 404 for what does not.
type upstream struct {
	mu     sync.Mutex
	asked  []string
	status int
	// signer is what Image Factory answers when asked for its Secure Boot signing certificate;
	// empty means it has none.
	signer string
}

// answer changes what the server says from now on.
func (u *upstream) answer(status int, signer string) {
	u.mu.Lock()
	defer u.mu.Unlock()

	u.status, u.signer = status, signer
}

func (u *upstream) serve(t *testing.T) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Whoever is asked can tell who is asking.
		if r.Header.Get("User-Agent") != UserAgent {
			w.WriteHeader(http.StatusForbidden)

			return
		}

		u.mu.Lock()
		u.asked = append(u.asked, r.Method+" "+r.URL.Path)
		status, signer := u.status, u.signer
		u.mu.Unlock()

		if status != 0 {
			w.WriteHeader(status)

			return
		}

		answers := map[string]string{
			"/versions":                                               `["v1.13.0","v1.13.9","v1.14.0","v1.14.2","v1.15.0-beta.1","v1.15.0-rc.0"]`,
			"/schematics/" + schematic:                                "customization: {}\n",
			"/schematics/" + extended:                                 extendedSchematic,
			"/version/v1.14.2/extensions/official":                    `[{"name":"siderolabs/amazon-ena"},{"name":"siderolabs/intel-hd-audio"}]`,
			"/version/v1.14.0/extensions/official":                    `[{"name":"siderolabs/amazon-ena"}]`,
			"/v2/metal-installer/" + schematic + "/manifests/v1.14.2": "",
			"/v2/metal-installer/" + schematic + "/manifests/v1.14.0": "",
			"/v2/metal-installer/" + extended + "/manifests/v1.14.2":  "",
			// The installer whose boot image is signed is an image of its own.
			"/v2/metal-installer-secureboot/" + schematic + "/manifests/v1.14.2": "",
			"/v2/siderolabs/kubelet/manifests/v1.37.1":                           "",
			"/v2/library/busybox/manifests/latest":                               "",
			"/v2/kube-apiserver/manifests/sha256:0123":                           "",
			"/token":                   `{"token":"anonymous"}`,
			"/release/stable-1.36.txt": "v1.36.5\n",
			"/release/stable-1.35.txt": "v1.37.0",
		}

		// A registry that hands out anonymous tokens: the kubelet's repository wants one.
		if strings.HasPrefix(r.URL.Path, "/v2/siderolabs/") && r.Header.Get("Authorization") != "Bearer anonymous" {
			w.Header().Set("WWW-Authenticate",
				`Bearer realm="http://`+r.Host+`/token",service="registry.example.com",scope="repository:siderolabs/kubelet:pull"`)
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		// And one that wants credentials nobody has.
		if r.URL.Path == private {
			w.Header().Set("WWW-Authenticate", `Basic realm="registry"`)
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		query := r.URL.Query()
		if r.URL.Path == "/token" && (query.Get("service") != "registry.example.com" || !strings.Contains(query.Get("scope"), "kubelet")) {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		if signer != "" {
			answers["/secureboot/signing-cert.pem"] = signer
		}

		body, ok := answers[r.URL.Path]
		if !ok {
			http.NotFound(w, r)

			return
		}

		if strings.HasPrefix(r.URL.Path, "/v2/") && (r.Method != http.MethodHead || !strings.Contains(r.Header.Get("Accept"), "image.index")) {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		_, _ = w.Write([]byte(body)) //nolint:errcheck // a test server
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}

func TestHTTP(t *testing.T) {
	u := &upstream{}
	base := u.serve(t)
	h := &HTTP{KubernetesReleases: base}
	ctx := context.Background()

	versions, err := h.TalosVersions(ctx, base, false)
	if err != nil || !slices.Equal(versions, []string{"v1.13.0", "v1.13.9", "v1.14.0", "v1.14.2"}) {
		t.Fatalf("releases only, no pre-release and no alias: got %v, %v", versions, err)
	}

	versions, err = h.TalosVersions(ctx, base, true)
	if err != nil || !slices.Equal(versions, []string{"v1.13.0", "v1.13.9", "v1.14.0", "v1.14.2", "v1.15.0-rc.0"}) {
		t.Fatalf("release candidates too, for who asks for them, and no alpha: got %v, %v", versions, err)
	}

	if err := h.Installer(ctx, base, "metal", schematic, "v1.14.2", false); err != nil {
		t.Fatal(err)
	}

	// What does not exist is a definite no, and says which part is missing: the release, the
	// schematic, or an extension the schematic names that this release does not have.
	for _, tt := range []struct {
		schematic, version, want string
	}{
		{schematic, "v1.14.99", "Image Factory has no Talos v1.14.99"},
		{missing, "v1.14.2", "no schematic " + missing},
		{extended, "v1.14.0", "names the extension siderolabs/intel-hd-audio, which Talos v1.14.0 does not have"},
	} {
		err := h.Installer(ctx, base, "metal", tt.schematic, tt.version, false)
		if !errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s %s: got %v, want %q", tt.schematic[:8], tt.version, err, tt.want)
		}
	}

	if err := h.Installer(ctx, base, "metal", extended, "v1.14.2", false); err != nil {
		t.Fatalf("an extension the release has is no problem: %v", err)
	}

	if latest, err := h.KubernetesLatest(ctx, "1.36"); err != nil || latest != "1.36.5" {
		t.Fatalf("got %q, %v", latest, err)
	}

	if _, err := h.KubernetesLatest(ctx, "1.99"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}

	// An answer that is not a release of the minor asked about is no answer.
	if _, err := h.KubernetesLatest(ctx, "1.35"); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}

	// Images, as a node finds them: with the anonymous token a public registry hands out.
	registry := strings.TrimPrefix(base, "http://")

	for _, image := range []string{registry + "/siderolabs/kubelet:v1.37.1", registry + "/kube-apiserver@sha256:0123"} {
		if err := h.image(ctx, "http", image, requestTimeout); err != nil {
			t.Errorf("%s: %v", image, err)
		}
	}

	if err := h.image(ctx, "http", registry+"/siderolabs/kubelet:v1.37.99", requestTimeout); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}

	// A registry that wants credentials says nothing about what it holds.
	err = h.image(ctx, "http", registry+"/private/kubelet:v1.37.1", requestTimeout)
	if err == nil || errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), "wants credentials") {
		t.Fatalf("got %v", err)
	}

	// Nothing but questions was sent.
	for _, asked := range u.asked {
		if !strings.HasPrefix(asked, "GET ") && !strings.HasPrefix(asked, "HEAD ") {
			t.Fatalf("sent %s", asked)
		}
	}
}

// Who signs the boot images of an Image Factory, and the installer that carries a signed one.
func TestHTTPAsksWhoSignsBootImages(t *testing.T) {
	signer := talostest.SigningCertificate(t, "Image signing", nil).Certificate
	u := &upstream{signer: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: signer.Raw}))}
	base := u.serve(t)
	h := &HTTP{pause: noPause}
	ctx := context.Background()

	got, err := h.SecureBootSigner(ctx, base)
	if err != nil || !got.Equal(signer) {
		t.Fatalf("got %v, %v", got, err)
	}

	if err := h.Installer(ctx, base, "metal", schematic, "v1.14.2", true); err != nil {
		t.Fatal(err)
	}

	// That Image Factory builds the plain installer of a schematic says nothing about the signed one.
	if err := h.Installer(ctx, base, "metal", extended, "v1.14.2", true); !errors.Is(err, ErrNotFound) ||
		!strings.Contains(err.Error(), "metal-installer-secureboot/"+extended) {
		t.Fatalf("got %v", err)
	}

	u.mu.Lock()
	asked := slices.Clone(u.asked)
	u.mu.Unlock()

	if !slices.Contains(asked, "GET /secureboot/signing-cert.pem") ||
		!slices.Contains(asked, "HEAD /v2/metal-installer-secureboot/"+schematic+"/manifests/v1.14.2") {
		t.Fatalf("asked %v", asked)
	}

	// An answer that is no certificate is no answer, and neither yes nor no.
	for _, answer := range []string{"<html>moved</html>", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
		string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: signer.RawSubjectPublicKeyInfo}))} {
		u.answer(0, answer)

		if got, err := h.SecureBootSigner(ctx, base); err == nil || errors.Is(err, ErrNotFound) {
			t.Errorf("%q: got %v, %v", answer, got, err)
		}
	}

	// A factory that signs nothing says so; one that is unwell says nothing.
	u.answer(0, "")

	if _, err := h.SecureBootSigner(ctx, base); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}

	u.answer(http.StatusBadGateway, "")

	if _, err := h.SecureBootSigner(ctx, base); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}

	// The certificate decides whether a node is rebooted: it is not asked for over plain HTTP.
	if _, err := h.SecureBootSigner(ctx, "http://factory.example.com"); err == nil || !strings.Contains(err.Error(), "HTTPS") {
		t.Fatalf("got %v", err)
	}
}

// The certificate an Image Factory signs with is asked for once, however many upgrades ask.
func TestCachedKeepsTheSigner(t *testing.T) {
	signer := talostest.SigningCertificate(t, "Image signing", nil).Certificate
	fake := &Fake{Signer: signer}
	clock := time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC)
	c := &Cached{Source: fake, Now: func() time.Time { return clock }}
	ctx := context.Background()

	for range 3 {
		if got, err := c.SecureBootSigner(ctx, "https://factory.example.com"); err != nil || !got.Equal(signer) {
			t.Fatalf("got %v, %v", got, err)
		}

		clock = clock.Add(time.Hour)
	}

	if fake.Asked != 1 {
		t.Fatalf("asked %d times", fake.Asked)
	}

	// Another factory is another signer.
	if _, err := c.SecureBootSigner(ctx, "https://factory.example.org"); err != nil || fake.Asked != 2 {
		t.Fatalf("got %v after %d questions", err, fake.Asked)
	}
}

// A source that is there and unwell says nothing about what exists: not yes, and above all not no.
func TestHTTPTellsAnOutageFromAnAbsence(t *testing.T) {
	u := &upstream{status: http.StatusBadGateway}
	base := u.serve(t)
	h := &HTTP{KubernetesReleases: base, pause: noPause}
	ctx := context.Background()

	for name, err := range map[string]error{
		"installer": h.Installer(ctx, base, "metal", schematic, "v1.14.2", false),
		"image":     h.image(ctx, "http", strings.TrimPrefix(base, "http://")+"/siderolabs/kubelet:v1.37.1", requestTimeout),
	} {
		if err == nil || errors.Is(err, ErrNotFound) {
			t.Errorf("%s: got %v", name, err)
		}
	}

	if _, err := h.TalosVersions(ctx, base, false); err == nil {
		t.Error("versions: an error was expected")
	}

	if _, err := h.KubernetesLatest(ctx, "1.36"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("latest: got %v", err)
	}

	gone := "http://127.0.0.1:1"
	if err := (&HTTP{pause: noPause}).Installer(ctx, gone, "metal", schematic, "v1.14.2", false); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("unreachable: got %v", err)
	}
}

// noPause is the wait between two attempts of a test that does not look at it.
func noPause(context.Context, time.Duration) error { return nil }

// One connection that is not made, or one answer of a server that is unwell, is not what is
// known about upstream: the check a repository runs would fail on a moment's trouble somewhere
// else. A request is sent again, a few times and with a pause. An answer about what was asked
// for is final.
func TestHTTPAsksAgainWhenARequestFailsOnTheWay(t *testing.T) {
	unwell := func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) }
	broken := func(w http.ResponseWriter) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close() //nolint:errcheck // a test server
		}
	}
	status := func(code int) func(http.ResponseWriter) {
		return func(w http.ResponseWriter) { w.WriteHeader(code) }
	}

	for _, tc := range []struct {
		name string
		// fail answers the first failures requests; the ones after get the release.
		fail     func(http.ResponseWriter)
		failures int
		gaveUp   bool

		asked    int
		pauses   []time.Duration
		want     string
		notFound bool
	}{
		{name: "a server that is well", asked: 1, want: "1.37.1"},
		{name: "a server that is unwell once", fail: unwell, failures: 1, asked: 2, pauses: []time.Duration{retryWait}, want: "1.37.1"},
		{
			name: "a server that is unwell twice", fail: unwell, failures: 2,
			asked: 3, pauses: []time.Duration{retryWait, 2 * retryWait}, want: "1.37.1",
		},
		{name: "a server that stays unwell", fail: unwell, failures: 9, asked: attempts, pauses: []time.Duration{retryWait, 2 * retryWait}},
		{name: "a connection that breaks", fail: broken, failures: 1, asked: 2, pauses: []time.Duration{retryWait}, want: "1.37.1"},
		{name: "a release that is not there", fail: status(http.StatusNotFound), failures: 9, asked: 1, notFound: true},
		{name: "a server that says to ask less often", fail: status(http.StatusTooManyRequests), failures: 9, asked: 1},
		{name: "a server that says no", fail: status(http.StatusForbidden), failures: 9, asked: 1},
		{name: "a caller that has given up", fail: unwell, failures: 9, gaveUp: true, asked: 1, pauses: []time.Duration{retryWait}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu    sync.Mutex
				asked int
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				asked++
				failing := asked <= tc.failures
				mu.Unlock()

				if failing {
					tc.fail(w)

					return
				}

				_, _ = w.Write([]byte("v1.37.1\n")) //nolint:errcheck // a test server
			}))
			t.Cleanup(srv.Close)

			var pauses []time.Duration

			h := &HTTP{KubernetesReleases: srv.URL, pause: func(_ context.Context, d time.Duration) error {
				pauses = append(pauses, d)

				if tc.gaveUp {
					return context.Canceled
				}

				return nil
			}}

			got, err := h.KubernetesLatest(context.Background(), "1.37")

			if got != tc.want || (err == nil) != (tc.want != "") || errors.Is(err, ErrNotFound) != tc.notFound {
				t.Errorf("got %q, %v", got, err)
			}

			if asked != tc.asked || !slices.Equal(pauses, tc.pauses) {
				t.Errorf("asked %d times with pauses %v, want %d and %v", asked, pauses, tc.asked, tc.pauses)
			}
		})
	}
}

// A redirect that is refused is refused every time.
func TestHTTPDoesNotAskAgainAfterARefusedRedirect(t *testing.T) {
	asked := 0

	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++

		http.Redirect(w, r, "http://releases.example.com/elsewhere", http.StatusFound)
	}))
	t.Cleanup(redirecting.Close)

	h := &HTTP{KubernetesReleases: redirecting.URL, pause: func(context.Context, time.Duration) error {
		t.Error("waited to ask again")

		return nil
	}}

	if _, err := h.KubernetesLatest(context.Background(), "1.37"); err == nil || !errors.Is(err, errRedirect) || asked != 1 {
		t.Errorf("asked %d times, got %v", asked, err)
	}
}

// What is asked decides what a cluster is upgraded to, so it is asked over HTTPS or not at all.
func TestHTTPAsksOnlyOverHTTPS(t *testing.T) {
	ctx := context.Background()

	for _, base := range []string{"http://factory.example.com", "ftp://factory.example.com", "factory.example.com", ""} {
		if _, err := (&HTTP{}).TalosVersions(ctx, base, false); err == nil || !strings.Contains(err.Error(), "URL") {
			t.Errorf("%q: got %v", base, err)
		}

		_, err := (&HTTP{KubernetesReleases: base + "/x"}).KubernetesLatest(ctx, "1.37")
		if base != "" && (err == nil || !strings.Contains(err.Error(), "URL")) {
			t.Errorf("%q: got %v", base, err)
		}
	}

	// A redirect away from HTTPS is not followed.
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`["v9.9.9"]`)) //nolint:errcheck // a test server
	}))
	defer plain.Close()

	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+"/versions", http.StatusFound)
	}))
	defer redirecting.Close()

	if versions, err := (&HTTP{}).TalosVersions(ctx, redirecting.URL, false); err == nil {
		t.Fatalf("a redirect to plain HTTP was followed: %v", versions)
	}
}

func TestCached(t *testing.T) {
	fake := &Fake{
		Talos: []string{"v1.14.2"}, Installers: map[string]bool{schematic + " v1.14.2": true},
		Latest: map[string]string{"1.37": "1.37.1"}, Tags: map[string]bool{"v1.37.0": true},
	}
	clock := time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC)
	c := &Cached{Source: fake, Now: func() time.Time { return clock }}
	ctx := context.Background()

	everything := func() (yes, no error) {
		t.Helper()

		if v, err := c.TalosVersions(ctx, "https://factory.example.com", false); err != nil || len(v) != 1 {
			t.Fatalf("got %v, %v", v, err)
		}

		if latest, err := c.KubernetesLatest(ctx, "1.37"); err != nil || latest != "1.37.1" {
			t.Fatalf("got %q, %v", latest, err)
		}

		if err := c.Image(ctx, "ghcr.io/siderolabs/kubelet:v1.37.0"); err != nil {
			t.Fatal(err)
		}

		return c.Installer(ctx, "https://factory.example.com", "metal", schematic, "v1.14.2", false),
			c.Installer(ctx, "https://factory.example.com", "metal", schematic, "v1.14.3", false)
	}

	yes, no := everything()
	if yes != nil || !errors.Is(no, ErrNotFound) || fake.Asked != 5 {
		t.Fatalf("got %v, %v after %d questions", yes, no, fake.Asked)
	}

	// Asked again a moment later, nothing is asked upstream.
	clock = clock.Add(time.Minute)

	if yes, no = everything(); yes != nil || !errors.Is(no, ErrNotFound) || fake.Asked != 5 {
		t.Fatalf("got %v, %v after %d questions", yes, no, fake.Asked)
	}

	// A "no" is asked again sooner than a "yes": the release may have come out meanwhile.
	clock = clock.Add(DefaultKeepAbsent)
	fake.Installers[schematic+" v1.14.3"] = true

	if yes, no = everything(); yes != nil || no != nil || fake.Asked != 6 {
		t.Fatalf("got %v, %v after %d questions", yes, no, fake.Asked)
	}

	clock = clock.Add(DefaultKeep)

	if yes, no = everything(); yes != nil || no != nil {
		t.Fatalf("got %v, %v", yes, no)
	}

	if fake.Asked != 11 {
		t.Fatalf("after an hour everything is asked again: %d questions", fake.Asked)
	}

	// A source that does not answer is not asked on every pass, and asked again soon.
	clock = clock.Add(DefaultKeep)
	fake.Err = errors.New("no route to host")

	for range 3 {
		if _, err := c.TalosVersions(ctx, "https://factory.example.com", false); err == nil {
			t.Fatal("an error was expected")
		}
	}

	if fake.Asked != 12 {
		t.Fatalf("%d questions", fake.Asked)
	}

	clock = clock.Add(DefaultRetry)
	fake.Err = nil

	if _, err := c.TalosVersions(ctx, "https://factory.example.com", false); err != nil || fake.Asked != 13 {
		t.Fatalf("got %v after %d questions", err, fake.Asked)
	}
}

func TestSplitImage(t *testing.T) {
	for image, want := range map[string][3]string{
		"ghcr.io/siderolabs/kubelet:v1.37.1":                            {"ghcr.io", "siderolabs/kubelet", "v1.37.1"},
		"registry.k8s.io/kube-apiserver:v1.37.1":                        {"registry.k8s.io", "kube-apiserver", "v1.37.1"},
		"registry.example.com:5000/mirror/kube-scheduler:v1.37.1":       {"registry.example.com:5000", "mirror/kube-scheduler", "v1.37.1"},
		"registry.k8s.io/kube-apiserver:v1.37.1@sha256:0123":            {"registry.k8s.io", "kube-apiserver", "sha256:0123"},
		"registry.k8s.io/pause":                                         {"registry.k8s.io", "pause", "latest"},
		"docker.io/library/busybox:1.36":                                {"registry-1.docker.io", "library/busybox", "1.36"},
		"busybox":                                                       {"registry-1.docker.io", "library/busybox", "latest"},
		"siderolabs/kubelet:v1.37.1":                                    {"registry-1.docker.io", "siderolabs/kubelet", "v1.37.1"},
		"factory.example.com/metal-installer/" + schematic + ":v1.14.2": {"factory.example.com", "metal-installer/" + schematic, "v1.14.2"},
	} {
		host, repository, reference, err := splitImage(image)
		if err != nil || [3]string{host, repository, reference} != want {
			t.Errorf("%s: got %s %s %s (%v), want %v", image, host, repository, reference, err, want)
		}
	}

	if _, _, _, err := splitImage("registry.example.com/"); err == nil {
		t.Error("a registry alone is no image")
	}
}
