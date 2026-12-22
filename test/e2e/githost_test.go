//go:build e2e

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

package e2e

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jarensaa/talos-operator/internal/githost/githosttest"
)

// What hack/e2e/deploy.sh proposer lets the proposer read.
const (
	fluxName, fluxNamespace = "e2e", "flux-system"
	gitHostSecret           = "e2e-github"
)

// gitHost is a Git host the test runs, at an address the cluster's nodes reach.
type gitHost struct {
	*githosttest.Server
	url string
	ca  []byte
}

// newGitHost serves a repository with these files over HTTPS, under a certificate of its own.
func newGitHost(ctx context.Context, files map[string]string) *gitHost {
	GinkgoHelper()

	server, err := githosttest.New(GinkgoT().TempDir(), files)
	Expect(err).NotTo(HaveOccurred())

	url, ca := serveToNodes(ctx, server)

	return &gitHost{Server: server, url: url, ca: ca}
}

// serveToNodes serves over HTTPS at an address the cluster's nodes reach, until the spec ends, and
// returns its URL and the certificate it is served under.
func serveToNodes(ctx context.Context, handler http.Handler) (string, []byte) {
	GinkgoHelper()

	// The address this machine has towards the nodes. Nothing is sent to find it.
	towards, err := (&net.Dialer{}).DialContext(ctx, "udp", net.JoinHostPort(harnessNodes()[0].String(), "9"))
	Expect(err).NotTo(HaveOccurred())

	address := towards.LocalAddr().(*net.UDPAddr).IP //nolint:errcheck,forcetypeassert // it is of UDP
	Expect(towards.Close()).To(Succeed())

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "e2e"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IPAddresses: []net.IP{address}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	Expect(err).NotTo(HaveOccurred())

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", net.JoinHostPort(address.String(), "0"))
	Expect(err).NotTo(HaveOccurred())

	web := &http.Server{
		Handler: handler, ReadHeaderTimeout: time.Minute,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}},
	}

	go func() { _ = web.ServeTLS(listener, "", "") }() //nolint:errcheck // it ends with the spec
	DeferCleanup(web.Close)

	return "https://" + listener.Addr().String(), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func fluxObject(kind, group string, spec map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	if spec != nil {
		obj.Object["spec"] = spec
	}

	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: group, Version: "v1", Kind: kind})
	obj.SetName(fluxName)
	obj.SetNamespace(fluxNamespace)

	return obj
}

const (
	sourceGroup    = "source.toolkit.fluxcd.io"
	kustomizeGroup = "kustomize.toolkit.fluxcd.io"
)

// deploy installs Flux and the proposer, and has Flux apply the repository.
func (h *gitHost) deploy(ctx context.Context) {
	GinkgoHelper()

	key := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: gitHostSecret, Namespace: testNamespace},
		Data:       map[string][]byte{"private-key.pem": h.Key, "ca.crt": h.ca},
	}
	Expect(k8sClient.Create(ctx, key)).To(Succeed())
	DeferCleanup(func(ctx context.Context) { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, key))).To(Succeed()) })

	cmd := exec.CommandContext(ctx, "../../hack/e2e/deploy.sh", "proposer")
	cmd.Env = os.Environ()
	cmd.Stdout, cmd.Stderr = GinkgoWriter, GinkgoWriter
	Expect(cmd.Run()).To(Succeed(), "hack/e2e/deploy.sh proposer")

	trust := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: gitHostSecret, Namespace: fluxNamespace},
		Data:       map[string][]byte{"ca.crt": h.ca},
	}
	repository := fluxObject("GitRepository", sourceGroup, map[string]any{
		"url": h.url + "/" + githosttest.Owner + "/" + githosttest.Name + ".git", "interval": "10s",
		"ref": map[string]any{"branch": githosttest.Main}, "secretRef": map[string]any{"name": gitHostSecret},
	})
	// Without pruning, so that taking Flux's objects away leaves the cluster's alone.
	kustomization := fluxObject("Kustomization", kustomizeGroup, map[string]any{
		"path": "./clusters/e2e", "interval": "1m", "retryInterval": "10s", "prune": false,
		"sourceRef": map[string]any{"kind": "GitRepository", "name": fluxName},
	})

	for _, obj := range []client.Object{trust, repository, kustomization} {
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
	}

	DeferCleanup(func(ctx context.Context) {
		for _, obj := range []client.Object{kustomization, repository, trust} {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, obj))).To(Succeed())
		}
	})

	Eventually(func() error { return h.applied(ctx) }).WithContext(ctx).WithTimeout(5 * time.Minute).
		WithPolling(5 * time.Second).Should(Succeed())
}

// applied returns nil once Flux has applied the newest commit of the repository.
func (h *gitHost) applied(ctx context.Context) error {
	commit, err := h.Commit(githosttest.Main)
	if err != nil {
		return err
	}

	live := fluxObject("Kustomization", kustomizeGroup, nil)
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(live), live); err != nil {
		return err
	}

	has, _, _ := unstructured.NestedString(live.Object, "status", "lastAppliedRevision") //nolint:errcheck // "" then
	if !strings.HasSuffix(has, commit) {
		return fmt.Errorf("flux applied %q and not %s: %v", has, commit, live.Object["status"])
	}

	return nil
}
