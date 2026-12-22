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
package backup

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// partSize is how much of a backup is held in memory at a time. Ten thousand parts is the most an
// upload may have, which leaves room for far more than etcd holds.
const partSize = 16 << 20

// Bucket is an S3 bucket.
type Bucket struct {
	// Endpoint is the URL of the S3 API.
	Endpoint string
	Region   string
	Name     string
	// PathStyle puts the bucket into the path instead of the host name.
	PathStyle bool
	// AccessKeyID and SecretAccessKey sign the requests.
	AccessKeyID, SecretAccessKey string
	// CA is a PEM bundle to trust instead of the system's; empty for the system's.
	CA []byte
}

type bucket struct {
	client *minio.Client
	name   string
}

// Open returns the bucket as a Store. It asks the bucket nothing yet.
func (b Bucket) Open() (Store, error) {
	endpoint, err := url.Parse(b.Endpoint)
	if err != nil || endpoint.Host == "" || (endpoint.Scheme != "https" && endpoint.Scheme != "http") {
		return nil, fmt.Errorf("the endpoint %q is not the URL of an S3 API", b.Endpoint)
	}

	if endpoint.Path != "" && endpoint.Path != "/" {
		return nil, fmt.Errorf("the endpoint %q has a path; the bucket has a field of its own", b.Endpoint)
	}

	if b.AccessKeyID == "" || b.SecretAccessKey == "" {
		return nil, errors.New("there are no credentials for the bucket")
	}

	transport := http.DefaultTransport.(*http.Transport).Clone() //nolint:errcheck,forcetypeassert // it is one
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}

	if len(b.CA) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(b.CA) {
			return nil, errors.New("the CA bundle for the bucket holds no certificate")
		}

		transport.TLSClientConfig.RootCAs = pool
	}

	lookup := minio.BucketLookupDNS
	if b.PathStyle {
		lookup = minio.BucketLookupPath
	}

	client, err := minio.New(endpoint.Host, &minio.Options{
		Creds:     credentials.NewStaticV4(b.AccessKeyID, b.SecretAccessKey, ""),
		Secure:    endpoint.Scheme == "https",
		Transport: transport, Region: b.Region, BucketLookup: lookup,
	})
	if err != nil {
		return nil, fmt.Errorf("the bucket's endpoint: %w", err)
	}

	return &bucket{client: client, name: b.Name}, nil
}

// Put implements Store. A backup is uploaded in parts, which the bucket turns into an object when
// it is told that they are all there: that is not done when r fails.
func (b *bucket) Put(ctx context.Context, name string, r io.Reader) (int64, error) {
	info, err := b.client.PutObject(ctx, b.name, name, r, -1, minio.PutObjectOptions{
		ContentType: "application/octet-stream", PartSize: partSize, NumThreads: 1, SendContentMd5: true,
	})
	if err != nil {
		return 0, fmt.Errorf("put the backup into bucket %s: %w", b.name, err)
	}

	// Asked back, rather than believed.
	there, err := b.client.StatObject(ctx, b.name, name, minio.StatObjectOptions{})
	if err != nil {
		return 0, fmt.Errorf("look at the backup in bucket %s: %w", b.name, err)
	}

	if there.Size != info.Size {
		return 0, fmt.Errorf("bucket %s holds %d bytes of a backup of %d", b.name, there.Size, info.Size)
	}

	return info.Size, nil
}
