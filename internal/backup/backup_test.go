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
package backup_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"filippo.io/age"

	"github.com/jarensaa/talos-operator/internal/backup"
	"github.com/jarensaa/talos-operator/internal/backup/backuptest"
)

const object = "my-cluster/etcd.db.age"

func bucket(t *testing.T, change func(*backup.Bucket)) (*backuptest.Server, backup.Store) {
	t.Helper()

	server := &backuptest.Server{Bucket: "etcd"}
	web := httptest.NewTLSServer(server)
	t.Cleanup(web.Close)

	b := backup.Bucket{
		Endpoint: web.URL, Region: "us-east-1", Name: "etcd", PathStyle: true,
		AccessKeyID: backuptest.AccessKeyID, SecretAccessKey: "generated-for-the-test",
		CA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: web.Certificate().Raw}),
	}
	if change != nil {
		change(&b)
	}

	store, err := b.Open()
	if err != nil {
		t.Fatal(err)
	}

	return server, store
}

func key(t *testing.T) (*age.HybridIdentity, []age.Recipient) {
	t.Helper()

	id, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}

	to, err := backup.Recipients([]string{id.Recipient().String()})
	if err != nil {
		t.Fatal(err)
	}

	return id, to
}

func random(t *testing.T, size int) []byte {
	t.Helper()

	out := make([]byte, size)
	if _, err := rand.Read(out); err != nil {
		t.Fatal(err)
	}

	return out
}

func TestSaveCanBeReadBackWithThePrivateKeyOnly(t *testing.T) {
	// One that fits into a part, and one that takes three.
	for _, size := range []int{4096, 40 << 20} {
		server, store := bucket(t, nil)
		id, to := key(t)
		snapshot := backuptest.Snapshot(random(t, size))

		stored, err := backup.Save(context.Background(), store, object, bytes.NewReader(snapshot), to)
		if err != nil {
			t.Fatal(err)
		}

		sealed := server.Object(object)
		if int64(len(sealed)) != stored || stored <= int64(len(snapshot)) || bytes.Contains(sealed, snapshot[:64]) {
			t.Fatalf("the object is %d bytes, reported as %d, for a snapshot of %d", len(sealed), stored, len(snapshot))
		}

		plain, err := age.Decrypt(bytes.NewReader(sealed), id)
		if err != nil {
			t.Fatal(err)
		}

		if got, err := io.ReadAll(plain); err != nil || !bytes.Equal(got, snapshot) {
			t.Fatalf("it does not read back: %v", err)
		}

		other, _ := key(t)
		if _, err := age.Decrypt(bytes.NewReader(sealed), other); err == nil {
			t.Fatal("another key must not open it")
		}
	}
}

// What is not whole never becomes an object, and leaves no parts behind.
func TestSaveStoresNothingThatIsNotWhole(t *testing.T) {
	_, to := key(t)
	good := backuptest.Snapshot(random(t, 20<<20))
	flipped := bytes.Clone(good)
	flipped[len(flipped)/2] ^= 1

	broken := errors.New("the node went away")

	for name, tt := range map[string]struct {
		from io.Reader
		want error
	}{
		"cut short":         {bytes.NewReader(good[:len(good)-512]), backup.ErrNotWhole},
		"without its sum":   {bytes.NewReader(good[:len(good)-32]), backup.ErrNotWhole},
		"changed":           {bytes.NewReader(flipped), backup.ErrNotWhole},
		"empty":             {bytes.NewReader(nil), backup.ErrNotWhole},
		"nothing but a sum": {bytes.NewReader(backuptest.Snapshot(nil)), backup.ErrNotWhole},
		"broken off":        {io.MultiReader(bytes.NewReader(good[:18<<20]), iotest.ErrReader(broken)), broken},
	} {
		t.Run(name, func(t *testing.T) {
			server, store := bucket(t, nil)

			if _, err := backup.Save(context.Background(), store, object, tt.from, to); !errors.Is(err, tt.want) {
				t.Fatalf("got %v, want %v", err, tt.want)
			}

			if len(server.Names()) != 0 || server.Unfinished() != 0 {
				t.Fatalf("it left %v and %d unfinished uploads", server.Names(), server.Unfinished())
			}
		})
	}
}

// A reader may return as little as it likes at a time, and data together with the end.
func TestSaveTakesASnapshotInAnyPieces(t *testing.T) {
	_, to := key(t)
	snapshot := backuptest.Snapshot(random(t, 1000))

	for _, from := range []io.Reader{
		iotest.OneByteReader(bytes.NewReader(snapshot)), iotest.DataErrReader(bytes.NewReader(snapshot)),
	} {
		_, store := bucket(t, nil)
		if _, err := backup.Save(context.Background(), store, object, from, to); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSaveSaysWhatTheBucketSaid(t *testing.T) {
	_, to := key(t)
	snapshot := backuptest.Snapshot(random(t, 1000))

	for want, change := range map[string]func(*backup.Bucket){
		"refused by the test's bucket": func(b *backup.Bucket) { b.AccessKeyID = "somebody-else" },
		"certificate":                  func(b *backup.Bucket) { b.CA = nil },
	} {
		_, store := bucket(t, change)

		_, err := backup.Save(context.Background(), store, object, bytes.NewReader(snapshot), to)
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "generated-for-the-test") {
			t.Errorf("got %v, want %q and no secret", err, want)
		}
	}
}

func TestRecipientsTakesPostQuantumKeysOnly(t *testing.T) {
	classical, err := age.GenerateX25519Identity() //nolint:staticcheck // what is to be refused
	if err != nil {
		t.Fatal(err)
	}

	hybrid, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}

	for name, keys := range map[string][]string{
		"none": nil, "a classical key": {classical.Recipient().String()},
		"one of each":   {hybrid.Recipient().String(), classical.Recipient().String()},
		"a private key": {hybrid.String()}, "no key": {"age1pq1"},
	} {
		_, err := backup.Recipients(keys)
		if err == nil {
			t.Errorf("%s must be refused", name)
		} else if strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: the error repeats it", name)
		}
	}
}

func TestOpenRefusesWhatIsNoEndpoint(t *testing.T) {
	for _, endpoint := range []string{"", "s3.example.com", "ftp://s3.example.com", "https://s3.example.com/etcd"} {
		if _, err := (backup.Bucket{Endpoint: endpoint, Name: "etcd", AccessKeyID: "a", SecretAccessKey: "b"}).Open(); err == nil {
			t.Errorf("%q must be refused", endpoint)
		}
	}
}
