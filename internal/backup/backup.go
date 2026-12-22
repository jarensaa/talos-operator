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
// Package backup carries a snapshot of etcd out of the cluster (docs/scope.md §8.5.4): it checks
// that the snapshot is whole, encrypts it to keys whose other half never enters the cluster, and
// puts it into a bucket. It holds nothing on disk and never the whole snapshot in memory. An
// object appears in the bucket only once all of a snapshot was read and found to be whole.
package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"

	"filippo.io/age"
)

// ErrNotWhole is returned for a snapshot that does not end with the checksum of what precedes it.
var ErrNotWhole = errors.New("the snapshot is not whole: it does not end with its own checksum")

// Recipients parses the public keys a backup is encrypted to. Only age's hybrid keys are taken: a
// backup is kept for years, and one encrypted to a classical key alone can be copied now and read
// once there is a quantum computer to break the key.
func Recipients(keys []string) ([]age.Recipient, error) {
	if len(keys) == 0 {
		return nil, errors.New("there is no key to encrypt the backup to")
	}

	out := make([]age.Recipient, 0, len(keys))

	for i, key := range keys {
		// The key itself is not repeated: what was put here by mistake may be the private one.
		r, err := age.ParseHybridRecipient(key)
		if err != nil {
			return nil, fmt.Errorf("recipients[%d] is not a post-quantum public key of age (age1pq1...)", i)
		}

		out = append(out, r)
	}

	return out, nil
}

// Store is where backups are kept.
type Store interface {
	// Put stores what r holds under name, and returns how many bytes that were. When reading r
	// fails there must be nothing under name afterwards.
	Put(ctx context.Context, name string, r io.Reader) (int64, error)
}

// Save encrypts the snapshot to the recipients and stores it under name. It returns the size of
// the object.
func Save(ctx context.Context, store Store, name string, snapshot io.Reader, to []age.Recipient) (int64, error) {
	reader, writer := io.Pipe()

	go func() { writer.CloseWithError(encrypt(writer, snapshot, to)) }() //nolint:errcheck // it always returns nil

	size, err := store.Put(ctx, name, reader)

	// Whoever stopped reading early must not leave the other half waiting for them.
	reader.CloseWithError(errors.New("the upload ended")) //nolint:errcheck // it always returns nil

	return size, err
}

func encrypt(to io.Writer, snapshot io.Reader, recipients []age.Recipient) error {
	sealed, err := age.Encrypt(to, recipients...)
	if err != nil {
		return fmt.Errorf("encrypt the snapshot: %w", err)
	}

	if _, err := io.Copy(sealed, &whole{from: snapshot, sum: sha256.New()}); err != nil {
		return err
	}

	return sealed.Close()
}

// whole passes a snapshot on as it is, and ends in ErrNotWhole instead of io.EOF when its last 32
// bytes are not the SHA-256 of everything before them. etcd ends every snapshot it streams that
// way, and Talos passes it on (v1alpha1_server.go:1975-2010 in Talos v1.14): a stream that was
// cut short looks like one that ended.
type whole struct {
	from io.Reader
	sum  hash.Hash
	// tail is the end of what was passed on, which is not part of the sum unless more follows.
	tail  []byte
	total int64
}

func (w *whole) Read(p []byte) (int, error) {
	n, err := w.from.Read(p)
	w.total += int64(n)

	w.tail = append(w.tail, p[:n]...)
	if past := len(w.tail) - sha256.Size; past > 0 {
		w.sum.Write(w.tail[:past])
		w.tail = append(w.tail[:0], w.tail[past:]...)
	}

	if errors.Is(err, io.EOF) && (w.total <= sha256.Size || !bytes.Equal(w.sum.Sum(nil), w.tail)) {
		return n, ErrNotWhole
	}

	return n, err
}
