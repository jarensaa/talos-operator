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
// Package backuptest is as much of an S3 API as a backup needs, for tests: uploads in parts, and
// looking at an object. It checks that a request is signed by the right key and that every part
// arrived as it was sent, and not the signature itself.
package backuptest

import (
	"bytes"
	"crypto/md5" //nolint:gosec // what S3 names an object's parts by
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// AccessKeyID is the key requests have to be signed with.
const AccessKeyID = "backup-test"

// Server serves one bucket, addressed by path.
type Server struct {
	Bucket string

	mu      sync.Mutex
	objects map[string][]byte
	uploads map[string]map[int][]byte
	failing string
}

// Fail makes every request fail with this S3 error code, or none again with "".
func (s *Server) Fail(code string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.failing = code
}

// Names lists the objects there are, sorted.
func (s *Server) Names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Sorted(maps.Keys(s.objects))
}

// Object returns an object, or nil.
func (s *Server) Object(name string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.objects[name]
}

// Unfinished is how many uploads were begun and neither completed nor aborted.
func (s *Server) Unfinished() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.uploads)
}

type initiated struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Bucket   string
	Key      string
	UploadID string `xml:"UploadId"`
}

type completed struct {
	XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
	Bucket  string
	Key     string
	ETag    string
}

type failure struct {
	XMLName xml.Name `xml:"Error"`
	Code    string
	Message string
}

func answer(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(code)
	_ = xml.NewEncoder(w).Encode(body) //nolint:errcheck // the client sees that it broke off
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	refuse := func(status int, code string) {
		answer(w, status, failure{Code: code, Message: "refused by the test's bucket"})
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		refuse(http.StatusBadRequest, "IncompleteBody")
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	name, inBucket := strings.CutPrefix(r.URL.Path, "/"+s.Bucket+"/")

	switch {
	case s.failing != "":
		refuse(http.StatusForbidden, s.failing)
		return
	case !strings.Contains(r.Header.Get("Authorization"), "Credential="+AccessKeyID+"/"):
		refuse(http.StatusForbidden, "InvalidAccessKeyId")
		return
	case !inBucket:
		refuse(http.StatusNotFound, "NoSuchBucket")
		return
	}

	query := r.URL.Query()
	upload := query.Get("uploadId")

	if upload != "" && s.uploads[upload] == nil {
		refuse(http.StatusNotFound, "NoSuchUpload")
		return
	}

	switch {
	case r.Method == http.MethodPost && query.Has("uploads"):
		if s.uploads == nil {
			s.uploads, s.objects = map[string]map[int][]byte{}, map[string][]byte{}
		}

		id := fmt.Sprintf("upload-%d-%d", len(s.uploads), time.Now().UnixNano())
		s.uploads[id] = map[int][]byte{}
		answer(w, http.StatusOK, initiated{Bucket: s.Bucket, Key: name, UploadID: id})
	case r.Method == http.MethodPut && upload != "":
		sum := md5.Sum(body) //nolint:gosec // see above
		if r.Header.Get("Content-Md5") != base64.StdEncoding.EncodeToString(sum[:]) {
			refuse(http.StatusBadRequest, "BadDigest")
			return
		}

		number, err := strconv.Atoi(query.Get("partNumber"))
		if err != nil {
			refuse(http.StatusBadRequest, "InvalidPart")
			return
		}

		s.uploads[upload][number] = body
		w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
	case r.Method == http.MethodPost && upload != "":
		var object bytes.Buffer
		for _, number := range slices.Sorted(maps.Keys(s.uploads[upload])) {
			object.Write(s.uploads[upload][number])
		}

		delete(s.uploads, upload)
		s.objects[name] = object.Bytes()
		answer(w, http.StatusOK, completed{Bucket: s.Bucket, Key: name, ETag: `"done"`})
	case r.Method == http.MethodDelete && upload != "":
		delete(s.uploads, upload)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodHead && s.objects[name] != nil:
		w.Header().Set("Content-Length", strconv.Itoa(len(s.objects[name])))
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		w.Header().Set("ETag", `"done"`)
	default:
		refuse(http.StatusNotFound, "NoSuchKey")
	}
}

// Snapshot is what etcd sends for a snapshot of a database: the database, and its checksum.
func Snapshot(database []byte) []byte {
	sum := sha256.Sum256(database)

	return append(slices.Clone(database), sum[:]...)
}
