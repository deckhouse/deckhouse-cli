/*
Copyright 2026 Flant JSC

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

package dataplane

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// blockData is the synthetic block volume used by the test server.
var blockData = []byte("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

// fileData is the content of the synthetic file served by the test server.
const fileContent = "hello from the filesystem volume\n"

// fileURI is the URI returned in the listing for the synthetic file.
const fileURI = "data.txt"

// newTestServer builds an httptest.Server simulating the data-exporter HTTP API.
// It registers three endpoints:
//
//	/api/v1/block        — block volume (HEAD + GET with Range support)
//	/api/v1/files/       — directory listing (trailing slash)
//	/api/v1/files/data.txt — file download
func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()

	mux := http.NewServeMux()

	// Block endpoint: served via http.ServeContent which handles Range natively.
	mux.HandleFunc("/api/v1/block", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Disposition", "attachment; filename=data.img")
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeContent(w, r, "data.img", time.Time{}, bytes.NewReader(blockData))
	})

	// Filesystem listing endpoint (trailing slash).
	mux.HandleFunc("/api/v1/files/", func(w http.ResponseWriter, r *http.Request) {
		// Strip the /api/v1/files/ prefix to get the relative path.
		relPath := strings.TrimPrefix(r.URL.Path, "/api/v1/files/")
		if relPath == "" {
			// Root listing.
			w.Header().Set("Content-Type", "application/json")
			listing := fmt.Sprintf(
				`{"apiVersion":"v1","items":[{"name":"data.txt","type":"file","uri":%q,"attributes":{"size":%d}}]}`,
				fileURI, len(fileContent),
			)
			_, _ = io.WriteString(w, listing)

			return
		}

		// File download.
		if relPath == fileURI {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", fmt.Sprint(len(fileContent)))
			_, _ = io.WriteString(w, fileContent)

			return
		}

		http.NotFound(w, r)
	})

	return httptest.NewServer(mux)
}

func TestHeadVolume(t *testing.T) {
	t.Helper()

	srv := newTestServer(t)
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	blockURL, err := BlockURL(srv.URL)
	if err != nil {
		t.Fatalf("BlockURL: %v", err)
	}

	size, err := f.HeadVolume(context.Background(), blockURL)
	if err != nil {
		t.Fatalf("HeadVolume: %v", err)
	}

	if size != int64(len(blockData)) {
		t.Errorf("HeadVolume size: got %d, want %d", size, len(blockData))
	}
}

func TestRangeGet(t *testing.T) {
	t.Helper()

	srv := newTestServer(t)
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	blockURL, err := BlockURL(srv.URL)
	if err != nil {
		t.Fatalf("BlockURL: %v", err)
	}

	// Request bytes [4, 9] (inclusive) → "EFGHIJ" (6 bytes).
	rc, err := f.RangeGet(context.Background(), blockURL, 4, 9)
	if err != nil {
		t.Fatalf("RangeGet: %v", err)
	}

	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	want := blockData[4:10]
	if !bytes.Equal(got, want) {
		t.Errorf("RangeGet bytes: got %q, want %q", got, want)
	}
}

func TestRangeGet_FullRange(t *testing.T) {
	t.Helper()

	srv := newTestServer(t)
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	blockURL, err := BlockURL(srv.URL)
	if err != nil {
		t.Fatalf("BlockURL: %v", err)
	}

	last := int64(len(blockData)) - 1
	rc, err := f.RangeGet(context.Background(), blockURL, 0, last)
	if err != nil {
		t.Fatalf("RangeGet full: %v", err)
	}

	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if !bytes.Equal(got, blockData) {
		t.Errorf("RangeGet full: got %q, want %q", got, blockData)
	}
}

// countingBody is a response body that records how many times it was closed, so a
// test can tell "read the explanation out of it" from "read it and let the
// connection leak".
type countingBody struct {
	io.Reader
	closes atomic.Int32
}

func (b *countingBody) Close() error {
	b.closes.Add(1)

	return nil
}

func TestRangeGet_Non206Error(t *testing.T) {
	// A producer that always answers 200 (no Range support), through a stub
	// transport so the body itself can be watched. The refusal path both READS
	// this body (for the producer's explanation) and must CLOSE it: reading
	// without closing leaks the connection, and with a body longer than the
	// explanation limit it is not drained either, so it never returns to the
	// pool.
	body := &countingBody{Reader: strings.NewReader("no range support here")}

	doer := DoerFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     make(http.Header),
			Body:       body,
		}, nil
	})

	f := NewFetcher(doer)

	_, err := f.RangeGet(context.Background(), "http://exporter.invalid/api/v1/block", 0, 4)
	if err == nil {
		t.Fatal("expected error for non-206 response, got nil")
	}

	if got := body.closes.Load(); got != 1 {
		t.Fatalf("refused response body closed %d times, want exactly 1", got)
	}
}

// The same for the resume path, which builds its refusal in another place and so
// can lose the close on its own.
func TestOpenStream_RefusalClosesTheResponseBody(t *testing.T) {
	body := &countingBody{Reader: strings.NewReader("VolumeMode: Block. Not supported downloading files.")}

	doer := DoerFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Header:     make(http.Header),
			Body:       body,
		}, nil
	})

	f := NewFetcher(doer)

	_, _, err := f.OpenStream(context.Background(), "http://exporter.invalid/api/v1/block", 0)
	if err == nil {
		t.Fatal("expected error for a 400 response, got nil")
	}

	if got := body.closes.Load(); got != 1 {
		t.Fatalf("refused response body closed %d times, want exactly 1", got)
	}
}

func TestRangeGet_UnknownTotalAccepted(t *testing.T) {
	t.Helper()

	// A 206 with total "*" (RFC 9110 §14.4) is a valid, if unusual, complete-length-
	// unknown response and must still be verified against start/end.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", "bytes 4-9/*")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "EFGHIJ")
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	rc, err := f.RangeGet(context.Background(), srv.URL, 4, 9)
	if err != nil {
		t.Fatalf("RangeGet: %v", err)
	}

	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if string(got) != "EFGHIJ" {
		t.Errorf("RangeGet body: got %q, want %q", got, "EFGHIJ")
	}
}

// doerFunc adapts a plain function to the Doer interface, letting tests fabricate an
// *http.Response (and observe its Body.Close calls) without a real network round trip.
type doerFunc func(req *http.Request) (*http.Response, error)

func (f doerFunc) Do(req *http.Request) (*http.Response, error) {
	return f(req)
}

// closeTrackingBody wraps an io.Reader as an io.ReadCloser and records whether Close was
// called, so a test can assert a response body was released on a validation-failure path.
type closeTrackingBody struct {
	io.Reader
	closed bool
}

func (b *closeTrackingBody) Close() error {
	b.closed = true
	return nil
}

// fakeRangeResponse builds a fabricated 206 *http.Response carrying contentRange (empty
// to simulate an absent header) and body, for RangeGet validation tests that a real
// httptest.Server cannot easily misbehave enough to exercise.
func fakeRangeResponse(contentRange, body string) (*http.Response, *closeTrackingBody) {
	tracked := &closeTrackingBody{Reader: strings.NewReader(body)}

	header := http.Header{}
	if contentRange != "" {
		header.Set("Content-Range", contentRange)
	}

	resp := &http.Response{
		StatusCode: http.StatusPartialContent,
		Status:     "206 Partial Content",
		Header:     header,
		Body:       tracked,
	}

	return resp, tracked
}

func TestRangeGet_MissingContentRange(t *testing.T) {
	t.Helper()

	resp, body := fakeRangeResponse("", "EFGHIJ")
	f := NewFetcher(doerFunc(func(_ *http.Request) (*http.Response, error) { return resp, nil }))

	_, err := f.RangeGet(context.Background(), "http://example.invalid/api/v1/block", 4, 9)
	if err == nil {
		t.Fatal("expected error for 206 with no Content-Range header, got nil")
	}

	if !errors.Is(err, ErrContentRangeMismatch) {
		t.Errorf("expected errors.Is(err, ErrContentRangeMismatch), got: %v", err)
	}

	if !body.closed {
		t.Error("expected response body to be closed when Content-Range is missing")
	}
}

func TestRangeGet_MismatchedContentRangeStart(t *testing.T) {
	t.Helper()

	// A misbehaving server/proxy that returns 206 for a DIFFERENT range than requested;
	// the length (6 bytes) still matches, but the content is from the wrong offset.
	resp, body := fakeRangeResponse("bytes 10-15/37", "wrong!")
	f := NewFetcher(doerFunc(func(_ *http.Request) (*http.Response, error) { return resp, nil }))

	_, err := f.RangeGet(context.Background(), "http://example.invalid/api/v1/block", 4, 9)
	if err == nil {
		t.Fatal("expected error for mismatched Content-Range, got nil")
	}

	if !errors.Is(err, ErrContentRangeMismatch) {
		t.Errorf("expected errors.Is(err, ErrContentRangeMismatch), got: %v", err)
	}

	if !body.closed {
		t.Error("expected response body to be closed on Content-Range mismatch")
	}
}

func TestRangeGet_InconsistentTotal(t *testing.T) {
	t.Helper()

	// start/end match the request, but total (8) is not greater than end (9): the
	// server's own header is self-contradictory and must not be trusted.
	resp, body := fakeRangeResponse("bytes 4-9/8", "EFGHIJ")
	f := NewFetcher(doerFunc(func(_ *http.Request) (*http.Response, error) { return resp, nil }))

	_, err := f.RangeGet(context.Background(), "http://example.invalid/api/v1/block", 4, 9)
	if err == nil {
		t.Fatal("expected error for inconsistent total, got nil")
	}

	if !errors.Is(err, ErrContentRangeMismatch) {
		t.Errorf("expected errors.Is(err, ErrContentRangeMismatch), got: %v", err)
	}

	if !body.closed {
		t.Error("expected response body to be closed on inconsistent total")
	}
}

func TestRangeGet_MalformedContentRange(t *testing.T) {
	t.Helper()

	resp, body := fakeRangeResponse("not-a-content-range", "EFGHIJ")
	f := NewFetcher(doerFunc(func(_ *http.Request) (*http.Response, error) { return resp, nil }))

	_, err := f.RangeGet(context.Background(), "http://example.invalid/api/v1/block", 4, 9)
	if err == nil {
		t.Fatal("expected error for malformed Content-Range, got nil")
	}

	if !errors.Is(err, ErrContentRangeMismatch) {
		t.Errorf("expected errors.Is(err, ErrContentRangeMismatch), got: %v", err)
	}

	if !body.closed {
		t.Error("expected response body to be closed on malformed Content-Range")
	}
}

func TestListDir(t *testing.T) {
	t.Helper()

	srv := newTestServer(t)
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	filesURL, err := FilesURL(srv.URL)
	if err != nil {
		t.Fatalf("FilesURL: %v", err)
	}

	var items []Item

	err = f.ListDir(context.Background(), filesURL, func(item Item) error {
		items = append(items, item)

		return nil
	})
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}

	if len(items) != 1 {
		t.Fatalf("ListDir items count: got %d, want 1", len(items))
	}

	it := items[0]

	if it.Name != "data.txt" {
		t.Errorf("item.Name: got %q, want %q", it.Name, "data.txt")
	}

	if it.Type != "file" {
		t.Errorf("item.Type: got %q, want %q", it.Type, "file")
	}

	if it.URI != fileURI {
		t.Errorf("item.URI: got %q, want %q", it.URI, fileURI)
	}
}

func TestListDir_RequestsStatAttributeOnly(t *testing.T) {
	t.Helper()

	var gotQuery url.Values

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()

		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"apiVersion":"v1","items":[]}`)
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	filesURL, err := FilesURL(srv.URL)
	if err != nil {
		t.Fatalf("FilesURL: %v", err)
	}

	if err := f.ListDir(context.Background(), filesURL, func(Item) error { return nil }); err != nil {
		t.Fatalf("ListDir: %v", err)
	}

	got := gotQuery["attribute"]

	want := []string{"stat"}
	if len(got) != len(want) {
		t.Fatalf("attribute query params: got %v, want %v", got, want)
	}

	for i, w := range want {
		if got[i] != w {
			t.Errorf("attribute query param %d: got %q, want %q", i, got[i], w)
		}
	}
}

func TestDecodeItems_StopsAtCallbackWithoutReadingFlatDirectory(t *testing.T) {
	t.Parallel()

	const entries = 20_000

	var body strings.Builder
	body.WriteString(`{"apiVersion":"v1","items":[`)
	for i := range entries {
		if i > 0 {
			body.WriteByte(',')
		}

		_, _ = fmt.Fprintf(&body, `{"name":"file-%06d","type":"file","uri":"file-%06d","attributes":{"size":1}}`, i, i)
	}
	body.WriteString(`]}`)

	reader := &countingReader{reader: strings.NewReader(body.String())}
	stop := errors.New("stop after first item")

	err := decodeItems(reader, func(Item) error { return stop })
	if !errors.Is(err, stop) {
		t.Fatalf("decodeItems error = %v, want callback sentinel", err)
	}

	if reader.bytesRead >= int64(body.Len()/10) {
		t.Fatalf("decoder read %d of %d bytes before first callback; flat directory was buffered", reader.bytesRead, body.Len())
	}
}

func TestDecodeItems_LargeFlatDirectoryRetainsConstantHeap(t *testing.T) {
	const (
		smallEntries = 500
		largeEntries = 50_000
		deltaLimit   = 2 << 20
	)

	smallRetained := measureDecodeItemsRetained(t, smallEntries)
	largeRetained := measureDecodeItemsRetained(t, largeEntries)
	if largeRetained > smallRetained+deltaLimit {
		t.Fatalf(
			"retained heap grew from %d to %d bytes for %d versus %d items; count-dependent delta %d exceeds %d",
			smallRetained,
			largeRetained,
			smallEntries,
			largeEntries,
			largeRetained-smallRetained,
			deltaLimit,
		)
	}
}

func measureDecodeItemsRetained(t *testing.T, entries int) uint64 {
	t.Helper()

	var body strings.Builder
	body.Grow(entries * 96)
	body.WriteString(`{"apiVersion":"v1","items":[`)
	for i := range entries {
		if i > 0 {
			body.WriteByte(',')
		}

		_, _ = fmt.Fprintf(&body, `{"name":"file-%06d","type":"file","uri":"file-%06d","attributes":{"size":1}}`, i, i)
	}
	body.WriteString(`]}`)

	payload := body.String()
	runtime.GC()

	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)

	var (
		seen     int
		retained uint64
	)

	err := decodeItems(strings.NewReader(payload), func(Item) error {
		seen++
		if seen == entries {
			runtime.GC()

			var current runtime.MemStats
			runtime.ReadMemStats(&current)
			if current.HeapAlloc > baseline.HeapAlloc {
				retained = current.HeapAlloc - baseline.HeapAlloc
			}
		}

		return nil
	})
	if err != nil {
		t.Fatalf("decodeItems: %v", err)
	}

	runtime.KeepAlive(payload)

	if seen != entries {
		t.Fatalf("decoded %d items, want %d", seen, entries)
	}

	const retainedLimit = 4 << 20
	if retained > retainedLimit {
		t.Fatalf("retained heap at final callback = %d bytes, want <= %d; item count leaked into live memory", retained, retainedLimit)
	}

	return retained
}

func TestDecodeItems_RejectsOversizedValuesBeforeMaterialization(t *testing.T) {
	const (
		oversizedBytes = 32 << 20
		maxBytesRead   = 128 << 10
		maxAllocated   = 4 << 20
	)

	tests := []struct {
		name   string
		prefix string
		suffix string
	}{
		{
			name:   "ItemName",
			prefix: `{"items":[{"name":"`,
			suffix: `","type":"file","uri":"file","attributes":{}}]}`,
		},
		{
			name:   "ItemTargetPath",
			prefix: `{"items":[{"name":"link","type":"link","targetPath":"`,
			suffix: `","attributes":{}}]}`,
		},
		{
			name:   "ItemURI",
			prefix: `{"items":[{"name":"file","type":"file","uri":"`,
			suffix: `","attributes":{}}]}`,
		},
		{
			name:   "IgnoredNestedAttribute",
			prefix: `{"items":[{"name":"file","type":"file","uri":"file","attributes":{"ignored":{"nested":"`,
			suffix: `"}}}]}`,
		},
		{
			name:   "UnknownTopLevelValue",
			prefix: `{"unknown":{"nested":"`,
			suffix: `"},"items":[]}`,
		},
		{
			name:   "UnknownTopLevelFieldName",
			prefix: `{"`,
			suffix: `":0,"items":[]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := &countingReader{reader: io.MultiReader(
				strings.NewReader(tt.prefix),
				io.LimitReader(repeatByteReader('a'), oversizedBytes),
				strings.NewReader(tt.suffix),
			)}

			runtime.GC()

			var baseline runtime.MemStats
			runtime.ReadMemStats(&baseline)

			err := decodeItems(reader, func(Item) error {
				t.Fatal("oversized listing item reached callback")

				return nil
			})
			if err == nil || !strings.Contains(err.Error(), "encoded limit") {
				t.Fatalf("decodeItems error = %v, want encoded-limit rejection", err)
			}

			var current runtime.MemStats
			runtime.ReadMemStats(&current)

			if reader.bytesRead > maxBytesRead {
				t.Fatalf("decoder read %d bytes, want <= %d before rejecting oversized value", reader.bytesRead, maxBytesRead)
			}

			if allocated := current.TotalAlloc - baseline.TotalAlloc; allocated > maxAllocated {
				t.Fatalf("decoder allocated %d bytes, want <= %d before rejecting oversized value", allocated, maxAllocated)
			}
		})
	}
}

func TestDecodeItems_RejectsMalformedIgnoredValuesBeforeCallback(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
	}{
		{name: "InvalidEscape", value: `"bad\q"`},
		{name: "TruncatedLiteral", value: `tru`},
		{name: "InvalidNumber", value: `01`},
		{name: "ObjectMissingValue", value: `{"nested":}`},
		{name: "ArrayTrailingComma", value: `[1,]`},
		{name: "ObjectClosedByBracket", value: `{"nested":]`},
		{name: "ArrayClosedByBrace", value: `[{"nested":1}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			payload := `{"unknown":` + tt.value +
				`,"items":[{"name":"later","type":"file","uri":"later","attributes":{"size":1}}]}`
			callbacks := 0

			err := decodeItems(&oneByteReader{reader: strings.NewReader(payload)}, func(Item) error {
				callbacks++

				return nil
			})
			if err == nil {
				t.Fatal("decodeItems error = nil, want malformed ignored-value rejection")
			}

			if callbacks != 0 {
				t.Fatalf("callbacks = %d, want zero before malformed ignored value is rejected", callbacks)
			}
		})
	}
}

func TestDecodeItems_AcceptsBoundedIgnoredValuesWithFragmentedReads(t *testing.T) {
	t.Parallel()

	const depth = 1_000

	var nested strings.Builder
	nested.Grow(depth*2 + 32)
	for range depth {
		nested.WriteByte('[')
	}

	nested.WriteString(`"escaped\\\"\nvalue"`)
	for range depth {
		nested.WriteByte(']')
	}

	payload := `{"apiVersion":"v1","unknown":` + nested.String() +
		`,"flag":true,"nothing":null,"number":-1.25e+2,` +
		`"items":[{"name":"file","type":"file","uri":"file","attributes":{"size":1}}]}`
	callbacks := 0

	err := decodeItems(&oneByteReader{reader: strings.NewReader(payload)}, func(item Item) error {
		callbacks++
		if item.Name != "file" {
			t.Fatalf("item name = %q, want file", item.Name)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("decodeItems: %v", err)
	}

	if callbacks != 1 {
		t.Fatalf("callbacks = %d, want 1", callbacks)
	}
}

type countingReader struct {
	reader    io.Reader
	bytesRead int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.bytesRead += int64(n)

	return n, err
}

type oneByteReader struct {
	reader io.Reader
}

func (r *oneByteReader) Read(p []byte) (int, error) {
	return r.reader.Read(p[:min(len(p), 1)])
}

type repeatByteReader byte

func (r repeatByteReader) Read(p []byte) (int, error) {
	for index := range p {
		p[index] = byte(r)
	}

	return len(p), nil
}

func TestSourceMD5_ProducerHeaderContract(t *testing.T) {
	t.Parallel()

	const wantMD5 = "8c7dd922ad47494fc02c388e12c00eac"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Errorf("method = %s, want HEAD", r.Method)
		}

		if got := r.URL.Query()["attribute"]; len(got) != 1 || got[0] != "hash.md5" {
			t.Errorf("attribute query = %v, want [hash.md5]", got)
		}

		w.Header().Set("X-Attribute-Hash-Md5", wantMD5)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	f := NewFetcher(srv.Client())

	got, err := f.SourceMD5(context.Background(), srv.URL+"/api/v1/files/file", 4)
	if err != nil {
		t.Fatalf("SourceMD5: %v", err)
	}

	if got != wantMD5 {
		t.Errorf("SourceMD5 = %q, want %q", got, wantMD5)
	}
}

type readCountingBody struct {
	reads  atomic.Int32
	closes atomic.Int32
}

func (b *readCountingBody) Read(_ []byte) (int, error) {
	b.reads.Add(1)

	return 0, io.EOF
}

func (b *readCountingBody) Close() error {
	b.closes.Add(1)

	return nil
}

func TestSourceMD5_UsesHeaderWithoutBufferingBody(t *testing.T) {
	t.Parallel()

	const wantMD5 = "8c7dd922ad47494fc02c388e12c00eac"

	body := &readCountingBody{}
	f := NewFetcher(doerFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     http.Header{"X-Attribute-Hash-Md5": []string{wantMD5}},
			Body:       body,
		}, nil
	}))

	got, err := f.SourceMD5(context.Background(), "http://example.invalid/api/v1/files/file", 1<<40)
	if err != nil {
		t.Fatalf("SourceMD5: %v", err)
	}

	if got != wantMD5 {
		t.Errorf("SourceMD5 = %q, want %q", got, wantMD5)
	}

	if reads := body.reads.Load(); reads != 0 {
		t.Errorf("response body reads = %d, want 0", reads)
	}

	if closes := body.closes.Load(); closes != 1 {
		t.Errorf("response body closes = %d, want 1", closes)
	}
}

func TestSourceMD5_SizeDerivedDeadlineOutlivesOrdinaryHeaderTimeout(t *testing.T) {
	t.Parallel()

	const (
		ordinaryTimeout = 30 * time.Millisecond
		hashDelay       = 90 * time.Millisecond
		// hashTimeout only has to outlive hashDelay. The wide margin absorbs
		// the multi-second stalls a loaded machine shows while the whole
		// module's tests run in parallel.
		hashTimeout = 10 * time.Second
		wantMD5     = "8c7dd922ad47494fc02c388e12c00eac"
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(hashDelay)
		w.Header().Set("X-Attribute-Hash-Md5", wantMD5)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ordinaryTransport := srv.Client().Transport.(*http.Transport).Clone()
	ordinaryTransport.ResponseHeaderTimeout = ordinaryTimeout

	hashTransport := srv.Client().Transport.(*http.Transport).Clone()
	hashTransport.ResponseHeaderTimeout = hashTimeout

	f := NewFetcher(
		&http.Client{Transport: ordinaryTransport},
		WithSourceHashDoer(&http.Client{Transport: hashTransport}),
	)
	f.sourceHashTimeout = func(int64) time.Duration { return hashTimeout }

	body, ordinaryErr := f.GetFile(context.Background(), srv.URL)
	if ordinaryErr == nil {
		_ = body.Close()
		t.Fatal("ordinary data-plane request unexpectedly outlived its response-header timeout")
	}

	got, err := f.SourceMD5(context.Background(), srv.URL, 4)
	if err != nil {
		t.Fatalf("SourceMD5: %v", err)
	}

	if got != wantMD5 {
		t.Errorf("SourceMD5 = %q, want %q", got, wantMD5)
	}
}

func TestSourceMD5_ExplicitDeadlineStopsWedgedProducer(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	f := NewFetcher(srv.Client())
	f.sourceHashTimeout = func(int64) time.Duration { return 50 * time.Millisecond }

	start := time.Now()
	_, err := f.SourceMD5(context.Background(), srv.URL, 4)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SourceMD5 error = %v, want context.DeadlineExceeded", err)
	}

	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("SourceMD5 deadline returned after %v, want <= 1s", elapsed)
	}
}

func TestSourceMD5_ParentCancellationReturnsPromptly(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	f := NewFetcher(srv.Client())
	f.sourceHashTimeout = func(int64) time.Duration { return time.Minute }

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)

	start := time.Now()
	_, err := f.SourceMD5(ctx, srv.URL, 4)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("SourceMD5 error = %v, want context.Canceled", err)
	}

	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("SourceMD5 cancellation returned after %v, want <= 1s", elapsed)
	}
}

func TestSourceHashTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		size int64
		want time.Duration
	}{
		{name: "unknown size uses floor", size: -1, want: sourceHashTimeoutFloor},
		{name: "small file uses floor", size: 1, want: sourceHashTimeoutFloor},
		{
			name: "large file uses throughput plus slack",
			size: 10 * sourceHashMinimumThroughput * 60,
			want: 10*time.Minute + sourceHashTimeoutSlack,
		},
		{name: "untrusted size is capped", size: int64(^uint64(0) >> 1), want: SourceHashTimeoutCeiling},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := sourceHashTimeout(tc.size); got != tc.want {
				t.Errorf("sourceHashTimeout(%d) = %v, want %v", tc.size, got, tc.want)
			}
		})
	}
}

func TestGetFile(t *testing.T) {
	t.Helper()

	srv := newTestServer(t)
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	fileURL, err := FilesURL(srv.URL)
	if err != nil {
		t.Fatalf("FilesURL: %v", err)
	}

	fileURL += fileURI

	rc, err := f.GetFile(context.Background(), fileURL)
	if err != nil {
		t.Fatalf("GetFile: %v", err)
	}

	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if string(got) != fileContent {
		t.Errorf("GetFile content: got %q, want %q", got, fileContent)
	}
}

// errBlockingBodyClosed is returned by blockingBody.Read once the body is
// closed, standing in for the "read on closed response body" error a real
// *http.Response body surfaces when the watchdog (or the caller) closes it.
var errBlockingBodyClosed = errors.New("blocking body closed")

// blockingBody is an io.ReadCloser whose Read blocks until a chunk is delivered
// on data (never, in these tests) or the body is closed, letting a test simulate
// a connection that stops delivering bytes without erroring. It records how many
// times Close was called so a test can assert the watchdog closed it exactly
// once.
type blockingBody struct {
	data     chan []byte
	closed   chan struct{}
	once     sync.Once
	closeCnt atomic.Int32
}

func newBlockingBody() *blockingBody {
	return &blockingBody{data: make(chan []byte), closed: make(chan struct{})}
}

func (b *blockingBody) Read(p []byte) (int, error) {
	select {
	case chunk, ok := <-b.data:
		if !ok {
			return 0, io.EOF
		}

		return copy(p, chunk), nil
	case <-b.closed:
		return 0, errBlockingBodyClosed
	}
}

func (b *blockingBody) Close() error {
	b.closeCnt.Add(1)
	b.once.Do(func() { close(b.closed) })

	return nil
}

// TestIdleReadCloser_TripsWhenNoBytes asserts the watchdog closes the underlying
// body and reports ErrDataPlaneIdle when a Read blocks for the whole window.
func TestIdleReadCloser_TripsWhenNoBytes(t *testing.T) {
	t.Parallel()

	body := newBlockingBody()
	r := newIdleReadCloser(context.Background(), body, 40*time.Millisecond)

	_, err := r.Read(make([]byte, 8))
	if !errors.Is(err, ErrDataPlaneIdle) {
		t.Fatalf("expected ErrDataPlaneIdle, got %v", err)
	}

	if body.closeCnt.Load() == 0 {
		t.Error("watchdog should have closed the underlying body on trip")
	}

	_ = r.Close()
}

// TestIdleReadCloser_CloseUnblocksReadWithoutTrip asserts that closing the
// watchdog unblocks an in-flight Read promptly WITHOUT reporting the idle
// sentinel (Close is the normal way a caller aborts a stream), and that the
// reader goroutine always returns — i.e. no goroutine leak.
func TestIdleReadCloser_CloseUnblocksReadWithoutTrip(t *testing.T) {
	t.Parallel()

	body := newBlockingBody()
	// A long window guarantees any prompt return is due to Close, not the timer.
	r := newIdleReadCloser(context.Background(), body, time.Minute)

	done := make(chan error, 1)
	go func() {
		_, e := r.Read(make([]byte, 8))
		done <- e
	}()

	// Let the Read arm the timer and block on the body before closing.
	time.Sleep(20 * time.Millisecond)

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case e := <-done:
		if errors.Is(e, ErrDataPlaneIdle) {
			t.Errorf("Close must not surface the idle sentinel, got %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Read did not return after Close (goroutine leak)")
	}

	if _, e := r.Read(make([]byte, 1)); e == nil {
		t.Error("Read after Close should return an error")
	}
}

// TestRangeGet_IdleWatchdogTripsOnStall asserts a block-range body that stops
// delivering bytes mid-stream (server flushes a prefix, then goes silent without
// erroring) unblocks with ErrDataPlaneIdle within the idle window instead of
// hanging forever.
func TestRangeGet_IdleWatchdogTripsOnStall(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-9/100")
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusPartialContent)

		if fl, ok := w.(http.Flusher); ok {
			_, _ = w.Write([]byte("ABC"))
			fl.Flush()
		}

		<-r.Context().Done()
	}))
	defer srv.Close()

	f := NewFetcher(srv.Client(), WithIdleReadTimeout(50*time.Millisecond))

	rc, err := f.RangeGet(context.Background(), srv.URL, 0, 9)
	if err != nil {
		t.Fatalf("RangeGet: %v", err)
	}

	defer func() { _ = rc.Close() }()

	if _, err := io.ReadAll(rc); !errors.Is(err, ErrDataPlaneIdle) {
		t.Fatalf("expected ErrDataPlaneIdle on a mid-stream stall, got %v", err)
	}
}

// TestRangeGet_TrickleWithinWindowCompletes asserts a slow-but-flowing stream
// (bytes arriving one at a time, each gap well within the idle window) is never
// aborted by the watchdog and delivers all bytes.
func TestRangeGet_TrickleWithinWindowCompletes(t *testing.T) {
	t.Parallel()

	payload := []byte("ABCDEFGHIJ")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		w.WriteHeader(http.StatusPartialContent)

		fl, ok := w.(http.Flusher)

		for _, c := range payload {
			_, _ = w.Write([]byte{c})

			if ok {
				fl.Flush()
			}

			time.Sleep(15 * time.Millisecond)
		}
	}))
	defer srv.Close()

	f := NewFetcher(srv.Client(), WithIdleReadTimeout(300*time.Millisecond))

	rc, err := f.RangeGet(context.Background(), srv.URL, 0, int64(len(payload)-1))
	if err != nil {
		t.Fatalf("RangeGet: %v", err)
	}

	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if !bytes.Equal(got, payload) {
		t.Errorf("trickled body: got %q, want %q", got, payload)
	}
}

// TestGetFile_IdleWatchdogTripsOnStall asserts the file-download path (GetFile)
// carries the same watchdog as the block-range path.
func TestGetFile_IdleWatchdogTripsOnStall(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)

		if fl, ok := w.(http.Flusher); ok {
			_, _ = io.WriteString(w, "partial")
			fl.Flush()
		}

		<-r.Context().Done()
	}))
	defer srv.Close()

	f := NewFetcher(srv.Client(), WithIdleReadTimeout(50*time.Millisecond))

	rc, err := f.GetFile(context.Background(), srv.URL)
	if err != nil {
		t.Fatalf("GetFile: %v", err)
	}

	defer func() { _ = rc.Close() }()

	if _, err := io.ReadAll(rc); !errors.Is(err, ErrDataPlaneIdle) {
		t.Fatalf("expected ErrDataPlaneIdle on a mid-stream stall, got %v", err)
	}
}

// TestRangeGet_ContextCancelReturnsPromptly asserts ctx cancellation aborts an
// in-flight body read promptly (well before the large idle window) and is not
// masked by the watchdog's idle sentinel.
func TestRangeGet_ContextCancelReturnsPromptly(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-9/100")
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusPartialContent)

		if fl, ok := w.(http.Flusher); ok {
			_, _ = w.Write([]byte("AB"))
			fl.Flush()
		}

		<-r.Context().Done()
	}))
	defer srv.Close()

	// A large idle window ensures a prompt return can only be ctx cancellation.
	f := NewFetcher(srv.Client(), WithIdleReadTimeout(30*time.Second))

	ctx, cancel := context.WithCancel(context.Background())

	rc, err := f.RangeGet(ctx, srv.URL, 0, 9)
	if err != nil {
		t.Fatalf("RangeGet: %v", err)
	}

	defer func() { _ = rc.Close() }()

	time.AfterFunc(30*time.Millisecond, cancel)

	start := time.Now()

	_, err = io.ReadAll(rc)
	if err == nil {
		t.Fatal("expected an error after ctx cancellation")
	}

	if errors.Is(err, ErrDataPlaneIdle) {
		t.Errorf("ctx cancellation must not surface the idle sentinel, got %v", err)
	}

	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}

	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("read did not return promptly after cancel: %v", elapsed)
	}
}

func TestBlockURL(t *testing.T) {
	t.Helper()

	got, err := BlockURL("https://export.example.com")
	if err != nil {
		t.Fatalf("BlockURL: %v", err)
	}

	want := "https://export.example.com/api/v1/block"
	if got != want {
		t.Errorf("BlockURL: got %q, want %q", got, want)
	}
}

func TestFilesURL(t *testing.T) {
	t.Helper()

	got, err := FilesURL("https://export.example.com")
	if err != nil {
		t.Fatalf("FilesURL: %v", err)
	}

	want := "https://export.example.com/api/v1/files/"
	if got != want {
		t.Errorf("FilesURL: got %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------------------
// ErrExportUnauthorized classification and publish-hint tests
// ---------------------------------------------------------------------------

func TestExportStatusError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		code    int
		wantErr bool
	}{
		{name: "error: 401 wraps ErrExportUnauthorized", code: http.StatusUnauthorized, wantErr: true},
		{name: "error: 403 wraps ErrExportUnauthorized", code: http.StatusForbidden, wantErr: true},
		{name: "success: 500 is returned unwrapped", code: http.StatusInternalServerError},
		{name: "success: 200 is returned unwrapped", code: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := errors.New("underlying status error")
			got := exportStatusError(tt.code, base)

			if tt.wantErr {
				if !errors.Is(got, ErrExportUnauthorized) {
					t.Fatalf("exportStatusError(%d, ...) = %v, want wrapped ErrExportUnauthorized", tt.code, got)
				}

				if !errors.Is(got, base) {
					t.Fatalf("exportStatusError(%d, ...) lost the underlying error", tt.code)
				}

				return
			}

			if errors.Is(got, ErrExportUnauthorized) {
				t.Fatalf("exportStatusError(%d, ...) unexpectedly wraps ErrExportUnauthorized", tt.code)
			}

			if got != base {
				t.Fatalf("exportStatusError(%d, ...) = %v, want the base error returned unchanged", tt.code, got)
			}
		})
	}
}

func TestExportStatusError_NotFoundKeepsMessage(t *testing.T) {
	t.Parallel()

	base := errors.New("underlying status error")
	got := exportStatusError(http.StatusNotFound, base)

	if !errors.Is(got, ErrExportNotFound) || !errors.Is(got, base) {
		t.Fatalf("exportStatusError(404, ...) = %v, want ErrExportNotFound wrapping the base error", got)
	}

	if errors.Is(got, ErrExportUnauthorized) {
		t.Fatalf("exportStatusError(404, ...) unexpectedly wraps ErrExportUnauthorized")
	}

	if got.Error() != base.Error() {
		t.Fatalf("exportStatusError(404, ...) message = %q, want %q", got.Error(), base.Error())
	}
}

// unauthorizedServer returns an httptest.Server that answers every request
// (whatever method or path) with a 401, for exercising every Fetcher method's
// unauthorized-classification path uniformly.
func unauthorizedServer(t *testing.T) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(srv.Close)

	return srv
}

// TestFetcher_ClassifiesUnauthorized verifies that all five Fetcher methods
// classify a 401 response as ErrExportUnauthorized.
func TestFetcher_ClassifiesUnauthorized(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		call func(f *Fetcher, ctx context.Context, srv *httptest.Server) error
	}{
		{
			name: "success: HeadVolume classifies 401",
			call: func(f *Fetcher, ctx context.Context, srv *httptest.Server) error {
				blockURL, err := BlockURL(srv.URL)
				if err != nil {
					return err
				}

				_, err = f.HeadVolume(ctx, blockURL)

				return err
			},
		},
		{
			name: "success: RangeGet classifies 401",
			call: func(f *Fetcher, ctx context.Context, srv *httptest.Server) error {
				blockURL, err := BlockURL(srv.URL)
				if err != nil {
					return err
				}

				_, err = f.RangeGet(ctx, blockURL, 0, 1)

				return err
			},
		},
		{
			name: "success: ListDir classifies 401",
			call: func(f *Fetcher, ctx context.Context, srv *httptest.Server) error {
				filesURL, err := FilesURL(srv.URL)
				if err != nil {
					return err
				}

				return f.ListDir(ctx, filesURL, func(Item) error { return nil })
			},
		},
		{
			name: "success: SourceMD5 classifies 401",
			call: func(f *Fetcher, ctx context.Context, srv *httptest.Server) error {
				_, err := f.SourceMD5(ctx, srv.URL+"/api/v1/files/data.txt", 4)

				return err
			},
		},
		{
			name: "success: GetFile classifies 401",
			call: func(f *Fetcher, ctx context.Context, srv *httptest.Server) error {
				_, err := f.GetFile(ctx, srv.URL+"/api/v1/files/data.txt")

				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := unauthorizedServer(t)
			f := NewFetcher(srv.Client())

			err := tt.call(f, context.Background(), srv)
			if !errors.Is(err, ErrExportUnauthorized) {
				t.Fatalf("error = %v, want wrapped ErrExportUnauthorized", err)
			}
		})
	}
}

// TestFetcher_PublishHintOnlyWhenEnabled verifies the actionable bearer-token
// hint is appended to ErrExportUnauthorized only when the Fetcher was built with
// WithPublishUnauthorizedHint, and absent otherwise (the in-cluster path must
// never advertise an Ingress-specific remedy).
func TestFetcher_PublishHintOnlyWhenEnabled(t *testing.T) {
	t.Parallel()

	const hintSubstring = "--publish streams through the Ingress endpoint"

	tests := []struct {
		name     string
		opts     []FetcherOption
		wantHint bool
	}{
		{name: "success: hint absent by default"},
		{
			name:     "success: hint present when WithPublishUnauthorizedHint is set",
			opts:     []FetcherOption{WithPublishUnauthorizedHint()},
			wantHint: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := unauthorizedServer(t)
			f := NewFetcher(srv.Client(), tt.opts...)

			blockURL, err := BlockURL(srv.URL)
			if err != nil {
				t.Fatalf("BlockURL: %v", err)
			}

			_, err = f.HeadVolume(context.Background(), blockURL)
			if !errors.Is(err, ErrExportUnauthorized) {
				t.Fatalf("error = %v, want wrapped ErrExportUnauthorized", err)
			}

			gotHint := strings.Contains(err.Error(), hintSubstring)
			if gotHint != tt.wantHint {
				t.Fatalf("hint present = %v, want %v (error: %v)", gotHint, tt.wantHint, err)
			}
		})
	}
}

// TestOpenStream_FirstRequestCarriesNoRange pins the shape of the first request
// of a transfer: no Range header at all, and the whole object in the answer. The
// producer's declared length comes back with the body because a caller that
// streams into a file needs it to tell a complete transfer from a truncated one.
func TestOpenStream_FirstRequestCarriesNoRange(t *testing.T) {
	var gotRange string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRange = r.Header.Get("Range")
		http.ServeContent(w, r, "data.img", time.Time{}, bytes.NewReader(blockData))
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	rc, declared, err := f.OpenStream(context.Background(), srv.URL, 0)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}

	defer func() { _ = rc.Close() }()

	if gotRange != "" {
		t.Fatalf("first request carried Range %q, want none", gotRange)
	}

	if declared != int64(len(blockData)) {
		t.Fatalf("declared length = %d, want %d", declared, len(blockData))
	}

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if !bytes.Equal(got, blockData) {
		t.Fatalf("body = %q, want %q", got, blockData)
	}
}

// TestOpenStream_FirstRequestServesAnEmptyObject holds http.ServeContent — the
// handler both exporters serve files and the block device through — to the
// carve-out OpenStream's first request relies on: a zero-length object comes back
// as an ordinary empty 200, so an empty file in a tree is an ordinary transfer of
// nothing rather than a failure.
func TestOpenStream_FirstRequestServesAnEmptyObject(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "empty.bin", time.Time{}, bytes.NewReader(nil))
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	rc, declared, err := f.OpenStream(context.Background(), srv.URL, 0)
	if err != nil {
		t.Fatalf("OpenStream on an empty object: %v", err)
	}

	defer func() { _ = rc.Close() }()

	if declared != 0 {
		t.Fatalf("declared length = %d, want 0", declared)
	}

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if len(got) != 0 {
		t.Fatalf("body = %q, want empty", got)
	}
}

// TestOpenStream_FirstRequestSurvivesAProducerIgnoringRanges pins the other half
// of the same decision: the first request must succeed against a producer that
// only ever answers 200. Requiring 206 from the start would break every transfer
// against such a producer, including the ones that never break at all.
func TestOpenStream_FirstRequestSurvivesAProducerIgnoringRanges(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(blockData)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(blockData)
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	rc, declared, err := f.OpenStream(context.Background(), srv.URL, 0)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}

	defer func() { _ = rc.Close() }()

	if declared != int64(len(blockData)) {
		t.Fatalf("declared length = %d, want %d", declared, len(blockData))
	}
}

// TestOpenStream_ResumeRejectsWholeObjectAnswer covers the failure that would
// otherwise be silent: a producer (or a proxy) that ignores the Range header
// answers 200 with the object from offset zero, and a caller appending that body
// at its resume offset ends up with a file nothing later complains about.
func TestOpenStream_ResumeRejectsWholeObjectAnswer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(blockData)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(blockData)
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	_, _, err := f.OpenStream(context.Background(), srv.URL, 10)
	if !errors.Is(err, ErrRangeIgnored) {
		t.Fatalf("error = %v, want wrapped ErrRangeIgnored", err)
	}
}

// TestOpenStream_ResumeReportsTotalFromContentRange asserts a resumed request
// returns the bytes from its offset onwards and learns the whole object's length
// from Content-Range, which is the only place a 206 states it.
func TestOpenStream_ResumeReportsTotalFromContentRange(t *testing.T) {
	var gotRange string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRange = r.Header.Get("Range")
		http.ServeContent(w, r, "data.img", time.Time{}, bytes.NewReader(blockData))
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	rc, declared, err := f.OpenStream(context.Background(), srv.URL, 10)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}

	defer func() { _ = rc.Close() }()

	if gotRange != "bytes=10-" {
		t.Fatalf("resume request carried Range %q, want %q", gotRange, "bytes=10-")
	}

	if declared != int64(len(blockData)) {
		t.Fatalf("declared length = %d, want %d", declared, len(blockData))
	}

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if !bytes.Equal(got, blockData[10:]) {
		t.Fatalf("body = %q, want %q", got, blockData[10:])
	}
}

// TestOpenStream_ResumeRequiresContentRangeStartingAtTheResumeOffset covers a
// 206 whose body starts somewhere else: its bytes belong at an offset the caller
// did not ask about, so writing them where the caller is would corrupt the
// destination just as surely as a 200 would.
func TestOpenStream_ResumeRequiresContentRangeStartingAtTheResumeOffset(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 4-%d/%d", len(blockData)-1, len(blockData)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(blockData[4:])
	}))
	defer srv.Close()

	f := NewFetcher(http.DefaultClient)

	_, _, err := f.OpenStream(context.Background(), srv.URL, 10)
	if !errors.Is(err, ErrContentRangeMismatch) {
		t.Fatalf("error = %v, want wrapped ErrContentRangeMismatch", err)
	}
}

// TestOpenStream_ResumeClassifiesUnauthorized keeps the resume path's refusals
// classified like every other request of this package: a rejected credential is
// fatal, and a retry loop that could not recognize it would spend a whole budget
// on it.
func TestOpenStream_ResumeClassifiesUnauthorized(t *testing.T) {
	srv := unauthorizedServer(t)

	f := NewFetcher(srv.Client())

	blockURL, err := BlockURL(srv.URL)
	if err != nil {
		t.Fatalf("BlockURL: %v", err)
	}

	_, _, err = f.OpenStream(context.Background(), blockURL, 10)
	if !errors.Is(err, ErrExportUnauthorized) {
		t.Fatalf("error = %v, want wrapped ErrExportUnauthorized", err)
	}
}

// refusalExplanation is what the exporters put in the body of a refusal: one line
// of plain text through net/http's Error helper, naming the cause.
const refusalExplanation = "VolumeMode: Filesystem. Not supported downloading raw block."

// TestStatusExplanation_EveryRefusalCarriesWhatTheProducerSaid walks ALL SIX
// places this package turns an HTTP status into an error and holds each to the
// rule: a refusal carries the producer's own explanation, because the status
// names the class of failure and only the body names the cause.
//
// Six rows rather than one, deliberately. Each place builds its own error, and a
// place that stops carrying the explanation — by closing the body first, say —
// goes on returning a perfectly plausible error that simply says less. Only a row
// per place notices. The two HEAD rows pin the opposite expectation for the same
// reason: their absence of a body is a documented property, not an oversight to
// be "fixed" later.
func TestStatusExplanation_EveryRefusalCarriesWhatTheProducerSaid(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, refusalExplanation, http.StatusBadRequest)
	}))
	defer srv.Close()

	for _, tt := range refusalCalls() {
		t.Run(tt.name, func(t *testing.T) {
			f := NewFetcher(srv.Client())

			err := tt.call(f, srv.URL)
			if err == nil {
				t.Fatal("expected an error for a 400 response, got nil")
			}

			if !strings.Contains(err.Error(), "400 Bad Request") {
				t.Fatalf("error does not name the status: %v", err)
			}

			if got := strings.Contains(err.Error(), refusalExplanation); got != tt.wantExplanation {
				t.Fatalf("explanation present = %v, want %v (error: %v)", got, tt.wantExplanation, err)
			}
		})
	}
}

// refusalCall is one place this package turns an HTTP status into an error.
type refusalCall struct {
	name            string
	call            func(f *Fetcher, baseURL string) error
	wantExplanation bool
}

// refusalCalls enumerates every such place. TestStatusExplanation_EveryRefusalSiteIsCovered
// holds this list to the file it describes.
func refusalCalls() []refusalCall {
	return []refusalCall{
		{
			name: "GET a stream from the start",
			call: func(f *Fetcher, baseURL string) error {
				_, _, err := f.OpenStream(context.Background(), baseURL, 0)
				return err
			},
			wantExplanation: true,
		},
		{
			name: "GET a stream resumed from an offset",
			call: func(f *Fetcher, baseURL string) error {
				_, _, err := f.OpenStream(context.Background(), baseURL, 10)
				return err
			},
			wantExplanation: true,
		},
		{
			name: "GET a bounded range",
			call: func(f *Fetcher, baseURL string) error {
				_, err := f.RangeGet(context.Background(), baseURL, 0, 9)
				return err
			},
			wantExplanation: true,
		},
		{
			name: "GET a directory listing",
			call: func(f *Fetcher, baseURL string) error {
				return f.ListDir(context.Background(), baseURL+"/", func(Item) error { return nil })
			},
			wantExplanation: true,
		},
		{
			name: "HEAD the volume",
			call: func(f *Fetcher, baseURL string) error {
				_, err := f.HeadVolume(context.Background(), baseURL)
				return err
			},
			// A HEAD response carries no body at all, so there is nothing to
			// quote: net/http discards it, however the producer wrote it.
			wantExplanation: false,
		},
		{
			name: "HEAD the source hash",
			call: func(f *Fetcher, baseURL string) error {
				_, err := f.SourceMD5(context.Background(), baseURL, 1)
				return err
			},
			wantExplanation: false,
		},
	}
}

// TestStatusExplanation_EveryRefusalSiteIsCovered keeps the list above honest as
// this file changes, and it is written around the regression that a list of
// examples cannot catch by itself: a refusal site added tomorrow that never asks
// for an explanation would leave every assertion above passing, because the
// assertions only know the sites they already name.
//
// So it counts two things and requires both to agree:
//
//   - exportStatusError is the one place this package classifies an HTTP status,
//     so its call sites ARE the refusal sites. Every one of them must ask for the
//     producer's explanation, or a status is being turned into an error without
//     the half of it the caller can act on;
//   - each of those sites must have an entry in refusalCalls, so its behaviour is
//     actually exercised rather than merely counted.
//
// LIMIT, named because the counter reads like it proves more than it does: it
// keys on exportStatusError. A future site that formats resp.Status into an error
// WITHOUT going through it is invisible here — that would also drop the 401/403
// classification, so it is a different and louder bug, but this guard is not the
// one that would catch it.
//
// Not every status this package turns into an error is a refusal: a 200 answer to
// a resumed request becomes ErrRangeIgnored and deliberately carries no
// explanation, because that body is the object itself rather than a reason. It
// does not go through exportStatusError and is not counted here.
//
// It reads the file from disk, so it sees the working tree rather than whatever a
// build overlay substituted: a mutation probe run through "go test -overlay" does
// not reach it, and proving it can fail means editing the file for real.
func TestStatusExplanation_EveryRefusalSiteIsCovered(t *testing.T) {
	source, err := os.ReadFile("http.go")
	if err != nil {
		t.Fatalf("read http.go: %v", err)
	}

	explained, classified := 0, 0

	for _, line := range strings.Split(string(source), "\n") {
		trimmed := strings.TrimSpace(line)

		// Comments mention both by name, and the two definitions are not calls.
		if strings.HasPrefix(trimmed, "//") || strings.HasPrefix(trimmed, "func ") {
			continue
		}

		explained += strings.Count(line, "f.statusExplanation(")
		classified += strings.Count(line, "exportStatusError(")
	}

	t.Logf("http.go: %d refusals classified, %d of them explained; refusalCalls lists %d",
		classified, explained, len(refusalCalls()))

	if classified != explained {
		t.Fatalf("http.go turns a status into an error in %d places but asks for the producer's "+
			"explanation in %d: a refusal that reports only its status tells the caller nothing "+
			"it can act on", classified, explained)
	}

	if explained != len(refusalCalls()) {
		t.Fatalf("http.go asks for a producer explanation in %d places but refusalCalls lists %d: "+
			"give the new place an entry (or drop the stale one), so it is exercised and not just counted",
			explained, len(refusalCalls()))
	}
}

// TestStatusExplanation_StopsWaitingForABodyThatNeverArrives holds the read of a
// refusal's body to the same idle watchdog every other body this package touches
// runs under. There is no overall deadline on this path by design (volume
// transfers are long), so a producer that sends a status and then goes quiet
// without closing the connection — the exact shape the watchdog exists for —
// would otherwise hang the client inside the code that is trying to REPORT a
// failure.
func TestStatusExplanation_StopsWaitingForABodyThatNeverArrives(t *testing.T) {
	release := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "128")
		w.WriteHeader(http.StatusBadRequest)
		w.(http.Flusher).Flush()

		// Status sent, body never written, connection held open.
		<-release
	}))

	// Registered first so it runs LAST: httptest's Close waits for outstanding
	// handlers, and this one only returns once release is closed.
	defer srv.Close()
	defer close(release)

	f := NewFetcher(srv.Client(), WithIdleReadTimeout(50*time.Millisecond))

	done := make(chan error, 1)

	go func() {
		_, _, err := f.OpenStream(context.Background(), srv.URL, 0)
		done <- err
	}()

	// Bounded in time rather than by waiting for the call: an unbounded read does
	// not fail an assertion, it never reaches one.
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error for a 400 response, got nil")
		}

		if !strings.Contains(err.Error(), "400 Bad Request") {
			t.Fatalf("error does not name the status: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the refusal never came back: reading the producer's explanation has no time bound")
	}
}

func TestFetcher_PublishNotFoundHint(t *testing.T) {
	t.Parallel()

	const hint = "pass --publish-port"

	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)

	blockURL, err := BlockURL(srv.URL)
	if err != nil {
		t.Fatalf("BlockURL: %v", err)
	}

	tests := []struct {
		name     string
		opts     []FetcherOption
		wantHint bool
	}{
		{name: "hint absent by default"},
		{name: "hint present when set", opts: []FetcherOption{WithPublishNotFoundHint(hint)}, wantHint: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := NewFetcher(srv.Client(), tt.opts...).HeadVolume(context.Background(), blockURL)
			if !errors.Is(err, ErrExportNotFound) {
				t.Fatalf("error = %v, want ErrExportNotFound", err)
			}

			if errors.Is(err, ErrExportUnauthorized) {
				t.Fatalf("error = %v, must not classify as ErrExportUnauthorized", err)
			}

			if got := strings.Contains(err.Error(), hint); got != tt.wantHint {
				t.Fatalf("hint present = %v, want %v (error: %v)", got, tt.wantHint, err)
			}

			if !tt.wantHint && !strings.HasPrefix(err.Error(), "HEAD ") {
				t.Fatalf("error = %q, the message of a plain 404 must stay unchanged", err)
			}
		})
	}
}
