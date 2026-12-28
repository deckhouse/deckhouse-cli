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

// Package dataplane provides the transport half of a volume transfer, shared by
// every d8 command that moves volume bytes: a typed client for the data-exporter
// API, a classifier that decides which transport failures are worth another try,
// and the bounded retry-with-resume policy built on top of them.
//
// The data-exporter API has two endpoints: api/v1/block (block volumes served via
// http.ServeContent with Range support) and api/v1/files (filesystem volumes:
// trailing-slash paths return a JSON directory listing; other paths stream file
// bytes).
//
// It deliberately knows nothing about snapshots, chunk geometry, part files or
// any other caller-specific framing: control-plane concerns (resolving a
// DataExport, waiting for it to become ready, run-owner annotations) live with
// their commands, which import this package rather than the other way round.
package dataplane

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pkgerrors "github.com/pkg/errors"
)

// Doer executes a single HTTP request and returns the response. *http.Client
// satisfies it directly, and so does the pinned per-origin client the snapshot
// commands build (internal/snapshot/transport.PersistentHTTPClient, which has
// both Do and HTTPDo).
//
// internal/saferequest/client.SafeClient does NOT satisfy it: its only request
// method is HTTPDo, and it has no Do at all. A caller holding a SafeClient — the
// d8 data commands do — therefore needs an adapter, not a direct assignment, and
// DoerFunc below is that adapter.
type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// DoerFunc adapts a plain request function to Doer, so a client whose request
// method is named something other than Do (SafeClient.HTTPDo) reaches a Fetcher
// without a bespoke wrapper type per caller.
type DoerFunc func(req *http.Request) (*http.Response, error)

// Do implements Doer.
func (d DoerFunc) Do(req *http.Request) (*http.Response, error) {
	return d(req)
}

// ErrContentRangeMismatch is returned when a 206 response's Content-Range header does not
// cover the byte range the caller requested, so the body must not be trusted at the
// caller's intended offset.
var ErrContentRangeMismatch = errors.New("server Content-Range does not match requested range")

// ErrRangeIgnored is returned when a request that carried a Range header asking to
// continue from a non-zero offset is answered with 200 OK — the whole object from
// offset zero — instead of 206 Partial Content. The body is then not the
// continuation the caller asked for, so writing it at the caller's resume offset
// would corrupt the destination.
var ErrRangeIgnored = errors.New("server ignored the Range header and returned the whole object")

// ErrExportUnauthorized classifies a 401/403 from the data-exporter endpoint.
// On the public (Ingress) path this is the expected outcome for a
// certificate-authenticated kubeconfig: Ingress terminates TLS with its own
// certificate and does not forward the client certificate to the exporter pod, so
// only bearer-token kubeconfigs authenticate through it.
var ErrExportUnauthorized = errors.New("data exporter rejected the request as unauthorized")

// ErrExportNotFound classifies a 404 from the data-exporter endpoint.
var ErrExportNotFound = errors.New("data exporter endpoint answered not found")

// exportStatusError wraps err with ErrExportUnauthorized when the HTTP status
// indicates an authentication or authorization failure, and classifies a 404 as
// ErrExportNotFound without changing the message, so callers can classify it with
// errors.Is instead of matching on message text.
func exportStatusError(code int, err error) error {
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("%w: %w", ErrExportUnauthorized, err)
	case http.StatusNotFound:
		return classifiedError{class: ErrExportNotFound, err: err}
	}

	return err
}

type classifiedError struct {
	class error
	err   error
}

func (e classifiedError) Error() string { return e.err.Error() }

func (e classifiedError) Unwrap() []error { return []error{e.class, e.err} }

// statusExplanationLimit bounds how much of a refused response's body reaches the
// error message. The exporters answer a refusal with one line of plain text
// (net/http's Error helper), so this is generous; the bound is here because the
// body is whatever the far end sent, not necessarily what this client expects.
const statusExplanationLimit = 1000

// statusExplanation returns what the producer SAID about a refusal, ready to be
// appended to an error message (": <what it said>", or "" when it said nothing
// usable). The status alone names the class of failure; the body names the cause,
// and for these endpoints the cause is usually the only thing the caller can act
// on — the wrong volume mode, or a path that is not there. A HEAD response has no
// body and yields "", which is why every caller can use this unconditionally
// (TestStatusExplanation_EveryRefusalCarriesWhatTheProducerSaid holds all six
// refusals to both halves of that).
//
// TWO RULES FOR CALLERS, and each of them is a way to lose the explanation
// silently — the error still gets built, it just says less:
//
//   - call this BEFORE closing the response. A closed body reads as an error,
//     which lands in the "said nothing usable" branch below;
//   - call it while the request's context is still live, for the same reason.
//
// The read runs under this Fetcher's idle watchdog rather than against the raw
// body. This path has no overall deadline by design — volume transfers are long
// — so a producer that sends a status and then goes quiet without closing the
// connection would otherwise hang the client inside the code that is reporting a
// failure. When the watchdog trips, the read fails and the error carries the
// status alone: strictly what it carried before an explanation was ever read.
//
// The body is consumed here; the body of a refusal is not read anywhere else.
func (f *Fetcher) statusExplanation(ctx context.Context, resp *http.Response) string {
	body, err := io.ReadAll(io.LimitReader(f.guardBody(ctx, resp.Body), statusExplanationLimit))
	if err != nil {
		return ""
	}

	explanation := strings.TrimSpace(string(body))
	if explanation == "" {
		return ""
	}

	return ": " + explanation
}

// ErrDataPlaneIdle is reported by a Fetcher-issued response body when no bytes
// arrive for the configured idle window (see idleReadCloser). The data plane
// deliberately runs without an overall request deadline — volume transfers are
// long — so a TCP connection that stops delivering bytes WITHOUT erroring
// (NAT/LB half-close, wedged exporter pod) would otherwise block a Read (and the
// whole download) forever. It is wrapped with %w so the chunk/file
// retry+resume machinery treats a silent stall as an ordinary fetch error.
var ErrDataPlaneIdle = errors.New("data-plane read stalled: no bytes within idle timeout")

// DefaultIdleReadTimeout is the conservative default idle window applied to every
// data-plane response body a Fetcher hands out or consumes. It bounds how long a
// single Read may block WITHOUT receiving any bytes; it is not an overall
// transfer deadline, so a slow-but-flowing stream is never aborted. Override per
// Fetcher with WithIdleReadTimeout (tests use a short window).
const DefaultIdleReadTimeout = 2 * time.Minute

const (
	sourceHashHeader            = "X-Attribute-Hash-Md5"
	sourceHashMinimumThroughput = int64(1 << 20)
	sourceHashTimeoutFloor      = 5 * time.Minute
	sourceHashTimeoutSlack      = 1 * time.Minute
)

// SourceHashTimeoutCeiling caps the size-derived budget SourceMD5 allows a
// producer for hashing one file. Transports dedicated to source-hash requests
// size their own response-header timeout from it, so it is exported.
const SourceHashTimeoutCeiling = 7 * 24 * time.Hour

// Fetcher wraps a Doer and exposes typed methods for the data-exporter HTTP API.
type Fetcher struct {
	doer                    Doer
	sourceHashDoer          Doer
	idleTimeout             time.Duration
	sourceHashTimeout       func(size int64) time.Duration
	publishUnauthorizedHint bool
	publishNotFoundHint     string
}

// FetcherOption customizes a Fetcher at construction time.
type FetcherOption func(*Fetcher)

// WithIdleReadTimeout sets the idle-read watchdog window for response bodies this
// Fetcher issues. A value <= 0 disables the watchdog (bodies are returned
// unwrapped). When unset, DefaultIdleReadTimeout applies.
func WithIdleReadTimeout(d time.Duration) FetcherOption {
	return func(f *Fetcher) { f.idleTimeout = d }
}

// WithSourceHashDoer sets the transport used for source-hash HEAD requests.
// Production uses a separate transport because source hashing may legitimately
// take longer than the ordinary data-plane response-header timeout.
func WithSourceHashDoer(doer Doer) FetcherOption {
	return func(f *Fetcher) {
		if doer != nil {
			f.sourceHashDoer = doer
		}
	}
}

// WithPublishUnauthorizedHint makes this Fetcher append an actionable hint to
// ErrExportUnauthorized failures. Only the publish path sets it, so the in-cluster
// path never advertises an Ingress-specific remedy.
func WithPublishUnauthorizedHint() FetcherOption {
	return func(f *Fetcher) { f.publishUnauthorizedHint = true }
}

// WithPublishNotFoundHint makes this Fetcher append hint to ErrExportNotFound failures.
func WithPublishNotFoundHint(hint string) FetcherOption {
	return func(f *Fetcher) { f.publishNotFoundHint = hint }
}

// NewFetcher creates a Fetcher backed by the given Doer. Unless overridden via
// WithIdleReadTimeout, response bodies carry an idle-read watchdog with
// DefaultIdleReadTimeout.
func NewFetcher(doer Doer, opts ...FetcherOption) *Fetcher {
	f := &Fetcher{
		doer:              doer,
		sourceHashDoer:    doer,
		idleTimeout:       DefaultIdleReadTimeout,
		sourceHashTimeout: sourceHashTimeout,
	}
	for _, opt := range opts {
		opt(f)
	}

	return f
}

// guardBody wraps body in an idle-read watchdog unless the watchdog is disabled
// (idleTimeout <= 0), in which case the raw body is returned unchanged.
func (f *Fetcher) guardBody(ctx context.Context, body io.ReadCloser) io.ReadCloser {
	if f.idleTimeout <= 0 {
		return body
	}

	return newIdleReadCloser(ctx, body, f.idleTimeout)
}

// hintPublish appends an actionable hint to err when it classifies as
// ErrExportUnauthorized and this Fetcher was built with WithPublishUnauthorizedHint,
// or as ErrExportNotFound and it was built with WithPublishNotFoundHint;
// otherwise err is returned unchanged.
func (f *Fetcher) hintPublish(err error) error {
	switch {
	case err == nil:
		return nil
	case f.publishUnauthorizedHint && errors.Is(err, ErrExportUnauthorized):
		return fmt.Errorf("%w; --publish streams through the Ingress endpoint, which only accepts "+
			"a bearer-token kubeconfig (a certificate-based kubeconfig is rejected). Rerun without "+
			"--publish to use the in-cluster endpoint.", err)
	case f.publishNotFoundHint != "" && errors.Is(err, ErrExportNotFound):
		return fmt.Errorf("%w; %s", err, f.publishNotFoundHint)
	}

	return err
}

// BlockURL returns the block-volume endpoint for a DataExport base URL.
// The block volume is served at api/v1/block.
func BlockURL(baseURL string) (string, error) {
	endpoint, err := url.JoinPath(baseURL, "api/v1/block")
	return endpoint, pkgerrors.WithMessage(err, "build block endpoint URL")
}

// FilesURL returns the filesystem root-listing endpoint for a DataExport base URL.
// The trailing slash instructs the server to return a directory listing.
func FilesURL(baseURL string) (string, error) {
	u, err := url.JoinPath(baseURL, "api/v1/files")
	if err != nil {
		return "", fmt.Errorf("build filesystem endpoint URL: %w", err)
	}

	if len(u) == 0 || u[len(u)-1] != '/' {
		u += "/"
	}

	return u, nil
}

// HeadVolume issues a HEAD request to blockURL and returns the total content length in bytes.
func (f *Fetcher) HeadVolume(ctx context.Context, blockURL string) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, blockURL, nil)
	if err != nil {
		return 0, fmt.Errorf("build HEAD request: %w", err)
	}

	resp, err := f.doer.Do(req)
	if err != nil {
		return 0, fmt.Errorf("HEAD %s: %w", blockURL, err)
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		statusErr := exportStatusError(resp.StatusCode,
			fmt.Errorf("HEAD %s: unexpected status %s%s", blockURL, resp.Status, f.statusExplanation(ctx, resp)))

		return 0, f.hintPublish(statusErr)
	}

	if resp.ContentLength < 0 {
		return 0, fmt.Errorf("HEAD %s: Content-Length header absent or negative", blockURL)
	}

	return resp.ContentLength, nil
}

// RangeGet issues a GET request with a Range: bytes=start-end header to blockURL and
// returns the response body. The caller must close the returned ReadCloser.
// Returns an error unless the server responds with 206 Partial Content AND its
// Content-Range header confirms the returned body actually covers [start, end]: the
// block exporter (storage-volume-data-manager images/data-exporter/internal/export_block/
// handler.go HandleGetMethod) serves the block device via stdlib http.ServeContent, which
// always sets Content-Range on a 206 response, so a missing or mismatched header means a
// misbehaving server/proxy returned bytes from the wrong offset (or the whole object) and
// must not be trusted at the caller's intended offset.
func (f *Fetcher) RangeGet(ctx context.Context, blockURL string, start, end int64) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, blockURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build GET request: %w", err)
	}

	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))

	resp, err := f.doer.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET %s: %w", blockURL, err)
	}

	if resp.StatusCode != http.StatusPartialContent {
		// The explanation is read BEFORE the body is closed, and the order is
		// the whole point: a closed body reads as an error, and this would
		// quietly report the status alone.
		statusErr := exportStatusError(resp.StatusCode,
			fmt.Errorf("GET %s (range %d-%d): expected 206, got %s%s",
				blockURL, start, end, resp.Status, f.statusExplanation(ctx, resp)))

		_ = resp.Body.Close()

		return nil, f.hintPublish(statusErr)
	}

	if err := validateContentRange(resp.Header.Get("Content-Range"), start, end); err != nil {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("GET %s (range %d-%d): %w", blockURL, start, end, err)
	}

	return f.guardBody(ctx, resp.Body), nil
}

// validateContentRange checks that a 206 response's Content-Range header value confirms
// the body covers exactly the requested [start, end] byte range (RFC 9110 §14.4,
// "bytes start-end/total"; total is "*" when the complete length is unknown). It fails
// closed: an absent or malformed header, a start/end that differs from what was
// requested, or a present total that cannot possibly hold byte end are all rejected as
// ErrContentRangeMismatch, since any of them means the body cannot be trusted at the
// caller's intended offset.
func validateContentRange(header string, start, end int64) error {
	if header == "" {
		return fmt.Errorf("%w: 206 response has no Content-Range header", ErrContentRangeMismatch)
	}

	gotStart, gotEnd, total, err := parseContentRange(header)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrContentRangeMismatch, err)
	}

	if gotStart != start || gotEnd != end {
		return fmt.Errorf("%w: requested bytes %d-%d, server returned Content-Range %q",
			ErrContentRangeMismatch, start, end, header)
	}

	if total >= 0 && total <= end {
		return fmt.Errorf("%w: Content-Range %q reports total %d not greater than end %d",
			ErrContentRangeMismatch, header, total, end)
	}

	return nil
}

// parseContentRange parses a "bytes start-end/total" Content-Range header value.
// The returned total is -1 when the server sent "*" for an unknown complete length.
func parseContentRange(header string) (int64, int64, int64, error) {
	const unitPrefix = "bytes "

	spec, ok := strings.CutPrefix(header, unitPrefix)
	if !ok {
		return 0, 0, 0, fmt.Errorf("unsupported Content-Range unit in %q", header)
	}

	rangePart, totalPart, ok := strings.Cut(spec, "/")
	if !ok {
		return 0, 0, 0, fmt.Errorf("missing total in Content-Range %q", header)
	}

	startPart, endPart, ok := strings.Cut(rangePart, "-")
	if !ok {
		return 0, 0, 0, fmt.Errorf("missing '-' in Content-Range %q", header)
	}

	start, err := strconv.ParseInt(startPart, 10, 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse start in Content-Range %q: %w", header, err)
	}

	end, err := strconv.ParseInt(endPart, 10, 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse end in Content-Range %q: %w", header, err)
	}

	if totalPart == "*" {
		return start, end, -1, nil
	}

	total, err := strconv.ParseInt(totalPart, 10, 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse total in Content-Range %q: %w", header, err)
	}

	return start, end, total, nil
}

// Item is one entry returned by the data-exporter filesystem listing API.
type Item struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	URI        string         `json:"uri"`
	TargetPath string         `json:"targetPath,omitempty"`
	Attributes map[string]any `json:"attributes"`
}

// ListDir GETs filesURL (which must end with a trailing slash for directory
// semantics), requests only the inexpensive stat attributes, and calls yield
// once per stream-decoded directory entry. It retains only the current item, so
// a flat directory's memory use is independent of its entry count. Source hashes
// are fetched separately after each regular file's declared size is known because
// the producer computes hash.md5 synchronously before emitting that listing item.
func (f *Fetcher) ListDir(ctx context.Context, filesURL string, yield func(Item) error) error {
	reqURL, err := withAttributes(filesURL, "stat")
	if err != nil {
		return fmt.Errorf("build listing URL for %s: %w", filesURL, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return fmt.Errorf("build GET request: %w", err)
	}

	resp, err := f.doer.Do(req)
	if err != nil {
		return fmt.Errorf("GET %s: %w", filesURL, err)
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		statusErr := exportStatusError(resp.StatusCode,
			fmt.Errorf("GET %s: unexpected status %s%s", filesURL, resp.Status, f.statusExplanation(ctx, resp)))

		return f.hintPublish(statusErr)
	}

	// Guard the bounded listing body too: a stalled listing must not hang the
	// run any more than a stalled data stream. Closing the watchdog stops its
	// timer; the underlying resp.Body is still closed by the defer above.
	body := f.guardBody(ctx, resp.Body)

	defer func() { _ = body.Close() }()

	if err := decodeItems(body, yield); err != nil {
		return fmt.Errorf("decode listing from %s: %w", filesURL, err)
	}

	return nil
}

// SourceMD5 retrieves the producer-computed plaintext MD5 for one regular file
// through the filesystem exporter's HEAD attribute contract. The producer must
// read the complete source file before it can send this response header, so the
// request uses an overall size-derived deadline rather than the transfer body's
// progress-based idle watchdog.
//
// The budget assumes the source can be hashed at no less than 1 MiB/s, adds one
// minute of fixed scheduling slack, floors small or unknown sizes at five
// minutes, and caps untrusted declared sizes at seven days. It is finite for
// every int64 size. An empty result means an older exporter returned 200 without
// the optional hash header.
func (f *Fetcher) SourceMD5(ctx context.Context, fileURL string, size int64) (string, error) {
	reqURL, err := withAttributes(fileURL, "hash.md5")
	if err != nil {
		return "", fmt.Errorf("build source-hash URL for %s: %w", fileURL, err)
	}

	timeout := f.sourceHashTimeout(size)

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodHead, reqURL, nil)
	if err != nil {
		return "", fmt.Errorf("build source-hash HEAD request: %w", err)
	}

	resp, err := f.sourceHashDoer.Do(req)
	if err != nil {
		if ctxErr := reqCtx.Err(); ctxErr != nil {
			return "", fmt.Errorf("HEAD source hash for %s after %s: %w", fileURL, timeout, ctxErr)
		}

		return "", fmt.Errorf("HEAD source hash for %s: %w", fileURL, err)
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		statusErr := exportStatusError(resp.StatusCode,
			fmt.Errorf("HEAD source hash for %s: unexpected status %s%s", fileURL, resp.Status, f.statusExplanation(reqCtx, resp)))

		return "", f.hintPublish(statusErr)
	}

	return resp.Header.Get(sourceHashHeader), nil
}

func sourceHashTimeout(size int64) time.Duration {
	if size <= 0 {
		return sourceHashTimeoutFloor
	}

	seconds := size / sourceHashMinimumThroughput
	if size%sourceHashMinimumThroughput != 0 {
		seconds++
	}

	maxSeconds := int64((SourceHashTimeoutCeiling - sourceHashTimeoutSlack) / time.Second)
	if seconds >= maxSeconds {
		return SourceHashTimeoutCeiling
	}

	timeout := time.Duration(seconds)*time.Second + sourceHashTimeoutSlack
	if timeout < sourceHashTimeoutFloor {
		return sourceHashTimeoutFloor
	}

	return timeout
}

// GetFile GETs fileURL and returns the response body for streaming.
// The caller must close the returned ReadCloser. It is OpenStream from offset
// zero for a caller with no use for the declared length.
func (f *Fetcher) GetFile(ctx context.Context, fileURL string) (io.ReadCloser, error) {
	body, _, err := f.OpenStream(ctx, fileURL, 0)

	return body, err
}

// OpenStream GETs the byte range [from, end of object] from rawURL and returns the
// body together with the length the producer declares for the WHOLE object, or -1
// when it declares none. The caller must close the returned ReadCloser.
//
// It is the resume primitive of this package, and what separates it from RangeGet
// is what the caller must already know: RangeGet serves a caller holding the
// object's size and cutting it into bounded chunks, while a caller resuming ONE
// stream knows only how far it got, asks for "the rest", and learns the size from
// the answer.
//
// from == 0 is sent WITHOUT a Range header, and that is deliberate rather than an
// omission:
//
//   - a producer with no range support at all still serves the whole object on a
//     plain GET, so a transfer that never breaks keeps working against it. Only
//     resuming needs ranges, and only a transfer that already broke pays for
//     their absence;
//   - it also keeps every EMPTY object out of the disagreement about what a byte
//     range even means for a zero-length representation. Go's http.ServeContent,
//     which both exporters serve files and the block device through, carves that
//     case out and answers 200 (net/http/fs.go handles errNoOverlap with size 0
//     that way, and TestOpenStream_FirstRequestServesAnEmptyObject holds it to
//     it), while a producer reading RFC 9110 literally has nothing to satisfy and
//     answers 416. At offset zero there is nothing to gain by depending on which
//     of the two is in front of us.
//
// from > 0 requires 206 whose Content-Range starts exactly at from. A 200 answer
// there is ErrRangeIgnored, never a body to append: it is the whole object from
// offset zero, and appending it to what is already on disk corrupts the
// destination silently — the one failure of this family that leaves nothing to
// find later.
func (f *Fetcher) OpenStream(ctx context.Context, rawURL string, from int64) (io.ReadCloser, int64, error) {
	if from < 0 {
		return nil, 0, fmt.Errorf("GET %s: negative resume offset %d", rawURL, from)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("build GET request: %w", err)
	}

	if from > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", from))
	}

	resp, err := f.doer.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("GET %s: %w", rawURL, err)
	}

	declared, err := f.streamLength(ctx, resp, rawURL, from)
	if err != nil {
		_ = resp.Body.Close()

		return nil, 0, err
	}

	return f.guardBody(ctx, resp.Body), declared, nil
}

// streamLength validates one OpenStream response against the offset it was asked
// to continue from, and reports the length the producer declared for the whole
// object (-1 when it declared none).
func (f *Fetcher) streamLength(ctx context.Context, resp *http.Response, rawURL string, from int64) (int64, error) {
	if from == 0 {
		if resp.StatusCode != http.StatusOK {
			statusErr := exportStatusError(resp.StatusCode,
				fmt.Errorf("GET %s: unexpected status %s%s", rawURL, resp.Status, f.statusExplanation(ctx, resp)))

			return 0, f.hintPublish(statusErr)
		}

		// ContentLength is already -1 when the producer declared none (a chunked
		// response), which is exactly this function's "unknown".
		return resp.ContentLength, nil
	}

	if resp.StatusCode == http.StatusOK {
		return 0, fmt.Errorf("GET %s (resume at %d): %w", rawURL, from, ErrRangeIgnored)
	}

	if resp.StatusCode != http.StatusPartialContent {
		statusErr := exportStatusError(resp.StatusCode,
			fmt.Errorf("GET %s (resume at %d): expected 206, got %s%s", rawURL, from, resp.Status, f.statusExplanation(ctx, resp)))

		return 0, f.hintPublish(statusErr)
	}

	header := resp.Header.Get("Content-Range")
	if header == "" {
		return 0, fmt.Errorf("GET %s (resume at %d): %w: 206 response has no Content-Range header",
			rawURL, from, ErrContentRangeMismatch)
	}

	start, end, total, err := parseContentRange(header)
	if err != nil {
		return 0, fmt.Errorf("GET %s (resume at %d): %w: %w", rawURL, from, ErrContentRangeMismatch, err)
	}

	if start != from {
		return 0, fmt.Errorf("%w: resumed %s at %d, server returned Content-Range %q",
			ErrContentRangeMismatch, rawURL, from, header)
	}

	if total >= 0 && end >= total {
		return 0, fmt.Errorf("%w: Content-Range %q reports total %d not greater than end %d",
			ErrContentRangeMismatch, header, total, end)
	}

	return total, nil
}

// withAttributes appends one "attribute" query parameter per entry in attrs to rawURL.
// The data-exporter filesystem endpoint only includes an attribute in the response
// (X-Attribute-* headers for a single file, or the listing item's Attributes map for a
// directory) when the request explicitly asks for it via ?attribute=<name>, repeated
// once per requested attribute (storage-volume-data-manager's
// export_filesystem/handler.go getRequestedAttributes); "stat" is otherwise harmless to
// request since the server already emits it unconditionally.
func withAttributes(rawURL string, attrs ...string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse URL %q: %w", rawURL, err)
	}

	q := u.Query()
	for _, a := range attrs {
		q.Add("attribute", a)
	}

	u.RawQuery = q.Encode()

	return u.String(), nil
}

// decodeItems stream-decodes the JSON response body from a directory listing
// and calls yield before decoding the next item. The response format is
// {"apiVersion": "...", "items": [{...}, ...]}. The complete outer object is
// consumed so malformed trailing data fails closed.
func decodeItems(r io.Reader, yield func(Item) error) error {
	const maxListingJSONValueSize = 64 << 10

	stream := newBoundedJSONStream(r)
	if err := stream.expect('{'); err != nil {
		return fmt.Errorf("read response object: %w", err)
	}

	foundItems := false
	firstField := true

	for {
		done, err := stream.beforeNext(firstField, '}')
		if err != nil {
			return fmt.Errorf("read listing field: %w", err)
		}

		if done {
			break
		}

		firstField = false

		key, err := stream.readString(maxListingJSONValueSize)
		if err != nil {
			return fmt.Errorf("read listing field: %w", err)
		}

		if err := stream.expect(':'); err != nil {
			return fmt.Errorf("read listing field %q separator: %w", key, err)
		}

		if key != "items" {
			if _, err := stream.readValue(maxListingJSONValueSize); err != nil {
				return fmt.Errorf("skip listing field %q: %w", key, err)
			}

			continue
		}

		if foundItems {
			return errors.New("listing response contains duplicate items field")
		}

		foundItems = true

		if err := decodeItemArray(stream, maxListingJSONValueSize, yield); err != nil {
			return err
		}
	}

	if !foundItems {
		return errors.New("listing response has no items field")
	}

	if err := stream.expectEOF(); err != nil {
		return fmt.Errorf("read listing trailer: %w", err)
	}

	return nil
}

func decodeItemArray(stream *boundedJSONStream, maxRecordSize int, yield func(Item) error) error {
	if err := stream.expect('['); err != nil {
		return fmt.Errorf("read items array delimiter: %w", err)
	}

	firstItem := true

	for {
		done, err := stream.beforeNext(firstItem, ']')
		if err != nil {
			return fmt.Errorf("read item separator: %w", err)
		}

		if done {
			break
		}

		firstItem = false

		record, err := stream.readValue(maxRecordSize)
		if err != nil {
			return fmt.Errorf("read item record: %w", err)
		}

		var item Item
		if err := json.Unmarshal(record, &item); err != nil {
			return fmt.Errorf("decode item: %w", err)
		}

		if err := yield(item); err != nil {
			return fmt.Errorf("consume item %q: %w", item.Name, err)
		}
	}

	return nil
}

// boundedJSONStream isolates each listing value as encoded bytes before json.Unmarshal
// can materialize its strings, maps, or ignored nested fields. Limits are per value,
// so a legitimate listing may still contain any number of bounded items.
type boundedJSONStream struct {
	reader *bufio.Reader
}

func newBoundedJSONStream(r io.Reader) *boundedJSONStream {
	return &boundedJSONStream{reader: bufio.NewReaderSize(r, 4<<10)}
}

func (s *boundedJSONStream) beforeNext(first bool, end byte) (bool, error) {
	next, err := s.peekNonSpace()
	if err != nil {
		return false, err
	}

	if next == end {
		_, _ = s.reader.ReadByte()

		return true, nil
	}

	if !first {
		if err := s.expect(','); err != nil {
			return false, err
		}
	}

	return false, nil
}

func (s *boundedJSONStream) expect(want byte) error {
	got, err := s.readNonSpace()
	if err != nil {
		return err
	}

	if got != want {
		return fmt.Errorf("expected %q, got %q", want, got)
	}

	return nil
}

func (s *boundedJSONStream) expectEOF() error {
	if _, err := s.readNonSpace(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("listing response contains trailing JSON value")
		}

		return err
	}

	return nil
}

func (s *boundedJSONStream) readString(limit int) (string, error) {
	raw, err := s.readValue(limit)
	if err != nil {
		return "", err
	}

	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("decode JSON string: %w", err)
	}

	return value, nil
}

func (s *boundedJSONStream) readValue(limit int) ([]byte, error) {
	first, err := s.readNonSpace()
	if err != nil {
		return nil, err
	}

	if first == ',' || first == ':' || first == ']' || first == '}' {
		return nil, fmt.Errorf("unexpected %q at start of JSON value", first)
	}

	value := make([]byte, 0, min(limit, 4<<10))
	if err := appendBoundedJSONByte(&value, first, limit); err != nil {
		return nil, err
	}

	switch first {
	case '"':
		if err := s.readJSONStringRemainder(&value, limit); err != nil {
			return nil, err
		}
	case '{', '[':
		if err := s.readJSONCompositeRemainder(&value, limit); err != nil {
			return nil, err
		}
	default:
		if err := s.readJSONPrimitiveRemainder(&value, limit); err != nil {
			return nil, err
		}
	}

	if !json.Valid(value) {
		return nil, errors.New("invalid JSON value")
	}

	return value, nil
}

func (s *boundedJSONStream) readJSONStringRemainder(value *[]byte, limit int) error {
	escaped := false

	for {
		b, err := s.reader.ReadByte()
		if err != nil {
			return err
		}

		if err := appendBoundedJSONByte(value, b, limit); err != nil {
			return err
		}

		if escaped {
			escaped = false

			continue
		}

		if b == '\\' {
			escaped = true

			continue
		}

		if b == '"' {
			return nil
		}
	}
}

func (s *boundedJSONStream) readJSONCompositeRemainder(value *[]byte, limit int) error {
	depth := 1
	inString := false
	escaped := false

	for depth > 0 {
		b, err := s.reader.ReadByte()
		if err != nil {
			return err
		}

		if err := appendBoundedJSONByte(value, b, limit); err != nil {
			return err
		}

		if inString {
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				inString = false
			}

			continue
		}

		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		}
	}

	return nil
}

func (s *boundedJSONStream) readJSONPrimitiveRemainder(value *[]byte, limit int) error {
	for {
		next, err := s.reader.Peek(1)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return err
		}

		if isJSONValueBoundary(next[0]) {
			return nil
		}

		b, err := s.reader.ReadByte()
		if err != nil {
			return err
		}

		if err := appendBoundedJSONByte(value, b, limit); err != nil {
			return err
		}
	}
}

func (s *boundedJSONStream) readNonSpace() (byte, error) {
	for {
		b, err := s.reader.ReadByte()
		if err != nil {
			return 0, err
		}

		if !isJSONSpace(b) {
			return b, nil
		}
	}
}

func (s *boundedJSONStream) peekNonSpace() (byte, error) {
	for {
		next, err := s.reader.Peek(1)
		if err != nil {
			return 0, err
		}

		if !isJSONSpace(next[0]) {
			return next[0], nil
		}

		_, _ = s.reader.ReadByte()
	}
}

func appendBoundedJSONByte(value *[]byte, b byte, limit int) error {
	if len(*value) >= limit {
		return fmt.Errorf("JSON value exceeds %d-byte encoded limit", limit)
	}

	*value = append(*value, b)

	return nil
}

func isJSONValueBoundary(b byte) bool {
	return isJSONSpace(b) || b == ',' || b == ']' || b == '}'
}

func isJSONSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

// idleReadCloser wraps a response body with a per-Read idle watchdog. A single
// timer is (re)armed immediately before each Read and stopped when that Read
// returns, so a stream that keeps delivering bytes — even slowly, in many small
// reads — never trips it, because no individual Read blocks for the whole window.
// A connection that goes silent WITHOUT erroring, however, leaves one Read
// blocked for the full window; the timer then fires and closes the underlying
// body, which unblocks that Read, after which reads report ErrDataPlaneIdle so
// the caller's retry/resume machinery takes over.
//
// It holds exactly one timer per body and starts no long-lived goroutine: the
// timer's callback runs only if it fires, and is stopped on every Read return
// and on Close, so nothing leaks. ctx cancellation is honored two ways: Read
// short-circuits when ctx is already done, and the request-scoped body (built
// via http.NewRequestWithContext) aborts an in-flight Read promptly on
// cancellation — the watchdog never masks that.
type idleReadCloser struct {
	ctx     context.Context
	body    io.ReadCloser
	timeout time.Duration

	mu      sync.Mutex
	timer   *time.Timer
	closed  bool
	tripped bool
}

// newIdleReadCloser wraps body with an idle watchdog of the given timeout,
// scoped to ctx. timeout is expected to be > 0 (callers use guardBody, which
// skips wrapping otherwise).
func newIdleReadCloser(ctx context.Context, body io.ReadCloser, timeout time.Duration) *idleReadCloser {
	return &idleReadCloser{ctx: ctx, body: body, timeout: timeout}
}

func (r *idleReadCloser) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}

	r.mu.Lock()

	if r.closed {
		r.mu.Unlock()
		return 0, os.ErrClosed
	}

	if r.tripped {
		r.mu.Unlock()
		return 0, fmt.Errorf("%w after %s", ErrDataPlaneIdle, r.timeout)
	}

	if r.timer == nil {
		r.timer = time.AfterFunc(r.timeout, r.onIdle)
	} else {
		r.timer.Reset(r.timeout)
	}

	r.mu.Unlock()

	n, err := r.body.Read(p)

	r.mu.Lock()

	if r.timer != nil {
		r.timer.Stop()
	}

	tripped := r.tripped
	r.mu.Unlock()

	if tripped {
		// The watchdog closed the body mid-Read; surface the idle sentinel
		// rather than the incidental "read on closed body" error. Any bytes
		// read before the close (n) are still valid and returned to the caller.
		return n, fmt.Errorf("%w after %s", ErrDataPlaneIdle, r.timeout)
	}

	return n, err
}

// onIdle runs when the timer fires: it marks the body as tripped and closes the
// underlying body to unblock the stuck Read. It closes the body while holding
// the mutex so it can never race a concurrent Close on the same body.
func (r *idleReadCloser) onIdle() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed || r.tripped {
		return
	}

	r.tripped = true
	_ = r.body.Close()
}

// Close stops the watchdog timer and closes the underlying body exactly once.
// It is safe to call concurrently with an in-flight Read (the normal way a
// caller aborts a stream) and after the watchdog has already tripped.
func (r *idleReadCloser) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return nil
	}

	r.closed = true

	if r.timer != nil {
		r.timer.Stop()
	}

	if r.tripped {
		// onIdle already closed the body.
		return nil
	}

	return pkgerrors.WithMessage(r.body.Close(), "close response body")
}
