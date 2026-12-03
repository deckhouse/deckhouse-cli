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

package exporter

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	dataio "github.com/deckhouse/deckhouse-cli/internal/data"
	deapi "github.com/deckhouse/deckhouse-cli/internal/data/dataexport/api/v1alpha1"
	"github.com/deckhouse/deckhouse-cli/internal/dataplane"
	"github.com/deckhouse/deckhouse-cli/internal/snapshot/transport"
)

// dataPlaneResponseHeaderTimeout bounds how long the data-plane client waits for
// a server to send response headers after the connection is accepted. The
// exporter is already Ready (WaitReady) before any fetch, so headers arrive in
// seconds; this conservative upper bound only guards the pathological case of an
// endpoint that accepts the connection but never answers. It complements the
// Fetcher's idle-read watchdog (which guards a stall AFTER headers arrive) and
// is applied ONLY to this exporter's own snapshot transport client copy, so no other
// snapshot consumer is affected.
const dataPlaneResponseHeaderTimeout = 2 * time.Minute

// Export holds a resolved DataExport: a ready HTTP endpoint (Fetcher), the
// VolumeMode reported by the controller, and the internal base URL. Callers
// release the underlying DataExport CR via ReleaseDataExport + DataExportName
// using the leaf name they already have, rather than through this value —
// releasing by deterministic name also covers the case where OpenExport never
// returned an Export at all (e.g. cancelled while still waiting for Ready).
type Export struct {
	deName      string
	namespace   string
	volumeMode  string
	baseURL     string
	fetcher     *dataplane.Fetcher
	httpClients []IdleConnectionCloser
}

// IdleConnectionCloser owns an HTTP connection pool used by an Export.
type IdleConnectionCloser interface {
	CloseIdleConnections()
}

// VolumeMode returns the volume mode reported by the DataExport controller
// ("Block" or "Filesystem").
func (e *Export) VolumeMode() string {
	return e.volumeMode
}

// BaseURL returns the internal base URL of the data-exporter server.
func (e *Export) BaseURL() string {
	return e.baseURL
}

// Fetcher returns the HTTP Fetcher wired to the data-exporter endpoint.
func (e *Export) Fetcher() *dataplane.Fetcher {
	return e.fetcher
}

// CloseIdleConnections releases every HTTP connection pool owned by the Export.
func (e *Export) CloseIdleConnections() {
	for _, httpClient := range e.httpClients {
		httpClient.CloseIdleConnections()
	}
}

// NewExport constructs an Export from pre-built components. Any supplied HTTP
// clients become owned by the Export and are released by CloseIdleConnections.
// It is intended for testing and alternative transport implementations that
// bypass the production DataExport lifecycle.
func NewExport(
	namespace,
	deName,
	volumeMode,
	baseURL string,
	fetcher *dataplane.Fetcher,
	httpClients ...IdleConnectionCloser,
) *Export {
	return &Export{
		deName:      deName,
		namespace:   namespace,
		volumeMode:  volumeMode,
		baseURL:     baseURL,
		fetcher:     fetcher,
		httpClients: httpClients,
	}
}

// OpenExport creates (or re-uses) a DataExport targeting the snapshot leaf
// identified by {group, kind, leafName}, waits until it is Ready, and
// returns an Export ready for data transfer.
//
// An isolated copy of sClient is built for the HTTP Fetcher so that CA
// injection does not mutate the caller's client.
//
// opts are forwarded verbatim to the inner EnsureDataExport. Callers pass
// WithRunOwner so that if the deterministic de-<leaf> CR has to be RECREATED here
// (e.g. it vanished between the pipeline's stamp-Ensure and this inner Ensure),
// the fresh CR is stamped with this run's ownership rather than left unstamped —
// closing the per-run ownership gap in the vanish window (inv #10b).
func OpenExport(
	ctx context.Context,
	log *slog.Logger,
	c client.Client,
	namespace,
	group,
	resource,
	kind,
	leafName,
	ttl string,
	sc *transport.Client,
	opts ...EnsureOption,
) (*Export, error) {
	de, err := EnsureDataExport(ctx, c, namespace, group, resource, kind, leafName, ttl, opts...)
	if err != nil {
		return nil, fmt.Errorf("ensure DataExport for leaf %q: %w", leafName, err)
	}

	var o ensureOptions

	for _, opt := range opts {
		opt(&o)
	}

	publicEndpoint := o.publish

	var waitOpts []WaitReadyOption
	if publicEndpoint {
		waitOpts = append(waitOpts, WithPublicEndpoint())
	}

	ready, err := WaitReady(ctx, c, log, namespace, de.Name, waitOpts...)
	if err != nil {
		return nil, fmt.Errorf("wait DataExport %q ready: %w", de.Name, err)
	}

	baseURL, err := resolveExportBaseURL(sc, ready, publicEndpoint, o.publishPort)
	if err != nil {
		return nil, fmt.Errorf("resolve DataExport %q endpoint: %w", de.Name, err)
	}

	dataHTTPClient, sourceHashHTTPClient, err := buildSubClients(sc, ready, baseURL, publicEndpoint)
	if err != nil {
		return nil, fmt.Errorf("build sub-clients for DataExport %q: %w", de.Name, err)
	}

	var fetcherOpts []dataplane.FetcherOption

	fetcherOpts = append(fetcherOpts, dataplane.WithSourceHashDoer(sourceHashHTTPClient))
	if publicEndpoint {
		fetcherOpts = append(fetcherOpts, dataplane.WithPublishUnauthorizedHint())
	}

	return NewExport(
		namespace,
		de.Name,
		ready.Status.VolumeMode,
		baseURL,
		dataplane.NewFetcher(dataHTTPClient, fetcherOpts...),
		dataHTTPClient,
		sourceHashHTTPClient,
	), nil
}

// buildSubClients creates exactly two persistent, isolated HTTP clients pinned
// to the DataExport's base URL (its internal HTTPS origin, or the public Ingress
// URL when publicEndpoint is true) and status.ca. Ordinary data calls retain the
// short response-header timeout and progress-based body watchdog. Source-hash
// HEAD requests get a separate transport ceiling because the producer computes
// their response header by synchronously reading the complete file; SourceMD5
// applies the tighter size-derived request deadline.
func buildSubClients(
	sc *transport.Client,
	de *deapi.DataExport,
	baseURL string,
	publicEndpoint bool,
) (*transport.PersistentHTTPClient, *transport.PersistentHTTPClient, error) {
	caBytes, err := base64.StdEncoding.DecodeString(de.Status.CA)
	if err != nil {
		return nil, nil, fmt.Errorf("decode DataExport status.ca: %w", err)
	}

	if publicEndpoint {
		// The public endpoint is terminated by ingress-nginx with its own certificate,
		// signed by a CA the exporter pod's status.ca knows nothing about. Pinning trust
		// to status.ca (SetTLSIdentityCAData) would therefore always fail the handshake;
		// the merged pool built by SetTLSCAData (system roots + kubeconfig CA + status.ca
		// when present) is the correct trust source here. Verification stays MANDATORY:
		// SetTLSCAData unconditionally clears Insecure and ServerName, so an
		// insecure-skip-tls-verify kubeconfig cannot downgrade it.
		if err := transport.ValidateHTTPSURL(baseURL); err != nil {
			return nil, nil, fmt.Errorf("validate DataExport public download URL: %w", err)
		}
	}

	if !publicEndpoint || len(caBytes) > 0 {
		if err := transport.ValidateHTTPSIdentity(baseURL, caBytes); err != nil {
			return nil, nil, fmt.Errorf("validate DataExport download identity: %w", err)
		}
	}

	sub := sc.Copy()

	if publicEndpoint {
		sub.SetTLSCAData(caBytes) // returns nothing — do not wrap in `if err :=`
	} else if err := sub.SetTLSIdentityCAData(caBytes); err != nil {
		return nil, nil, fmt.Errorf("configure ordinary data TLS identity: %w", err)
	}

	sub.SetResponseHeaderTimeout(dataPlaneResponseHeaderTimeout)

	dataHTTPClient, err := sub.NewPersistentHTTPSClientForOrigin(baseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("build ordinary data HTTP client: %w", err)
	}

	sourceHashSub := sc.Copy()

	if publicEndpoint {
		sourceHashSub.SetTLSCAData(caBytes) // returns nothing — do not wrap in `if err :=`
	} else if err := sourceHashSub.SetTLSIdentityCAData(caBytes); err != nil {
		dataHTTPClient.CloseIdleConnections()

		return nil, nil, fmt.Errorf("configure source-hash TLS identity: %w", err)
	}

	sourceHashSub.SetResponseHeaderTimeout(dataplane.SourceHashTimeoutCeiling)

	sourceHashHTTPClient, err := sourceHashSub.NewPersistentHTTPSClientForOrigin(baseURL)
	if err != nil {
		dataHTTPClient.CloseIdleConnections()

		return nil, nil, fmt.Errorf("build source-hash HTTP client: %w", err)
	}

	return dataHTTPClient, sourceHashHTTPClient, nil
}

// resolveExportBaseURL returns exportBaseURL, with status.publicURL turned into the address
// this client reaches it at (see dataio.PublicEndpoint).
func resolveExportBaseURL(
	sc *transport.Client,
	de *deapi.DataExport,
	publicEndpoint bool,
	publishPort int,
) (string, error) {
	baseURL := exportBaseURL(de, publicEndpoint)
	if !publicEndpoint {
		return baseURL, nil
	}

	endpoint := dataio.PublicEndpoint{Port: publishPort}
	if config := sc.RESTConfig(); config != nil {
		endpoint.KubeServer = config.Host
	}

	return endpoint.Resolve(baseURL)
}
