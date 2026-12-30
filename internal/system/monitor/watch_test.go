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

package monitor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
	"github.com/deckhouse/deckhouse-cli/internal/converge/view"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

func TestWatchContinuesPastConvergenceAndElection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		start := time.Now()
		calls := 0
		err := follow(t.Context(), newDisplay(&out), func(ctx context.Context) (*converge.Snapshot, error) {
			calls++
			switch calls {
			case 1:
				return &converge.Snapshot{Converged: true}, nil
			case 2:
				return nil, fmt.Errorf("select queue API: find Deckhouse leader: %w (app=deckhouse,leader=true) in d8-system", apiclient.ErrNoLeader)
			case 3:
				return nil, &apiclient.StatusError{StatusCode: 503, Body: "temporarily\n\x1b[2Junavailable"}
			case 4:
				return &converge.Snapshot{Paused: true}, nil
			case 5:
				return nil, apiclient.ErrNoLeader
			default:
				return nil, &apiclient.StatusError{StatusCode: http.StatusForbidden, Body: "denied"}
			}
		}, view.Render)
		require.ErrorContains(t, err, "403")
		require.Equal(t, 5*time.Second, time.Since(start))
		require.Equal(t, "✓ Converged\n\n"+
			"○ Waiting for a Deckhouse leader   0s elapsed\n\n"+
			"○ Waiting for the Deckhouse API (HTTP 503)   1s elapsed\n\n"+
			"Paused\n\n"+
			"○ Waiting for a Deckhouse leader   0s elapsed\n", out.String())
	})
}

func TestWatchCancelsInFlightRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		d := &display{out: &out, size: func() (int, int) { return 80, 24 }}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		calls := 0
		err := follow(ctx, d, func(request context.Context) (*converge.Snapshot, error) {
			calls++
			if calls == 1 {
				return &converge.Snapshot{Paused: true}, nil
			}
			cancel()
			<-request.Done()
			return nil, request.Err()
		}, view.Render)
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		require.Equal(t, "\x1b[?1049h\x1b[?25l\x1b[H\x1b[KPaused\r\n\x1b[J\x1b[?25h\x1b[?1049l", out.String())
	})
}

func TestWatchTimeoutAndWriteError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		read, write := io.Pipe()
		require.NoError(t, read.Close())
		defer write.Close()

		start := time.Now()
		err := follow(t.Context(), newDisplay(write), func(ctx context.Context) (*converge.Snapshot, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}, view.Render)
		require.ErrorIs(t, err, io.ErrClosedPipe)
		require.Equal(t, RequestTimeout, time.Since(start))
	})
}

func TestWatchResizesWithoutLeavingStaleRows(t *testing.T) {
	var out bytes.Buffer
	width, height := 40, 5
	d := &display{out: &out, size: func() (int, int) { return width, height }}
	s := converge.Snapshot{Packages: map[string]converge.Package{
		"operator-prometheus": {Version: "v1.0.12", Error: "hook failed while synchronizing a long list of custom resource definitions", RetryInSeconds: 45},
		"prometheus":          {WaitsFor: []string{"operator-prometheus"}},
	}}
	require.NoError(t, show(d, s, true, view.Render))
	require.Contains(t, out.String(), "more lines")
	require.Equal(t, height-1, strings.Count(out.String(), "\r\n"))

	out.Reset()
	width, height = 80, 24
	require.NoError(t, show(d, s, true, view.Render))
	require.NotContains(t, out.String(), "more lines")
	require.Contains(t, out.String(), "operator-prometheus v1.0.12 · retry in 45s\r\n\x1b[K│ hook failed")
	require.Contains(t, out.String(), "\r\n\x1b[K└─○ prometheus\r\n\x1b[J")

	out.Reset()
	require.NoError(t, show(d, converge.Snapshot{Converged: true}, true, view.Render))
	require.Equal(t, "\x1b[H\x1b[K✓ Converged\r\n\x1b[J", out.String())

	out.Reset()
	width, height = 32, 4
	require.NoError(t, show(d, s, false, view.Render))
	want, err := view.Render(s, termview.Options{Width: width})
	require.NoError(t, err)
	require.Equal(t, want, out.String())
}

func TestRetryMessage(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{apiclient.ErrNoLeader, "Waiting for a Deckhouse leader"},
		{apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "old"), "Waiting for the Deckhouse pod"},
		{apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, "kube-rbac-proxy-ca.crt"), "Waiting for the Deckhouse API CA certificate"},
		{apierrors.NewNotFound(schema.GroupResource{Resource: "other"}, "name"), "Waiting for a required Kubernetes resource (HTTP 404)"},
		{apierrors.NewServiceUnavailable("proxy error"), "Waiting for the Kubernetes API (HTTP 503)"},
		{apierrors.NewInternalError(errors.New("proxy failure")), "Kubernetes API error (HTTP 500) · retrying"},
		{apierrors.NewTimeoutError("timeout", 0), "Request timed out · retrying"},
		{apierrors.NewTooManyRequests("busy", 1), "Kubernetes API rate limit reached (HTTP 429) · retrying"},
		{&apiclient.StatusError{StatusCode: 429}, "Deckhouse API rate limit reached (HTTP 429) · retrying"},
		{&apiclient.StatusError{StatusCode: 502, Body: "<html>proxy failure</html>"}, "Waiting for the Deckhouse API (HTTP 502)"},
		{context.DeadlineExceeded, "Request timed out · retrying"},
		{&net.OpError{Op: "dial", Err: &net.DNSError{IsTimeout: true}}, "Request timed out · retrying"},
		{&net.OpError{Op: "dial", Err: errors.New("private address")}, "Reconnecting to the API"},
		{io.ErrUnexpectedEOF, "Connection closed · reconnecting"},
	} {
		require.Equal(t, tc.want, retryMessage(fmt.Errorf("read snapshot: %w", tc.err)))
	}
}

func TestWaitFitsTerminal(t *testing.T) {
	var out bytes.Buffer
	d := &display{out: &out, size: func() (int, int) { return 32, 4 }, color: termview.FullColor}
	require.NoError(t, d.retry("Waiting for a Deckhouse leader", 8700*time.Millisecond))
	require.Contains(t, out.String(), "\x1b[33m○ \x1b[0mWaiting for a Deckhouse leader\r\n\x1b[K\x1b[90m8s elapsed\x1b[0m")
}

func TestWatchStopsOnPermanentErrors(t *testing.T) {
	for _, err := range []error{
		errors.New("unknown controller configuration"),
		errors.New("no Deckhouse leader pod"),
		apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "deckhouse", errors.New("denied")),
		&apiclient.StatusError{StatusCode: http.StatusUnauthorized},
		&apiclient.StatusError{StatusCode: http.StatusNotFound},
	} {
		require.Empty(t, retryMessage(err))
	}
}
