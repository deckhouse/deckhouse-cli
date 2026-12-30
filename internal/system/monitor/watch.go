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

// Package monitor displays controller snapshots once or until cancellation.
package monitor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

// RequestTimeout bounds leader discovery and reading a single snapshot.
const RequestTimeout = 15 * time.Second

// Run refreshes text once per second in watch mode. Each refresh takes a fresh
// measurement of the terminal after fetching the data.
func Run[T any](ctx context.Context, out io.Writer, watch bool, fetch func(context.Context) (*T, error), render func(T, termview.Options) (string, error)) error {
	d := newDisplay(out)

	if !watch {
		ctx, cancel := context.WithTimeout(ctx, RequestTimeout)
		defer cancel()

		snapshot, err := fetch(ctx)
		if err != nil {
			return err
		}

		return show(d, *snapshot, false, render)
	}

	return follow(ctx, d, fetch, render)
}

func follow[T any](ctx context.Context, d *display, fetch func(context.Context) (*T, error), render func(T, termview.Options) (string, error)) error {
	defer d.close()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	// Measure the entire interruption, including the first failed request.
	var waitingSince time.Time

	for ctx.Err() == nil {
		started := time.Now()
		requestCtx, cancel := context.WithTimeout(ctx, RequestTimeout)
		snapshot, err := fetch(requestCtx)

		cancel()

		if ctx.Err() != nil {
			return nil
		}

		if err == nil {
			waitingSince = time.Time{}
			err = show(d, *snapshot, true, render)
		} else if message := retryMessage(err); message != "" {
			if waitingSince.IsZero() {
				waitingSince = started
			}

			err = d.retry(message, time.Since(waitingSince))
		}

		if err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}

	return nil
}

// retryMessage returns a safe status for transient errors. An empty string
// stops the watch and preserves the original error for diagnosis.
func retryMessage(err error) string {
	var status *apiclient.StatusError
	if errors.As(err, &status) {
		switch {
		case status.StatusCode == http.StatusTooManyRequests:
			return "Deckhouse API rate limit reached (HTTP 429) · retrying"
		case status.StatusCode >= http.StatusInternalServerError:
			return fmt.Sprintf("Waiting for the Deckhouse API (HTTP %d)", status.StatusCode)
		default:
			return ""
		}
	}

	var op *net.OpError

	switch {
	case errors.Is(err, apiclient.ErrNoLeader):
		return "Waiting for a Deckhouse leader"
	case apierrors.IsNotFound(err):
		return missingResourceMessage(err)
	case apierrors.IsTooManyRequests(err):
		return "Kubernetes API rate limit reached (HTTP 429) · retrying"
	case apierrors.IsServiceUnavailable(err):
		return "Waiting for the Kubernetes API (HTTP 503)"
	case apierrors.IsInternalError(err):
		return "Kubernetes API error (HTTP 500) · retrying"
	case errors.Is(err, context.DeadlineExceeded), apierrors.IsTimeout(err), apierrors.IsServerTimeout(err):
		return "Request timed out · retrying"
	case errors.As(err, &op):
		if op.Timeout() {
			return "Request timed out · retrying"
		}

		return "Reconnecting to the API"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "Connection closed · reconnecting"
	default:
		return ""
	}
}

// A Kubernetes 404 can refer to the old leader or the serving CA.
// A missing controller route is permanent and handled separately.
func missingResourceMessage(err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		if details := status.Status().Details; details != nil {
			switch details.Kind {
			case "pods":
				return "Waiting for the Deckhouse pod"
			case "configmaps":
				return "Waiting for the Deckhouse API CA certificate"
			}
		}
	}

	return "Waiting for a required Kubernetes resource (HTTP 404)"
}
