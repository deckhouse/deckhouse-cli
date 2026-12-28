/*
Copyright 2025 Flant JSC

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

package push

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/validation"
)

// Run verifies write access on the actual edition client. A nil summary means
// preflight stopped the operation before bundle processing began.
func (svc *Service) Run(ctx context.Context, timeout time.Duration, bypass bool) (*Summary, error) {
	if err := svc.validateRegistryAccess(ctx, timeout, bypass); err != nil {
		return nil, err
	}

	start := time.Now()
	summary, err := svc.Push(ctx)
	summary.Elapsed = time.Since(start)

	return summary, ClassifyOutcome(summary, err)
}

// ClassifyOutcome records the push's terminal state on the summary and
// returns the error Execute should propagate:
//   - nil error        -> success, returns nil;
//   - context.Canceled -> Cancelled, returns nil (a graceful interrupt is a clean exit);
//   - any other error  -> Failed, returns the wrapped error.
func ClassifyOutcome(summary *Summary, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		summary.Cancelled = true
		return nil
	default:
		summary.Failed = true
		return fmt.Errorf("push to registry: %w", err)
	}
}

// validateRegistryAccess validates access to the registry
func (svc *Service) validateRegistryAccess(parent context.Context, limit time.Duration, bypass bool) error {
	svc.userLogger.InfoLn("Validating registry access")

	// Add timeout to prevent hanging on slow/unreachable registries
	timeout := 15 * time.Second
	if limit >= 0 {
		timeout = limit
	}

	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	if err := parent.Err(); err != nil {
		return err
	}

	err := validation.CheckWrite(ctx, svc.client)

	// A cancellation is never bypassed: it stops the run, not just the check.
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}

	if err != nil && !bypass {
		return fmt.Errorf("registry credentials validation failure: validate write access to registry %s: %w", svc.client.GetRegistry(), err)
	}

	return nil
}
