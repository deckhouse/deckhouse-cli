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

package pull

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
)

// Run completes a pull including accounting and optional file checksums.
// The returned summary includes completed phases even when the pull failed.
func (svc *Service) Run(ctx context.Context, checksums bool) (*Summary, error) {
	start := time.Now()
	summary, err := svc.Pull(ctx)
	summary.Elapsed = time.Since(start)

	if err == nil {
		err = ctx.Err()
	}

	outcome := ClassifyOutcome(summary, err)
	if summary.DryRun {
		return summary, outcome
	}

	stats, statErr := bundle.CollectStats(svc.options.BundleDir)
	if statErr != nil {
		svc.userLogger.Warnf("Could not collect bundle statistics for summary: %v", statErr)
	} else {
		summary.Bundle = stats
	}

	if checksums && !summary.Failed && !summary.Cancelled {
		if err := svc.userLogger.Process("Compute GOST digests for bundle", func() error { return archive.ComputeGOSTDigests(svc.options.BundleDir) }); err != nil {
			summary.Failed = true
			return summary, err
		}
	}

	return summary, outcome
}

// ClassifyOutcome records the pull's terminal state on the summary and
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
		return fmt.Errorf("pull from registry: %w", err)
	}
}
