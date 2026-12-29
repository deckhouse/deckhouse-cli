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
	"os"
	"time"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
)

// Run completes a pull including accounting and optional file checksums.
// The returned summary includes completed phases even when the pull failed.
func (svc *Service) Run(ctx context.Context, checksums bool) (*Summary, error) {
	start := time.Now()
	summary, err := svc.pullWithReuse(ctx)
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

// Rebuild the selection in a private directory so stale indexes and
// incomplete downloads never enter the archive set.
func (svc *Service) pullWithReuse(ctx context.Context) (*Summary, error) {
	if svc.options.ReuseFrom == "" || svc.options.DryRun {
		return svc.Pull(ctx)
	}

	count, err := bundle.SeedWorkspace(ctx, svc.options.ReuseFrom, svc.workingDir)
	if err != nil {
		return &Summary{}, fmt.Errorf("reuse local bundle: %w", err)
	}

	svc.userLogger.Infof("Reused %d verified local blobs", count)

	if svc.options.NoTar {
		return svc.Pull(ctx)
	}

	stage, err := os.MkdirTemp(svc.workingDir, ".repacked-*")
	if err != nil {
		return &Summary{}, fmt.Errorf("create staging directory: %w", err)
	}
	defer os.RemoveAll(stage)

	download := *svc
	download.options.BundleDir = stage
	download.options.NoTar = true

	summary, err := download.Pull(ctx)
	if err != nil {
		return summary, err
	}

	if err := ctx.Err(); err != nil {
		return summary, err
	}

	if err := bundle.PackDirectory(ctx, svc.userLogger, stage, svc.options.BundleDir, svc.options.BundleChunkSize); err != nil {
		return summary, fmt.Errorf("pack completed bundle: %w", err)
	}

	return summary, nil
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
