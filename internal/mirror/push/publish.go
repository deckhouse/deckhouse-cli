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
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"

	"github.com/google/go-containerregistry/pkg/v1/layout"

	"github.com/deckhouse/deckhouse-cli/internal"
)

// pushAllLayouts recursively walks the directory and pushes each OCI layout found.
// The relative path from root becomes the registry segment.
func (svc *Service) pushAllLayouts(ctx context.Context, rootDir string, summary *Summary) error {
	layouts, err := svc.findLayouts(rootDir)
	if err != nil {
		return fmt.Errorf("scan layouts in %q: %w", rootDir, err)
	}

	if len(layouts) == 0 {
		svc.userLogger.InfoLn("No layouts to push")
		return nil
	}

	svc.userLogger.Infof("Found %d layouts to push", len(layouts))

	for _, layoutDir := range layouts {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := svc.pushSingleLayout(ctx, rootDir, layoutDir, summary); err != nil {
			return err
		}
	}

	return nil
}

// findLayouts finds all OCI layouts in the directory by looking for index.json files.
func (svc *Service) findLayouts(rootDir string) ([]string, error) {
	var layouts []string

	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() || d.Name() != "index.json" {
			return nil
		}

		layouts = append(layouts, filepath.Dir(path))

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("find OCI layouts: %w", err)
	}

	slices.Sort(layouts)

	return layouts, nil
}

// pushSingleLayout pushes a single OCI layout to the registry.
func (svc *Service) pushSingleLayout(ctx context.Context, rootDir, layoutDir string, summary *Summary) error {
	// Check if layout has any images
	hasImages, err := svc.layoutHasImages(layoutDir)
	if err != nil {
		svc.logger.Warn("Failed to check layout",
			slog.String("path", layoutDir),
			slog.Any("error", err))

		return nil
	}

	if !hasImages {
		return nil
	}

	// Build registry segment from relative path. Use slash form so the
	// segment is registry-native and OS-independent (filepath.Rel yields
	// OS separators on Windows).
	relPath, err := filepath.Rel(rootDir, layoutDir)
	if err != nil {
		return fmt.Errorf("resolve layout path: %w", err)
	}

	segment := ""
	if relPath != "." {
		segment = filepath.ToSlash(relPath)
	}

	targetClient := svc.destinationClient(segment)

	svc.userLogger.Infof("Pushing %s", targetClient.GetRegistry())

	if err := svc.pusher.PushLayout(ctx, layout.Path(layoutDir), targetClient); err != nil {
		return fmt.Errorf("push layout %q to registry %s: %w", relPath, targetClient.GetRegistry(), err)
	}

	recordPushedComponent(summary, segment)

	return nil
}

// recordPushedComponent tallies a pushed layout into the summary by its bundle
// segment. Modules, packages, and plugins are counted from their index steps,
// so their layouts are ignored here.
func recordPushedComponent(summary *Summary, segment string) {
	first, rest, _ := strings.Cut(segment, "/")

	switch first {
	case "", internal.InstallSegment, internal.InstallStandaloneSegment, internal.ReleaseChannelSegment:
		summary.PlatformPushed = true
	case internal.InstallerSegment:
		summary.InstallerPushed = true
	case internal.SecuritySegment:
		summary.SecurityDatabases++
	case internal.D8CLISegment:
		// The d8 binary sits at the deckhouse-cli root; everything below it
		// belongs to the plugins catalog, which createPluginsIndex counts.
		if rest == "" {
			summary.DeckhouseCLIPushed = true
		}
	}
}

// layoutHasImages checks if an OCI layout has any images to push.
func (svc *Service) layoutHasImages(layoutDir string) (bool, error) {
	layoutPath := layout.Path(layoutDir)

	index, err := layoutPath.ImageIndex()
	if err != nil {
		return false, fmt.Errorf("read index: %w", err)
	}

	indexManifest, err := index.IndexManifest()
	if err != nil {
		return false, fmt.Errorf("parse index manifest: %w", err)
	}

	return len(indexManifest.Manifests) > 0, nil
}
