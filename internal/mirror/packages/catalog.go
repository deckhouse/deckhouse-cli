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

package packages

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	pkgerrors "github.com/pkg/errors"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	regimage "github.com/deckhouse/deckhouse-cli/pkg/registry/image"
)

// PullPackageVersions pulls the release/version images of every package and
// packs them into a single shared archive (package-versions.tar).
//
// Unlike PullPackages this runs on EVERY mirror operation, independently of
// which components are being mirrored and of the --no-packages flag, so the
// package release-image catalog is always cloned into the bundle. Release
// images may therefore be duplicated between this archive and the per-package
// archives produced by PullPackages — that duplication is intentional.
func (svc *Service) PullPackageVersions(ctx context.Context) error {
	logger := svc.userLogger

	names, err := svc.discoverPackageNames(ctx)
	if err != nil {
		// A registry without a packages catalog must never break the rest of
		// the mirror operation: just skip the package-versions archive.
		logger.Warnf("Skipping package release images (package-versions): %v", err)
		return nil
	}

	if len(names) == 0 {
		return nil
	}

	if svc.options.DryRun {
		logger.InfoLn("[dry-run] package-versions archive would contain release images for: " + strings.Join(names, ", "))
		return nil
	}

	// Dedicated working dir so this never collides with the per-package pull
	// working dir (".../packages") used by PullPackages.
	versionsRoot := filepath.Join(svc.workingDir, "package-versions")

	sources := make([]archive.Source, 0, len(names))

	err = logger.Process("Pull Package Release Images", func() error {
		for i, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}

			logger.Infof("[%d/%d] Pulling release images for package: %s", i+1, len(names), name)

			versionDir := filepath.Join(versionsRoot, name, internal.PackagesVersionSegment)

			versionLayout, err := regimage.NewImageLayout(versionDir)
			if err != nil {
				return fmt.Errorf("create version layout for package %s: %w", name, err)
			}

			if err := svc.pullAllVersionImages(ctx, name, versionLayout); err != nil {
				if isContextErr(err) {
					return err
				}

				logger.Warnf("Failed to pull release images for package %s: %v", name, err)

				continue
			}

			if err := oci.SortIndexManifests(versionLayout.Path()); err != nil {
				return fmt.Errorf("sort index manifests for package %s: %w", name, err)
			}

			// Skip packages whose version repo produced no images.
			if !LayoutHasManifests(versionLayout.Path()) {
				continue
			}

			sources = append(sources, archive.Source{
				Dir:    versionDir,
				Prefix: filepath.Join(internal.PackagesSegment, name, internal.PackagesVersionSegment),
			})
		}

		return nil
	})
	if err != nil {
		return err
	}

	if len(sources) == 0 {
		logger.InfoLn("No package release images found, skipping package-versions archive")
		return nil
	}

	return logger.Process("Pack package-versions.tar", func() error {
		return archive.Bundle(ctx, svc.options.BundleDir, "package-versions.tar", svc.options.BundleChunkSize, func(w io.Writer) error {
			return bundle.PackOCI(ctx, w, sources...)
		})
	})
}

// pullAllVersionImages pulls every release/version image for a single package
// (default release channels, the LTS channel when present, and the version
// tags advertised by those channels) into the provided layout.
func (svc *Service) pullAllVersionImages(ctx context.Context, packageName string, versionLayout *regimage.ImageLayout) error {
	pkgSvc := svc.packagesService.Package(packageName)

	imageSet := make(map[string]*download.ImageMeta)

	for _, channel := range internal.GetAllDefaultReleaseChannels() {
		imageSet[svc.versionRef(packageName, channel)] = nil
	}

	if err := pkgSvc.VersionChannels().CheckImageExists(ctx, internal.LTSChannel); err == nil {
		imageSet[svc.versionRef(packageName, internal.LTSChannel)] = nil
	}

	// Version tags (vX.Y.Z) advertised by the channels' version.json.
	for _, version := range svc.extractVersionsFromVersionChannels(ctx, packageName) {
		imageSet[svc.versionRef(packageName, version)] = nil
	}

	// Every tag served under packages/<name>/version, so that all version
	// images are cloned regardless of the --include-package filter and even
	// when the package publishes no release channels (e.g. dev packages that
	// only have a packages/<name>/version:vX.Y.Z tag). Channel-only discovery
	// above would otherwise miss those and skip the package entirely.
	for _, tag := range svc.listAllVersionTags(ctx, packageName) {
		imageSet[svc.versionRef(packageName, tag)] = nil
	}

	if len(imageSet) == 0 {
		return nil
	}

	config := download.PullConfig{
		Name:             packageName + " release images",
		ImageSet:         imageSet,
		Layout:           versionLayout,
		AllowMissingTags: true,
		GetterService:    pkgSvc.VersionChannels(),
	}

	return pkgerrors.WithMessage(svc.pullerService.PullImages(ctx, config), "pull package version images")
}

// listAllVersionTags enumerates every tag published under
// packages/<name>/version (both release channels and vX.Y.Z version tags).
//
// The package-versions archive must clone all version images independently of
// the --include-package filter, so this intentionally does not consult the
// filter constraint. A registry that refuses to enumerate the version repo
// (missing repo or a proxy registry without catalog support) is not fatal: the
// channel-based discovery in pullAllVersionImages still applies and we just
// skip the extra tags here.
func (svc *Service) listAllVersionTags(ctx context.Context, packageName string) []string {
	tags, err := svc.packagesService.Package(packageName).VersionChannels().ListTags(ctx)
	if err != nil {
		svc.logger.Debug(fmt.Sprintf("Failed to list version tags for package %s: %v", packageName, err))
		return nil
	}

	return tags
}
