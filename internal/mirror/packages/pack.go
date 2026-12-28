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
	"errors"
	"fmt"
	"io"
	"path/filepath"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

// applyChannelAliases applies version channel tags to images with exact tag constraints.
func (svc *Service) applyChannelAliases(packageName string) error {
	constraint, ok := svc.options.Filter.GetConstraint(packageName)
	if !ok || !constraint.IsExact() {
		return nil
	}

	packageLayout := svc.layout.Package(packageName)
	if packageLayout == nil || packageLayout.PackageVersionChannels == nil {
		return nil
	}

	exacts := selection.ExactConstraintsOf(constraint)

	// A single pinned tag without an explicit +channel suffix is published to
	// every release channel. When several tags are pinned at once, propagating
	// each to all channels would clobber one another, so only tags that name
	// their own channel (=vX.Y.Z+stable) are aliased; the rest are pulled as-is.
	propagateToAllChannels := len(exacts) == 1 && !exacts[0].HasChannelAlias()

	for _, exact := range exacts {
		desc, err := oci.FindImageDescriptorByTag(packageLayout.PackageVersionChannels.Path(), exact.Tag())
		if err != nil {
			if errors.Is(err, oci.ErrImageNotFound) {
				continue
			}

			return fmt.Errorf("find image for channel alias: %w", err)
		}

		var channels []string

		switch {
		case exact.HasChannelAlias():
			channels = []string{exact.Channel()}
		case propagateToAllChannels:
			channels = append(internal.GetAllDefaultReleaseChannels(), internal.LTSChannel)
		}

		for _, channel := range channels {
			if err := oci.TagImage(packageLayout.PackageVersionChannels.Path(), desc.Digest, channel); err != nil {
				return fmt.Errorf("tag channel alias: %w", err)
			}
		}
	}

	return nil
}

func (svc *Service) packPackages(ctx context.Context, pkgs []packageData) error {
	logger := svc.userLogger

	bundleDir := svc.options.BundleDir
	bundleChunkSize := svc.options.BundleChunkSize

	for _, pkg := range pkgs {
		if err := ctx.Err(); err != nil {
			return err
		}

		pkgName := "package-" + pkg.name + ".tar"

		packageLayout := svc.layout.Package(pkg.name)
		if packageLayout == nil {
			return fmt.Errorf("no layout found for package %s", pkg.name)
		}

		// Skip packages that produced no images silently.
		if !packageLayout.HasImages() {
			continue
		}

		if err := logger.Process("Pack "+pkgName, func() error {
			// Pack from the package's working directory with prefix to create
			// the correct registry structure (packages/<name>/index.json ...).
			packageDir := filepath.Join(svc.layout.workingDir, pkg.name)
			tarPrefix := filepath.Join(internal.PackagesSegment, pkg.name)

			return archive.Bundle(ctx, bundleDir, pkgName, bundleChunkSize, func(w io.Writer) error {
				return bundle.PackOCI(ctx, w, archive.Source{Dir: packageDir, Prefix: tarPrefix})
			})
		}); err != nil {
			return err
		}
	}

	return nil
}

// packageRef builds the registry reference for a package main image tag.
func (svc *Service) packageRef(packageName, tag string) string {
	return svc.rootURL + "/" + internal.PackagesSegment + "/" + packageName + ":" + tag
}

// versionRef builds the registry reference for a package version-channel tag.
func (svc *Service) versionRef(packageName, tag string) string {
	return svc.rootURL + "/" + internal.PackagesSegment + "/" + packageName + "/" + internal.PackagesVersionSegment + ":" + tag
}

func getPackageNames(pkgs []packageData) []string {
	names := make([]string, len(pkgs))
	for i, p := range pkgs {
		names[i] = p.name
	}

	return names
}

func createOCIImageLayoutsForPackages(
	rootFolder string,
	pkgs []string,
) (*PackagesImageLayouts, error) {
	layouts := NewPackagesImageLayouts(rootFolder)

	for _, packageName := range pkgs {
		packageLayouts, err := createOCIImageLayoutsForPackage(
			filepath.Join(rootFolder, packageName),
		)
		if err != nil {
			return nil, fmt.Errorf("create OCI image layouts for package %s: %w", packageName, err)
		}

		layouts.list[packageName] = packageLayouts
	}

	return layouts, nil
}

func createOCIImageLayoutsForPackage(
	rootFolder string,
) (*ImageLayouts, error) {
	layouts := NewImageLayouts(rootFolder)

	// Only create layouts for main package and version channels.
	// Extra image layouts are created dynamically when extra images are discovered.
	mirrorTypes := []internal.MirrorType{
		internal.MirrorTypePackages,
		internal.MirrorTypePackagesVersionChannels,
	}

	for _, mtype := range mirrorTypes {
		err := layouts.setLayoutByMirrorType(rootFolder, mtype)
		if err != nil {
			return nil, fmt.Errorf("set layout by mirror type %v: %w", mtype, err)
		}
	}

	return layouts, nil
}
