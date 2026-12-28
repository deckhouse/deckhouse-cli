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

	"github.com/Masterminds/semver/v3"

	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/errmatch"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

// discoverChannelVersions enqueues version-channel refs into downloadList,
// optionally pulls them (skipped on DryRun), and returns versions extracted
// from those channels.
func (svc *Service) discoverChannelVersions(ctx context.Context, packageName string, downloadList *ImageDownloadList) ([]string, error) {
	if !svc.options.Filter.ShouldMirrorReleaseChannels(packageName) || svc.options.OnlyExtraImages {
		return nil, nil
	}

	for _, channel := range internal.GetAllDefaultReleaseChannels() {
		downloadList.PackageVersionChannels[svc.versionRef(packageName, channel)] = nil
	}

	// Add LTS channel if it exists
	if err := svc.packagesService.Package(packageName).VersionChannels().CheckImageExists(ctx, internal.LTSChannel); err == nil {
		downloadList.PackageVersionChannels[svc.versionRef(packageName, internal.LTSChannel)] = nil
	}

	if !svc.options.DryRun {
		config := download.PullConfig{
			Name:             packageName + " version channels",
			ImageSet:         downloadList.PackageVersionChannels,
			Layout:           svc.layout.Package(packageName).PackageVersionChannels,
			AllowMissingTags: true,
			GetterService:    svc.packagesService.Package(packageName).VersionChannels(),
		}

		if err := svc.pullerService.PullImages(ctx, config); err != nil {
			return nil, fmt.Errorf("pull version channels: %w", err)
		}
	}

	// Calls GetImage() directly against the remote registry, not from the local
	// OCI layout, so it works in DryRun too.
	return svc.extractVersionsFromVersionChannels(ctx, packageName), nil
}

// discoverPackageNames returns the list of package names this run should
// consider. The behaviour mirrors the modules service: ListTags on the
// packages root by default, or the whitelist filter when --proxy-registry
// is set.
func (svc *Service) discoverPackageNames(ctx context.Context) ([]string, error) {
	if svc.options.ProxyRegistry {
		if svc.options.Filter == nil || !svc.options.Filter.IsWhitelist() {
			return nil, errors.New("--proxy-registry requires a whitelist of packages (--include-package)")
		}

		return svc.options.Filter.ModuleNames(), nil
	}

	packageNames, err := svc.packagesService.ListTags(ctx)
	if err != nil {
		// A missing packages repository (ErrImageNotFound, or a NAME_UNKNOWN
		// transport error from the public registry) means there are no packages
		// to mirror: report an empty set rather than failing the pull.
		if errors.Is(err, client.ErrImageNotFound) || errmatch.IsRepoNotFound(err) {
			return nil, nil
		}

		return nil, fmt.Errorf("list packages: %w", err)
	}

	return packageNames, nil
}

// listTagsIfConstrained returns the package's tag list, but only when the
// filter has a non-exact (semver) constraint.
func (svc *Service) listTagsIfConstrained(ctx context.Context, packageName string) ([]string, error) {
	constraint, hasConstraint := svc.options.Filter.GetConstraint(packageName)
	if !hasConstraint || constraint.IsExact() {
		return nil, nil
	}

	if svc.options.ProxyRegistry {
		return svc.probePackageTags(ctx, packageName, constraint)
	}

	tags, err := svc.packagesService.Package(packageName).ListTags(ctx)
	switch {
	case errors.Is(err, client.ErrImageNotFound):
		svc.userLogger.Warnf("Skipping tag list for package %s: %v", packageName, err)
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("list tags for package %s: %w", packageName, err)
	}

	return tags, nil
}

// probePackageTags walks tags for a single package via HEAD requests instead
// of asking the registry to enumerate them.
func (svc *Service) probePackageTags(ctx context.Context, packageName string, constraint selection.VersionConstraint) ([]string, error) {
	semverConstraints := selection.SemverConstraintsOf(constraint)
	if len(semverConstraints) == 0 {
		return nil, fmt.Errorf("package %s: --proxy-registry only supports semver-style constraints, got %T", packageName, constraint)
	}

	check := func(ctx context.Context, v *semver.Version) (bool, error) {
		tag := "v" + v.String()

		err := svc.packagesService.Package(packageName).CheckImageExists(ctx, tag)
		if err == nil {
			return true, nil
		}

		if errors.Is(err, client.ErrImageNotFound) {
			return false, nil
		}

		return false, fmt.Errorf("check package %s tag %q: %w", packageName, tag, err)
	}

	tags := make([]string, 0)

	for _, semverConstraint := range semverConstraints {
		versions, err := selection.ProbeAvailableVersions(ctx, semverConstraint, check)
		if err != nil {
			return nil, fmt.Errorf("probe tags for package %s: %w", packageName, err)
		}

		for _, v := range versions {
			tags = append(tags, "v"+v.String())
		}
	}

	return tags, nil
}
