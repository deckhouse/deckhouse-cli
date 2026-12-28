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

package modules

import (
	"context"
	"errors"
	"fmt"

	"github.com/Masterminds/semver/v3"

	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

// discoverChannelVersions enqueues release-channel refs into downloadList,
// optionally pulls them (skipped on DryRun), and returns versions extracted
// from those channels.
func (svc *Service) discoverChannelVersions(ctx context.Context, moduleName string, downloadList *ImageDownloadList) ([]string, error) {
	if !svc.options.Filter.ShouldMirrorReleaseChannels(moduleName) || svc.options.OnlyExtraImages {
		return nil, nil
	}

	for _, channel := range internal.GetAllDefaultReleaseChannels() {
		downloadList.ModuleReleaseChannels[svc.moduleRegistryPath(moduleName, "release")+":"+channel] = nil
	}

	// Add LTS channel if it exists
	if err := svc.modulesService.Module(moduleName).ReleaseChannels().CheckImageExists(ctx, internal.LTSChannel); err == nil {
		downloadList.ModuleReleaseChannels[svc.moduleRegistryPath(moduleName, "release")+":"+internal.LTSChannel] = nil
	}

	if !svc.options.DryRun {
		config := download.PullConfig{
			Name:             moduleName + " release channels",
			ImageSet:         downloadList.ModuleReleaseChannels,
			Layout:           svc.layout.Module(moduleName).ModulesReleaseChannels,
			AllowMissingTags: true,
			GetterService:    svc.modulesService.Module(moduleName).ReleaseChannels(),
		}

		if err := svc.pullerService.PullImages(ctx, config); err != nil {
			return nil, fmt.Errorf("pull release channels: %w", err)
		}
	}

	// Calls GetImage() directly against the remote registry, not from the local
	// OCI layout, so it works in DryRun too.
	return svc.extractVersionsFromReleaseChannels(ctx, moduleName), nil
}

// discoverModuleNames returns the list of module names this run should
// consider. The behaviour depends on whether the registry can be
// enumerated:
//
//   - Default path: ListTags on the modules root returns every module
//     the registry exposes. The filter (whitelist/blacklist) then prunes
//     the result downstream.
//   - Proxy-registry path: the catalog API is assumed unavailable. The
//     CLI guarantees a whitelist filter is set, so the module names come
//     straight from --include-module — we never call the registry here.
//
// Both paths return an empty slice (no error) when nothing is to be
// pulled; the caller prints the standard "modules were not found"
// warning so a misconfigured source still surfaces clearly.
func (svc *Service) discoverModuleNames(ctx context.Context) ([]string, error) {
	if svc.options.ProxyRegistry {
		if svc.options.Filter == nil || !svc.options.Filter.IsWhitelist() {
			// Defensive: validation should have rejected this combination
			// (--proxy-registry needs --include-module). Surface a clear
			// error so a future refactor of the CLI layer doesn't silently
			// degrade into a no-op pull.
			return nil, errors.New("--proxy-registry requires a whitelist of modules (--include-module)")
		}

		return svc.options.Filter.ModuleNames(), nil
	}

	moduleNames, err := svc.modulesService.ListTags(ctx)
	if err != nil {
		return nil, fmt.Errorf("list modules: %w", err)
	}

	return moduleNames, nil
}

// listTagsIfConstrained returns the module's tag list, but only when the filter
// has a non-exact (semver) constraint - exact-tag and no-constraint paths don't
// read Releases. ErrImageNotFound is logged and treated as no tags (same policy
// as validateModulesAccess for missing module repos).
//
// In --proxy-registry mode the per-module catalog is unavailable, so we
// probe the tags one by one with a forward semver walk seeded from the
// constraint's lower bound (see ProbeAvailableVersions). The probe only
// surfaces tags the registry actually serves, so the downstream
// Filter.VersionsToMirror logic continues to apply its
// latest-patch-per-minor and inclusive-anchor rules unmodified.
func (svc *Service) listTagsIfConstrained(ctx context.Context, moduleName string) ([]string, error) {
	constraint, hasConstraint := svc.options.Filter.GetConstraint(moduleName)
	if !hasConstraint || constraint.IsExact() {
		return nil, nil
	}

	if svc.options.ProxyRegistry {
		return svc.probeModuleTags(ctx, moduleName, constraint)
	}

	tags, err := svc.modulesService.Module(moduleName).ListTags(ctx)
	switch {
	case errors.Is(err, client.ErrImageNotFound):
		svc.userLogger.Warnf("Skipping tag list for module %s: %v", moduleName, err)
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("list tags for module %s: %w", moduleName, err)
	}

	return tags, nil
}

// probeModuleTags walks tags for a single module via HEAD requests
// instead of asking the registry to enumerate them. Only versions that
// the registry actually serves AND that satisfy the user's constraint
// are returned — the rest of the pull pipeline is unchanged.
//
// The constraint must be a SemanticVersionConstraint here: exact-tag
// constraints are filtered out by listTagsIfConstrained before reaching
// this function, and a future constraint type would need its own
// proxy-aware code path.
func (svc *Service) probeModuleTags(ctx context.Context, moduleName string, constraint selection.VersionConstraint) ([]string, error) {
	semverConstraints := selection.SemverConstraintsOf(constraint)
	if len(semverConstraints) == 0 {
		// Be loud — silently falling back to ListTags here would defeat
		// the whole purpose of --proxy-registry on a registry that
		// refuses catalog access.
		return nil, fmt.Errorf("module %s: --proxy-registry only supports semver-style constraints, got %T", moduleName, constraint)
	}

	check := func(ctx context.Context, v *semver.Version) (bool, error) {
		tag := "v" + v.String()

		err := svc.modulesService.Module(moduleName).CheckImageExists(ctx, tag)
		if err == nil {
			return true, nil
		}

		if errors.Is(err, client.ErrImageNotFound) {
			return false, nil
		}

		return false, fmt.Errorf("check module %s tag %q: %w", moduleName, tag, err)
	}

	tags := make([]string, 0)

	for _, semverConstraint := range semverConstraints {
		versions, err := selection.ProbeAvailableVersions(ctx, semverConstraint, check)
		if err != nil {
			return nil, fmt.Errorf("probe tags for module %s: %w", moduleName, err)
		}

		for _, v := range versions {
			tags = append(tags, "v"+v.String())
		}
	}

	return tags, nil
}
