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

package platform

import (
	"context"
	"errors"
	"fmt"

	"github.com/Masterminds/semver/v3"

	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

// expandVersionRange expands the version range for full discovery mode
func (svc *Service) expandVersionRange(ctx context.Context, channelVersions channelVersions, baseVersions []*semver.Version) ([]*semver.Version, error) {
	semverConstraint, hasSemverConstraint := svc.options.IncludeConstraint.(*selection.SemanticVersionConstraint)

	if !hasSemverConstraint {
		minVersion := svc.determineMinimumVersion(channelVersions)
		maxVersion := channelVersions[internal.AlphaChannel]

		if maxVersion == nil {
			// No alpha channel - return base versions only
			return baseVersions, nil
		}

		svc.userLogger.Debugf("listing deckhouse releases")

		// Fetch all available tags
		allTags, err := svc.deckhouseService.ReleaseChannels().ListTags(ctx)
		if err != nil {
			return nil, fmt.Errorf("get tags from Deckhouse registry: %w", err)
		}

		// Filter and get latest patches
		filteredVersions := filterVersionsBetween(minVersion, maxVersion, allTags)
		latestPatches := filterOnlyLatestPatches(filteredVersions)

		// Filter base channel versions by minVersion as well
		filteredBase := baseVersions
		if minVersion != nil {
			nb := make([]*semver.Version, 0, len(baseVersions))
			for _, v := range baseVersions {
				if v == nil || v.LessThan(minVersion) {
					continue
				}

				nb = append(nb, v)
			}

			filteredBase = nb
		}

		return append(filteredBase, latestPatches...), nil
	}

	// --include-platform semver path: the constraint owns both the lower and
	// upper bounds, so we ignore rock-solid/alpha endpoints entirely. We still
	// honour --since-version (when above the constraint's lower bound) to
	// preserve the existing knob without surprising the user.
	matched, err := svc.discoverConstrainedPlatformVersions(ctx, semverConstraint)
	if err != nil {
		return nil, err
	}

	if since := svc.options.SinceVersion; since != nil {
		nb := make([]*semver.Version, 0, len(matched))
		for _, v := range matched {
			if v.LessThan(since) {
				continue
			}

			nb = append(nb, v)
		}

		matched = nb
	}

	selected := filterOnlyLatestPatches(matched)
	selected = selection.RestoreInclusiveAnchors(selected, matched, semverConstraint.Anchors())

	return append(baseVersions, selected...), nil
}

// discoverConstrainedPlatformVersions returns every registry-served
// platform version that satisfies the user's --include-platform
// constraint. By default it pulls the full release-channel tag list and
// filters it locally, which is fast but requires the source registry to
// implement the catalog API.
//
// When --proxy-registry is set, the registry is treated as a
// proxy/cache that does NOT implement the catalog API: we synthesise
// the same set of versions by walking semver tags one HEAD-request at
// a time via modules.ProbeAvailableVersions, starting from the
// constraint's lower bound. The behaviour at this boundary is
// equivalent to listing for any registry that fully populates its
// catalog API; for proxies that don't, the probe is the only thing
// that can find anything at all.
func (svc *Service) discoverConstrainedPlatformVersions(ctx context.Context, semverConstraint *selection.SemanticVersionConstraint) ([]*semver.Version, error) {
	if svc.options.ProxyRegistry {
		svc.userLogger.Debugf("probing deckhouse releases for --include-platform via --proxy-registry")

		matched, err := selection.ProbeAvailableVersions(ctx, semverConstraint, svc.releaseTagExists)
		if err != nil {
			return nil, fmt.Errorf("probe deckhouse releases: %w", err)
		}

		return matched, nil
	}

	svc.userLogger.Debugf("listing deckhouse releases for --include-platform")

	allTags, err := svc.deckhouseService.ReleaseChannels().ListTags(ctx)
	if err != nil {
		return nil, fmt.Errorf("get tags from Deckhouse registry: %w", err)
	}

	return parseTagsMatchingConstraint(allTags, semverConstraint), nil
}

// releaseTagExists adapts the release-channel CheckImageExists call to
// the modules.ProbeChecker signature. It maps the registry client's
// "not found" sentinel to (false, nil) so the probe treats it as
// "patch series ended" instead of aborting; every other error
// (network, auth, unexpected status) propagates out to fail the pull.
func (svc *Service) releaseTagExists(ctx context.Context, v *semver.Version) (bool, error) {
	tag := "v" + v.String()

	err := svc.deckhouseService.ReleaseChannels().CheckImageExists(ctx, tag)
	if err == nil {
		return true, nil
	}

	if errors.Is(err, client.ErrImageNotFound) {
		return false, nil
	}

	return false, fmt.Errorf("check release tag %q: %w", tag, err)
}

// parseTagsMatchingConstraint walks the registry's tag list, drops anything
// that is not a valid semver, and keeps only versions that satisfy the
// constraint. Returning *semver.Version (rather than tag strings) lets the
// caller share filterOnlyLatestPatches / restoreInclusiveAnchors with the
// channel-version path.
func parseTagsMatchingConstraint(tags []string, constraint *selection.SemanticVersionConstraint) []*semver.Version {
	matched := make([]*semver.Version, 0, len(tags))
	for _, tag := range tags {
		v, err := semver.NewVersion(tag)
		if err != nil {
			continue
		}

		if constraint.Match(v) {
			matched = append(matched, v)
		}
	}

	return matched
}

// filterVersionsByConstraint retains only versions matching the constraint.
// It is the counterpart of parseTagsMatchingConstraint but operates on
// already-parsed semver values (channel snapshots in versionsToMirror).
func filterVersionsByConstraint(versions []*semver.Version, constraint *selection.SemanticVersionConstraint) []*semver.Version {
	out := make([]*semver.Version, 0, len(versions))
	for _, v := range versions {
		if v == nil {
			continue
		}

		if constraint.Match(v) {
			out = append(out, v)
		}
	}

	return out
}

// filterChannelsByConstraint drops release channels whose current snapshot
// version falls outside the user-supplied constraint. Channels that resolve
// to a missing version (defensive — fetchReleaseChannels normally
// guarantees this) are kept so we don't silently delete metadata for sources
// we cannot evaluate against the constraint.
func filterChannelsByConstraint(channels []string, channelVersions channelVersions, constraint *selection.SemanticVersionConstraint) []string {
	out := make([]string, 0, len(channels))
	for _, ch := range channels {
		v, ok := channelVersions[ch]
		if !ok || v == nil {
			out = append(out, ch)
			continue
		}

		if constraint.Match(v) {
			out = append(out, ch)
		}
	}

	return out
}

// An earlier --since-version extends the discovery window below rock-solid.
func (svc *Service) determineMinimumVersion(channelVersions channelVersions) *semver.Version {
	rockSolidVersion := channelVersions[internal.RockSolidChannel]
	if rockSolidVersion == nil {
		return nil
	}

	minVersion := rockSolidVersion

	// Older releases extend the range; newer releases keep the rock-solid baseline.
	if svc.options.SinceVersion != nil && svc.options.SinceVersion.LessThan(minVersion) {
		minVersion = svc.options.SinceVersion
	}

	return minVersion
}

// mapKeysToSlice converts a map's keys to a slice
func mapKeysToSlice(m map[string]struct{}) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}

	return keys
}

// filterVersionsBetween filters release tags to include only versions
// that are above the minimum version and below the maximum version.
func filterVersionsBetween(
	minVersion *semver.Version,
	maxVersion *semver.Version,
	tags []string,
) []*semver.Version {
	result := make([]*semver.Version, 0)

	for _, tag := range tags {
		version, err := semver.NewVersion(tag)
		if err != nil {
			// TODO: debug log here
			continue
		}

		if minVersion.GreaterThan(version) || version.GreaterThan(maxVersion) {
			continue
		}

		result = append(result, version)
	}

	return result
}

// filterOnlyLatestPatches reduces the list of versions to include only the latest patch version
// for each major.minor release. For example, if versions include 1.2.1, 1.2.2, and 1.2.3,
// only 1.2.3 will be kept. This prevents mirroring multiple patches of the same release.
func filterOnlyLatestPatches(versions []*semver.Version) []*semver.Version {
	type majorMinor [2]uint64

	patches := map[majorMinor]uint64{}

	for _, version := range versions {
		release := majorMinor{version.Major(), version.Minor()}

		if patch := patches[release]; patch <= version.Patch() {
			patches[release] = version.Patch()
		}
	}

	topPatches := make([]*semver.Version, 0, len(patches))
	for majMin, patch := range patches {
		// Use of semver.MustParse instead of semver.New is important here since we use those versions as map keys,
		// structs must be comparable via == operator and semver.New does not provide structs identical to semver.MustParse.
		topPatches = append(topPatches, semver.MustParse(fmt.Sprintf("v%d.%d.%d", majMin[0], majMin[1], patch)))
	}

	return topPatches
}

// deduplicateVersions removes duplicate versions from the list.
// This is necessary because channel versions and filtered versions might overlap.
func deduplicateVersions(versions []*semver.Version) []semver.Version {
	m := map[string]struct{}{}

	for _, v := range versions {
		if v == nil {
			continue
		}

		m[v.String()] = struct{}{}
	}

	vers := make([]semver.Version, 0, len(m))
	for s := range m {
		// semver.MustParse returns a canonical semver.Version value suitable for comparison
		vers = append(vers, *semver.MustParse("v" + s))
	}

	return vers
}
