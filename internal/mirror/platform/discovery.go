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

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

// findTagsToMirror determines which Deckhouse release tags should be mirrored
// If a specific target tag is set, it returns only that tag
// Otherwise, it finds all relevant versions that should be mirrored based on channels and version ranges
func (svc *Service) findTagsToMirror(ctx context.Context) ([]string, []string, []ChannelVersionTag, error) {
	strickTags := []string{}
	if svc.options.TargetTag != "" {
		strickTags = append(strickTags, svc.options.TargetTag)
	}

	result, err := svc.versionsToMirror(ctx, strickTags)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Find versions to mirror: %w", err)
	}

	svc.userLogger.Infof("Deckhouse releases to pull: %+v", result.Versions)

	vers := make([]string, 0, len(result.Versions)+len(result.CustomTags))
	for _, v := range result.Versions {
		vers = append(vers, "v"+v.String())
	}
	// Add custom tags as-is (without "v" prefix)
	vers = append(vers, result.CustomTags...)

	return vers, result.Channels, result.ChannelVersions, nil
}

type releaseChannelVersionResult struct {
	ver *semver.Version
	err error
}

// VersionsToMirrorResult contains the result of versionsToMirror operation
type VersionsToMirrorResult struct {
	// Versions contains semver versions to mirror
	Versions []semver.Version
	// Channels contains release channels to mirror
	Channels []string
	// ChannelVersions pairs every channel in Channels with the version tag it
	// points at, so callers can re-tag the pulled images with channel aliases
	// without asking the registry again.
	ChannelVersions []ChannelVersionTag
	// CustomTags contains custom tags (non-semver, non-channel tags) to mirror
	CustomTags []string
}

// parsedTags represents the parsed input tags categorized by type
type parsedTags struct {
	semverVersions []*semver.Version
	customTags     []string
}

// channelVersions represents the fetched versions from release channels
type channelVersions map[string]*semver.Version

// suspendedChannels is the set of release channels marked "suspend": true in their version.json.
// Empty when --ignore-suspend is set.
type suspendedChannels map[string]struct{}

// versionsToMirror determines which Deckhouse release versions should be mirrored
// It collects current versions from all release channels and filters available releases
// to include only versions that should be mirrored based on the mirroring strategy
func (svc *Service) versionsToMirror(ctx context.Context, tagsToMirror []string) (*VersionsToMirrorResult, error) {
	isTagsMirror := len(tagsToMirror) > 0
	if isTagsMirror {
		// Release channels are still read below: they resolve channel-name tags and channel
		// aliases. Only the rock-solid..alpha version range discovery is skipped.
		svc.userLogger.Infof("Skipped releases range discovery as tag %q is specifically requested with --deckhouse-tag", svc.options.TargetTag)
	}

	// Parse input tags into categories
	parsed := svc.parseInputTags(tagsToMirror)

	// Fetch current versions from all release channels
	channelVersions, suspended, err := svc.fetchReleaseChannels(ctx)
	if err != nil && !errors.Is(err, ErrSomeChannelsFailed) {
		return nil, fmt.Errorf("failed to fetch release channel versions: %w", err)
	}

	if errors.Is(err, ErrSomeChannelsFailed) && !isTagsMirror {
		return nil, fmt.Errorf("failed to fetch some release channel versions: %w", err)
	}

	// Match channels and versions based on requested tags
	versions, matchedChannels := svc.matchChannelsToTags(tagsToMirror, channelVersions, parsed.semverVersions)

	// Refuse only when the request actually resolves to a suspended channel. In full discovery
	// every channel is matched, so any suspension is fatal, as before. A specific --deckhouse-tag
	// that matches no channel is unaffected by suspensions elsewhere in the registry.
	// Runs before expandVersionRange, which relies on the alpha and rock-solid snapshots.
	if err := checkSuspendedChannels(matchedChannels, suspended); err != nil {
		return nil, err
	}

	// If specific tags requested, return immediately
	if isTagsMirror {
		return &VersionsToMirrorResult{
			Versions:        deduplicateVersions(versions),
			Channels:        matchedChannels,
			ChannelVersions: channelVersionTags(matchedChannels, channelVersions),
			CustomTags:      parsed.customTags,
		}, nil
	}

	// When --include-platform supplies a semver range, prune channel snapshots
	// that point outside it BEFORE expanding the discovery window so the
	// expansion only inherits anchors the user can actually be served from
	// the registry. Exact-tag constraints take the synthesized-TargetTag
	// path in PullPlatform and never reach this branch.
	semverConstraint, hasSemverConstraint := svc.options.IncludeConstraint.(*selection.SemanticVersionConstraint)
	if hasSemverConstraint {
		versions = filterVersionsByConstraint(versions, semverConstraint)
		matchedChannels = filterChannelsByConstraint(matchedChannels, channelVersions, semverConstraint)
	}

	// For full discovery mode, expand version range
	expandedVersions, err := svc.expandVersionRange(ctx, channelVersions, versions)
	if err != nil {
		return nil, err
	}

	// Filter out channels that are below the minimum version (SinceVersion/rock-solid).
	// When IncludeConstraint is active the channel set was already constrained above;
	// keep the lower-bound filter so SinceVersion still works in combination.
	minVersion := svc.determineMinimumVersion(channelVersions)

	filteredChannels := make([]string, 0, len(matchedChannels))
	for _, ch := range matchedChannels {
		if minVersion != nil {
			if v, ok := channelVersions[ch]; ok && v != nil && v.LessThan(minVersion) {
				continue
			}
		}

		filteredChannels = append(filteredChannels, ch)
	}

	return &VersionsToMirrorResult{
		Versions:        deduplicateVersions(expandedVersions),
		Channels:        filteredChannels,
		ChannelVersions: channelVersionTags(filteredChannels, channelVersions),
		CustomTags:      parsed.customTags,
	}, nil
}

// ChannelVersionTag pairs a release channel with the version tag it currently
// resolves to ("stable" -> "v1.69.0").
type ChannelVersionTag struct {
	Channel string
	Tag     string
}

// channelVersionTags renders the channel -> version snapshot as the version
// tags used everywhere else in the pull ("v" + semver), keeping only channels
// that survived filtering and preserving their order. A channel whose version
// is unknown is dropped: an alias without a version tag to point at has
// nothing to re-tag.
func channelVersionTags(channels []string, versions channelVersions) []ChannelVersionTag {
	tags := make([]ChannelVersionTag, 0, len(channels))

	for _, channel := range channels {
		version, ok := versions[channel]
		if !ok || version == nil {
			continue
		}

		tags = append(tags, ChannelVersionTag{Channel: channel, Tag: "v" + version.String()})
	}

	return tags
}

// parseInputTags categorizes input tags into semver versions and custom tags
func (svc *Service) parseInputTags(tags []string) parsedTags {
	result := parsedTags{
		semverVersions: make([]*semver.Version, 0, len(tags)),
		customTags:     make([]string, 0),
	}

	for _, tag := range tags {
		version, err := semver.NewVersion(tag)
		if err != nil {
			// Not a valid semver - check if it's a custom tag (not a channel name)
			if !internal.ChannelIsValid(tag) {
				result.customTags = append(result.customTags, tag)
			}

			continue
		}

		result.semverVersions = append(result.semverVersions, version)
	}

	return result
}
