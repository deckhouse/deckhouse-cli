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
	"slices"
	"strconv"
	"strings"

	"github.com/Masterminds/semver/v3"

	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

// fetchReleaseChannels retrieves the current state of every release channel:
// the version each one points to and which of them are suspended.
// Suspended channels are reported through suspendedChannels rather than failing the fetch:
// whether a suspension is fatal depends on the channels the request resolves to, which is
// only known after matchChannelsToTags.
func (svc *Service) fetchReleaseChannels(ctx context.Context) (channelVersions, suspendedChannels, error) {
	defaultChannels := internal.GetAllDefaultReleaseChannels()
	allChannels := slices.Concat(defaultChannels, []string{internal.LTSChannel})
	channelResults := make(map[string]releaseChannelVersionResult, len(allChannels))
	suspended := make(suspendedChannels, len(allChannels))

	// - LTS exists: fetch all channels (default + LTS), missing default channels are OK
	// - LTS doesn't exist: all default channels are required
	ltsInfo, ltsErr := svc.getReleaseChannelInfoFromRegistry(ctx, internal.LTSChannel)
	if ltsErr != nil && !errors.Is(ltsErr, client.ErrImageNotFound) {
		return nil, nil, fmt.Errorf("get LTS release channel: %w", ltsErr)
	}

	// hasLTS means "found", not "found and not suspended": a suspended LTS channel must not
	// flip the CSE branch into requiring every default channel.
	hasLTS := ltsErr == nil

	if hasLTS {
		// Other channels will be appended below (if exists)
		channelResults[internal.LTSChannel] = releaseChannelVersionResult{ver: ltsInfo.version}

		if ltsInfo.suspended {
			suspended[internal.LTSChannel] = struct{}{}
		}
	}

	for _, channel := range defaultChannels {
		info, err := svc.getReleaseChannelInfoFromRegistry(ctx, channel)
		// Real error (network, auth) - fail immediately
		if err != nil && !errors.Is(err, client.ErrImageNotFound) {
			return nil, nil, fmt.Errorf("failed to get release channel version from registry for channel %s: %w", channel, err)
		}

		// Missing default channels are OK when LTS is present (e.g., CSE edition)
		if hasLTS && errors.Is(err, client.ErrImageNotFound) {
			continue
		}

		if info.suspended {
			suspended[channel] = struct{}{}
		}

		channelResults[channel] = releaseChannelVersionResult{ver: info.version, err: err}
	}

	// Validate and extract successful channel versions
	versions, err := svc.validateChannelResults(channelResults)

	return versions, suspended, err
}

var ErrSomeChannelsFailed = errors.New("some channels failed to fetch")

// validateChannelResults validates channel fetch results and extracts successful versions
func (svc *Service) validateChannelResults(results map[string]releaseChannelVersionResult) (channelVersions, error) {
	versions := make(channelVersions, len(results))

	failedChannels := make([]string, 0, len(results))

	for channel, result := range results {
		if result.err == nil {
			versions[channel] = result.ver

			continue
		}

		failedChannels = append(failedChannels, channel)
	}

	if len(failedChannels) == 0 {
		return versions, nil
	}

	// Keep one underlying failure in the chain: it carries the not-found
	// context the errdetect diagnostics need. Sort for a stable message.
	slices.Sort(failedChannels)
	first := failedChannels[0]

	return versions, fmt.Errorf("%w: channel %q: %w", ErrSomeChannelsFailed, first, results[first].err)
}

// matchChannelsToTags matches requested tags to channel versions and returns matching versions and channels
func (svc *Service) matchChannelsToTags(requestedTags []string, channelVersions channelVersions, semverVersions []*semver.Version) ([]*semver.Version, []string) {
	versions := make([]*semver.Version, 0, len(semverVersions))
	versions = append(versions, semverVersions...)

	matchedChannels := make(map[string]struct{})

	// If no specific tags requested, mirror all channels
	if len(requestedTags) == 0 {
		for channel, version := range channelVersions {
			versions = append(versions, version)
			matchedChannels[channel] = struct{}{}
		}

		return versions, mapKeysToSlice(matchedChannels)
	}

	// Match specific tags to channels
	for channel, version := range channelVersions {
		for _, tag := range requestedTags {
			if svc.tagMatchesChannel(tag, channel, version) {
				versions = append(versions, version)
				matchedChannels[channel] = struct{}{}

				break
			}
		}
	}

	return versions, mapKeysToSlice(matchedChannels)
}

// tagMatchesChannel checks if a tag matches a channel (by name or version)
func (svc *Service) tagMatchesChannel(tag, channelName string, channelVersion *semver.Version) bool {
	return tag == channelName || tag == "v"+channelVersion.String()
}

// checkSuspendedChannels refuses the pull when a channel the request resolves to is suspended.
// Suspension of channels the request does not resolve to is not an error.
func checkSuspendedChannels(matchedChannels []string, suspended suspendedChannels) error {
	if len(suspended) == 0 {
		return nil
	}

	blocked := make([]string, 0, len(suspended))

	for _, channel := range matchedChannels {
		if _, ok := suspended[channel]; ok {
			blocked = append(blocked, strconv.Quote(channel))
		}
	}

	if len(blocked) == 0 {
		return nil
	}

	// matchedChannels comes from a map, so sort for a stable message.
	slices.Sort(blocked)

	noun := "channel"
	if len(blocked) > 1 {
		noun = "channels"
	}

	return fmt.Errorf("source registry contains suspended release %s %s, try again later (use --ignore-suspend to override)",
		noun, strings.Join(blocked, ", "))
}

// releaseChannelInfo is the current state a release channel publishes in its version.json:
// the version it points to and whether it is suspended.
type releaseChannelInfo struct {
	version   *semver.Version
	suspended bool
}

// getReleaseChannelInfoFromRegistry retrieves the current state of a specific release channel.
//
// Suspension is reported as data, not as an error: at this point we do not yet know whether the
// request resolves to this channel. versionsToMirror is the enforcement point.
// A suspended channel still yields its version (needed to match it against the requested tag),
// but never enters the download list.
func (svc *Service) getReleaseChannelInfoFromRegistry(ctx context.Context, releaseChannel string) (releaseChannelInfo, error) {
	image, err := svc.deckhouseService.ReleaseChannels().GetImage(ctx, releaseChannel)
	if err != nil {
		return releaseChannelInfo{}, fmt.Errorf("get %s release channel image: %w", releaseChannel, err)
	}

	meta, err := svc.deckhouseService.ReleaseChannels().GetMetadata(ctx, releaseChannel)
	if err != nil {
		return releaseChannelInfo{}, fmt.Errorf("cannot get %s release channel version.json: %w", releaseChannel, err)
	}

	channelVersion, err := semver.NewVersion(meta.Version)
	if err != nil {
		return releaseChannelInfo{}, fmt.Errorf("release channel version is not semver %q: %w", meta.Version, err)
	}

	if meta.Suspend && !svc.options.IgnoreSuspend {
		return releaseChannelInfo{version: channelVersion, suspended: true}, nil
	}

	includePlatformRange, hasIncludePlatformRange :=
		svc.options.IncludeConstraint.(*selection.SemanticVersionConstraint)

	if hasIncludePlatformRange {
		channelVersionIsInRange := includePlatformRange.Match(channelVersion)
		if !channelVersionIsInRange {
			return releaseChannelInfo{version: channelVersion}, nil
		}
	}

	digest, err := image.Digest()
	if err != nil {
		return releaseChannelInfo{}, fmt.Errorf("cannot get %s release channel image digest: %w", releaseChannel, err)
	}

	imageMeta, err := image.GetMetadata()
	if err != nil {
		return releaseChannelInfo{}, fmt.Errorf("cannot get %s release channel image tag reference: %w", releaseChannel, err)
	}

	svc.userLogger.Debugf("image reference: %s@%s", imageMeta, digest.String())

	// Don't add to layout here - pullDeckhouseReleaseChannels will add it
	// Just record in downloadList for later pull
	svc.downloadList.DeckhouseReleaseChannel[imageMeta.GetTagReference()] = download.NewImageMeta(meta.Version, imageMeta.GetTagReference(), &digest)

	return releaseChannelInfo{version: channelVersion}, nil
}
