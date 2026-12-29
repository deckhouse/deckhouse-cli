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
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Masterminds/semver/v3"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"
	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

// Options contains configuration options for the platform service
type Options struct {
	// SinceVersion extends release discovery below the current rock-solid release.
	SinceVersion *semver.Version
	// IncludeConstraint narrows platform release discovery to a user-supplied
	// semver constraint expression, mirroring the per-module constraint syntax
	// accepted by --include-module. When set it replaces the default discovery
	// window (rock-solid..alpha) — only registry tags matching the constraint
	// are pulled, latest-patch-per-(major, minor) collapsing applies and
	// release channels pointing outside the constraint are filtered out.
	//
	// IncludeConstraint is mutually exclusive with TargetTag: pinning one tag
	// and selecting a range simultaneously is contradictory and the CLI
	// rejects that combination before reaching this layer.
	IncludeConstraint selection.VersionConstraint
	// TargetTag specifies a specific tag to mirror instead of determining versions automatically
	// it can be:
	// semver f.e. vX.Y.Z
	// channel f.e. alpha/beta/stable
	// any other tag
	TargetTag string
	// BundleDir is the directory to store the bundle
	BundleDir string
	// BundleChunkSize is the max size of bundle chunks in bytes (0 = no chunking)
	BundleChunkSize int64
	NoTar           bool
	// IgnoreSuspend allows mirroring even if release channels are suspended
	IgnoreSuspend bool
	// SkipVexImages allows skipping VEX images
	SkipVexImages bool
	// Timeout is the timeout for the platform access check
	Timeout time.Duration
	// DryRun previews the selection without writing a bundle. Metadata reads are allowed.
	DryRun bool
	// ProxyRegistry replaces catalog-based release discovery (ListTags
	// of the deckhouse release-channel repo) with a sequential probe of
	// individual version tags derived from IncludeConstraint. It exists
	// for proxy/caching registries that do not implement the registry
	// catalog API but DO serve manifests for tags they cache.
	//
	// The CLI requires IncludeConstraint when ProxyRegistry is set so
	// the probe has a defined starting point — without a lower bound
	// from the user the probe would have to start from 0.0.0 and would
	// never find anything.
	ProxyRegistry bool
}

type Service struct {
	// deckhouseService handles Deckhouse platform registry operations
	deckhouseService *registryservice.DeckhouseService
	// layout manages the OCI image layouts for different components
	layout *ImageLayouts
	// downloadList manages the list of images to be downloaded
	downloadList *ImageDownloadList
	// pullerService handles the pulling of images
	pullerService *download.Service

	// options contains service configuration
	options *Options

	// pulledImages caches the number of image manifests that were pulled into
	// the OCI layouts, captured before packing. Needed for Stats() which runs afterwards.
	pulledImages int

	// resolvedVersions and resolvedChannels record the release versions and
	// channels selected by findTagsToMirror, for the end-of-pull summary. They
	// are set before any download, so they are populated in dry-run too.
	resolvedVersions []string
	resolvedChannels []string
	// resolvedChannelTags pairs every channel in resolvedChannels with the
	// version tag it resolves to upstream. Channel tags in the platform
	// repositories are aliases of that version tag, which is what
	// propagateChannelAliases re-tags against.
	resolvedChannelTags []ChannelVersionTag

	// logger is for internal debug logging
	logger *dkplog.Logger
	// userLogger is for user-facing informational messages
	userLogger *log.SLogger
}

func NewService(
	registryService *registryservice.Service,
	workingDir string,
	options *Options,
	logger *dkplog.Logger,
	userLogger *log.SLogger,
) *Service {
	userLogger.Infof("Creating OCI Image Layouts")

	if options == nil {
		options = &Options{}
	}

	tmpDir := filepath.Join(workingDir, "platform")

	// layout is nil in dry-run mode; pullDeckhousePlatformDryRun does not use it.
	var layout *ImageLayouts

	if !options.DryRun {
		var err error

		layout, err = createOCIImageLayoutsForPlatform(tmpDir)
		if err != nil {
			//TODO: handle error
			userLogger.Warnf("Create OCI Image Layouts: %v", err)
		}
	}

	// rootURL must point at the edition sub-tree so that references inside
	// downloadList (e.g. release-channel:<channel>) line up with the actual
	// repository served by deckhouseService.ReleaseChannels(). Using the
	// bare registryService.GetRoot() here would drop the edition segment for
	// FE/EE/SE sources and cause duplicate <root>/release-channel:<channel>
	// entries to be enqueued alongside the correct <root>/<edition>/release-channel:<channel>.
	rootURL := registryService.GetEditionRoot()

	return &Service{
		deckhouseService: registryService.DeckhouseService(),
		layout:           layout,
		downloadList:     NewImageDownloadList(rootURL),
		pullerService:    download.NewService(logger, userLogger),
		options:          options,
		logger:           logger,
		userLogger:       userLogger,
	}
}

// PullPlatform pulls the Deckhouse platform images and metadata
// It validates access to the registry, determines which versions to mirror,
// and prepares the image layouts for mirroring
func (svc *Service) PullPlatform(ctx context.Context) error {
	// An exact-tag --include-platform constraint (`=v1.65.0` /
	// `=v1.65.0+stable`) is operationally identical to --deckhouse-tag: a
	// single tag is pulled and downstream code propagates channel aliases
	// from it. Synthesize TargetTag here so every later code path
	// (validatePlatformAccess, findTagsToMirror, pullDeckhousePlatform's
	// release-channel propagation) sees a uniform input. The CLI guarantees
	// IncludeConstraint and TargetTag are not both set so this assignment
	// cannot silently override a user-supplied --deckhouse-tag.
	if exact, ok := svc.options.IncludeConstraint.(*selection.ExactTagConstraint); ok {
		svc.options.TargetTag = exact.Tag()
	}

	err := svc.validatePlatformAccess(ctx)
	if err != nil {
		return fmt.Errorf("validate platform access: %w", err)
	}

	tagsToMirror, channelsToMirror, channelTags, err := svc.findTagsToMirror(ctx)
	if err != nil {
		return fmt.Errorf("find tags to mirror: %w", err)
	}

	// Record the resolved versions/channels for the summary. Happens before any
	// download, so the data is available in dry-run as well.
	svc.resolvedVersions = tagsToMirror
	svc.resolvedChannels = channelsToMirror
	svc.resolvedChannelTags = channelTags

	svc.downloadList.FillDeckhouseImages(tagsToMirror)
	svc.downloadList.FillForChannels(channelsToMirror)

	err = svc.pullDeckhousePlatform(ctx, tagsToMirror)
	if err != nil {
		return fmt.Errorf("pull deckhouse platform: %w", err)
	}

	return nil
}

// validatePlatformAccess validates access to the platform registry
// It checks if the target tag or channel exists in the source registry
// with a timeout to prevent hanging on network issues
func (svc *Service) validatePlatformAccess(ctx context.Context) error {
	// Default to stable channel if no specific tag is set
	targetTag := internal.StableChannel

	if svc.options.TargetTag != "" {
		targetTag = svc.options.TargetTag
	}

	svc.logger.Debug("Validating access to the source registry", slog.String("tag", targetTag))

	// Check if target is a release channel (like "stable", "beta") or a specific tag
	if internal.ChannelIsValid(targetTag) {
		return svc.validateReleaseChannelAccess(ctx, targetTag, svc.options.TargetTag != "")
	}

	// For specific tags, check if the tag exists
	err := svc.deckhouseService.CheckImageExists(ctx, targetTag)
	if err != nil {
		return fmt.Errorf("failed to check Deckhouse tag %q exists in registry: %w", targetTag, err)
	}

	return nil
}

// validateReleaseChannelAccess verifies registry access through release channels.
//
// The requested channel is probed first: its existence both proves access and
// guarantees the pull has something to fetch. When the channel was requested
// explicitly (--deckhouse-tag) and is missing, that is a hard error listing
// the channels the registry does publish - proceeding would produce an empty
// bundle. For a default pull any existing channel proves access: editions
// differ in which channels they publish (e.g. CSE ships only "lts").
func (svc *Service) validateReleaseChannelAccess(ctx context.Context, channel string, explicit bool) error {
	err := svc.deckhouseService.ReleaseChannels().CheckImageExists(ctx, channel)
	if err == nil {
		return nil
	}

	// Everything but ErrImageNotFound means we can't reach the registry at all
	if !errors.Is(err, client.ErrImageNotFound) {
		return fmt.Errorf("failed to check release channel %q exists in registry: %w", channel, err)
	}

	requestedErr := err
	lastNotFound := err

	allChannels := slices.Concat(internal.GetAllDefaultReleaseChannels(), []string{internal.LTSChannel})
	existing := make([]string, 0, len(allChannels))

	for _, ch := range allChannels {
		if ch == channel {
			continue
		}

		err := svc.deckhouseService.ReleaseChannels().CheckImageExists(ctx, ch)
		if err == nil {
			if !explicit {
				return nil
			}

			existing = append(existing, ch)

			continue
		}

		if !errors.Is(err, client.ErrImageNotFound) {
			// The explicit channel is already missing and is the error to
			// report; a broken sibling channel must not mask it.
			if explicit {
				svc.logger.Debug("Skipping release channel probe failure", slog.String("channel", ch), slog.String("error", err.Error()))

				continue
			}

			return fmt.Errorf("failed to check release channel %q exists in registry: %w", ch, err)
		}

		lastNotFound = err
	}

	if explicit && len(existing) > 0 {
		return fmt.Errorf("release channel %q not found in the source registry (available: %s): %w",
			channel, strings.Join(existing, ", "), requestedErr)
	}

	// No channel exists in the registry. ErrNoReleaseChannels drives the
	// errdetect hint pointing the user at --deckhouse-tag; the wrapped
	// not-found chain keeps the underlying 404 diagnosable.
	return fmt.Errorf("%w (checked: %s): %w", internal.ErrNoReleaseChannels, strings.Join(allChannels, ", "), lastNotFound)
}

func createOCIImageLayoutsForPlatform(
	rootFolder string,
) (*ImageLayouts, error) {
	layouts := NewImageLayouts(rootFolder)

	mirrorTypes := []internal.MirrorType{
		internal.MirrorTypeDeckhouse,
		internal.MirrorTypeDeckhouseReleaseChannels,
		internal.MirrorTypeDeckhouseInstall,
		internal.MirrorTypeDeckhouseInstallStandalone,
	}

	for _, mtype := range mirrorTypes {
		err := layouts.setLayoutByMirrorType(rootFolder, mtype)
		if err != nil {
			return nil, fmt.Errorf("set layout by mirror type %v: %w", mtype, err)
		}
	}

	return layouts, nil
}

// SelectedVersions returns release tags resolved before any transfer.
func (svc *Service) SelectedVersions() []string { return slices.Clone(svc.resolvedVersions) }
