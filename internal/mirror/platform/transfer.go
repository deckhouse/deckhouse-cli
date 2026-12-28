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
	"io"

	pkgerrors "github.com/pkg/errors"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/pkg/registry/image"
)

func (svc *Service) pullDeckhousePlatform(ctx context.Context, tagsToMirror []string) error {
	if svc.options.DryRun {
		return svc.pullDeckhousePlatformDryRun(ctx, tagsToMirror)
	}

	logger := svc.userLogger

	err := logger.Process("Pull release channels and installers", func() error {
		if err := svc.pullDeckhouseReleaseChannels(ctx); err != nil {
			return fmt.Errorf("pull release channels: %w", err)
		}

		if err := svc.pullInstallers(ctx); err != nil {
			return fmt.Errorf("pull installers: %w", err)
		}

		if err := svc.pullStandaloneInstallers(ctx); err != nil {
			return fmt.Errorf("pull standalone installers: %w", err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	// We should not generate deckhousereleases.yaml manifest for tag-based pulls
	if svc.options.TargetTag == "" {
		if err = svc.generateDeckhouseReleaseManifests(tagsToMirror); err != nil {
			logger.WarnLn(err.Error())
		}
	}

	logger.Infof("Searching for Deckhouse built-in modules digests")

	seenInstallers := make(map[string]struct{})

	for ref, meta := range svc.downloadList.DeckhouseInstall {
		if meta == nil {
			return fmt.Errorf("missing installer %q", ref)
		}

		if _, seen := seenInstallers[meta.DigestReference]; seen {
			continue
		}

		seenInstallers[meta.DigestReference] = struct{}{}

		installer, err := svc.layout.DeckhouseInstall.GetImage(meta.ImageTag)
		if err != nil {
			return fmt.Errorf("get installer image %q from layout: %w", meta.ImageTag, err)
		}

		components, err := extractDeckhouseReleaseExtraImages(installer.Extract(), svc.deckhouseService.GetRoot())
		if err != nil {
			return fmt.Errorf("extract component images from installer %q: %w", meta.ImageTag, err)
		}

		for ref := range components {
			svc.downloadList.Deckhouse[ref] = nil
		}
	}

	logger.Infof("Found %d Deckhouse images", len(svc.downloadList.Deckhouse))

	if err := logger.Process("Pull Deckhouse images", func() error {
		return svc.pullDeckhouseImages(ctx)
	}); err != nil {
		return fmt.Errorf("pull Deckhouse images: %w", err)
	}

	err = logger.Process("Processing image indexes", func() error {
		if err := svc.propagateChannelAliases(tagsToMirror); err != nil {
			return err
		}

		for _, l := range svc.layout.AsList() {
			if err := oci.SortIndexManifests(l); err != nil {
				return fmt.Errorf("Sorting index manifests of %s: %w", l, err)
			}
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("Processing image indexes: %w", err)
	}

	// Capture the manifest count before packing: bundle.PackOCI deletes every
	// layout file as it tars it, so counting after the pack step would read an
	// emptied layout and report zero.
	svc.pulledImages = image.CountManifests(svc.layout.AsList())

	if err := logger.Process("Pack Deckhouse images into platform.tar", func() error {
		return archive.Bundle(ctx, svc.options.BundleDir, "platform.tar", svc.options.BundleChunkSize, func(w io.Writer) error {
			return bundle.PackOCI(ctx, w, archive.Source{Dir: svc.layout.workingDir})
		})
	}); err != nil {
		return err
	}

	return nil
}

// propagateChannelAliases tags the pulled installer images with release
// channel names, so that <repo>/install:stable resolves in a registry filled
// by `d8 mirror push`. Without it the documented air-gapped install flow
// (`docker run <repo>/install:<channel>`) has no tag to run.
//
// A channel name is a pure alias of a version tag, so the aliases are produced
// by re-tagging images that are already in the layout instead of enqueueing
// <repo>:<channel> downloads. That keeps this free of extra traffic and, more
// importantly, independent of whether the source registry publishes channel
// tags in those repositories at all: LTS-only (CSE) registries and
// intermediate registries fed by a previous `d8 mirror push` do not, and
// downloading channel tags there is the 404 that made
// pull -> push -> pull cycles fail.
//
// Only the install repository is aliased. The main Deckhouse repository is
// addressed by version everywhere that matters (the release controller reads
// release-channel, which carries the aliases already), and install-standalone
// publishes no channel tags upstream, so neither gets them here.
func (svc *Service) propagateChannelAliases(tagsToMirror []string) error {
	// Tag-pinned pull: every default channel is re-pointed at the pinned
	// build, but only when the source serves a release-channel image for it.
	// Without that image there is no release metadata behind the alias, and
	// inventing channels the source never published would be wrong.
	if svc.options.TargetTag != "" {
		releaseChannel, err := svc.layout.DeckhouseReleaseChannel.GetImage(svc.options.TargetTag)

		switch {
		case errors.Is(err, image.ErrImageMetaNotFound):
			svc.userLogger.WarnLn("Registry does not contain release channels, release channels images will not be added to bundle")

			return nil
		case err != nil:
			return fmt.Errorf("Find release-%s channel descriptor: %w", svc.options.TargetTag, err)
		}

		digest, err := releaseChannel.Digest()
		if err != nil {
			return fmt.Errorf("cannot get release channel image digest: %w", err)
		}

		channels := internal.GetAllDefaultReleaseChannels()

		for _, channel := range channels {
			if err = svc.layout.DeckhouseReleaseChannel.TagImage(digest, channel); err != nil {
				return fmt.Errorf("tag release channel: %w", err)
			}
		}

		// A tag-pinned pull resolves to exactly one build. Anything else means
		// the pin did not identify a single image, and aliasing the channels
		// to an arbitrary member of that set would be a guess.
		if len(tagsToMirror) != 1 {
			return nil
		}

		return tagImageAliases(svc.layout.DeckhouseInstall, tagsToMirror[0], channels)
	}

	// Full discovery: every channel keeps pointing at the version it resolves
	// to upstream.
	for _, resolved := range svc.resolvedChannelTags {
		if err := tagImageAliases(svc.layout.DeckhouseInstall, resolved.Tag, []string{resolved.Channel}); err != nil {
			return err
		}
	}

	return nil
}

// tagImageAliases points every alias at the image stored under versionTag.
// A version that never landed in the layout is skipped instead of failing the
// pull: installers are pulled with AllowMissingTags, so a release without one
// is an expected state rather than an error.
//
// Aliasing is index-only - it appends a descriptor for a manifest the layout
// already holds, so it costs no traffic and does not require the source
// registry to publish <repo>/install:<channel> itself.
func tagImageAliases(l *image.ImageLayout, versionTag string, aliases []string) error {
	if l == nil {
		return nil
	}

	meta, err := l.GetMeta(versionTag)

	switch {
	case errors.Is(err, image.ErrImageMetaNotFound):
		return nil
	case err != nil:
		return fmt.Errorf("find image %q to alias: %w", versionTag, err)
	}

	for _, alias := range aliases {
		if alias == versionTag {
			continue
		}

		if err = l.TagImage(*meta.Digest, alias); err != nil {
			return fmt.Errorf("tag image %q as %q: %w", versionTag, alias, err)
		}
	}

	return nil
}

func (svc *Service) pullDeckhouseReleaseChannels(ctx context.Context) error {
	config := download.PullConfig{
		Name:             "Deckhouse release channels information",
		ImageSet:         svc.downloadList.DeckhouseReleaseChannel,
		Layout:           svc.layout.DeckhouseReleaseChannel,
		AllowMissingTags: svc.options.TargetTag != "",
		GetterService:    svc.deckhouseService.ReleaseChannels(),
	}

	return pkgerrors.WithMessage(svc.pullerService.PullImages(ctx, config), "pull Deckhouse release channels")
}

func (svc *Service) pullInstallers(ctx context.Context) error {
	config := download.PullConfig{
		Name:             "installers",
		ImageSet:         svc.downloadList.DeckhouseInstall,
		Layout:           svc.layout.DeckhouseInstall,
		AllowMissingTags: true, // Allow missing installer images
		GetterService:    svc.deckhouseService.Installer(),
	}

	return svc.pullImagesWithVEX(ctx, config)
}

func (svc *Service) pullStandaloneInstallers(ctx context.Context) error {
	config := download.PullConfig{
		Name:             "standalone installers",
		ImageSet:         svc.downloadList.DeckhouseInstallStandalone,
		Layout:           svc.layout.DeckhouseInstallStandalone,
		AllowMissingTags: true,
		GetterService:    svc.deckhouseService.StandaloneInstaller(),
	}

	return svc.pullImagesWithVEX(ctx, config)
}

func (svc *Service) pullDeckhouseImages(ctx context.Context) error {
	config := download.PullConfig{
		Name:             "Deckhouse releases",
		ImageSet:         svc.downloadList.Deckhouse,
		Layout:           svc.layout.Deckhouse,
		AllowMissingTags: false,
		GetterService:    svc.deckhouseService,
	}

	return svc.pullImagesWithVEX(ctx, config)
}

func (svc *Service) pullImagesWithVEX(ctx context.Context, config download.PullConfig) error {
	if err := svc.pullerService.PullImages(ctx, config); err != nil {
		return fmt.Errorf("pull images: %w", err)
	}

	if svc.options.SkipVexImages {
		return nil
	}

	return pkgerrors.WithMessage(svc.pullerService.PullVEX(ctx, config), "pull VEX documents")
}
