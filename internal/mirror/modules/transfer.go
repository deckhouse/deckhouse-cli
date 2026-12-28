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
	"fmt"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	metadata "github.com/deckhouse/deckhouse-cli/internal/mirror/oci/images"
)

func (svc *Service) pullModuleImages(ctx context.Context, moduleName string, downloadList *ImageDownloadList) error {
	if len(downloadList.Module) == 0 {
		return nil
	}

	config := download.PullConfig{
		Name:             moduleName + " images",
		ImageSet:         downloadList.Module,
		Layout:           svc.layout.Module(moduleName).Modules,
		AllowMissingTags: true,
		GetterService:    svc.modulesService.Module(moduleName),
	}

	if err := svc.pullerService.PullImagesWithOptionalVEX(ctx, config, !svc.options.SkipVexImages); err != nil {
		return fmt.Errorf("pull module images: %w", err)
	}

	return nil
}

// pullReleaseVersionImages pulls modules/<name>/release:vX.Y.Z tags in addition
// to channel tags (alpha, beta, ...). These may not exist for every version, so
// errors are logged at Debug and not propagated.
func (svc *Service) pullReleaseVersionImages(ctx context.Context, moduleName string, versions []string, downloadList *ImageDownloadList) {
	if len(versions) == 0 {
		return
	}

	releaseVersionSet := make(map[string]*download.ImageMeta)
	for _, version := range versions {
		releaseVersionSet[svc.moduleRegistryPath(moduleName, "release")+":"+version] = nil
		downloadList.ModuleReleaseChannels[svc.moduleRegistryPath(moduleName, "release")+":"+version] = nil
	}

	config := download.PullConfig{
		Name:             moduleName + " release versions",
		ImageSet:         releaseVersionSet,
		Layout:           svc.layout.Module(moduleName).ModulesReleaseChannels,
		AllowMissingTags: true,
		GetterService:    svc.modulesService.Module(moduleName).ReleaseChannels(),
	}

	if err := svc.pullerService.PullImages(ctx, config); err != nil {
		svc.logger.Debug(fmt.Sprintf("Failed to pull release version images for %s: %v", moduleName, err))
	}
}

// pullInternalDigestImages discovers and pulls images referenced by
// images_digests.json inside each module version. Errors are logged at Debug and
// not propagated - missing internal images do not fail the whole module pull.
func (svc *Service) pullInternalDigestImages(ctx context.Context, moduleName string, versions []string, downloadList *ImageDownloadList) {
	digestImages := svc.extractInternalDigestImages(ctx, moduleName, versions)
	if len(digestImages) == 0 {
		return
	}

	digestImageSet := make(map[string]*download.ImageMeta)
	for _, digestRef := range digestImages {
		digestImageSet[digestRef] = nil
		downloadList.Module[digestRef] = nil
	}

	config := download.PullConfig{
		Name:             moduleName + " internal images",
		ImageSet:         digestImageSet,
		Layout:           svc.layout.Module(moduleName).Modules,
		AllowMissingTags: true,
		GetterService:    svc.modulesService.Module(moduleName),
	}

	if err := svc.pullerService.PullImagesWithOptionalVEX(ctx, config, !svc.options.SkipVexImages); err != nil {
		svc.logger.Debug(fmt.Sprintf("Failed to pull internal digest images for %s: %v", moduleName, err))
	}
}

// pullExtraImages discovers extra images declared by each module version and
// pulls them into per-extra layouts (modules/<name>/extra/<extra-name>/).
func (svc *Service) pullExtraImages(ctx context.Context, moduleName string, versions []string, downloadList *ImageDownloadList) error {
	extraImagesByName, err := svc.findExtraImages(ctx, moduleName, versions)
	if err != nil {
		return fmt.Errorf("find extra images for module %s: %w", moduleName, err)
	}

	for extraName, images := range extraImagesByName {
		if len(images) == 0 {
			continue
		}

		extraLayout, err := svc.layout.Module(moduleName).GetOrCreateExtraLayout(extraName)
		if err != nil {
			return fmt.Errorf("create layout for extra image %s: %w", extraName, err)
		}

		imageSet := make(map[string]*download.ImageMeta)
		for _, img := range images {
			imageSet[img.FullRef] = nil
			downloadList.ModuleExtra[img.FullRef] = nil
		}

		config := download.PullConfig{
			Name:             moduleName + "/" + extraName,
			ImageSet:         imageSet,
			Layout:           extraLayout,
			AllowMissingTags: true,
			GetterService:    svc.modulesService.Module(moduleName).ExtraImage(extraName),
		}

		if err := svc.pullerService.PullImagesWithOptionalVEX(ctx, config, !svc.options.SkipVexImages); err != nil {
			return fmt.Errorf("pull extra image %s: %w", extraName, err)
		}
	}

	return nil
}

// extractVersionsFromReleaseChannels extracts version tags from pulled release channel images
func (svc *Service) extractVersionsFromReleaseChannels(ctx context.Context, moduleName string) []string {
	versions := make([]string, 0)

	channels := internal.GetAllDefaultReleaseChannels()

	// Add LTS channel if it exists
	if err := svc.modulesService.Module(moduleName).ReleaseChannels().CheckImageExists(ctx, internal.LTSChannel); err == nil {
		channels = append(channels, internal.LTSChannel)
	}

	for _, channel := range channels {
		img, err := svc.modulesService.Module(moduleName).ReleaseChannels().GetImage(ctx, channel)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("Failed to get release channel image for %s/%s: %v", moduleName, channel, err))
			continue
		}

		// Extract version.json from release channel image
		channel, err := metadata.ReadVersion(img)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("Failed to extract version.json for %s/%s: %v", moduleName, channel, err))
			continue
		}

		if channel.Version != "" {
			version := channel.Version
			// Ensure version has "v" prefix (some may already have it)
			if !strings.HasPrefix(version, "v") {
				version = "v" + version
			}

			versions = append(versions, version)
		}
	}

	return versions
}

// extractInternalDigestImages extracts internal digest images from module versions.
// It reads images_digests.json from each module version image and returns
// list of image references in format "repo@sha256:..." which will be pulled
// and stored with tag = hex part of digest.
func (svc *Service) extractInternalDigestImages(ctx context.Context, moduleName string, versions []string) []string {
	seenDigests := make(map[string]struct{})

	var digestRefs []string

	moduleRepo := svc.moduleRegistryPath(moduleName)

	for _, version := range versions {
		// Skip digest references
		if strings.Contains(version, "@sha256:") {
			continue
		}

		tag := version
		if strings.Contains(version, ":") {
			parts := strings.SplitN(version, ":", 2)
			tag = parts[1]
		}

		img, err := svc.modulesService.Module(moduleName).GetImage(ctx, tag)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("Failed to get module image %s:%s for digest extraction: %v", moduleName, tag, err))
			continue
		}

		// Extract images_digests.json
		digests, err := metadata.ReadDigests(img)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("No images_digests.json in %s:%s: %v", moduleName, tag, err))
			continue
		}

		svc.logger.Debug(fmt.Sprintf("Found %d internal digests in %s:%s", len(digests), moduleName, tag))

		for _, digest := range digests {
			if _, seen := seenDigests[digest]; seen {
				continue
			}

			seenDigests[digest] = struct{}{}

			// Create reference in format repo@sha256:...
			// When pulled, the tag will be the hex part (after last ":")
			digestRef := moduleRepo + "@" + digest
			digestRefs = append(digestRefs, digestRef)
		}
	}

	return digestRefs
}
