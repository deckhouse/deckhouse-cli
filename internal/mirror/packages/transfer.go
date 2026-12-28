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
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	metadata "github.com/deckhouse/deckhouse-cli/internal/mirror/oci/images"
)

func (svc *Service) pullPackageImages(ctx context.Context, packageName string, downloadList *ImageDownloadList) error {
	if len(downloadList.Package) == 0 {
		return nil
	}

	config := download.PullConfig{
		Name:             packageName + " images",
		ImageSet:         downloadList.Package,
		Layout:           svc.layout.Package(packageName).Packages,
		AllowMissingTags: true,
		GetterService:    svc.packagesService.Package(packageName),
	}

	if err := svc.pullerService.PullImagesWithOptionalVEX(ctx, config, !svc.options.SkipVexImages); err != nil {
		return fmt.Errorf("pull package images: %w", err)
	}

	return nil
}

// pullVersionReleaseImages pulls packages/<name>/version:vX.Y.Z tags in addition
// to channel tags (alpha, beta, ...). These may not exist for every version, so
// errors are logged at Debug and not propagated.
func (svc *Service) pullVersionReleaseImages(ctx context.Context, packageName string, versions []string, downloadList *ImageDownloadList) {
	if len(versions) == 0 {
		return
	}

	versionReleaseSet := make(map[string]*download.ImageMeta)
	for _, version := range versions {
		versionReleaseSet[svc.versionRef(packageName, version)] = nil
		downloadList.PackageVersionChannels[svc.versionRef(packageName, version)] = nil
	}

	config := download.PullConfig{
		Name:             packageName + " version releases",
		ImageSet:         versionReleaseSet,
		Layout:           svc.layout.Package(packageName).PackageVersionChannels,
		AllowMissingTags: true,
		GetterService:    svc.packagesService.Package(packageName).VersionChannels(),
	}

	if err := svc.pullerService.PullImages(ctx, config); err != nil {
		svc.logger.Debug(fmt.Sprintf("Failed to pull version release images for %s: %v", packageName, err))
	}
}

// pullInternalDigestImages discovers and pulls images referenced by
// images_digests.json inside each package version.
func (svc *Service) pullInternalDigestImages(ctx context.Context, packageName string, versions []string, downloadList *ImageDownloadList) {
	digestImages := svc.extractInternalDigestImages(ctx, packageName, versions)
	if len(digestImages) == 0 {
		return
	}

	digestImageSet := make(map[string]*download.ImageMeta)
	for _, digestRef := range digestImages {
		digestImageSet[digestRef] = nil
		downloadList.Package[digestRef] = nil
	}

	config := download.PullConfig{
		Name:             packageName + " internal images",
		ImageSet:         digestImageSet,
		Layout:           svc.layout.Package(packageName).Packages,
		AllowMissingTags: true,
		GetterService:    svc.packagesService.Package(packageName),
	}

	if err := svc.pullerService.PullImagesWithOptionalVEX(ctx, config, !svc.options.SkipVexImages); err != nil {
		svc.logger.Debug(fmt.Sprintf("Failed to pull internal digest images for %s: %v", packageName, err))
	}
}

// pullExtraImages discovers extra images declared by each package version and
// pulls them into per-extra layouts (packages/<name>/extra/<extra-name>/).
func (svc *Service) pullExtraImages(ctx context.Context, packageName string, versions []string, downloadList *ImageDownloadList) error {
	extraImagesByName, err := svc.findExtraImages(ctx, packageName, versions)
	if err != nil {
		return fmt.Errorf("find extra images for package %s: %w", packageName, err)
	}

	for extraName, images := range extraImagesByName {
		if len(images) == 0 {
			continue
		}

		extraLayout, err := svc.layout.Package(packageName).GetOrCreateExtraLayout(extraName)
		if err != nil {
			return fmt.Errorf("create layout for extra image %s: %w", extraName, err)
		}

		imageSet := make(map[string]*download.ImageMeta)
		for _, img := range images {
			imageSet[img.FullRef] = nil
			downloadList.PackageExtra[img.FullRef] = nil
		}

		config := download.PullConfig{
			Name:             packageName + "/" + extraName,
			ImageSet:         imageSet,
			Layout:           extraLayout,
			AllowMissingTags: true,
			GetterService:    svc.packagesService.Package(packageName).ExtraImage(extraName),
		}

		if err := svc.pullerService.PullImagesWithOptionalVEX(ctx, config, !svc.options.SkipVexImages); err != nil {
			return fmt.Errorf("pull extra image %s: %w", extraName, err)
		}
	}

	return nil
}

// extractVersionsFromVersionChannels extracts version tags from pulled version channel images.
func (svc *Service) extractVersionsFromVersionChannels(ctx context.Context, packageName string) []string {
	versions := make([]string, 0)

	channels := internal.GetAllDefaultReleaseChannels()

	if err := svc.packagesService.Package(packageName).VersionChannels().CheckImageExists(ctx, internal.LTSChannel); err == nil {
		channels = append(channels, internal.LTSChannel)
	}

	for _, channel := range channels {
		img, err := svc.packagesService.Package(packageName).VersionChannels().GetImage(ctx, channel)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("Failed to get version channel image for %s/%s: %v", packageName, channel, err))
			continue
		}

		channel, err := metadata.ReadVersion(img)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("Failed to extract version.json for %s/%s: %v", packageName, channel, err))
			continue
		}

		if channel.Version != "" {
			version := channel.Version
			if !strings.HasPrefix(version, "v") {
				version = "v" + version
			}

			versions = append(versions, version)
		}
	}

	return versions
}

// extractInternalDigestImages extracts internal digest images from package versions.
func (svc *Service) extractInternalDigestImages(ctx context.Context, packageName string, versions []string) []string {
	seenDigests := make(map[string]struct{})

	var digestRefs []string

	packageRepo := svc.rootURL + "/" + internal.PackagesSegment + "/" + packageName

	for _, version := range versions {
		if strings.Contains(version, "@sha256:") {
			continue
		}

		tag := version
		if strings.Contains(version, ":") {
			parts := strings.SplitN(version, ":", 2)
			tag = parts[1]
		}

		img, err := svc.packagesService.Package(packageName).GetImage(ctx, tag)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("Failed to get package image %s:%s for digest extraction: %v", packageName, tag, err))
			continue
		}

		digests, err := metadata.ReadDigests(img)
		if err != nil {
			svc.logger.Debug(fmt.Sprintf("No images_digests.json in %s:%s: %v", packageName, tag, err))
			continue
		}

		svc.logger.Debug(fmt.Sprintf("Found %d internal digests in %s:%s", len(digests), packageName, tag))

		for _, digest := range digests {
			if _, seen := seenDigests[digest]; seen {
				continue
			}

			seenDigests[digest] = struct{}{}

			digestRef := packageRepo + "@" + digest
			digestRefs = append(digestRefs, digestRef)
		}
	}

	return digestRefs
}
