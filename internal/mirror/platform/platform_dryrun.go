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
	"maps"
	"slices"
)

// Read the same flattened installer metadata as a real pull without persisting an OCI layout.
func (svc *Service) pullDeckhousePlatformDryRun(ctx context.Context, tagsToMirror []string) error {
	logger := svc.userLogger

	logger.Infof("Searching for Deckhouse built-in modules digests")

	for _, tag := range tagsToMirror {
		logger.Infof("[dry-run] Streaming installer metadata for %s from registry", tag)

		installer, err := svc.deckhouseService.Installer().GetImage(ctx, tag)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			logger.Warnf("[dry-run] Could not extract images from installer %q: %v", tag, err)

			continue
		}

		refs, err := extractDeckhouseReleaseExtraImages(installer.Extract(), svc.deckhouseService.GetRoot())
		if err != nil {
			logger.Warnf("[dry-run] Could not extract images from installer %q: %v", tag, err)
			continue
		}

		for ref := range refs {
			svc.downloadList.Deckhouse[ref] = nil
		}

		logger.Infof("Deckhouse digests found: %d", len(refs))
	}

	totalImages := len(svc.downloadList.Deckhouse) +
		len(svc.downloadList.DeckhouseReleaseChannel) +
		len(svc.downloadList.DeckhouseInstall) +
		len(svc.downloadList.DeckhouseInstallStandalone)

	svc.userLogger.InfoLn("[dry-run] Platform images that would be pulled:")

	svc.userLogger.Infof("  Deckhouse components: %d images", len(svc.downloadList.Deckhouse))

	for _, ref := range slices.Sorted(maps.Keys(svc.downloadList.Deckhouse)) {
		svc.userLogger.InfoLn("    " + ref)
	}

	svc.userLogger.Infof("  Release channels: %d", len(svc.downloadList.DeckhouseReleaseChannel))

	for _, ref := range slices.Sorted(maps.Keys(svc.downloadList.DeckhouseReleaseChannel)) {
		svc.userLogger.InfoLn("    " + ref)
	}

	svc.userLogger.Infof("  Installer: %d", len(svc.downloadList.DeckhouseInstall))

	for _, ref := range slices.Sorted(maps.Keys(svc.downloadList.DeckhouseInstall)) {
		svc.userLogger.InfoLn("    " + ref)
	}

	svc.userLogger.Infof("  Standalone installer: %d", len(svc.downloadList.DeckhouseInstallStandalone))

	for _, ref := range slices.Sorted(maps.Keys(svc.downloadList.DeckhouseInstallStandalone)) {
		svc.userLogger.InfoLn("    " + ref)
	}

	svc.userLogger.Infof("  Total: %d platform images", totalImages)

	return nil
}
