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
	"fmt"
	"path/filepath"
)

func (svc *Service) generateDeckhouseReleaseManifests(
	tagsToMirror []string,
) error {
	svc.userLogger.Infof("Generating DeckhouseRelease manifests")

	deckhouseReleasesManifestFile := filepath.Join(svc.options.BundleDir, "deckhousereleases.yaml")

	err := svc.writeDeckhouseReleaseManifests(
		tagsToMirror,
		deckhouseReleasesManifestFile,
		svc.layout.DeckhouseReleaseChannel,
	)
	if err != nil {
		return fmt.Errorf("generate DeckhouseRelease manifests: %w", err)
	}

	return nil
}
