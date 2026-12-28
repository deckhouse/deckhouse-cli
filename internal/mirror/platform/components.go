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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

func extractDeckhouseReleaseExtraImages(rc io.ReadCloser, rootURL string) (map[string]struct{}, error) {
	var images = make(map[string]struct{}, 0)

	defer rc.Close()

	drr := &deckhouseInstallerReader{
		imageDigestsReader: bytes.NewBuffer(nil),
		imageTagsReader:    bytes.NewBuffer(nil),
	}

	err := drr.untarMetadata(rc)
	if err != nil {
		return nil, err
	}

	var tags map[string]map[string]string
	if drr.imageTagsReader.Len() > 0 {
		err = json.NewDecoder(drr.imageTagsReader).Decode(&tags)
		if err != nil {
			return nil, fmt.Errorf("decode release image tags: %w", err)
		}

		for _, nameDigestTuple := range tags {
			for _, imageID := range nameDigestTuple {
				images[rootURL+":"+imageID] = struct{}{}
			}
		}

		return images, nil
	}

	var digests map[string]map[string]string
	if drr.imageDigestsReader.Len() > 0 {
		err = json.NewDecoder(drr.imageDigestsReader).Decode(&digests)
		if err != nil {
			return nil, fmt.Errorf("decode release image digests: %w", err)
		}

		for _, nameDigestTuple := range digests {
			for _, imageID := range nameDigestTuple {
				images[rootURL+"@"+imageID] = struct{}{}
			}
		}

		return images, nil
	}

	return nil, errors.New("both files is not found in installer")
}
