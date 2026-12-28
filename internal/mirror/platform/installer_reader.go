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
	"archive/tar"
	"bytes"
	"fmt"
	"io"
	"path/filepath"
)

const (
	imagesDigestsFile = "deckhouse/candi/images_digests.json"
	imagesTagsFile    = "deckhouse/candi/images_tags.json"
)

type deckhouseInstallerReader struct {
	imageDigestsReader *bytes.Buffer
	imageTagsReader    *bytes.Buffer
}

func (rr *deckhouseInstallerReader) untarMetadata(rc io.Reader) error {
	tr := tar.NewReader(rc)

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			// end of archive
			return nil
		}

		if err != nil {
			return fmt.Errorf("read metadata archive entry: %w", err)
		}

		switch filepath.ToSlash(filepath.Clean(hdr.Name)) {
		case imagesDigestsFile:
			_, err = io.Copy(rr.imageDigestsReader, tr)
			if err != nil {
				return fmt.Errorf("copy archive entry: %w", err)
			}
		case imagesTagsFile:
			_, err = io.Copy(rr.imageTagsReader, tr)
			if err != nil {
				return fmt.Errorf("copy archive entry: %w", err)
			}

		default:
			continue
		}
	}
}
