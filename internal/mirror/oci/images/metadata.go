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

package images

import (
	"archive/tar"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"

	v1 "github.com/google/go-containerregistry/pkg/v1"
)

type VersionMetadata struct {
	Version string `json:"version"`
}

// ReadVersion extracts version.json from an image using the Extract method
func ReadVersion(img interface{ Extract() io.ReadCloser }) (*VersionMetadata, error) {
	rc := img.Extract()
	defer rc.Close()

	tr := tar.NewReader(rc)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil, errors.New("version.json not found in image")
		}

		if err != nil {
			return nil, fmt.Errorf("read version metadata archive: %w", err)
		}

		if hdr.Name == "version.json" {
			var version VersionMetadata
			if err := json.NewDecoder(tr).Decode(&version); err != nil {
				return nil, fmt.Errorf("parse version.json: %w", err)
			}

			return &version, nil
		}
	}
}

// ErrNoExtraImages marks that the image has no extra_images.json.
// This is a legitimate skip (not every module version declares extra images),
// distinct from a network/stream error while reading the layer.
var ErrNoExtraImages = errors.New("extra_images.json not found in image")

// ReadExtraImages reads extra_images.json from a module image by scanning
// its layers directly.
//
// Reading via img.Extract() (mutate.Extract) is deliberately avoided: on a
// mid-layer read failure it flushes an empty tar footer and hands the caller a
// clean io.EOF, hiding the network error behind the same signal as a genuinely
// absent file. A direct layer scan surfaces a truncated read as a real error,
// so the caller can retry a transient failure instead of dropping the version.
//
// Returns ErrNoExtraImages only when every layer is read in full and
// the file is absent.
func ReadExtraImages(img interface{ Layers() ([]v1.Layer, error) }) (map[string]interface{}, error) {
	layers, err := img.Layers()
	if err != nil {
		return nil, fmt.Errorf("list image layers: %w", err)
	}

	// Top layer first, matching the flatten precedence of a layered image.
	for i := len(layers) - 1; i >= 0; i-- {
		extraImages, err := findExtraImagesJSONInLayer(layers[i])
		if errors.Is(err, ErrNoExtraImages) {
			continue
		}

		if err != nil {
			return nil, err
		}

		return extraImages, nil
	}

	return nil, ErrNoExtraImages
}

// findExtraImagesJSONInLayer scans one layer's tar for extra_images.json.
// It returns ErrNoExtraImages when the layer is read in full without
// the file, and a wrapped error when the layer read itself fails.
func findExtraImagesJSONInLayer(layer v1.Layer) (map[string]interface{}, error) {
	rc, err := layer.Uncompressed()
	if err != nil {
		return nil, fmt.Errorf("read layer: %w", err)
	}
	defer rc.Close()

	tr := tar.NewReader(rc)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil, ErrNoExtraImages
		}

		if err != nil {
			return nil, fmt.Errorf("read layer: %w", err)
		}

		if filepath.Clean(hdr.Name) != "extra_images.json" {
			continue
		}

		var extraImages map[string]interface{}
		if err := json.NewDecoder(tr).Decode(&extraImages); err != nil {
			return nil, fmt.Errorf("parse extra_images.json: %w", err)
		}

		return extraImages, nil
	}
}

// digestRegex matches sha256 digests in images_digests.json
var digestRegex = regexp.MustCompile(`sha256:[a-f0-9]{64}`)

// ReadDigests extracts images_digests.json from module image
// and returns list of sha256 digests. These are internal images that module uses at runtime.
func ReadDigests(img interface{ Extract() io.ReadCloser }) ([]string, error) {
	rc := img.Extract()
	defer rc.Close()

	tr := tar.NewReader(rc)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil, errors.New("images_digests.json not found in image")
		}

		if err != nil {
			return nil, fmt.Errorf("read image digests archive: %w", err)
		}

		if hdr.Name == "images_digests.json" {
			data, err := io.ReadAll(tr)
			if err != nil {
				return nil, fmt.Errorf("read images_digests.json: %w", err)
			}
			// Extract all sha256:... digests from JSON file
			digests := digestRegex.FindAllString(string(data), -1)

			return digests, nil
		}
	}
}
