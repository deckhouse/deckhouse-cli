/*
Copyright 2024 Flant JSC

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

package bundle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
)

const (
	// indexFileName is the OCI image index file name. Multiple bundle archives may
	// carry the same layout path (e.g. packages/<name>/version) while exposing
	// different tag subsets, so colliding index.json files must be merged rather
	// than overwritten when unpacking into a shared directory.
	indexFileName = "index.json"

	refNameAnnotation = "org.opencontainers.image.ref.name"
)

// Unpack normalizes legacy module paths before merging layouts from multiple archives.
func Unpack(ctx context.Context, source io.Reader, targetPath string, pkgName string) error {
	moduleName, isLegacyModule := strings.CutPrefix(pkgName, "module-")
	tmpDir := filepath.Join(targetPath, "tmp")

	err := archive.Extract(ctx, source, tmpDir, func(name string) {
		if strings.HasPrefix(name, "modules/"+moduleName) {
			isLegacyModule = false
		}
	})
	if err != nil {
		return fmt.Errorf("extract archive: %w", err)
	}

	to := targetPath
	if isLegacyModule {
		to = filepath.Join(targetPath, "modules", moduleName)

		if err = os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
			return fmt.Errorf("setup dir tree: %w", err)
		}

		err = moveFiles(tmpDir, to)
		if err != nil {
			return fmt.Errorf("move module from tmp: %w", err)
		}

		return nil
	}

	if err = os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
		return fmt.Errorf("setup dir tree: %w", err)
	}

	err = moveFiles(tmpDir, to)
	if err != nil {
		return fmt.Errorf("move module from tmp to '%s': %w", to, err)
	}

	_ = os.RemoveAll(tmpDir)

	return nil
}

func moveFiles(from, to string) error {
	files, err := os.ReadDir(from)
	if err != nil {
		return fmt.Errorf("read directory: %w", err)
	}

	for _, file := range files {
		if file.IsDir() {
			if err = os.MkdirAll(filepath.Join(to, file.Name()), 0o755); err != nil {
				return fmt.Errorf("setup dir tree: %w", err)
			}

			if err = moveFiles(filepath.Join(from, file.Name()), filepath.Join(to, file.Name())); err != nil {
				return fmt.Errorf("move files: %w", err)
			}

			continue
		}

		fromPath := filepath.Join(from, file.Name())
		toPath := filepath.Join(to, file.Name())

		// Two archives can target the same OCI layout: they share blobs (named by
		// unique content hash, so no collision) but each carries its own index.json.
		// A plain rename would let the last archive's index overwrite the previous
		// one, dropping the tags it didn't include even though their blobs are
		// already on disk. Merge the manifests instead to keep every tag.
		if file.Name() == indexFileName {
			if _, statErr := os.Stat(toPath); statErr == nil {
				if err = mergeIndexJSON(fromPath, toPath); err != nil {
					return fmt.Errorf("merge index.json: %w", err)
				}

				if err = os.Remove(fromPath); err != nil {
					return fmt.Errorf("remove merged source index: %w", err)
				}

				continue
			} else if !errors.Is(statErr, fs.ErrNotExist) {
				return fmt.Errorf("stat destination index: %w", statErr)
			}
		}

		err = os.Rename(fromPath, toPath)
		if err != nil {
			return fmt.Errorf("move file: %w", err)
		}
	}

	return nil
}

// ociIndex is a minimal representation of an OCI image index (index.json)
// sufficient to merge manifest lists from multiple archives.
type ociIndex struct {
	SchemaVersion int64             `json:"schemaVersion"`
	MediaType     types.MediaType   `json:"mediaType,omitempty"`
	Manifests     []v1.Descriptor   `json:"manifests"`
	Annotations   map[string]string `json:"annotations,omitempty"`
	Subject       *v1.Descriptor    `json:"subject,omitempty"`
}

// mergeIndexJSON merges the OCI image index at srcPath into the one at dstPath,
// writing the union back to dstPath. Manifests are deduplicated by digest paired
// with their ref.name annotation so layouts that share blobs but expose different
// tag subsets don't lose tags when unpacked into the same directory.
func mergeIndexJSON(srcPath, dstPath string) error {
	srcIndex, err := readOCIIndex(srcPath)
	if err != nil {
		return fmt.Errorf("read source index %q: %w", srcPath, err)
	}

	dstIndex, err := readOCIIndex(dstPath)
	if err != nil {
		return fmt.Errorf("read destination index %q: %w", dstPath, err)
	}

	if dstIndex.SchemaVersion == 0 {
		dstIndex.SchemaVersion = srcIndex.SchemaVersion
	}

	if dstIndex.MediaType == "" {
		dstIndex.MediaType = srcIndex.MediaType
	}

	manifestKey := func(d v1.Descriptor) string {
		return d.Digest.String() + "\x00" + d.Annotations[refNameAnnotation]
	}

	seen := make(map[string]struct{}, len(dstIndex.Manifests)+len(srcIndex.Manifests))
	merged := make([]v1.Descriptor, 0, len(dstIndex.Manifests)+len(srcIndex.Manifests))

	for _, list := range [][]v1.Descriptor{dstIndex.Manifests, srcIndex.Manifests} {
		for _, descriptor := range list {
			key := manifestKey(descriptor)
			if _, ok := seen[key]; ok {
				continue
			}

			seen[key] = struct{}{}

			merged = append(merged, descriptor)
		}
	}

	sort.Slice(merged, func(i, j int) bool {
		return merged[i].Annotations[refNameAnnotation] < merged[j].Annotations[refNameAnnotation]
	})

	dstIndex.Manifests = merged

	raw, err := json.MarshalIndent(dstIndex, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal merged index: %w", err)
	}

	if err = os.WriteFile(dstPath, raw, 0o600); err != nil {
		return fmt.Errorf("write merged index %q: %w", dstPath, err)
	}

	return nil
}

func readOCIIndex(path string) (*ociIndex, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read OCI index: %w", err)
	}

	index := &ociIndex{}
	if err = json.Unmarshal(raw, index); err != nil {
		return nil, fmt.Errorf("parse index: %w", err)
	}

	return index, nil
}
