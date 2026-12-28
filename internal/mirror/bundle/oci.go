/*
Copyright 2026 Flant JSC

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
	"archive/tar"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"

	v1 "github.com/google/go-containerregistry/pkg/v1"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
)

// PackOCI packs only active layouts and the blobs reachable from their indexes.
// A resumed pull can have unrelated files and blobs from earlier selections.
func PackOCI(ctx context.Context, sink io.Writer, sources ...archive.Source) error {
	tw := tar.NewWriter(sink)

	for _, src := range sources {
		files, err := layoutFiles(ctx, src)
		if err != nil {
			return fmt.Errorf("select OCI files in %s: %w", src.Dir, err)
		}

		write := src.WriteEntries(ctx, tw)

		for _, path := range files {
			info, err := os.Lstat(path)
			if err != nil {
				return fmt.Errorf("inspect OCI file: %w", err)
			}

			if !info.Mode().IsRegular() {
				return fmt.Errorf("expected regular OCI file %s", path)
			}

			if err := write(path, info, nil); err != nil {
				return fmt.Errorf("pack OCI file %s: %w", path, err)
			}
		}
	}

	if err := tw.Close(); err != nil {
		return fmt.Errorf("write tar trailer: %w", err)
	}

	return nil
}

func layoutFiles(ctx context.Context, src archive.Source) ([]string, error) {
	var files []string

	err := filepath.WalkDir(src.Dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		if d.IsDir() {
			for _, excluded := range src.ExcludeDirs {
				if path == filepath.Clean(excluded) {
					return filepath.SkipDir
				}
			}

			return nil
		}

		if d.Name() != "oci-layout" {
			return nil
		}

		root := filepath.Dir(path)
		indexPath := filepath.Join(root, indexFileName)

		index, err := readOCIIndex(indexPath)
		if err != nil {
			return fmt.Errorf("read %s: %w", indexPath, err)
		}

		files = append(files, path, indexPath)

		blobs, err := referencedBlobs(ctx, root, index.Manifests)
		if err != nil {
			return err
		}

		for blob := range blobs {
			files = append(files, blob)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk OCI layouts: %w", err)
	}

	if len(files) == 0 {
		return nil, fmt.Errorf("no active OCI layouts in %s", src.Dir)
	}

	sort.Strings(files)

	return files, nil
}

// Follow nested image indexes once per digest. Shared layers need one tar entry.
func referencedBlobs(ctx context.Context, root string, pending []v1.Descriptor) (map[string]bool, error) {
	files := make(map[string]bool)

	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		desc := pending[0]
		pending = pending[1:]

		path := filepath.Join(root, "blobs", desc.Digest.Algorithm, desc.Digest.Hex)
		if files[path] {
			continue
		}

		files[path] = true

		if !desc.MediaType.IsIndex() && !desc.MediaType.IsImage() {
			continue
		}

		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read OCI manifest: %w", err)
		}

		var doc struct {
			Manifests []v1.Descriptor `json:"manifests"`
			Config    v1.Descriptor   `json:"config"`
			Layers    []v1.Descriptor `json:"layers"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}

		if desc.MediaType.IsIndex() {
			pending = append(pending, doc.Manifests...)
		} else {
			// Configs and layers are leaves, even when their payload is JSON.
			for _, blob := range append(doc.Layers, doc.Config) {
				files[filepath.Join(root, "blobs", blob.Digest.Algorithm, blob.Digest.Hex)] = true
			}
		}
	}

	return files, nil
}
