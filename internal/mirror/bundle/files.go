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

package bundle

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// File is one logical bundle artifact (platform.tar, installer.tar,
// security.tar, module-<name>.tar), possibly spread over .NNNN.chunk files.
type File struct {
	// Name is the logical artifact name, e.g. "module-foo.tar".
	Name string
	// Bytes is the total size across all chunks of the artifact.
	Bytes int64
	// Chunks is the number of .chunk files (0 for a single .tar artifact).
	Chunks int
	// DirectoryFiles counts files inside a directory package.
	DirectoryFiles int
}

// Stats is the on-disk artifact accounting collected after packing.
type Stats struct {
	Files      []File
	TotalBytes int64
}

// CollectStats walks the bundle directory and accounts for the produced
// artifacts. Chunked artifacts (named "<base>.NNNN.chunk", see
// internal/mirror/archive/chunked) are collapsed into a single logical entry keyed by
// "<base>" so that, for example, "module-foo.tar.0000.chunk" and
// "module-foo.tar.0001.chunk" report as one "module-foo.tar" with two chunks.
// Single-file artifacts ("<name>.tar") report as one entry with zero chunks.
func CollectStats(dir string) (Stats, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return Stats{}, fmt.Errorf("read bundle directory: %w", err)
	}

	grouped := make(map[string]*File)

	var totalBytes int64

	for _, entry := range entries {
		if entry.IsDir() {
			path := filepath.Join(dir, entry.Name())
			if IsDirectoryPackage(path) {
				file, err := directoryStats(path)
				if err != nil {
					return Stats{}, err
				}

				grouped[file.Name] = file
				totalBytes += file.Bytes
			}

			continue
		}

		name := entry.Name()

		ext := filepath.Ext(name)
		if ext != ".tar" && ext != ".chunk" {
			continue
		}

		info, err := entry.Info()
		if err != nil {
			continue
		}

		logicalName := name
		isChunk := false

		if ext == ".chunk" {
			// "module-foo.tar.0003.chunk" -> "module-foo.tar"
			base := strings.TrimSuffix(name, ext) // "module-foo.tar.0003"
			if idx := strings.LastIndex(base, "."); idx != -1 {
				base = base[:idx] // "module-foo.tar"
			}

			logicalName = base
			isChunk = true
		}

		file, ok := grouped[logicalName]
		if !ok {
			file = &File{Name: logicalName}
			grouped[logicalName] = file
		}

		file.Bytes += info.Size()
		if isChunk {
			file.Chunks++
		}

		totalBytes += info.Size()
	}

	files := make([]File, 0, len(grouped))
	for _, file := range grouped {
		files = append(files, *file)
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].Name < files[j].Name
	})

	return Stats{Files: files, TotalBytes: totalBytes}, nil
}

func directoryStats(path string) (*File, error) {
	file := &File{Name: filepath.Base(path)}

	err := filepath.WalkDir(path, func(_ string, d os.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}

		info, err := d.Info()
		if err != nil {
			return fmt.Errorf("inspect package file: %w", err)
		}

		file.DirectoryFiles++
		file.Bytes += info.Size()

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("collect statistics for %s: %w", path, err)
	}

	return file, nil
}
