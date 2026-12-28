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

package archive

import (
	"archive/tar"
	"bufio"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

func Pack(ctx context.Context, sourcePath string, sink io.Writer) error {
	return PackWithPrefix(ctx, sourcePath, "", sink)
}

// PackWithPrefix packs directory contents into tar with an optional prefix for all paths.
// For example, PackWithPrefix(ctx, "/tmp/module", "modules/stronghold", sink) will create
// tar entries like "modules/stronghold/index.json" instead of just "index.json".
func PackWithPrefix(ctx context.Context, sourcePath string, prefix string, sink io.Writer) error {
	return PackSourcesWithPrefix(ctx, sink, Source{Dir: sourcePath, Prefix: prefix})
}

// Source describes one directory to be packed into a tar stream.
type Source struct {
	// Dir is the source directory on disk whose contents are packed.
	Dir string
	// Prefix is prepended to every entry's path inside the tar.
	Prefix string
	// ExcludeDirs lists directories (by path) to skip together with their
	// descendants. It is used to keep a nested OCI layout (e.g. a package's
	// version/ sub-layout) out of an archive that is produced separately.
	ExcludeDirs []string
}

// PackSourcesWithPrefix packs several (dir, prefix) sources into a single tar
// stream written to sink. It is the multi-source counterpart of
// PackWithPrefix and is used to aggregate layouts from many packages into one
// archive (e.g. package-versions.tar).
func PackSourcesWithPrefix(ctx context.Context, sink io.Writer, sources ...Source) error {
	tarWriter := tar.NewWriter(sink)

	for _, src := range sources {
		walkFn := src.WriteEntries(ctx, tarWriter)
		if err := filepath.Walk(src.Dir, walkFn); err != nil {
			return fmt.Errorf("pack mirrored images into tar: %w", err)
		}
	}

	if err := tarWriter.Close(); err != nil {
		return fmt.Errorf("write tar trailer: %w", err)
	}

	return nil
}

func tarEntryName(root, path, prefix string) (string, error) {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return "", fmt.Errorf("compute tar entry for %q relative to %q: %w", path, root, err)
	}

	if !filepath.IsLocal(rel) {
		return "", fmt.Errorf("file %q is outside source directory %q", path, root)
	}

	if prefix != "" {
		rel = prefix + "/" + rel
	}

	return filepath.ToSlash(rel), nil
}

// WriteEntries returns a walker that removes source files after copying them to the tar stream.
func (src Source) WriteEntries(ctx context.Context, writer *tar.Writer) filepath.WalkFunc {
	unixEpochStart := time.Unix(0, 0)

	excluded := make(map[string]struct{}, len(src.ExcludeDirs))
	for _, d := range src.ExcludeDirs {
		excluded[filepath.Clean(d)] = struct{}{}
	}

	return func(path string, info fs.FileInfo, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err != nil {
			return err
		}

		if info.IsDir() {
			if _, skip := excluded[filepath.Clean(path)]; skip {
				return filepath.SkipDir
			}
		}

		if path == src.Dir || info.IsDir() {
			return nil
		}

		pathInTar, err := tarEntryName(src.Dir, path, src.Prefix)
		if err != nil {
			return err
		}

		blobFile, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("read file: %w", err)
		}

		err = writer.WriteHeader(&tar.Header{
			Typeflag: tar.TypeReg,
			Format:   tar.FormatGNU,
			Name:     pathInTar,
			Size:     info.Size(),
			Mode:     0777,
			ModTime:  unixEpochStart,
		})
		if err != nil {
			return fmt.Errorf("write tar header: %w", err)
		}

		if _, err = bufio.NewReaderSize(blobFile, 512*1024).WriteTo(writer); err != nil {
			return fmt.Errorf("write file to tar: %w", err)
		}

		if err = blobFile.Close(); err != nil {
			return fmt.Errorf("close file descriptor: %w", err)
		}

		// We don't care about error here.
		// Whole folder with unpacked images will be deleted after bundle is packed.
		//
		// We attempt to delete packed parts of layout here only to save some storage space,
		// avoiding duplication of data that was already written to tar bundle.
		_ = os.Remove(path)

		return nil
	}
}
