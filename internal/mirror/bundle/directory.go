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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
)

const directoryMarker = ".d8-mirror"

// IsDirectoryPackage distinguishes a published component from unrelated directories.
func IsDirectoryPackage(path string) bool {
	if filepath.Ext(path) != ".oci" {
		return false
	}

	info, err := os.Lstat(filepath.Join(path, directoryMarker))

	return err == nil && info.Mode().IsRegular()
}

// WriteOCI publishes the same selected layouts and registry paths in either format.
func WriteOCI(ctx context.Context, logger *log.SLogger, dir, name string, chunkSize int64, noTar bool, sources ...archive.Source) error {
	if !noTar {
		return logger.Process("Pack "+name, func() error {
			return archive.Bundle(ctx, dir, name, chunkSize, func(w io.Writer) error {
				return PackOCI(ctx, w, sources...)
			})
		})
	}

	if filepath.Base(name) != name || !filepath.IsLocal(name) {
		return fmt.Errorf("invalid component name %q", name)
	}

	name = strings.TrimSuffix(name, ".tar") + ".oci"

	return logger.Process("Save "+name, func() error {
		stage, err := os.MkdirTemp(dir, ".oci-*")
		if err != nil {
			return fmt.Errorf("create bundle staging directory: %w", err)
		}
		defer os.RemoveAll(stage)

		for _, src := range sources {
			if err := stageLayouts(ctx, src, stage); err != nil {
				return err
			}
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		if err := os.WriteFile(filepath.Join(stage, directoryMarker), nil, 0o600); err != nil {
			return fmt.Errorf("write directory marker: %w", err)
		}

		return publishDirectory(stage, filepath.Join(dir, name))
	})
}

// A retry with --force may replace a previously published component. Keep
// the previous version until the complete new directory is ready.
func publishDirectory(stage, final string) error {
	info, err := os.Lstat(final)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.Rename(stage, final); err != nil {
			return fmt.Errorf("publish component directory: %w", err)
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("inspect existing component: %w", err)
	}

	if !info.IsDir() || !IsDirectoryPackage(final) {
		return fmt.Errorf("refusing to replace unmanaged path %s", final)
	}

	backup := stage + ".previous"
	if err := os.Rename(final, backup); err != nil {
		return fmt.Errorf("back up previous component: %w", err)
	}

	if err := os.Rename(stage, final); err != nil {
		return errors.Join(err, os.Rename(backup, final))
	}

	if err := os.RemoveAll(backup); err != nil {
		return fmt.Errorf("remove previous component: %w", err)
	}

	return nil
}

func scanDirectory(ctx context.Context, dir string) (map[string]bool, error) {
	roots := make(map[string]bool)

	// Do not follow links in transferred layouts, including intermediate
	// directories such as blobs/sha256.
	if err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("unexpected symlink in directory package: %s", path)
		}

		if !d.IsDir() && !d.Type().IsRegular() {
			return fmt.Errorf("unexpected special file in directory package: %s", path)
		}

		if d.Name() == indexFileName || d.Name() == "oci-layout" {
			roots[filepath.Dir(path)] = true
		}

		return ctx.Err()
	}); err != nil {
		return nil, fmt.Errorf("validate directory package: %w", err)
	}

	return roots, nil
}

// ImportDirectory merges a directory package into the same tree as tar packages.
// Use a private staging directory because moveFiles consumes its input.
func ImportDirectory(ctx context.Context, dir, target string) error {
	if _, err := scanDirectory(ctx, dir); err != nil {
		return err
	}

	stage, err := os.MkdirTemp(target, ".import-*")
	if err != nil {
		return fmt.Errorf("create import staging directory: %w", err)
	}
	defer os.RemoveAll(stage)

	if err := stageLayouts(ctx, archive.Source{Dir: dir}, stage); err != nil {
		return err
	}

	return moveFiles(stage, target)
}

func stageLayouts(ctx context.Context, src archive.Source, dest string) error {
	files, err := layoutFiles(ctx, src)
	if err != nil {
		return err
	}

	for _, path := range files {
		if err := ctx.Err(); err != nil {
			return err
		}

		rel, err := filepath.Rel(src.Dir, path)
		if err != nil || !filepath.IsLocal(rel) || !filepath.IsLocal(filepath.Join(src.Prefix, rel)) {
			return fmt.Errorf("invalid OCI path %q in %q", path, src.Dir)
		}

		dst := filepath.Join(dest, src.Prefix, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return fmt.Errorf("create OCI layout directory: %w", err)
		}

		if err := stageFile(path, dst); err != nil {
			return fmt.Errorf("stage %s: %w", path, err)
		}
	}

	return nil
}

func stageFile(path, dst string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("inspect OCI file: %w", err)
	}

	if !info.Mode().IsRegular() {
		return fmt.Errorf("expected regular OCI file %s", path)
	}
	// Only content-addressed blobs are immutable. Indexes can change on
	// resume or when merging packages, so always give them their own inode.
	if filepath.Base(path) != indexFileName && filepath.Base(path) != "oci-layout" {
		if err := os.Link(path, dst); err == nil {
			return nil
		}
	}

	// The workspace can be on another filesystem or lack hard link support.
	return copyFile(path, dst)
}

func copyFile(path, dst string) error {
	in, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open source file: %w", err)
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create destination file: %w", err)
	}

	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return fmt.Errorf("copy file: %w", err)
	}

	if err := out.Close(); err != nil {
		return fmt.Errorf("close destination file: %w", err)
	}

	return nil
}
