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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// Extract writes regular files under dir and reports their original tar names.
func Extract(ctx context.Context, source io.Reader, dir string, observe func(string)) error {
	tarReader := tar.NewReader(source)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		tarHdr, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return fmt.Errorf("read tar: %w", err)
		}

		if tarHdr.Typeflag != tar.TypeReg {
			continue
		}

		observe(tarHdr.Name)

		writePath, err := safeJoin(dir, tarHdr.Name)
		if err != nil {
			return err
		}

		if err := writeFile(writePath, tarReader); err != nil {
			return err
		}
	}

	return nil
}

func writeFile(writePath string, tarReader io.Reader) error {
	if err := os.MkdirAll(filepath.Dir(writePath), 0o755); err != nil {
		return fmt.Errorf("setup dir tree: %w", err)
	}

	bundleFile, err := os.OpenFile(writePath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("create file: %w", err)
	}

	if _, err := io.Copy(bundleFile, tarReader); err != nil {
		_ = bundleFile.Close()
		return fmt.Errorf("write %q: %w", writePath, err)
	}

	if err := bundleFile.Sync(); err != nil {
		_ = bundleFile.Close()
		return fmt.Errorf("write %q: %w", writePath, err)
	}

	if err := bundleFile.Close(); err != nil {
		return fmt.Errorf("write %q: %w", writePath, err)
	}

	return nil
}

// safeJoin joins name under root and rejects a result that escapes root (CWE-22).
// The check is lexical: it holds because Extract materializes regular files only, never symlinks.
func safeJoin(root, name string) (string, error) {
	target := filepath.Join(root, name)

	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes the target directory", name)
	}

	return target, nil
}
